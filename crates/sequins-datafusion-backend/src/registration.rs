//! Table registration helpers
//!
//! This module provides data-driven table registration that replaces
//! 18 repetitive registration methods with a single table definition array.

use crate::exec_err;
use crate::union_provider::SignalUnionProvider;
use arrow::datatypes::SchemaRef;
use datafusion::datasource::empty::EmptyTable;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::TableProvider;
use datafusion::execution::context::SessionContext;
use seql_substrait::seql_ext::QueryScope;
use sequins_arrow_schema::SignalType;
use sequins_cold_tier::ColdTier;
use sequins_hot_tier::HotTier;
use sequins_traits::QueryError;
use std::sync::Arc;

/// Definition of a signal table for registration
#[derive(Clone, Copy)]
pub(super) struct SignalTableDef {
    /// Table name as it appears in SQL queries
    pub table_name: &'static str,
    /// Hot tier signal type
    pub hot_signal_type: SignalType,
    /// Cold tier path suffix (relative to cold_tier base path)
    pub cold_path: &'static str,
    /// Schema function from sequins_arrow_schema::arrow_schema
    pub schema_fn: fn() -> SchemaRef,
}

/// All signal tables with their registration metadata
///
/// This replaces 13 individual `register_*_union()` methods and 5 `register_*_hot_only()` methods.
pub(super) static SIGNAL_TABLE_DEFS: &[SignalTableDef] = &[
    SignalTableDef {
        table_name: "spans",
        hot_signal_type: SignalType::Spans,
        cold_path: "spans",
        schema_fn: sequins_arrow_schema::arrow_schema::span_schema,
    },
    SignalTableDef {
        table_name: "logs",
        hot_signal_type: SignalType::Logs,
        cold_path: "logs",
        schema_fn: sequins_arrow_schema::arrow_schema::log_schema,
    },
    SignalTableDef {
        table_name: "datapoints",
        hot_signal_type: SignalType::Metrics,
        cold_path: "metrics/data",
        schema_fn: sequins_arrow_schema::arrow_schema::series_data_point_schema,
    },
    SignalTableDef {
        table_name: "metrics",
        hot_signal_type: SignalType::MetricsMetadata,
        cold_path: "metrics/metadata",
        schema_fn: sequins_arrow_schema::arrow_schema::metric_schema,
    },
    SignalTableDef {
        table_name: "samples",
        hot_signal_type: SignalType::ProfileSamples,
        cold_path: "profiles/samples",
        schema_fn: sequins_arrow_schema::arrow_schema::profile_samples_schema,
    },
    SignalTableDef {
        table_name: "profiles",
        hot_signal_type: SignalType::ProfilesMetadata,
        cold_path: "profiles/metadata",
        schema_fn: sequins_arrow_schema::arrow_schema::profile_schema,
    },
    SignalTableDef {
        table_name: "histogram_data_points",
        hot_signal_type: SignalType::Histograms,
        cold_path: "metrics/histograms",
        schema_fn: sequins_arrow_schema::arrow_schema::histogram_series_data_point_schema,
    },
    SignalTableDef {
        table_name: "exp_histogram_data_points",
        hot_signal_type: SignalType::ExpHistograms,
        cold_path: "metrics/exp_histograms",
        schema_fn: sequins_arrow_schema::arrow_schema::exp_histogram_data_point_schema,
    },
    SignalTableDef {
        table_name: "profile_stacks",
        hot_signal_type: SignalType::ProfileStacks,
        cold_path: "profiles/stacks",
        schema_fn: sequins_arrow_schema::arrow_schema::profile_stacks_schema,
    },
    SignalTableDef {
        table_name: "profile_frames",
        hot_signal_type: SignalType::ProfileFrames,
        cold_path: "profiles/frames",
        schema_fn: sequins_arrow_schema::arrow_schema::profile_frames_schema,
    },
    SignalTableDef {
        table_name: "profile_mappings",
        hot_signal_type: SignalType::ProfileMappings,
        cold_path: "profiles/mappings",
        schema_fn: sequins_arrow_schema::arrow_schema::profile_mappings_schema,
    },
    SignalTableDef {
        table_name: "resources",
        hot_signal_type: SignalType::Resources,
        cold_path: "resources",
        schema_fn: sequins_arrow_schema::arrow_schema::resource_schema,
    },
    SignalTableDef {
        table_name: "scopes",
        hot_signal_type: SignalType::Scopes,
        cold_path: "scopes",
        schema_fn: sequins_arrow_schema::arrow_schema::scope_schema,
    },
    SignalTableDef {
        table_name: "span_links",
        hot_signal_type: SignalType::SpanLinks,
        cold_path: "spans/links",
        schema_fn: sequins_arrow_schema::arrow_schema::span_links_schema,
    },
    SignalTableDef {
        table_name: "span_events",
        hot_signal_type: SignalType::SpanEvents,
        cold_path: "spans/events",
        schema_fn: sequins_arrow_schema::arrow_schema::span_events_schema,
    },
];

/// Map a signal **table name** (e.g. `"logs"`, `"histogram_data_points"`) to the
/// [`SignalType`] whose hot-tier `BatchChain` holds its rows.
///
/// Used by the distributed two-phase coordinator to resolve a `HotScanExec`'s
/// table back to the node-local hot chain at `execute()` time.
pub fn hot_signal_type_for_table(table_name: &str) -> Option<SignalType> {
    SIGNAL_TABLE_DEFS
        .iter()
        .find(|def| def.table_name == table_name)
        .map(|def| def.hot_signal_type)
}

/// Every `(table_name, hot SignalType)` pair known to the backend, so the
/// distributed coordinator can register a hot-scan `TableProvider` per signal.
pub fn hot_signal_tables() -> impl Iterator<Item = (&'static str, SignalType)> {
    SIGNAL_TABLE_DEFS
        .iter()
        .map(|def| (def.table_name, def.hot_signal_type))
}

/// Register the table provider for a signal, honouring the [`QueryScope`]:
/// - `HotOnly` → the in-memory `BatchChain` only (peer fan-out; no cold work).
/// - `ColdOnly` → the shared cold Vortex files only (coordinator's single read).
/// - `All` → a union of hot + cold (single-node / coordinator default).
pub(super) async fn register_union_table(
    ctx: &SessionContext,
    def: &SignalTableDef,
    hot_tier: Arc<HotTier>,
    cold_tier_base_path: &str,
    cold_tier: Arc<tokio::sync::RwLock<ColdTier>>,
    scope: QueryScope,
) -> Result<(), QueryError> {
    // Use the BatchChain for this signal type directly as a TableProvider.
    let hot_provider: Arc<dyn TableProvider> = hot_tier.chain_arc(&def.hot_signal_type);
    let schema = (def.schema_fn)();

    // Hot-only needs no cold-tier work at all (skips the expensive infer_schema).
    if scope == QueryScope::HotOnly {
        return register(ctx, def.table_name, hot_provider);
    }

    // Cold provider, or `None` when the cold tier is empty / schema-incompatible.
    let cold_provider =
        build_cold_provider(ctx, def, cold_tier_base_path, &cold_tier, &schema).await?;

    let provider: Arc<dyn TableProvider> = match scope {
        QueryScope::ColdOnly => match cold_provider {
            Some(cold) => cold,
            // Unreadable / absent cold data → an empty table (zero rows, no error).
            None => Arc::new(EmptyTable::new(schema)),
        },
        // All (and any unknown value) → hot ∪ cold, or hot-only when cold is absent.
        _ => match cold_provider {
            Some(cold) => Arc::new(SignalUnionProvider::new(hot_provider, cold, schema)),
            None => hot_provider,
        },
    };

    register(ctx, def.table_name, provider)
}

/// Build a session context whose signal tables are caller-supplied in-memory
/// [`MemTable`]s (an [`EmptyTable`] for any signal not supplied), for the
/// distributed coordinator to re-run an aggregating plan over rows gathered from
/// the whole cluster. Overflow UDFs are registered exactly as the tier-backed
/// context so `attr.*` aggregations still resolve.
///
/// Each supplied table's batches must share the canonical signal schema
/// (`schema_fn`) — they do, because they come from a raw scan of that same
/// signal — so column indices in the plan's `read` relation stay aligned.
pub(super) fn build_memtable_ctx(
    tables: &[(String, Vec<arrow::record_batch::RecordBatch>)],
) -> Result<SessionContext, QueryError> {
    use datafusion::datasource::MemTable;

    let ctx = SessionContext::new();
    sequins_attribute_codec::register_overflow_udfs(&ctx);

    let provided: std::collections::HashMap<&str, &Vec<arrow::record_batch::RecordBatch>> =
        tables.iter().map(|(n, b)| (n.as_str(), b)).collect();

    for def in SIGNAL_TABLE_DEFS {
        let schema = (def.schema_fn)();
        let provider: Arc<dyn TableProvider> = match provided.get(def.table_name) {
            Some(batches) if !batches.is_empty() => Arc::new(
                MemTable::try_new(schema, vec![(*batches).clone()]).map_err(|e| {
                    exec_err(format!(
                        "Failed to build MemTable for {}: {}",
                        def.table_name, e
                    ))
                })?,
            ),
            _ => Arc::new(EmptyTable::new(schema)),
        };
        register(&ctx, def.table_name, provider)?;
    }

    Ok(ctx)
}

/// Register a provider under `table_name`, mapping registration errors.
fn register(
    ctx: &SessionContext,
    table_name: &str,
    provider: Arc<dyn TableProvider>,
) -> Result<(), QueryError> {
    ctx.register_table(table_name, provider)
        .map_err(|e| exec_err(format!("Failed to register {} table: {}", table_name, e)))?;
    Ok(())
}

/// Register the cold-tier object store with the session so DataFusion can
/// resolve object-store (`s3://`, `gs://`, `az://`) cold-table URLs. `file://`
/// and bare local paths use DataFusion's built-in local store, so are skipped.
///
/// The store is registered under the URL authority (`scheme://bucket`); the
/// [`ColdTier`] store is already scoped to that bucket, so DataFusion's
/// bucket-relative object paths line up with what the writers produce.
pub(super) async fn register_cold_object_store(
    ctx: &SessionContext,
    uri: &str,
    cold_tier: &Arc<tokio::sync::RwLock<ColdTier>>,
) {
    if uri.starts_with("file://") || uri.starts_with('/') {
        return;
    }
    if let Ok(url) = url::Url::parse(uri) {
        if let Some(host) = url.host_str() {
            if let Ok(base) = url::Url::parse(&format!("{}://{}", url.scheme(), host)) {
                let store = cold_tier.read().await.store.clone();
                ctx.runtime_env().register_object_store(&base, store);
            }
        }
    }
}

/// Build a cold-tier `ListingTable` URL for a signal. The cold-tier uri already
/// carries its scheme (`file://`, `s3://`, …); a bare local path is turned into a
/// `file://` URL. Previously this always prepended `file://`, which produced an
/// invalid `file://s3://…` URL for cloud backends.
fn cold_listing_url(uri: &str, cold_path: &str) -> String {
    let base = uri.trim_end_matches('/');
    if base.contains("://") {
        format!("{base}/{cold_path}")
    } else {
        format!("file://{base}/{cold_path}")
    }
}

/// Build the cold-tier `ListingTable` provider for a signal, or `None` when the
/// cold tier has an incompatible (old) schema and should be skipped.
async fn build_cold_provider(
    ctx: &SessionContext,
    def: &SignalTableDef,
    cold_tier_base_path: &str,
    cold_tier: &Arc<tokio::sync::RwLock<ColdTier>>,
    schema: &arrow::datatypes::SchemaRef,
) -> Result<Option<Arc<dyn TableProvider>>, QueryError> {
    let vortex_format = cold_tier.read().await.create_vortex_format();

    let cold_path = cold_listing_url(cold_tier_base_path, def.cold_path);
    let cold_url = ListingTableUrl::parse(&cold_path).map_err(|e| {
        exec_err(format!(
            "Failed to parse cold tier URL '{}': {}",
            cold_path, e
        ))
    })?;

    let mut options = ListingOptions::new(vortex_format);
    options.file_extension = ".vortex".to_string();

    // Infer the cold-tier schema to detect schema evolution. Spawned in a separate
    // task so a panic inside Vortex's Arrow type conversion (e.g. Map<Utf8,
    // LargeBinary> for _overflow_attrs) is caught by Tokio rather than unwinding
    // through registration.
    let cold_url_infer = cold_url.clone();
    let options_infer = options.clone();
    let state = ctx.state();
    let inferred_schema = match tokio::spawn(async move {
        let infer_cfg = ListingTableConfig::new(cold_url_infer).with_listing_options(options_infer);
        infer_cfg.infer_schema(&state).await
    })
    .await
    {
        Ok(Ok(cfg)) => cfg.file_schema,
        _ => None, // Panic or error → treat as empty cold tier
    };

    // Compatible means every declared field name appears in the cold-tier files.
    let cold_schema_compatible = match &inferred_schema {
        None => true,
        Some(cold_schema) if cold_schema.fields().is_empty() => true,
        Some(cold_schema) => {
            let cold_names: std::collections::HashSet<&str> = cold_schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect();
            schema
                .fields()
                .iter()
                .all(|f| cold_names.contains(f.name().as_str()))
        }
    };

    if !cold_schema_compatible {
        eprintln!(
            "⚠️ [register_union_table] Cold tier '{}' has incompatible schema (likely old data). \
             Using hot-tier only until cold-tier data is cleared.",
            def.table_name
        );
        return Ok(None);
    }

    let cold_schema = lower_map_schema(schema);
    let config = ListingTableConfig::new(cold_url)
        .with_listing_options(options)
        .with_schema(cold_schema.clone());
    let cold_table = ListingTable::try_new(config).map_err(|e| {
        exec_err(format!(
            "Failed to create ListingTable for {}: {}",
            def.table_name, e
        ))
    })?;
    if schema_has_map(schema) {
        Ok(Some(Arc::new(MapRestoreTableProvider {
            inner: Arc::new(cold_table),
            logical_schema: schema.clone(),
        })))
    } else {
        Ok(Some(Arc::new(cold_table)))
    }
}

fn schema_has_map(schema: &SchemaRef) -> bool {
    schema
        .fields()
        .iter()
        .any(|f| matches!(f.data_type(), arrow::datatypes::DataType::Map(_, _)))
}

fn lower_map_schema(schema: &SchemaRef) -> SchemaRef {
    use arrow::datatypes::{DataType, Field, Schema};
    if !schema_has_map(schema) {
        return schema.clone();
    }
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| match f.data_type() {
            DataType::Map(entries_field, _) => Arc::new(
                Field::new(
                    f.name(),
                    DataType::List(entries_field.clone()),
                    f.is_nullable(),
                )
                .with_metadata(f.metadata().clone()),
            ),
            _ => Arc::clone(f),
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// Zero-copy `TableProvider` adapter that restores `List<Struct<key, value>>` columns
/// stored in Vortex cold files back into Arrow `Map<K, V>` when a query projects them.
/// When no `Map` column is projected, returns the inner `ExecutionPlan` directly with
/// zero runtime overhead.
#[derive(Debug)]
struct MapRestoreTableProvider {
    inner: Arc<dyn TableProvider>,
    logical_schema: SchemaRef,
}

#[async_trait::async_trait]
impl TableProvider for MapRestoreTableProvider {
    fn schema(&self) -> SchemaRef {
        self.logical_schema.clone()
    }

    fn table_type(&self) -> datafusion::datasource::TableType {
        self.inner.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&datafusion::logical_expr::Expr],
    ) -> datafusion::error::Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>> {
        self.inner.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[datafusion::logical_expr::Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let plan = self.inner.scan(state, projection, filters, limit).await?;
        let projected_logical = match projection {
            Some(indices) => Arc::new(self.logical_schema.project(indices)?),
            None => self.logical_schema.clone(),
        };
        if !schema_has_map(&projected_logical) {
            return Ok(plan);
        }
        Ok(Arc::new(MapRestoreExec::new(plan, projected_logical)))
    }
}

#[derive(Debug)]
struct MapRestoreExec {
    input: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    schema: SchemaRef,
    properties: Arc<datafusion::physical_plan::PlanProperties>,
}

impl MapRestoreExec {
    fn new(input: Arc<dyn datafusion::physical_plan::ExecutionPlan>, schema: SchemaRef) -> Self {
        let in_props = input.properties();
        let eq = datafusion::physical_expr::EquivalenceProperties::new(schema.clone());
        let properties = Arc::new(datafusion::physical_plan::PlanProperties::new(
            eq,
            in_props.partitioning.clone(),
            in_props.emission_type,
            in_props.boundedness,
        ));
        Self {
            input,
            schema,
            properties,
        }
    }
}

impl datafusion::physical_plan::DisplayAs for MapRestoreExec {
    fn fmt_as(
        &self,
        _t: datafusion::physical_plan::DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(f, "MapRestoreExec")
    }
}

impl datafusion::physical_plan::ExecutionPlan for MapRestoreExec {
    fn name(&self) -> &str {
        "MapRestoreExec"
    }

    fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn datafusion::physical_plan::ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        Ok(Arc::new(MapRestoreExec::new(
            children[0].clone(),
            self.schema.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<datafusion::execution::TaskContext>,
    ) -> datafusion::error::Result<datafusion::execution::SendableRecordBatchStream> {
        use arrow::array::{ArrayRef, ListArray, MapArray, StructArray};
        use arrow::datatypes::DataType;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use futures::StreamExt;

        let inner_stream = self.input.execute(partition, context)?;
        let out_schema = self.schema.clone();
        let mapped = inner_stream.map(move |res| {
            let batch = res?;
            let mut cols = Vec::with_capacity(batch.num_columns());
            for (field, col) in out_schema.fields().iter().zip(batch.columns().iter()) {
                if let DataType::Map(entries_field, keys_sorted) = field.data_type() {
                    if let Some(list_arr) = col.as_any().downcast_ref::<ListArray>() {
                        let (_lf, offsets, values, nulls) = list_arr.clone().into_parts();
                        let struct_arr = values
                            .as_any()
                            .downcast_ref::<StructArray>()
                            .ok_or_else(|| {
                                datafusion::error::DataFusionError::Internal(
                                    "Expected StructArray inside lowered Map ListArray".to_string(),
                                )
                            })?
                            .clone();
                        let map_arr = MapArray::try_new(
                            entries_field.clone(),
                            offsets,
                            struct_arr,
                            nulls,
                            *keys_sorted,
                        )?;
                        cols.push(Arc::new(map_arr) as ArrayRef);
                        continue;
                    }
                }
                cols.push(Arc::clone(col));
            }
            Ok(arrow::array::RecordBatch::try_new(
                out_schema.clone(),
                cols,
            )?)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            mapped,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sequins_storage::test_fixtures::TestStorageBuilder;

    #[tokio::test]
    async fn test_register_span_table_provider() {
        // Create storage with test config
        let (storage, _temp) = TestStorageBuilder::new().build().await;

        // Create DataFusion session context
        let ctx = SessionContext::new();

        // Get the spans table definition
        let spans_def = SIGNAL_TABLE_DEFS
            .iter()
            .find(|def| def.table_name == "spans")
            .expect("Should have spans table definition");

        // Register the spans table
        let hot_tier = storage.hot_tier_arc();
        let cold_tier = storage.cold_tier_arc();
        let base_path = storage
            .config()
            .cold_tier
            .uri
            .strip_prefix("file://")
            .unwrap();

        register_union_table(
            &ctx,
            spans_def,
            hot_tier,
            base_path,
            cold_tier,
            QueryScope::All,
        )
        .await
        .expect("Should register spans table");

        // Verify table is queryable
        let table = ctx
            .table_provider("spans")
            .await
            .expect("Should get spans table provider");

        // Verify schema has expected fields
        let schema = table.schema();
        assert!(schema.field_with_name("trace_id").is_ok());
        assert!(schema.field_with_name("span_id").is_ok());
        assert!(schema.field_with_name("name").is_ok());
    }

    #[tokio::test]
    async fn test_register_all_signal_table_providers() {
        // Create storage with test config
        let (storage, _temp) = TestStorageBuilder::new().build().await;

        // Create DataFusion session context
        let ctx = SessionContext::new();

        let hot_tier = storage.hot_tier_arc();
        let cold_tier = storage.cold_tier_arc();
        let base_path = storage
            .config()
            .cold_tier
            .uri
            .strip_prefix("file://")
            .unwrap();

        // Register all signal tables
        for def in SIGNAL_TABLE_DEFS {
            register_union_table(
                &ctx,
                def,
                hot_tier.clone(),
                base_path,
                cold_tier.clone(),
                QueryScope::All,
            )
            .await
            .expect("Should register table");
        }

        // Verify all tables are registered
        let expected_tables = vec![
            "spans",
            "logs",
            "datapoints",
            "metrics",
            "samples",
            "profiles",
            "histogram_data_points",
            "exp_histogram_data_points",
            "profile_stacks",
            "profile_frames",
            "profile_mappings",
            "resources",
            "scopes",
            "span_links",
            "span_events",
        ];

        for table_name in expected_tables {
            let table = ctx
                .table_provider(table_name)
                .await
                .unwrap_or_else(|_| panic!("Should have {} table registered", table_name));

            // Verify table has a schema
            let schema = table.schema();
            assert!(
                !schema.fields().is_empty(),
                "Table {} should have fields",
                table_name
            );
        }
    }
}
