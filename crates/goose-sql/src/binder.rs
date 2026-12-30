// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

mod alter;
mod catalog;
mod dependencies;
mod etl;
mod exploratory;
mod expr;
mod grouping;
mod guardrails;
mod join;
mod query;
mod sample;
mod scan;
mod scope;
mod settings;
mod show;

pub use catalog::ContextOptions;
pub use catalog::ContextStatement;
pub use catalog::ContextTarget;
pub use catalog::OptimizeKind;
pub use catalog::SandboxSetting;
pub use catalog::SandboxUpdate;
pub use catalog::context_statement_result_schema;
pub use catalog::parse_context_sql;
pub use dependencies::PreparedRemoteSql;
pub use dependencies::RemoteRewriteContext;
pub use dependencies::StatementSource;
pub use dependencies::StatementSources;
pub use dependencies::prepare_remote_sql;
pub use dependencies::statement_sources;
pub use exploratory::DynamicPivot;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_parser::CreateConflict;
pub use guardrails::row_count_parameters;
pub use guardrails::sql_write_returns_rows;
pub use guardrails::validate_read_only_sql;
pub use sample::SampleDestination;
pub use sample::SampleLoadSpec;
pub use sample::load_sample_result_schema;
pub use scan::IcebergMetadataTable;
pub use scan::ResolvedTableSource;
pub use scan::SampleCatalogKind;
pub use scan::ScanFileFormat;
pub use scan::TABLE_FUNCTIONS;
pub use scan::TableFunctionSignature;
pub use scan::TableFunctionSpec;
pub use scan::TimeTravel;
use scope::BindScope;
pub use settings::SESSION_SETTINGS;
pub use settings::SessionSetting;
pub use settings::SettingDescriptor;
pub use settings::lookup_setting;
pub use settings::sandbox_descriptor;
pub use settings::settings_schema;
pub use show::system_table_schema;

use crate::error::SqlError;
use crate::syntax::ast::Statement;

pub(crate) enum PropertyNullHandling {
    AsText,
    Remove,
    Reject(&'static str),
}

pub(crate) fn is_null_option(value: &crate::syntax::ast::OptionValue) -> bool {
    matches!(
        value,
        crate::syntax::ast::OptionValue::Scalar(crate::syntax::ast::OptionAtom::Identifier(id))
            if id.quote_style.is_none() && id.value.eq_ignore_ascii_case("null")
    )
}

pub(crate) fn parse_scalar_properties(
    options: Vec<crate::syntax::ast::SqlOption>,
    kind: &str,
    null_handling: PropertyNullHandling,
) -> exn::Result<std::collections::BTreeMap<String, Option<String>>, SqlError> {
    let mut entries = std::collections::BTreeMap::new();
    for option in options {
        let key = option.key_text().into_owned();
        if entries.contains_key(&key) {
            exn::bail!(
                SqlError::invalid_sql(format!("Duplicate {kind} property '{key}'"))
                    .with_span(option.span)
            );
        }
        if is_null_option(&option.value) {
            match null_handling {
                PropertyNullHandling::Remove => {
                    entries.insert(key, None);
                    continue;
                }
                PropertyNullHandling::Reject(msg) => {
                    exn::bail!(SqlError::invalid_sql(msg).with_span(option.span));
                }
                PropertyNullHandling::AsText => {}
            }
        }
        let crate::syntax::ast::OptionValue::Scalar(value) = option.value else {
            let cap = format!("{}{}", kind[..1].to_ascii_uppercase(), &kind[1..]);
            exn::bail!(
                SqlError::invalid_sql(format!("{cap} property requires a scalar value"))
                    .with_span(option.span)
            );
        };
        entries.insert(key, Some(value.into_text()));
    }
    Ok(entries)
}

pub(crate) type BoundSelect = (LogicalPlan, BindScope);

fn locate_error(sql: &str, err: exn::Exn<SqlError>) -> exn::Exn<SqlError> {
    if err.span.is_none() {
        return err;
    }
    let mut diagnostic = (*err).clone();
    diagnostic.locate(sql);
    err.raise(diagnostic)
}

fn declared_name(name: &crate::syntax::ast::Ident) -> String {
    if name.quote_style.is_some() {
        name.value.clone()
    } else {
        name.value.to_ascii_lowercase()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SinkTableTarget {
    pub path: String,
    pub format: SinkFormat,
    pub partition_by: Vec<String>,
    pub options: goose_ir::SinkOptions,
}

/// Only an absent relation may use a default storage destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SinkResolution {
    Absent,
    ExistingWritable(Box<SinkTableTarget>),
    ExistingNonWritable,
}

impl SinkResolution {
    pub fn existing(target: Option<SinkTableTarget>) -> Self {
        match target {
            Some(target) => Self::ExistingWritable(Box::new(target)),
            None => Self::ExistingNonWritable,
        }
    }

    pub fn into_target(self) -> Option<SinkTableTarget> {
        match self {
            Self::ExistingWritable(target) => Some(*target),
            Self::Absent | Self::ExistingNonWritable => None,
        }
    }

    pub fn implicit_target(self, name: &str) -> exn::Result<Option<SinkTableTarget>, SqlError> {
        match self {
            Self::Absent => Ok(None),
            Self::ExistingWritable(target) => Ok(Some(*target)),
            Self::ExistingNonWritable => exn::bail!(SqlError::invalid_sql(format!(
                "Table '{name}' does not have a writable sink target"
            ))),
        }
    }
}

pub trait SchemaProvider {
    /// Bind a persisted definition in its destination catalog, if supported.
    fn bind_catalog_definition(
        &self,
        _name: &str,
        _sql: &str,
    ) -> exn::Result<Option<LogicalPlan>, SqlError> {
        Ok(None)
    }

    /// Checks permission to read a query source before resolving its schema.
    fn validate_source_read(&self) -> exn::Result<(), SqlError> {
        Ok(())
    }

    fn table_schema(&self, name: &str) -> Option<Schema>;

    /// Returns visible table names for diagnostics, without querying remote services.
    fn candidate_table_names(&self, _scope: &[String]) -> Vec<String> {
        Vec::new()
    }

    fn missing_table_message(&self, name: &str) -> String {
        let mut message = format!("Table '{name}' not found");
        if name.len() <= 128 && !name.contains(['/', '\\', ':']) {
            let parts: Vec<_> = name.split('.').map(str::to_owned).collect();
            let names = self.candidate_table_names(&parts);
            if let Some(candidate) =
                goose_parser::suggest_similar(name, names.iter().map(String::as_str))
            {
                message.push_str(&format!(". Did you mean '{candidate}'?"));
            }
        }
        message
    }

    /// Returns whether session-local `CREATE TEMP VIEW` definitions may reference local paths
    /// or table functions. Persisted catalog `CREATE VIEW` definitions always require named
    /// catalog relations. Defaults to `false` (fail-closed); providers that enforce session
    /// local-path policies opt in explicitly.
    fn allow_temp_view_local_sources(&self) -> bool {
        false
    }

    /// Validates mount-level write access before planning a named table mutation.
    fn validate_table_write(&self, _name: &str, _temporary: bool) -> exn::Result<(), SqlError> {
        Ok(())
    }

    /// Returns whether a custom storage driver is registered for SQL reads and writes.
    fn has_custom_format(&self, _name: &str) -> bool {
        false
    }

    /// Returns the SQL for a built-in dataset query.
    fn sample_query(&self, _dataset: &str, _query_nr: i32) -> exn::Result<&'static str, SqlError> {
        exn::bail!(SqlError::invalid_sql(
            "Built-in sample queries are not enabled on this schema provider"
        ));
    }

    /// Returns the built-in dataset's table roster when sample datasets are enabled.
    fn sample_dataset_tables(
        &self,
        _dataset: &str,
    ) -> exn::Result<Option<&'static [&'static str]>, SqlError> {
        Ok(None)
    }

    /// Fallible schema lookup used during SQL binding so ad-hoc remote object-storage URIs
    /// (`SELECT * FROM 's3://...'`) surface real auth/transport errors instead of misreporting
    /// "Table not found".
    fn table_schema_checked(&self, name: &str) -> exn::Result<Option<Schema>, SqlError> {
        Ok(self
            .table_schema(name)
            .or_else(|| show::system_table_schema(name)))
    }

    /// Checks whether a table exists in the catalog, independently of ad-hoc path reads.
    fn catalog_table_exists(&self, name: &str) -> exn::Result<bool, SqlError> {
        self.table_schema_checked(name)
            .map(|schema| schema.is_some())
    }

    /// Returns the columns that may be addressed by an explicit scan projection.
    fn table_scan_schema_checked(&self, name: &str) -> exn::Result<Option<Schema>, SqlError> {
        self.table_schema_checked(name)
    }

    /// Resolves a structured SQL table-function or snapshot scan into its canonical
    /// scan key and visible/full schemas without exposing transport URI encoding to the binder.
    fn resolve_table_function(
        &self,
        _spec: &TableFunctionSpec,
    ) -> exn::Result<Option<ResolvedTableSource>, SqlError> {
        Ok(None)
    }

    /// Resolves an unqualified table reference inside a built-in sample query against the
    /// provider's sample dataset catalog when no local table or view shadows it.
    fn resolve_sample_fallback_table(
        &self,
        _dataset: &str,
        _table: &str,
    ) -> exn::Result<Option<ResolvedTableSource>, SqlError> {
        Ok(None)
    }

    /// Returns the storage location used for session-local temporary in-memory tables.
    fn temporary_table_location(&self, name: &str) -> String {
        goose_ir::SinkSpec::memory_location(name)
    }

    /// Resolve a named scan using the current statement's view bindings.
    fn binding_schema(
        &self,
        name: &str,
        scan: bool,
        _binder: &SqlBinder<'_>,
    ) -> exn::Result<Option<Schema>, SqlError> {
        if scan {
            self.table_scan_schema_checked(name)
        } else {
            self.table_schema_checked(name)
        }
    }

    /// Expand catalog views after binding, sharing the statement clock across definitions.
    fn expand_views(
        &self,
        _plan: &mut LogicalPlan,
        _binder: &SqlBinder<'_>,
    ) -> exn::Result<(), SqlError> {
        Ok(())
    }

    fn discover_pivot_values(
        &self,
        _plan: LogicalPlan,
    ) -> exn::Result<Vec<goose_ir::ScalarValue>, SqlError> {
        exn::bail!(SqlError::invalid_sql(
            "Dynamic PIVOT requires a query executor"
        ));
    }

    /// Resolves an existing registered table's physical storage target for `INSERT INTO` / `INSERT
    /// OVERWRITE`.
    fn sink_target(&self, _name: &str) -> Option<SinkTableTarget> {
        None
    }

    fn sink_target_checked(&self, name: &str) -> exn::Result<Option<SinkTableTarget>, SqlError> {
        Ok(self.sink_target(name))
    }

    fn resolve_write_target(&self, name: &str) -> exn::Result<SinkResolution, SqlError> {
        let target = self.sink_target_checked(name)?;
        if target.is_some() || self.catalog_table_exists(name)? {
            Ok(SinkResolution::existing(target))
        } else {
            Ok(SinkResolution::Absent)
        }
    }

    /// Resolves a default storage path for `CREATE [OR REPLACE] TABLE <name> AS <query>` when
    /// `LOCATION` is omitted.
    fn default_table_format(&self) -> Option<SinkFormat> {
        None
    }

    /// Resolves the storage format for an implicit target, including a qualified mount name.
    fn default_table_format_for(&self, _name: &str) -> Option<SinkFormat> {
        self.default_table_format()
    }

    /// Resolve the physical table selected by a named overwrite.
    fn goose_table_for_overwrite(
        &self,
        _name: &str,
        _location: &str,
    ) -> exn::Result<Option<String>, SqlError> {
        Ok(None)
    }

    /// Pins the publication authority for a named write to a mounted Iceberg directory.
    fn iceberg_catalog_for_create(
        &self,
        _name: &str,
        _location: &str,
        _format: &SinkFormat,
        _replace: bool,
    ) -> exn::Result<Option<goose_ir::plan::IcebergCatalogWrite>, SqlError> {
        Ok(None)
    }

    /// Pins the publication authority for a non-Iceberg generic format table in a writable CAS
    /// catalog (`_catalog/tables/<ns>/<table>.json`).
    fn cas_generic_catalog_for_create(
        &self,
        _name: &str,
        _location: &str,
        _format: &SinkFormat,
        _replace: bool,
    ) -> exn::Result<Option<goose_ir::plan::CasGenericCatalogWrite>, SqlError> {
        Ok(None)
    }

    /// Whether the target catalog stores format-neutral table properties for non-Iceberg formats.
    fn supports_catalog_table_properties(&self, _name: &str) -> bool {
        false
    }

    fn default_table_location(&self, _name: &str) -> Option<String> {
        None
    }

    /// Location of a table that `CREATE TABLE` is about to add. A catalog that assigns
    /// locations itself is asked for one when the table is written from a query, and may first
    /// add the namespace of the table if `create_namespace` is set. An empty location means
    /// that the catalog assigns one only while it creates the table.
    fn new_table_location(
        &self,
        name: &str,
        _has_query: bool,
        _create_namespace: bool,
    ) -> exn::Result<Option<String>, SqlError> {
        Ok(self.default_table_location(name))
    }

    fn read_only_catalog_for_table(&self, _name: &str) -> Option<String> {
        None
    }

    /// Active default catalog name reported by `current_database()`.
    fn current_database(&self) -> String {
        self.resolve_show_scope(None, None, true)
            .ok()
            .and_then(|(cat, _)| cat)
            .unwrap_or_else(|| show::MEMORY_CATALOG.to_owned())
    }

    /// Active default schema name reported by `current_schema()`.
    fn current_schema(&self) -> String {
        self.resolve_show_scope(None, None, true)
            .ok()
            .and_then(|(_, ns)| ns)
            .unwrap_or_else(|| "default".to_owned())
    }

    /// Active SQL user reported by `current_user` and `session_user`.
    fn current_user(&self) -> String {
        "goose".to_owned()
    }

    /// Wire-compatible server version string reported by `version()`.
    fn server_version(&self) -> String {
        format!(
            "PostgreSQL {} on goose",
            goose_function::pg_compat::PG_COMPAT_SERVER_VERSION
        )
    }

    /// Live session configuration `(name, value)` pairs exposed through `current_setting(...)`.
    fn current_settings(&self) -> Vec<(String, String)> {
        Vec::new()
    }

    /// Whether the session is currently read-only (reflected in `transaction_read_only`).
    fn is_session_read_only(&self) -> bool {
        false
    }

    /// Wall clock supplying the statement timestamp for `CURRENT_TIMESTAMP`, `CURRENT_DATE`,
    /// and `NOW()`. Providers bound to an explicit [`goose_ir::GlobalContext`] should override
    /// this to read that host directly instead of constructing a default host clock.
    fn statement_time(&self) -> std::time::SystemTime {
        goose_ir::GlobalContext::builder_from_host()
            .build()
            .now_system_time()
    }

    /// Effective statement timeout ceiling in milliseconds, if active.
    fn session_timeout_ms(&self) -> Option<u64> {
        None
    }

    /// Validates the target catalog and optional schema of a `SHOW` statement and returns the
    /// canonical `(catalog, schema)` filter values for `system.*`.
    fn resolve_show_scope(
        &self,
        catalog: Option<&str>,
        schema: Option<&str>,
        default_to_session: bool,
    ) -> exn::Result<(Option<String>, Option<String>), SqlError> {
        let catalog = match catalog {
            Some(c) => Some(c.to_owned()),
            None if default_to_session => Some(show::MEMORY_CATALOG.to_owned()),
            None => None,
        };
        Ok((catalog, schema.map(str::to_owned)))
    }

    /// Resolves a visible relation name to its `[catalog_name, schema_name, table_name]`
    /// identity in `system.tables` / `system.views` for `SHOW PROPERTIES FROM <relation>`.
    fn relation_identity(&self, name: &str) -> exn::Result<Option<[String; 3]>, SqlError> {
        if self.table_schema_checked(name)?.is_none() {
            return Ok(None);
        }
        let parsed = goose_ir::RelationRef::parse(name)
            .map(goose_ir::RelationRef::into_parts)
            .unwrap_or_else(|| name.split('.').map(str::to_owned).collect());
        let [catalog, schema, table] = match parsed.as_slice() {
            [c, s, t] => [c.as_str(), s.as_str(), t.as_str()],
            [s, t] => [show::MEMORY_CATALOG, s.as_str(), t.as_str()],
            [t] => [show::MEMORY_CATALOG, "default", t.as_str()],
            [c, mid @ .., t] => {
                return Ok(Some([c.clone(), mid.join("."), t.clone()]));
            }
            [] => return Ok(None),
        };
        Ok(Some([
            catalog.to_owned(),
            schema.to_owned(),
            table.to_owned(),
        ]))
    }
}

#[derive(Debug, Clone)]
pub enum SqlStatement {
    Context(Box<ContextStatement>),
    Query(LogicalPlan),
    Sink {
        input: LogicalPlan,
        spec: Box<goose_ir::SinkSpec>,
    },
    Delete {
        table: String,
        file_col: String,
        pos_col: String,
        plan: LogicalPlan,
        explain: Option<crate::ExplainOptions>,
    },
    Update {
        table: String,
        file_col: String,
        pos_col: String,
        row_id_col: String,
        plan: LogicalPlan,
        explain: Option<crate::ExplainOptions>,
    },
    Merge {
        table: String,
        file_col: String,
        pos_col: String,
        row_id_col: String,
        action_col: String,
        plan: LogicalPlan,
        explain: Option<crate::ExplainOptions>,
    },
    DynamicPivot(Box<DynamicPivot>),
    LoadSample(Box<SampleLoadSpec>),
    Explain {
        plan: LogicalPlan,
        sink: Option<Box<goose_ir::SinkSpec>>,
        options: crate::ExplainOptions,
    },
    CreateView {
        name: String,
        columns: Option<Vec<String>>,
        temporary: bool,
        conflict: CreateConflict,
        properties: std::collections::BTreeMap<String, String>,
        query_sql: String,
        input: LogicalPlan,
    },
    DropView {
        name: String,
        if_exists: bool,
        temporary: bool,
    },
    DescribeTable {
        table_name: String,
    },
    CreateTable {
        name: String,
        temporary: bool,
        schema: Schema,
        partition_by: Vec<String>,
        location: String,
        format: SinkFormat,
        format_version: u8,
        options: Box<goose_ir::SinkOptions>,
        conflict: CreateConflict,
    },
    CloneTable {
        name: String,
        source: String,
        time_travel: Option<TimeTravel>,
        location: String,
        options: Box<goose_ir::SinkOptions>,
        conflict: CreateConflict,
    },
    DropTable {
        name: String,
        temporary: bool,
        if_exists: bool,
        purge: bool,
    },
    CreateSchema {
        name: Vec<String>,
        if_not_exists: bool,
    },
    DropSchema {
        name: Vec<String>,
        if_exists: bool,
        cascade: bool,
    },
    AlterTable {
        name: String,
        change: Box<goose_ir::TableChange>,
    },
    RenameTable {
        name: String,
        new_name: Vec<String>,
    },
    NoOp {
        message: String,
    },
}

#[derive(Clone)]
pub(crate) enum InsertCsvHint {
    ByName(Vec<(String, goose_ir::DataType)>),
    ByPosition(Vec<goose_ir::DataType>),
}

#[derive(Default)]
struct ViewBindings {
    // Canonical name to definition index and longest dependency path.
    bound: std::collections::HashMap<String, (usize, usize)>,
    definitions: Vec<goose_ir::CteDef>,
}

pub struct SqlBinder<'a> {
    views: std::rc::Rc<std::cell::RefCell<ViewBindings>>,
    params: Option<&'a std::collections::HashMap<&'a str, &'a ScalarValue>>,
    provider: &'a dyn SchemaProvider,
    named_windows: std::collections::HashMap<String, crate::syntax::ast::WindowSpec>,
    specials: std::cell::RefCell<expr::SelectSpecials>,
    ctes: Vec<query::CteScope>,
    alias_counter: std::rc::Rc<std::cell::Cell<usize>>,
    outer_scopes: Vec<BindScope>,
    explain_only: bool,
    sample_fallback_dataset: Option<String>,
    explicit_statement_time: Option<std::time::SystemTime>,
    statement_time: std::rc::Rc<std::cell::Cell<Option<i64>>>,
    folded_relation: std::rc::Rc<std::cell::Cell<bool>>,
    session_dependent: std::rc::Rc<std::cell::Cell<bool>>,
    current_user: String,
    insert_csv_hint: Option<InsertCsvHint>,
    in_scope_pipeline: bool,
}

impl<'a> SqlBinder<'a> {
    pub fn new(provider: &'a dyn SchemaProvider) -> Self {
        Self {
            provider,
            params: None,
            named_windows: Default::default(),
            specials: Default::default(),
            ctes: Vec::new(),
            alias_counter: std::rc::Rc::new(std::cell::Cell::new(0)),
            outer_scopes: Vec::new(),
            explain_only: false,
            sample_fallback_dataset: None,
            explicit_statement_time: None,
            views: Default::default(),
            statement_time: Default::default(),
            folded_relation: Default::default(),
            session_dependent: Default::default(),
            current_user: provider.current_user(),
            insert_csv_hint: None,
            in_scope_pipeline: false,
        }
    }

    /// Bind dollar placeholders by name, including numeric names such as `1`.
    pub fn with_params(
        mut self,
        params: &'a std::collections::HashMap<&'a str, &'a ScalarValue>,
    ) -> Self {
        self.params = Some(params);
        self
    }

    /// Pin an explicit wall-clock timestamp for `CURRENT_TIMESTAMP`, `CURRENT_DATE`, and
    /// `NOW()` on this binder without consulting `SchemaProvider::statement_time`.
    pub fn with_statement_time(mut self, time: std::time::SystemTime) -> Self {
        self.explicit_statement_time = Some(time);
        self
    }

    fn parameter(&self, placeholder: &str) -> exn::Result<&ScalarValue, SqlError> {
        let (Some(params), Some(name)) = (
            self.params,
            placeholder.strip_prefix('$').filter(|name| name.is_ascii()),
        ) else {
            exn::bail!(SqlError::invalid_sql(format!(
                "Unsupported SQL literal value: {placeholder}"
            )));
        };
        let value = params
            .get(name)
            .copied()
            .ok_or_else(|| SqlError::invalid_sql(format!("Missing parameter '{name}'")))?;
        match value {
            ScalarValue::Decimal128(n, p, s) => {
                goose_ir::decimal::checked_coefficient(*n, *p, *s).map_err(SqlError::from)?;
            }
            ScalarValue::Null(goose_ir::DataType::Decimal(p, s)) => {
                goose_ir::decimal::decimal_type((*p).into(), (*s).into())
                    .map_err(SqlError::from)?;
            }
            _ => {}
        }
        Ok(value)
    }

    fn integer_parameter<T: TryFrom<i128>>(
        &self,
        token: &str,
        span: Option<goose_parser::SourceSpan>,
    ) -> exn::Result<T, SqlError> {
        self.parameter(token)
            .map_err(|err| SqlError::at_span(err, span))?
            .as_integer()
            .and_then(|n| T::try_from(n).ok())
            .ok_or_else(|| {
                SqlError::invalid_sql(format!("Expected an integer in range for {token}"))
                    .with_span(span)
                    .into()
            })
    }

    fn child_binder(&self) -> Self {
        Self {
            provider: self.provider,
            params: self.params,
            named_windows: Default::default(),
            specials: Default::default(),
            ctes: self.ctes.clone(),
            alias_counter: std::rc::Rc::clone(&self.alias_counter),
            outer_scopes: self.outer_scopes.clone(),
            explain_only: self.explain_only,
            sample_fallback_dataset: self.sample_fallback_dataset.clone(),
            explicit_statement_time: self.explicit_statement_time,
            views: self.views.clone(),
            statement_time: std::rc::Rc::clone(&self.statement_time),
            folded_relation: self.folded_relation.clone(),
            session_dependent: self.session_dependent.clone(),
            current_user: self.current_user.clone(),
            insert_csv_hint: None,
            in_scope_pipeline: self.in_scope_pipeline,
        }
    }

    fn next_unique_col(&mut self, base: &str) -> String {
        let id = self.alias_counter.get();
        self.alias_counter.set(id + 1);
        format!("__col_{id}_{base}")
    }

    pub fn sql_to_statement(&mut self, sql: &str) -> exn::Result<SqlStatement, SqlError> {
        self.views = Default::default();
        self.statement_time.set(None);
        self.folded_relation.set(false);
        self.session_dependent.set(false);
        let mut statement = self.bind_sql(sql)?;
        let plan = match &mut statement {
            SqlStatement::Query(plan)
            | SqlStatement::Sink { input: plan, .. }
            | SqlStatement::Explain { plan, .. }
            | SqlStatement::Delete { plan, .. }
            | SqlStatement::Update { plan, .. }
            | SqlStatement::Merge { plan, .. } => plan,
            SqlStatement::DynamicPivot(pivot) => &mut pivot.input,
            _ => return Ok(statement),
        };
        self.provider.expand_views(plan, self)?;
        Ok(statement)
    }

    /// Bind a view in an independent scope. Its dependencies remain named scans
    /// so the caller can share one expansion across all references.
    pub fn bind_view(
        &self,
        sql: &str,
        provider: &dyn SchemaProvider,
    ) -> exn::Result<SqlStatement, SqlError> {
        let mut binder = SqlBinder::new(provider);
        binder.explicit_statement_time = self.explicit_statement_time;
        binder.statement_time = self.statement_time.clone();
        binder.folded_relation = self.folded_relation.clone();
        binder.session_dependent = self.session_dependent.clone();
        binder.current_user.clone_from(&self.current_user);
        binder.bind_sql(sql)
    }

    /// Active SQL user bound into this statement context.
    pub fn current_user(&self) -> &str {
        &self.current_user
    }

    pub fn evaluated_statement_clock(&self) -> bool {
        self.statement_time.get().is_some()
    }

    pub fn has_bound_view(&self, key: &str) -> bool {
        self.views.borrow().bound.contains_key(key)
    }

    pub fn bound_view(&self, key: &str) -> Option<(u64, Schema, usize)> {
        let views = self.views.borrow();
        let &(index, depth) = views.bound.get(key)?;
        let def = &views.definitions[index];
        Some((def.id, def.plan.schema(), depth))
    }

    pub fn record_view(&self, key: String, depth: usize, def: goose_ir::CteDef) {
        let mut views = self.views.borrow_mut();
        let index = views.definitions.len();
        views.bound.insert(key, (index, depth));
        views.definitions.push(def);
    }

    pub fn take_view_definitions(&self) -> Vec<goose_ir::CteDef> {
        self.views.take().definitions
    }

    /// A folded lookup or session-dependent expression (`current_user`, `current_database`,
    /// `current_schema`, `current_setting`, etc.) depends on runtime session state. Rebind such
    /// views on every use rather than caching a startup literal.
    pub fn view_plan_cacheable(&self) -> bool {
        !self.evaluated_statement_clock()
            && !self.folded_relation.get()
            && !self.session_dependent.get()
    }

    fn bind_sql(&mut self, sql: &str) -> exn::Result<SqlStatement, SqlError> {
        self.bind_statement_inner(crate::syntax::parse(sql)?, false, sql)
            .map_err(|error| locate_error(sql, error))
    }

    fn resolve_table_reference(
        &self,
        name: &crate::syntax::ast::ObjectName,
    ) -> exn::Result<String, SqlError> {
        self.resolve_table_reference_parts(
            scope::exact_relation_name(name),
            scope::fold_unquoted_parts(name),
        )
    }

    fn resolve_table_reference_parts(
        &self,
        exact: String,
        folded: String,
    ) -> exn::Result<String, SqlError> {
        if exact != folded && !self.provider.catalog_table_exists(&exact)? {
            Ok(folded)
        } else {
            Ok(exact)
        }
    }

    fn bind_statement_inner(
        &mut self,
        stmt: Statement,
        explaining: bool,
        sql: &str,
    ) -> exn::Result<SqlStatement, SqlError> {
        match stmt {
            Statement::Sample(call) => self.bind_sample_call(call),
            Statement::Catalog(command) => Ok(SqlStatement::Context(Box::new(
                catalog::bind_catalog_command(*command)?,
            ))),
            Statement::DescribeLocation((raw, span)) => {
                let table_name = crate::syntax::quoted_location(&raw).map_err(|e| {
                    let err = (*e).clone().with_span(span);
                    e.raise(err)
                })?;
                Ok(SqlStatement::DescribeTable { table_name })
            }
            Statement::Exploratory(parsed) => {
                let (stmt, tail) = *parsed;
                self.bind_exploratory(stmt, tail)
            }
            Statement::Copy(copy) => self.bind_copy(*copy),
            Statement::CopyFrom(copy) => self.bind_copy_from(*copy),
            Statement::Create(create) => self.bind_create_table(*create, explaining),
            Statement::Query(q) => Ok(SqlStatement::Query(self.bind_query(&q)?)),
            Statement::Insert {
                options,
                table,
                columns,
                by_name,
                source,
                overwrite,
            } => self.bind_insert(&table, &columns, by_name, &source, overwrite, options),
            Statement::Delete {
                table,
                alias,
                selection,
            } => self.bind_delete(&table, alias.as_ref(), selection.as_ref()),
            Statement::Update {
                table,
                alias,
                assignments,
                from,
                selection,
            } => self.bind_update(
                &table,
                alias.as_ref(),
                &assignments,
                &from,
                selection.as_ref(),
            ),
            Statement::Merge {
                table,
                alias,
                source,
                on,
                clauses,
            } => self.bind_merge(&table, alias.as_ref(), &source, &on, &clauses),
            Statement::Show(show) => self.bind_show(show),
            Statement::DropView {
                name,
                if_exists,
                temporary,
            } => {
                let parts = alter::declared_parts(&name)?;
                Ok(SqlStatement::DropView {
                    name: goose_ir::RelationRef::format_parts(parts.iter().map(String::as_str)),
                    if_exists,
                    temporary,
                })
            }
            Statement::CreateView(view) => {
                if view.temporary
                    && let Some(opt) = view.options.first()
                {
                    exn::bail!(
                        SqlError::invalid_sql("TEMP VIEW cannot persist properties")
                            .with_span(opt.span)
                    );
                }
                let properties =
                    parse_scalar_properties(view.options, "view", PropertyNullHandling::AsText)?
                        .into_iter()
                        .map(|(k, v)| (k, v.unwrap_or_default()))
                        .collect();
                dependencies::validate_view_query(
                    &view.query,
                    view.temporary,
                    self.provider.allow_temp_view_local_sources(),
                )?;
                let span = view.query_sql_span;
                let query_sql = sql[span.start..span.end].trim().to_owned();
                if goose_parser::lex(&query_sql)
                    .map_err(SqlError::from_parse)?
                    .iter()
                    .any(|t| t.kind == goose_parser::Kind::Parameter)
                {
                    exn::bail!(SqlError::invalid_sql(
                        "View definitions cannot contain parameters"
                    ));
                }
                let parts = alter::declared_parts(&view.name)?;
                let name = goose_ir::RelationRef::format_parts(parts.iter().map(String::as_str));
                let columns = view
                    .columns
                    .map(|cols| cols.iter().map(declared_name).collect::<Vec<_>>());
                let input = if !view.temporary
                    && let Some(plan) = self.provider.bind_catalog_definition(&name, &query_sql)?
                {
                    plan
                } else {
                    self.bind_query(&view.query)?
                };
                if columns
                    .as_ref()
                    .is_some_and(|cols| cols.len() != input.schema().len())
                {
                    exn::bail!(SqlError::invalid_sql(
                        "CREATE VIEW column count must match query output"
                    ));
                }
                Ok(SqlStatement::CreateView {
                    name,
                    columns,
                    temporary: view.temporary,
                    conflict: view.conflict,
                    properties,
                    input,
                    query_sql,
                })
            }
            Statement::CreateSchema {
                name,
                if_not_exists,
            } => Ok(SqlStatement::CreateSchema {
                name: alter::declared_parts(&name)?,
                if_not_exists,
            }),
            Statement::DropSchema {
                name,
                if_exists,
                cascade,
            } => Ok(SqlStatement::DropSchema {
                name: alter::declared_parts(&name)?,
                if_exists,
                cascade,
            }),
            Statement::AlterTable(alter) => self.bind_alter_table(*alter),
            Statement::Describe(table_name) => {
                if table_name.0.is_empty() || table_name.0.iter().any(|part| part.value.is_empty())
                {
                    exn::bail!(SqlError::invalid_sql("DESCRIBE requires a table name"));
                }
                let name = self.resolve_table_reference(&table_name)?;
                if name.is_empty() {
                    exn::bail!(SqlError::invalid_sql("DESCRIBE requires a table name"));
                }
                Ok(SqlStatement::DescribeTable { table_name: name })
            }
            Statement::Drop {
                names,
                temporary,
                if_exists,
                purge,
            } => self.bind_drop_table(if_exists, &names, purge, temporary),
            Statement::Explain {
                keyword,
                options,
                statement,
            } => {
                let options: crate::ExplainOptions = options.into();
                match statement.as_ref() {
                    Statement::Show(_) => exn::bail!(
                        SqlError::invalid_sql(
                            "EXPLAIN is only supported for SELECT/VALUES/CTAS/INSERT/COPY statements"
                        )
                        .with_span(keyword)
                    ),
                    Statement::Sample(call) if call.procedure.writes_tables() => exn::bail!(
                        SqlError::invalid_sql("EXPLAIN cannot be used with sample loads")
                            .with_span(keyword)
                    ),
                    Statement::Create(c)
                        if matches!(
                            c.source,
                            crate::syntax::ast::CreateSource::Columns(_)
                                | crate::syntax::ast::CreateSource::Clone { .. }
                        ) =>
                    {
                        let msg =
                            if matches!(c.source, crate::syntax::ast::CreateSource::Clone { .. }) {
                                "EXPLAIN is not supported for CREATE TABLE ... CLONE statements"
                            } else {
                                "EXPLAIN is not supported for empty CREATE TABLE statements"
                            };
                        exn::bail!(SqlError::invalid_sql(msg).with_span(keyword))
                    }
                    _ => {}
                }
                let prior = self.explain_only;
                self.explain_only |= !options.analyze;
                let inner = self.bind_statement_inner(*statement, true, sql);
                self.explain_only = prior;
                match inner? {
                    SqlStatement::Query(plan) => Ok(SqlStatement::Explain {
                        plan,
                        sink: None,
                        options,
                    }),
                    SqlStatement::Sink { input, spec } => Ok(SqlStatement::Explain {
                        plan: input,
                        sink: Some(spec),
                        options,
                    }),
                    SqlStatement::Delete {
                        table,
                        file_col,
                        pos_col,
                        plan,
                        ..
                    } => {
                        if options.analyze {
                            exn::bail!(
                                SqlError::invalid_sql(
                                    "EXPLAIN ANALYZE is not supported for DELETE statements"
                                )
                                .with_span(keyword)
                            );
                        }
                        Ok(SqlStatement::Delete {
                            table,
                            file_col,
                            pos_col,
                            plan,
                            explain: Some(options),
                        })
                    }
                    SqlStatement::Update {
                        table,
                        file_col,
                        pos_col,
                        row_id_col,
                        plan,
                        ..
                    } => {
                        if options.analyze {
                            exn::bail!(
                                SqlError::invalid_sql(
                                    "EXPLAIN ANALYZE is not supported for UPDATE statements"
                                )
                                .with_span(keyword)
                            );
                        }
                        Ok(SqlStatement::Update {
                            table,
                            file_col,
                            pos_col,
                            row_id_col,
                            plan,
                            explain: Some(options),
                        })
                    }
                    SqlStatement::Merge {
                        table,
                        file_col,
                        pos_col,
                        row_id_col,
                        action_col,
                        plan,
                        ..
                    } => {
                        if options.analyze {
                            exn::bail!(
                                SqlError::invalid_sql(
                                    "EXPLAIN ANALYZE is not supported for MERGE statements"
                                )
                                .with_span(keyword)
                            );
                        }
                        Ok(SqlStatement::Merge {
                            table,
                            file_col,
                            pos_col,
                            row_id_col,
                            action_col,
                            plan,
                            explain: Some(options),
                        })
                    }
                    SqlStatement::DynamicPivot(mut pivot) => {
                        pivot.explain = Some(options);
                        Ok(SqlStatement::DynamicPivot(pivot))
                    }
                    SqlStatement::Explain { .. } => Err(exn::Exn::new(SqlError::invalid_sql(
                        "Nested EXPLAIN is not supported",
                    ))),
                    _ => Err(exn::Exn::new(SqlError::invalid_sql(
                        "EXPLAIN is only supported for SELECT/VALUES/CTAS/INSERT/COPY statements",
                    ))),
                }
            }
            Statement::Unsupported(message) => Err(SqlError::invalid_sql(message).into()),
        }
    }
}

pub(crate) fn first_word(sql: &str) -> &str {
    crate::strip_leading_sql_comments(sql)
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or_default()
}

/// Checks one statement's grammar without looking up tables or binding parameters.
pub fn validate_sql_syntax(sql: &str) -> exn::Result<(), SqlError> {
    if crate::strip_leading_sql_comments(sql).trim().is_empty() {
        return Ok(());
    }
    if let Statement::Catalog(cmd) = crate::syntax::parse(sql)?
        && let goose_parser::CatalogCommand::Set { name, value } = *cmd
    {
        settings::bind_setting(&name.value, value.as_deref())
            .map_err(|e| locate_error(sql, SqlError::at_span(e, name.span)))?;
    }
    Ok(())
}

/// Returns whether execution would mutate session-local temporary tables or views.
/// Classification only. The binder reports invalid options when the statement is submitted.
pub fn mutates_temp_tables(sql: &str) -> bool {
    match crate::syntax::parse(sql) {
        Ok(Statement::Sample(call)) => {
            matches!(
                sample::parse_sample_call(&call),
                Ok(sample::BoundSampleCall::Load(spec)) if spec.destination.is_temporary()
            )
        }
        Ok(Statement::Create(create)) => create.temporary,
        Ok(Statement::Drop { temporary, .. }) => temporary,
        Ok(Statement::CreateView(view)) => view.temporary,
        Ok(Statement::DropView { temporary, .. }) => temporary,
        _ => false,
    }
}
