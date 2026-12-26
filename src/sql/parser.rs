use std::collections::HashSet;

use sqlparser::ast::{
    AssignmentTarget, BinaryOperator, ColumnOption, CreateIndex, CreateTable, DataType, Delete,
    Expr, ForValues, FromTable, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr,
    Ident, InTarget, Insert, LimitClause, ObjectName, ObjectNamePart, ObjectType, OrderByKind,
    OrderBySort, PartitionBoundValue, Query, SelectItem, SetExpr, Statement, TableConstraint,
    TableFactor, TableObject, TableWithJoins, UnaryOperator, Update, Value,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

use crate::error::DBError;
use crate::sql::types::{ColumnDef, PartitionStrategy, SqlType};

#[derive(Debug, Clone, PartialEq)]
pub enum LiteralExpr {
    Null,
    Int(i128),
    Float(f64),
    Boolean(bool),
    String(String),
    Blob(Vec<u8>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl CompareOp {
    fn flip_operands(self) -> Self {
        match self {
            CompareOp::Eq => CompareOp::Eq,
            CompareOp::NotEq => CompareOp::NotEq,
            CompareOp::Lt => CompareOp::Gt,
            CompareOp::LtEq => CompareOp::GtEq,
            CompareOp::Gt => CompareOp::Lt,
            CompareOp::GtEq => CompareOp::LtEq,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Predicate {
    Compare {
        column: String,
        op: CompareOp,
        value: LiteralExpr,
    },
    Between {
        column: String,
        low: LiteralExpr,
        high: LiteralExpr,
        negated: bool,
    },
    InList {
        column: String,
        values: Vec<LiteralExpr>,
        negated: bool,
    },
    IsNull {
        column: String,
        negated: bool,
    },
    And(Box<Predicate>, Box<Predicate>),
    Or(Box<Predicate>, Box<Predicate>),
    Not(Box<Predicate>),
    BoolLiteral(bool),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectionItem {
    All,
    Column { name: String, alias: Option<String> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderByItem {
    pub column: String,
    pub asc: bool,
    pub nulls_first: Option<bool>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SelectStmt {
    pub table: String,
    pub projection: Vec<ProjectionItem>,
    pub filter: Option<Predicate>,
    pub order_by: Vec<OrderByItem>,
    pub limit: Option<usize>,
    pub offset: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub enum RawRangeBoundValue {
    MinValue,
    MaxValue,
    Expr(LiteralExpr),
}

#[derive(Debug, Clone, PartialEq)]
pub enum RawPartitionBound {
    Range {
        from: RawRangeBoundValue,
        to: RawRangeBoundValue,
    },
    List {
        values: Vec<LiteralExpr>,
    },
    Default,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SqlStatement {
    CreateTable {
        name: String,
        columns: Vec<ColumnDef>,
        primary_key: Vec<String>,
        partition_strategy: Option<PartitionStrategy>,
    },
    CreatePartition {
        name: String,
        parent: String,
        bound: RawPartitionBound,
    },
    DropTable {
        name: String,
        cascade: bool,
        if_exists: bool,
    },
    CreateIndex {
        name: String,
        table: String,
        columns: Vec<String>,
        if_not_exists: bool,
    },
    DropIndex {
        name: String,
        if_exists: bool,
    },
    Insert {
        table: String,
        columns: Option<Vec<String>>,
        rows: Vec<Vec<LiteralExpr>>,
    },
    Select(SelectStmt),
    Update {
        table: String,
        assignments: Vec<(String, LiteralExpr)>,
        filter: Option<Predicate>,
    },
    Delete {
        table: String,
        filter: Option<Predicate>,
    },
    Explain(SelectStmt),
    Begin,
    Commit,
    Rollback,
}

pub fn parse_sql_batch(sql: &str) -> Result<Vec<SqlStatement>, DBError> {
    let dialect = PostgreSqlDialect {};
    let statements = Parser::parse_sql(&dialect, sql)
        .map_err(|err| DBError::StorageError(format!("SQL parse error: {err}")))?;
    let mut parsed = Vec::with_capacity(statements.len());
    for statement in statements {
        parsed.push(convert_statement(statement)?);
    }
    Ok(parsed)
}

pub fn parse_sql(sql: &str) -> Result<SqlStatement, DBError> {
    let dialect = PostgreSqlDialect {};
    let mut statements = Parser::parse_sql(&dialect, sql)
        .map_err(|err| DBError::StorageError(format!("SQL parse error: {err}")))?;
    if statements.len() != 1 {
        return Err(DBError::StorageError(format!(
            "expected exactly 1 SQL statement, got {}",
            statements.len()
        )));
    }
    let statement = statements
        .pop()
        .ok_or_else(|| DBError::StorageError("missing SQL statement".to_string()))?;
    convert_statement(statement)
}

fn convert_statement(statement: Statement) -> Result<SqlStatement, DBError> {
    match statement {
        Statement::CreateTable(create) => parse_create_table(create),
        Statement::CreateIndex(create) => parse_create_index(create),
        Statement::Drop {
            object_type,
            if_exists,
            names,
            cascade,
            restrict,
            purge,
            temporary,
            table,
        } => match object_type {
            ObjectType::Table => {
                if restrict || purge || temporary || table.is_some() {
                    return Err(DBError::StorageError(
                        "unsupported DROP TABLE modifiers".to_string(),
                    ));
                }
                if names.len() != 1 {
                    return Err(DBError::StorageError(
                        "DROP TABLE supports exactly one table name".to_string(),
                    ));
                }
                Ok(SqlStatement::DropTable {
                    name: single_object_name(&names[0])?,
                    cascade,
                    if_exists,
                })
            }
            ObjectType::Index => {
                if cascade || restrict || purge || temporary || table.is_some() {
                    return Err(DBError::StorageError(
                        "unsupported DROP INDEX modifiers".to_string(),
                    ));
                }
                if names.len() != 1 {
                    return Err(DBError::StorageError(
                        "DROP INDEX supports exactly one index name".to_string(),
                    ));
                }
                Ok(SqlStatement::DropIndex {
                    name: single_object_name(&names[0])?,
                    if_exists,
                })
            }
            other => Err(DBError::StorageError(format!(
                "unsupported DROP object type: {other}"
            ))),
        },
        Statement::Insert(insert) => parse_insert(insert),
        Statement::Query(query) => parse_select(*query).map(SqlStatement::Select),
        Statement::Update(update) => parse_update(update),
        Statement::Delete(delete) => parse_delete(delete),
        Statement::Explain {
            analyze,
            verbose,
            query_plan,
            estimate,
            statement,
            format,
            options,
            ..
        } => {
            if analyze
                || verbose
                || query_plan
                || estimate
                || format.is_some()
                || options.is_some()
            {
                return Err(DBError::StorageError(
                    "unsupported EXPLAIN options".to_string(),
                ));
            }
            match *statement {
                Statement::Query(query) => parse_select(*query).map(SqlStatement::Explain),
                _ => Err(DBError::StorageError(
                    "EXPLAIN supports only SELECT statements".to_string(),
                )),
            }
        }
        Statement::StartTransaction { .. } => Ok(SqlStatement::Begin),
        Statement::Commit { chain, .. } => {
            if chain {
                return Err(DBError::StorageError(
                    "COMMIT AND CHAIN is not supported".to_string(),
                ));
            }
            Ok(SqlStatement::Commit)
        }
        Statement::Rollback {
            chain, savepoint, ..
        } => {
            if chain || savepoint.is_some() {
                return Err(DBError::StorageError(
                    "ROLLBACK modifiers and savepoints are not supported".to_string(),
                ));
            }
            Ok(SqlStatement::Rollback)
        }
        other => Err(DBError::StorageError(format!(
            "unsupported SQL statement: {other}"
        ))),
    }
}

fn normalize_ident(ident: &Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    }
}

fn single_object_name(name: &ObjectName) -> Result<String, DBError> {
    if name.0.len() != 1 {
        return Err(DBError::StorageError(format!(
            "schema-qualified or multi-part names are not supported: {name}"
        )));
    }
    match &name.0[0] {
        ObjectNamePart::Identifier(ident) => Ok(normalize_ident(ident)),
        other => Err(DBError::StorageError(format!(
            "unsupported object name part: {other}"
        ))),
    }
}

fn single_column_name(expr: &Expr) -> Result<String, DBError> {
    match expr {
        Expr::Identifier(ident) => Ok(normalize_ident(ident)),
        other => Err(DBError::StorageError(format!(
            "expected simple column identifier, got: {other}"
        ))),
    }
}

fn parse_data_type(data_type: &DataType) -> Result<SqlType, DBError> {
    match data_type {
        DataType::Int(_) | DataType::Integer(_) | DataType::Int4(_) => Ok(SqlType::Int),
        DataType::BigInt(_) | DataType::Int8(_) => Ok(SqlType::BigInt),
        DataType::Double(_) | DataType::DoublePrecision | DataType::Float(_) | DataType::Float8 => {
            Ok(SqlType::Double)
        }
        DataType::Boolean | DataType::Bool => Ok(SqlType::Boolean),
        DataType::Text | DataType::Varchar(_) | DataType::CharacterVarying(_) => Ok(SqlType::Text),
        DataType::Blob(_) | DataType::Bytea => Ok(SqlType::Blob),
        DataType::Timestamp(_, _) => Ok(SqlType::Timestamp),
        other => Err(DBError::StorageError(format!(
            "unsupported SQL data type: {other}"
        ))),
    }
}

fn parse_create_index(create: CreateIndex) -> Result<SqlStatement, DBError> {
    if create.unique
        || create.concurrently
        || create.r#async
        || create.using.is_some()
        || !create.include.is_empty()
        || create.nulls_distinct.is_some()
        || !create.with.is_empty()
        || create.predicate.is_some()
        || !create.index_options.is_empty()
        || !create.alter_options.is_empty()
    {
        return Err(DBError::StorageError(
            "unsupported CREATE INDEX modifiers".to_string(),
        ));
    }
    let name = create
        .name
        .as_ref()
        .ok_or_else(|| DBError::StorageError("CREATE INDEX requires an index name".to_string()))?;
    let name = single_object_name(name)?;
    let table = single_object_name(&create.table_name)?;
    if create.columns.is_empty() {
        return Err(DBError::StorageError(
            "CREATE INDEX requires at least one column".to_string(),
        ));
    }
    let mut columns = Vec::with_capacity(create.columns.len());
    for index_col in create.columns {
        if index_col.operator_class.is_some() || index_col.column.with_fill.is_some() {
            return Err(DBError::StorageError(
                "unsupported CREATE INDEX column options".to_string(),
            ));
        }
        if index_col.column.options.nulls_first.is_some() {
            return Err(DBError::StorageError(
                "CREATE INDEX NULLS FIRST/LAST is not supported".to_string(),
            ));
        }
        match index_col.column.options.sort {
            None | Some(OrderBySort::Asc) => {}
            Some(OrderBySort::Desc) | Some(OrderBySort::Using(_)) => {
                return Err(DBError::StorageError(
                    "CREATE INDEX supports only ascending column order".to_string(),
                ));
            }
        }
        columns.push(single_column_name(&index_col.column.expr)?);
    }
    Ok(SqlStatement::CreateIndex {
        name,
        table,
        columns,
        if_not_exists: create.if_not_exists,
    })
}

fn parse_create_table(create: CreateTable) -> Result<SqlStatement, DBError> {
    if create.or_replace
        || create.temporary
        || create.unlogged
        || create.external
        || create.if_not_exists
        || create.query.is_some()
        || create.like.is_some()
        || create.clone.is_some()
        || create.inherits.is_some()
    {
        return Err(DBError::StorageError(
            "unsupported CREATE TABLE modifiers".to_string(),
        ));
    }

    let name = single_object_name(&create.name)?;

    if let Some(parent_name) = create.partition_of {
        if !create.columns.is_empty()
            || !create.constraints.is_empty()
            || create.partition_by.is_some()
        {
            return Err(DBError::StorageError(
                "CREATE TABLE ... PARTITION OF does not accept column definitions or PARTITION BY"
                    .to_string(),
            ));
        }
        let for_values = create.for_values.ok_or_else(|| {
            DBError::StorageError("missing FOR VALUES or DEFAULT clause".to_string())
        })?;
        return Ok(SqlStatement::CreatePartition {
            name,
            parent: single_object_name(&parent_name)?,
            bound: parse_for_values(for_values)?,
        });
    }

    if create.for_values.is_some() {
        return Err(DBError::StorageError(
            "FOR VALUES requires PARTITION OF".to_string(),
        ));
    }
    if create.columns.is_empty() {
        return Err(DBError::StorageError(
            "CREATE TABLE requires at least one column".to_string(),
        ));
    }

    let mut columns = Vec::with_capacity(create.columns.len());
    let mut seen_columns = HashSet::new();
    let mut explicit_null = HashSet::new();
    let mut primary_key = Vec::new();

    for col in create.columns {
        let col_name = normalize_ident(&col.name);
        if !seen_columns.insert(col_name.clone()) {
            return Err(DBError::StorageError(format!(
                "duplicate column name: {col_name}"
            )));
        }
        let data_type = parse_data_type(&col.data_type)?;
        let mut nullable = true;
        let mut saw_null = false;
        let mut saw_not_null = false;
        let mut saw_pk = false;
        for opt_def in col.options {
            match opt_def.option {
                ColumnOption::Null => {
                    if saw_not_null || saw_pk {
                        return Err(DBError::StorageError(format!(
                            "conflicting NULL constraint on column {col_name}"
                        )));
                    }
                    saw_null = true;
                    nullable = true;
                }
                ColumnOption::NotNull => {
                    if saw_null {
                        return Err(DBError::StorageError(format!(
                            "conflicting NOT NULL constraint on column {col_name}"
                        )));
                    }
                    saw_not_null = true;
                    nullable = false;
                }
                ColumnOption::PrimaryKey(_) => {
                    if saw_null {
                        return Err(DBError::StorageError(format!(
                            "PRIMARY KEY column {col_name} cannot be NULL"
                        )));
                    }
                    saw_pk = true;
                    nullable = false;
                }
                other => {
                    return Err(DBError::StorageError(format!(
                        "unsupported column option on {col_name}: {other}"
                    )));
                }
            }
        }
        if saw_null {
            explicit_null.insert(col_name.clone());
        }
        if saw_pk {
            if !primary_key.is_empty() {
                return Err(DBError::StorageError(
                    "multiple PRIMARY KEY definitions are not supported".to_string(),
                ));
            }
            primary_key.push(col_name.clone());
        }
        columns.push(ColumnDef {
            name: col_name,
            data_type,
            nullable,
        });
    }

    for constraint in create.constraints {
        match constraint {
            TableConstraint::PrimaryKey(pk) => {
                if !primary_key.is_empty() {
                    return Err(DBError::StorageError(
                        "multiple PRIMARY KEY definitions are not supported".to_string(),
                    ));
                }
                if pk.columns.is_empty() || !pk.include.is_empty() {
                    return Err(DBError::StorageError(
                        "unsupported PRIMARY KEY constraint".to_string(),
                    ));
                }
                let mut seen_pk = HashSet::new();
                for pk_col in pk.columns {
                    let col_name = single_column_name(&pk_col.column.expr)?;
                    if !seen_pk.insert(col_name.clone()) {
                        return Err(DBError::StorageError(format!(
                            "duplicate PRIMARY KEY column: {col_name}"
                        )));
                    }
                    if explicit_null.contains(&col_name) {
                        return Err(DBError::StorageError(format!(
                            "PRIMARY KEY column {col_name} cannot be NULL"
                        )));
                    }
                    let col = columns
                        .iter_mut()
                        .find(|c| c.name == col_name)
                        .ok_or_else(|| {
                            DBError::StorageError(format!(
                                "PRIMARY KEY references unknown column: {col_name}"
                            ))
                        })?;
                    col.nullable = false;
                    primary_key.push(col_name);
                }
            }
            other => {
                return Err(DBError::StorageError(format!(
                    "unsupported table constraint: {other}"
                )));
            }
        }
    }

    let partition_strategy = match create.partition_by {
        Some(expr) => {
            let strategy = parse_partition_by(*expr)?;
            let col_name = match &strategy {
                PartitionStrategy::Range { column } | PartitionStrategy::List { column } => column,
            };
            if !seen_columns.contains(col_name) {
                return Err(DBError::StorageError(format!(
                    "PARTITION BY references unknown column: {col_name}"
                )));
            }
            Some(strategy)
        }
        None => None,
    };

    Ok(SqlStatement::CreateTable {
        name,
        columns,
        primary_key,
        partition_strategy,
    })
}

fn parse_partition_by(expr: Expr) -> Result<PartitionStrategy, DBError> {
    let Expr::Function(func) = expr else {
        return Err(DBError::StorageError(
            "PARTITION BY must be RANGE (column) or LIST (column)".to_string(),
        ));
    };
    let kind = single_object_name(&func.name)?.to_ascii_uppercase();
    let FunctionArguments::List(arg_list) = func.args else {
        return Err(DBError::StorageError(
            "PARTITION BY requires a single column argument".to_string(),
        ));
    };
    if arg_list.duplicate_treatment.is_some()
        || !arg_list.clauses.is_empty()
        || arg_list.args.len() != 1
    {
        return Err(DBError::StorageError(
            "PARTITION BY supports exactly one column".to_string(),
        ));
    }
    let col_expr = match &arg_list.args[0] {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => e,
        _ => {
            return Err(DBError::StorageError(
                "PARTITION BY argument must be a column identifier".to_string(),
            ));
        }
    };
    let column = single_column_name(col_expr)?;
    match kind.as_str() {
        "RANGE" => Ok(PartitionStrategy::Range { column }),
        "LIST" => Ok(PartitionStrategy::List { column }),
        _ => Err(DBError::StorageError(format!(
            "unsupported partition strategy: {kind}"
        ))),
    }
}

fn parse_for_values(for_values: ForValues) -> Result<RawPartitionBound, DBError> {
    match for_values {
        ForValues::From { from, to } => {
            if from.len() != 1 || to.len() != 1 {
                return Err(DBError::StorageError(
                    "RANGE partition bounds support exactly one column".to_string(),
                ));
            }
            let from_bound = parse_range_bound_value(&from[0])?;
            let to_bound = parse_range_bound_value(&to[0])?;
            Ok(RawPartitionBound::Range {
                from: from_bound,
                to: to_bound,
            })
        }
        ForValues::In(exprs) => {
            if exprs.is_empty() {
                return Err(DBError::StorageError(
                    "LIST partition bound cannot be empty".to_string(),
                ));
            }
            let mut values = Vec::with_capacity(exprs.len());
            for expr in &exprs {
                values.push(parse_literal(expr)?);
            }
            Ok(RawPartitionBound::List { values })
        }
        ForValues::Default => Ok(RawPartitionBound::Default),
        ForValues::With { .. } => Err(DBError::StorageError(
            "HASH partitioning is not supported".to_string(),
        )),
    }
}

fn parse_range_bound_value(bound: &PartitionBoundValue) -> Result<RawRangeBoundValue, DBError> {
    match bound {
        PartitionBoundValue::MinValue => Ok(RawRangeBoundValue::MinValue),
        PartitionBoundValue::MaxValue => Ok(RawRangeBoundValue::MaxValue),
        PartitionBoundValue::Expr(expr) => Ok(RawRangeBoundValue::Expr(parse_literal(expr)?)),
    }
}

fn ensure_plain_table_factor(table_with_joins: &TableWithJoins) -> Result<String, DBError> {
    if !table_with_joins.joins.is_empty() {
        return Err(DBError::StorageError("JOINs are not supported".to_string()));
    }
    match &table_with_joins.relation {
        TableFactor::Table {
            name,
            alias: None,
            args: None,
            with_hints,
            version: None,
            with_ordinality: false,
            partitions,
            ..
        } if with_hints.is_empty() && partitions.is_empty() => single_object_name(name),
        other => Err(DBError::StorageError(format!(
            "unsupported table reference: {other}"
        ))),
    }
}

fn parse_insert(insert: Insert) -> Result<SqlStatement, DBError> {
    if insert.overwrite
        || insert.ignore
        || insert.replace_into
        || insert.table_alias.is_some()
        || insert.partitioned.is_some()
        || !insert.assignments.is_empty()
        || insert.on.is_some()
        || insert.returning.is_some()
        || insert.output.is_some()
        || insert.settings.is_some()
        || insert.or.is_some()
    {
        return Err(DBError::StorageError(
            "unsupported INSERT modifiers".to_string(),
        ));
    }
    let table = match insert.table {
        TableObject::TableName(name) => single_object_name(&name)?,
        other => {
            return Err(DBError::StorageError(format!(
                "unsupported INSERT target: {other}"
            )));
        }
    };
    let columns = if insert.columns.is_empty() {
        None
    } else {
        let mut names = Vec::with_capacity(insert.columns.len());
        for col in &insert.columns {
            names.push(single_object_name(col)?);
        }
        Some(names)
    };
    let source = insert
        .source
        .ok_or_else(|| DBError::StorageError("INSERT requires VALUES".to_string()))?;
    if source.with.is_some()
        || source.order_by.is_some()
        || source.limit_clause.is_some()
        || source.fetch.is_some()
        || !source.locks.is_empty()
    {
        return Err(DBError::StorageError(
            "INSERT supports only plain VALUES clauses".to_string(),
        ));
    }
    let SetExpr::Values(values) = *source.body else {
        return Err(DBError::StorageError(
            "INSERT supports only VALUES clauses".to_string(),
        ));
    };
    if values.rows.is_empty() {
        return Err(DBError::StorageError(
            "INSERT VALUES cannot be empty".to_string(),
        ));
    }
    let mut rows = Vec::with_capacity(values.rows.len());
    for row in values.rows {
        let mut parsed_row = Vec::with_capacity(row.content.len());
        for expr in &row.content {
            parsed_row.push(parse_literal(expr)?);
        }
        if let Some(cols) = &columns
            && parsed_row.len() != cols.len()
        {
            return Err(DBError::StorageError(format!(
                "INSERT row has {} values, expected {}",
                parsed_row.len(),
                cols.len()
            )));
        }
        rows.push(parsed_row);
    }
    Ok(SqlStatement::Insert {
        table,
        columns,
        rows,
    })
}

fn parse_select(query: Query) -> Result<SelectStmt, DBError> {
    if query.with.is_some()
        || query.fetch.is_some()
        || !query.locks.is_empty()
        || query.for_clause.is_some()
        || query.settings.is_some()
        || query.format_clause.is_some()
        || !query.pipe_operators.is_empty()
    {
        return Err(DBError::StorageError(
            "unsupported SELECT query modifiers".to_string(),
        ));
    }
    let SetExpr::Select(select) = *query.body else {
        return Err(DBError::StorageError(
            "only simple SELECT queries are supported".to_string(),
        ));
    };
    let empty_group_by = match &select.group_by {
        GroupByExpr::Expressions(exprs, modifiers) => exprs.is_empty() && modifiers.is_empty(),
        GroupByExpr::All(_) => false,
    };
    if select.distinct.is_some()
        || select.top.is_some()
        || select.into.is_some()
        || select.prewhere.is_some()
        || !select.lateral_views.is_empty()
        || !select.connect_by.is_empty()
        || !empty_group_by
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || select.having.is_some()
        || !select.named_window.is_empty()
        || select.qualify.is_some()
    {
        return Err(DBError::StorageError(
            "unsupported SELECT clause".to_string(),
        ));
    }
    if select.from.len() != 1 {
        return Err(DBError::StorageError(
            "SELECT requires exactly one table in FROM".to_string(),
        ));
    }
    let table = ensure_plain_table_factor(&select.from[0])?;
    if select.projection.is_empty() {
        return Err(DBError::StorageError(
            "SELECT projection cannot be empty".to_string(),
        ));
    }
    let mut projection = Vec::with_capacity(select.projection.len());
    for item in select.projection {
        match item {
            SelectItem::Wildcard(opts) => {
                if opts.opt_ilike.is_some()
                    || opts.opt_exclude.is_some()
                    || opts.opt_except.is_some()
                {
                    return Err(DBError::StorageError(
                        "unsupported wildcard options".to_string(),
                    ));
                }
                projection.push(ProjectionItem::All);
            }
            SelectItem::UnnamedExpr(expr) => {
                projection.push(ProjectionItem::Column {
                    name: single_column_name(&expr)?,
                    alias: None,
                });
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                projection.push(ProjectionItem::Column {
                    name: single_column_name(&expr)?,
                    alias: Some(normalize_ident(&alias)),
                });
            }
            other => {
                return Err(DBError::StorageError(format!(
                    "unsupported SELECT projection item: {other}"
                )));
            }
        }
    }
    let filter = match &select.selection {
        Some(expr) => Some(parse_predicate(expr)?),
        None => None,
    };
    let order_by = match query.order_by {
        None => Vec::new(),
        Some(order) => {
            if order.interpolate.is_some() {
                return Err(DBError::StorageError(
                    "unsupported ORDER BY INTERPOLATE".to_string(),
                ));
            }
            let OrderByKind::Expressions(items) = order.kind else {
                return Err(DBError::StorageError(
                    "ORDER BY ALL is not supported".to_string(),
                ));
            };
            let mut parsed = Vec::with_capacity(items.len());
            for item in items {
                if item.with_fill.is_some() {
                    return Err(DBError::StorageError(
                        "ORDER BY WITH FILL is not supported".to_string(),
                    ));
                }
                let asc = match item.options.sort {
                    None | Some(OrderBySort::Asc) => true,
                    Some(OrderBySort::Desc) => false,
                    Some(OrderBySort::Using(_)) => {
                        return Err(DBError::StorageError(
                            "ORDER BY USING is not supported".to_string(),
                        ));
                    }
                };
                parsed.push(OrderByItem {
                    column: single_column_name(&item.expr)?,
                    asc,
                    nulls_first: item.options.nulls_first,
                });
            }
            parsed
        }
    };
    let (limit, offset) = match query.limit_clause {
        None => (None, 0),
        Some(LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        }) => {
            if !limit_by.is_empty() {
                return Err(DBError::StorageError(
                    "LIMIT BY is not supported".to_string(),
                ));
            }
            let limit = match limit {
                Some(ref expr) => Some(parse_usize_literal(expr, "LIMIT")?),
                None => None,
            };
            let offset = match offset {
                Some(ref off) => parse_usize_literal(&off.value, "OFFSET")?,
                None => 0,
            };
            (limit, offset)
        }
        Some(LimitClause::OffsetCommaLimit { offset, limit }) => (
            Some(parse_usize_literal(&limit, "LIMIT")?),
            parse_usize_literal(&offset, "OFFSET")?,
        ),
    };
    Ok(SelectStmt {
        table,
        projection,
        filter,
        order_by,
        limit,
        offset,
    })
}

fn parse_update(update: Update) -> Result<SqlStatement, DBError> {
    if update.on_cluster.is_some()
        || update.from.is_some()
        || update.returning.is_some()
        || update.output.is_some()
        || update.or.is_some()
        || !update.order_by.is_empty()
        || update.limit.is_some()
        || update.settings.is_some()
    {
        return Err(DBError::StorageError(
            "unsupported UPDATE modifiers".to_string(),
        ));
    }
    let table = ensure_plain_table_factor(&update.table)?;
    if update.assignments.is_empty() {
        return Err(DBError::StorageError(
            "UPDATE requires at least one SET assignment".to_string(),
        ));
    }
    let mut assignments = Vec::with_capacity(update.assignments.len());
    for assignment in update.assignments {
        let column = match assignment.target {
            AssignmentTarget::ColumnName(obj) => single_object_name(&obj)?,
            other => {
                return Err(DBError::StorageError(format!(
                    "unsupported UPDATE assignment target: {other}"
                )));
            }
        };
        assignments.push((column, parse_literal(&assignment.value)?));
    }
    let filter = match &update.selection {
        Some(expr) => Some(parse_predicate(expr)?),
        None => None,
    };
    Ok(SqlStatement::Update {
        table,
        assignments,
        filter,
    })
}

fn parse_delete(delete: Delete) -> Result<SqlStatement, DBError> {
    if !delete.tables.is_empty()
        || delete.on_cluster.is_some()
        || delete.using.is_some()
        || delete.returning.is_some()
        || delete.output.is_some()
        || !delete.order_by.is_empty()
        || delete.limit.is_some()
        || delete.settings.is_some()
    {
        return Err(DBError::StorageError(
            "unsupported DELETE modifiers".to_string(),
        ));
    }
    let tables = match &delete.from {
        FromTable::WithFromKeyword(tables) => tables,
        FromTable::WithoutKeyword(_) => {
            return Err(DBError::StorageError(
                "DELETE requires FROM keyword".to_string(),
            ));
        }
    };
    if tables.len() != 1 {
        return Err(DBError::StorageError(
            "DELETE supports exactly one table".to_string(),
        ));
    }
    let table = ensure_plain_table_factor(&tables[0])?;
    let filter = match &delete.selection {
        Some(expr) => Some(parse_predicate(expr)?),
        None => None,
    };
    Ok(SqlStatement::Delete { table, filter })
}

fn parse_usize_literal(expr: &Expr, clause: &str) -> Result<usize, DBError> {
    match parse_literal(expr)? {
        LiteralExpr::Int(v) => usize::try_from(v)
            .map_err(|_| DBError::StorageError(format!("{clause} must be a non-negative integer"))),
        _ => Err(DBError::StorageError(format!(
            "{clause} must be an integer literal"
        ))),
    }
}

fn parse_predicate(expr: &Expr) -> Result<Predicate, DBError> {
    match expr {
        Expr::Nested(inner) => parse_predicate(inner),
        Expr::Value(v) => match &v.value {
            Value::Boolean(b) => Ok(Predicate::BoolLiteral(*b)),
            other => Err(DBError::StorageError(format!(
                "unsupported predicate literal: {other}"
            ))),
        },
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr,
        } => Ok(Predicate::Not(Box::new(parse_predicate(expr)?))),
        Expr::BinaryOp { left, op, right } => match op {
            BinaryOperator::And => Ok(Predicate::And(
                Box::new(parse_predicate(left)?),
                Box::new(parse_predicate(right)?),
            )),
            BinaryOperator::Or => Ok(Predicate::Or(
                Box::new(parse_predicate(left)?),
                Box::new(parse_predicate(right)?),
            )),
            BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq => {
                let cmp_op = match op {
                    BinaryOperator::Eq => CompareOp::Eq,
                    BinaryOperator::NotEq => CompareOp::NotEq,
                    BinaryOperator::Lt => CompareOp::Lt,
                    BinaryOperator::LtEq => CompareOp::LtEq,
                    BinaryOperator::Gt => CompareOp::Gt,
                    BinaryOperator::GtEq => CompareOp::GtEq,
                    _ => {
                        return Err(DBError::StorageError(
                            "unsupported comparison operator".to_string(),
                        ));
                    }
                };
                if let Expr::Identifier(ident) = left.as_ref() {
                    Ok(Predicate::Compare {
                        column: normalize_ident(ident),
                        op: cmp_op,
                        value: parse_literal(right)?,
                    })
                } else if let Expr::Identifier(ident) = right.as_ref() {
                    Ok(Predicate::Compare {
                        column: normalize_ident(ident),
                        op: cmp_op.flip_operands(),
                        value: parse_literal(left)?,
                    })
                } else {
                    Err(DBError::StorageError(
                        "comparison must compare a column to a literal".to_string(),
                    ))
                }
            }
            other => Err(DBError::StorageError(format!(
                "unsupported binary operator in predicate: {other}"
            ))),
        },
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => Ok(Predicate::Between {
            column: single_column_name(expr)?,
            low: parse_literal(low)?,
            high: parse_literal(high)?,
            negated: *negated,
        }),
        Expr::In {
            expr,
            target: InTarget::List(items),
            negated,
            global: false,
        } => {
            if items.is_empty() {
                return Err(DBError::StorageError(
                    "IN list cannot be empty".to_string(),
                ));
            }
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                values.push(parse_literal(item)?);
            }
            Ok(Predicate::InList {
                column: single_column_name(expr)?,
                values,
                negated: *negated,
            })
        }
        Expr::IsNull(inner) => Ok(Predicate::IsNull {
            column: single_column_name(inner)?,
            negated: false,
        }),
        Expr::IsNotNull(inner) => Ok(Predicate::IsNull {
            column: single_column_name(inner)?,
            negated: true,
        }),
        other => Err(DBError::StorageError(format!(
            "unsupported predicate expression: {other}"
        ))),
    }
}

fn parse_literal(expr: &Expr) -> Result<LiteralExpr, DBError> {
    match expr {
        Expr::Nested(inner) => parse_literal(inner),
        Expr::Value(value) => parse_value_literal(&value.value),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => match expr.as_ref() {
            Expr::Value(v) => match &v.value {
                Value::Number(raw, _) => parse_number_literal(&format!("-{raw}")),
                other => Err(DBError::StorageError(format!(
                    "unary minus requires numeric literal, got: {other}"
                ))),
            },
            other => Err(DBError::StorageError(format!(
                "unary minus requires numeric literal, got: {other}"
            ))),
        },
        Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr,
        } => match expr.as_ref() {
            Expr::Value(v) => match &v.value {
                Value::Number(raw, _) => parse_number_literal(raw),
                other => Err(DBError::StorageError(format!(
                    "unary plus requires numeric literal, got: {other}"
                ))),
            },
            other => Err(DBError::StorageError(format!(
                "unary plus requires numeric literal, got: {other}"
            ))),
        },
        Expr::TypedString(ts) => match &ts.data_type {
            DataType::Timestamp(_, _) => match &ts.value.value {
                Value::SingleQuotedString(s) => Ok(LiteralExpr::String(s.clone())),
                other => Err(DBError::StorageError(format!(
                    "unsupported TIMESTAMP literal: {other}"
                ))),
            },
            other => Err(DBError::StorageError(format!(
                "unsupported typed literal: {other}"
            ))),
        },
        other => Err(DBError::StorageError(format!(
            "expected literal expression, got: {other}"
        ))),
    }
}

fn parse_value_literal(value: &Value) -> Result<LiteralExpr, DBError> {
    match value {
        Value::Null => Ok(LiteralExpr::Null),
        Value::Boolean(b) => Ok(LiteralExpr::Boolean(*b)),
        Value::Number(raw, _) => parse_number_literal(raw),
        Value::SingleQuotedString(s) | Value::EscapedStringLiteral(s) => {
            Ok(LiteralExpr::String(s.clone()))
        }
        Value::DollarQuotedString(s) => Ok(LiteralExpr::String(s.value.clone())),
        Value::NationalStringLiteral(s) => Ok(LiteralExpr::String(s.clone())),
        Value::HexStringLiteral(hex) => try_decode_hex(hex)
            .map(LiteralExpr::Blob)
            .ok_or_else(|| DBError::StorageError(format!("invalid hex literal: X'{hex}'"))),
        Value::SingleQuotedByteStringLiteral(s) => Ok(LiteralExpr::Blob(s.as_bytes().to_vec())),
        other => Err(DBError::StorageError(format!(
            "unsupported literal value: {other}"
        ))),
    }
}

fn parse_number_literal(raw: &str) -> Result<LiteralExpr, DBError> {
    if raw.contains('.') || raw.contains('e') || raw.contains('E') {
        let value = raw
            .parse::<f64>()
            .map_err(|_| DBError::StorageError(format!("invalid float literal: {raw}")))?;
        if !value.is_finite() {
            return Err(DBError::StorageError(format!(
                "non-finite float literal: {raw}"
            )));
        }
        Ok(LiteralExpr::Float(value))
    } else {
        raw.parse::<i128>()
            .map(LiteralExpr::Int)
            .map_err(|_| DBError::StorageError(format!("invalid integer literal: {raw}")))
    }
}

pub(crate) fn try_decode_hex(hex: &str) -> Option<Vec<u8>> {
    let bytes = hex.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks_exact(2) {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Some(out)
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_create_table_types_constraints_and_partitions() {
        let stmt = parse_sql(
            "CREATE TABLE Events (ID INT4 PRIMARY KEY, \"UserId\" INT8 NOT NULL, Score FLOAT8 NULL, Flag BOOL, Name VARCHAR(64), Body BYTEA, CreatedAt TIMESTAMPTZ NOT NULL) PARTITION BY RANGE (CreatedAt)",
        )
        .unwrap();
        assert_eq!(
            stmt,
            SqlStatement::CreateTable {
                name: "events".to_string(),
                columns: vec![
                    ColumnDef {
                        name: "id".to_string(),
                        data_type: SqlType::Int,
                        nullable: false,
                    },
                    ColumnDef {
                        name: "UserId".to_string(),
                        data_type: SqlType::BigInt,
                        nullable: false,
                    },
                    ColumnDef {
                        name: "score".to_string(),
                        data_type: SqlType::Double,
                        nullable: true,
                    },
                    ColumnDef {
                        name: "flag".to_string(),
                        data_type: SqlType::Boolean,
                        nullable: true,
                    },
                    ColumnDef {
                        name: "name".to_string(),
                        data_type: SqlType::Text,
                        nullable: true,
                    },
                    ColumnDef {
                        name: "body".to_string(),
                        data_type: SqlType::Blob,
                        nullable: true,
                    },
                    ColumnDef {
                        name: "createdat".to_string(),
                        data_type: SqlType::Timestamp,
                        nullable: false,
                    },
                ],
                primary_key: vec!["id".to_string()],
                partition_strategy: Some(PartitionStrategy::Range {
                    column: "createdat".to_string(),
                }),
            }
        );

        let list_tbl = parse_sql(
            "CREATE TABLE items (tenant TEXT, id BIGINT, PRIMARY KEY (tenant, id)) PARTITION BY LIST (tenant)",
        )
        .unwrap();
        assert!(matches!(
            list_tbl,
            SqlStatement::CreateTable {
                partition_strategy: Some(PartitionStrategy::List { .. }),
                ..
            }
        ));

        let part_range = parse_sql(
            "CREATE TABLE events_p1 PARTITION OF events FOR VALUES FROM (MINVALUE) TO (100)",
        )
        .unwrap();
        assert_eq!(
            part_range,
            SqlStatement::CreatePartition {
                name: "events_p1".to_string(),
                parent: "events".to_string(),
                bound: RawPartitionBound::Range {
                    from: RawRangeBoundValue::MinValue,
                    to: RawRangeBoundValue::Expr(LiteralExpr::Int(100)),
                },
            }
        );

        let part_list = parse_sql(
            "CREATE TABLE items_us PARTITION OF items FOR VALUES IN ('us', 'ca')",
        )
        .unwrap();
        assert_eq!(
            part_list,
            SqlStatement::CreatePartition {
                name: "items_us".to_string(),
                parent: "items".to_string(),
                bound: RawPartitionBound::List {
                    values: vec![
                        LiteralExpr::String("us".to_string()),
                        LiteralExpr::String("ca".to_string()),
                    ],
                },
            }
        );

        let part_def = parse_sql("CREATE TABLE items_def PARTITION OF items DEFAULT").unwrap();
        assert_eq!(
            part_def,
            SqlStatement::CreatePartition {
                name: "items_def".to_string(),
                parent: "items".to_string(),
                bound: RawPartitionBound::Default,
            }
        );
    }

    #[test]
    fn parses_dml_explain_and_drop() {
        let drop = parse_sql("DROP TABLE IF EXISTS events CASCADE").unwrap();
        assert_eq!(
            drop,
            SqlStatement::DropTable {
                name: "events".to_string(),
                cascade: true,
                if_exists: true,
            }
        );

        let insert = parse_sql(
            "INSERT INTO t (a, b, c, d, e) VALUES (-5, +3.5, X'deadbeef', B'hi', '\\xcafe')",
        )
        .unwrap();
        assert_eq!(
            insert,
            SqlStatement::Insert {
                table: "t".to_string(),
                columns: Some(vec![
                    "a".to_string(),
                    "b".to_string(),
                    "c".to_string(),
                    "d".to_string(),
                    "e".to_string(),
                ]),
                rows: vec![vec![
                    LiteralExpr::Int(-5),
                    LiteralExpr::Float(3.5),
                    LiteralExpr::Blob(vec![0xDE, 0xAD, 0xBE, 0xEF]),
                    LiteralExpr::Blob(b"hi".to_vec()),
                    LiteralExpr::String("\\xcafe".to_string()),
                ]],
            }
        );

        let explain = parse_sql(
            "EXPLAIN SELECT id, name AS n FROM t WHERE 10 <= id AND id NOT BETWEEN 20 AND 30 AND tag IN ('a', NULL) AND body IS NOT NULL ORDER BY id DESC NULLS FIRST LIMIT 5 OFFSET 2",
        )
        .unwrap();
        let SqlStatement::Explain(select) = explain else {
            panic!("expected explain");
        };
        assert_eq!(select.table, "t");
        assert_eq!(
            select.projection,
            vec![
                ProjectionItem::Column {
                    name: "id".to_string(),
                    alias: None,
                },
                ProjectionItem::Column {
                    name: "name".to_string(),
                    alias: Some("n".to_string()),
                },
            ]
        );
        assert_eq!(
            select.order_by,
            vec![OrderByItem {
                column: "id".to_string(),
                asc: false,
                nulls_first: Some(true),
            }]
        );
        assert_eq!(select.limit, Some(5));
        assert_eq!(select.offset, 2);

        let update = parse_sql("UPDATE t SET score = -1.25 WHERE id = 7").unwrap();
        assert!(matches!(update, SqlStatement::Update { .. }));

        let delete = parse_sql("DELETE FROM t WHERE NOT (flag = false)").unwrap();
        assert!(matches!(delete, SqlStatement::Delete { .. }));
    }

    #[test]
    fn rejects_unsupported_sql_syntax() {
        assert!(parse_sql("SELECT * FROM a JOIN b ON a.id = b.id").is_err());
        assert!(parse_sql("SELECT COUNT(*) FROM a").is_err());
        assert!(parse_sql("SELECT * FROM a WHERE id IN (SELECT id FROM b)").is_err());
        assert!(parse_sql("SELECT * FROM a WHERE a = b").is_err());
        assert!(parse_sql("SELECT 1; SELECT 2").is_err());
        assert!(parse_sql("SELECT * FROM public.events").is_err());
        assert!(parse_sql("CREATE TABLE p PARTITION OF t FOR VALUES WITH (MODULUS 4, REMAINDER 0)").is_err());
        assert!(parse_sql("CREATE TABLE t (id INT, id INT)").is_err());
        assert!(parse_sql("CREATE TABLE t (id INT NULL PRIMARY KEY)").is_err());
        assert!(parse_sql("INSERT INTO t VALUES (X'abc')").is_err());
        assert!(parse_sql("SELECT * FROM t LIMIT -1").is_err());
    }
}
