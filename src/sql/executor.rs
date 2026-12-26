use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ops::Bound;
use std::path::Path;
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::error::DBError;
use crate::sql::catalog::Catalog;
use crate::sql::parser::{
    LiteralExpr, Predicate, ProjectionItem, RawPartitionBound, SelectStmt, SqlStatement, parse_sql,
};
use crate::sql::pruner::{
    ExplainPlan, PartitionScanPlan, ScanAccess, eval_predicate, plan_select, route_value,
    validate_predicate,
};
use crate::sql::types::{
    ColumnDef, KeyCodec, PartitionInfo, PartitionStrategy, RowCodec, SqlType, SqlValue,
    TableSchema, cmp_values, coerce_literal,
};
use crate::storage::btree::{BTreeStats, FileId, PageTxn, PagedBTree, PagerStore};

#[derive(Debug, Clone)]
pub struct SqlConfig {
    pub enabled: bool,
}

impl Default for SqlConfig {
    fn default() -> Self {
        Self { enabled: false }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum QueryResult {
    DdlOk,
    AffectedRows(usize),
    Rows {
        columns: Vec<String>,
        rows: Vec<Vec<SqlValue>>,
    },
    Explain(ExplainPlan),
}

pub struct SqlDatabase {
    store: RwLock<PagerStore>,
}

struct PlannedUpdate {
    old_file_id: FileId,
    old_pk: Vec<u8>,
    new_file_id: FileId,
    new_pk: Vec<u8>,
    new_row_bytes: Vec<u8>,
}

struct ValidatedSelect {
    schema: TableSchema,
    plan: ExplainPlan,
    projection: Vec<(usize, String)>,
    order_by: Vec<(usize, bool, bool)>,
}

impl SqlDatabase {
    pub fn open(root: impl AsRef<Path>, config: SqlConfig) -> Result<Self, DBError> {
        if !config.enabled {
            return Err(DBError::StorageError("SQL engine is disabled".to_string()));
        }
        let mut store = PagerStore::open(root)?;
        let live_ids = Catalog::all_live_file_ids(&store)?;
        store.gc_unreferenced_partitions(&live_ids)?;
        Ok(Self {
            store: RwLock::new(store),
        })
    }

    pub fn execute(&self, sql: &str) -> Result<QueryResult, DBError> {
        let statement = parse_sql(sql)?;
        match statement {
            SqlStatement::Select(stmt) => {
                let store = self.read_store()?;
                execute_select(&store, stmt)
            }
            SqlStatement::Explain(stmt) => {
                let store = self.read_store()?;
                let validated = validate_and_plan_select(&store, &stmt)?;
                Ok(QueryResult::Explain(validated.plan))
            }
            SqlStatement::CreateTable {
                name,
                columns,
                primary_key,
                partition_strategy,
            } => {
                let mut store = self.write_store()?;
                execute_create_table(&mut store, name, columns, primary_key, partition_strategy)
            }
            SqlStatement::CreatePartition {
                name,
                parent,
                bound,
            } => {
                let mut store = self.write_store()?;
                execute_create_partition(&mut store, name, parent, bound)
            }
            SqlStatement::DropTable {
                name,
                cascade,
                if_exists,
            } => {
                let mut store = self.write_store()?;
                execute_drop_table(&mut store, name, cascade, if_exists)
            }
            SqlStatement::Insert {
                table,
                columns,
                rows,
            } => {
                let mut store = self.write_store()?;
                execute_insert(&mut store, table, columns, rows)
            }
            SqlStatement::Update {
                table,
                assignments,
                filter,
            } => {
                let mut store = self.write_store()?;
                execute_update(&mut store, table, assignments, filter)
            }
            SqlStatement::Delete { table, filter } => {
                let mut store = self.write_store()?;
                execute_delete(&mut store, table, filter)
            }
        }
    }

    pub fn verify_all_trees(&self) -> Result<BTreeMap<FileId, BTreeStats>, DBError> {
        let store = self.read_store()?;
        let live_ids = Catalog::all_live_file_ids(&store)?;
        let mut stats = BTreeMap::new();
        for file_id in live_ids {
            stats.insert(file_id, PagedBTree::verify(&store, file_id)?);
        }
        Ok(stats)
    }

    pub fn list_partition_files(&self) -> Result<Vec<FileId>, DBError> {
        let store = self.read_store()?;
        store.list_partition_files()
    }

    pub fn live_file_ids(&self) -> Result<BTreeSet<FileId>, DBError> {
        let store = self.read_store()?;
        Catalog::all_live_file_ids(&store)
    }

    fn read_store(&self) -> Result<RwLockReadGuard<'_, PagerStore>, DBError> {
        self.store
            .read()
            .map_err(|_| DBError::MutexPoisoned("SQL store read lock poisoned".to_string()))
    }

    fn write_store(&self) -> Result<RwLockWriteGuard<'_, PagerStore>, DBError> {
        self.store
            .write()
            .map_err(|_| DBError::MutexPoisoned("SQL store write lock poisoned".to_string()))
    }
}

fn execute_create_table(
    store: &mut PagerStore,
    name: String,
    columns: Vec<ColumnDef>,
    primary_key: Vec<String>,
    partition_strategy: Option<PartitionStrategy>,
) -> Result<QueryResult, DBError> {
    if columns.is_empty() {
        return Err(DBError::StorageError(
            "CREATE TABLE requires at least one column".to_string(),
        ));
    }
    let mut seen_cols = HashSet::new();
    for col in &columns {
        if !seen_cols.insert(col.name.as_str()) {
            return Err(DBError::StorageError(format!(
                "duplicate column name: {}",
                col.name
            )));
        }
    }
    if primary_key.is_empty() {
        return Err(DBError::StorageError(
            "CREATE TABLE requires a PRIMARY KEY".to_string(),
        ));
    }
    let mut seen_pk = HashSet::new();
    for pk_col in &primary_key {
        if !seen_pk.insert(pk_col.as_str()) {
            return Err(DBError::StorageError(format!(
                "duplicate PRIMARY KEY column: {pk_col}"
            )));
        }
        let col = columns
            .iter()
            .find(|c| c.name == *pk_col)
            .ok_or_else(|| {
                DBError::StorageError(format!("PRIMARY KEY references unknown column: {pk_col}"))
            })?;
        if col.data_type == SqlType::Double {
            return Err(DBError::StorageError(
                "DOUBLE cannot be used in PRIMARY KEY".to_string(),
            ));
        }
        if col.nullable {
            return Err(DBError::StorageError(format!(
                "PRIMARY KEY column {pk_col} must be NOT NULL"
            )));
        }
    }
    if let Some(strategy) = &partition_strategy {
        let part_col_name = match strategy {
            PartitionStrategy::Range { column } | PartitionStrategy::List { column } => {
                column.as_str()
            }
        };
        let col = columns
            .iter()
            .find(|c| c.name == part_col_name)
            .ok_or_else(|| {
                DBError::StorageError(format!(
                    "PARTITION BY references unknown column: {part_col_name}"
                ))
            })?;
        if col.data_type == SqlType::Double {
            return Err(DBError::StorageError(
                "DOUBLE cannot be used as partition key".to_string(),
            ));
        }
        if col.nullable {
            return Err(DBError::StorageError(format!(
                "partition key column {part_col_name} must be NOT NULL"
            )));
        }
        if !seen_pk.contains(part_col_name) {
            return Err(DBError::StorageError(format!(
                "PRIMARY KEY must include partition key column {part_col_name}"
            )));
        }
    }

    if Catalog::name_exists(store, None, &name)? {
        return Err(DBError::StorageError(format!(
            "table or partition already exists: {name}"
        )));
    }

    let mut txn = store.begin_txn();
    let schema = if partition_strategy.is_some() {
        TableSchema {
            name,
            schema_version: 1,
            columns,
            primary_key,
            partition_strategy,
            unpartitioned_file_id: None,
            partitions: Vec::new(),
        }
    } else {
        let file_id = Catalog::allocate_file_id(store, &mut txn)?;
        PagedBTree::init_file(&mut txn, file_id, 1)?;
        TableSchema {
            name,
            schema_version: 1,
            columns,
            primary_key,
            partition_strategy: None,
            unpartitioned_file_id: Some(file_id),
            partitions: Vec::new(),
        }
    };
    Catalog::put_table(store, &mut txn, &schema)?;
    store.commit(txn)?;
    Ok(QueryResult::DdlOk)
}

fn execute_create_partition(
    store: &mut PagerStore,
    name: String,
    parent_name: String,
    raw_bound: RawPartitionBound,
) -> Result<QueryResult, DBError> {
    let (mut parent, bound) =
        Catalog::validate_new_partition(store, None, &parent_name, &name, &raw_bound)?;
    let mut txn = store.begin_txn();
    let file_id = Catalog::allocate_file_id(store, &mut txn)?;
    PagedBTree::init_file(&mut txn, file_id, parent.schema_version)?;
    parent.partitions.push(PartitionInfo {
        name: name.clone(),
        file_id,
        bound,
    });
    Catalog::put_table(store, &mut txn, &parent)?;
    Catalog::put_child_mapping(store, &mut txn, &name, &parent.name)?;
    store.commit(txn)?;
    Ok(QueryResult::DdlOk)
}

fn execute_drop_table(
    store: &mut PagerStore,
    name: String,
    cascade: bool,
    if_exists: bool,
) -> Result<QueryResult, DBError> {
    let Some((mut schema, target_child)) = Catalog::load_target(store, None, &name)? else {
        if if_exists {
            return Ok(QueryResult::DdlOk);
        }
        return Err(DBError::StorageError(format!(
            "table or partition does not exist: {name}"
        )));
    };

    let mut txn = store.begin_txn();
    if let Some(child_name) = target_child {
        let pos = schema
            .partitions
            .iter()
            .position(|part| part.name == child_name)
            .ok_or_else(|| {
                DBError::Corrupted(format!(
                    "parent table {} missing partition {child_name}",
                    schema.name
                ))
            })?;
        let removed = schema.partitions.remove(pos);
        Catalog::delete_child_mapping(store, &mut txn, &child_name)?;
        Catalog::put_table(store, &mut txn, &schema)?;
        txn.schedule_delete_file(removed.file_id);
        store.commit(txn)?;
        return Ok(QueryResult::DdlOk);
    }

    if !schema.partitions.is_empty() && !cascade {
        return Err(DBError::StorageError(format!(
            "cannot drop partitioned table {} with existing partitions without CASCADE",
            schema.name
        )));
    }
    Catalog::delete_table(store, &mut txn, &schema.name)?;
    if let Some(file_id) = schema.unpartitioned_file_id {
        txn.schedule_delete_file(file_id);
    }
    for part in schema.partitions {
        Catalog::delete_child_mapping(store, &mut txn, &part.name)?;
        txn.schedule_delete_file(part.file_id);
    }
    store.commit(txn)?;
    Ok(QueryResult::DdlOk)
}

fn execute_insert(
    store: &mut PagerStore,
    table: String,
    columns: Option<Vec<String>>,
    rows: Vec<Vec<LiteralExpr>>,
) -> Result<QueryResult, DBError> {
    let schema = require_writable_table(store, &table)?;
    let col_positions = resolve_insert_columns(&schema, columns.as_deref())?;
    let mut txn = store.begin_txn();
    let row_count = rows.len();

    for raw_row in &rows {
        if raw_row.len() != col_positions.len() {
            return Err(DBError::StorageError(format!(
                "INSERT row has {} values, expected {}",
                raw_row.len(),
                col_positions.len()
            )));
        }
        let mut values = vec![SqlValue::Null; schema.columns.len()];
        for (literal, &col_idx) in raw_row.iter().zip(&col_positions) {
            values[col_idx] = coerce_literal(literal, schema.columns[col_idx].data_type)?;
        }
        enforce_not_null(&schema, &values)?;
        let file_id = resolve_row_file_id(&schema, &values)?;
        let pk_bytes = encode_primary_key(&schema, &values)?;
        if PagedBTree::get(store, Some(&txn), file_id, &pk_bytes)?.is_some() {
            return Err(DBError::StorageError(format!(
                "duplicate primary key in table {}",
                schema.name
            )));
        }
        let row_bytes = RowCodec::encode_row(schema.schema_version, &values)?;
        PagedBTree::put(store, &mut txn, file_id, &pk_bytes, &row_bytes)?;
    }

    store.commit(txn)?;
    Ok(QueryResult::AffectedRows(row_count))
}

fn execute_select(store: &PagerStore, stmt: SelectStmt) -> Result<QueryResult, DBError> {
    let validated = validate_and_plan_select(store, &stmt)?;
    let mut matched = Vec::new();
    for part_plan in &validated.plan.scanned_partitions {
        matched.extend(scan_partition(
            store,
            None,
            &validated.schema,
            part_plan,
            stmt.filter.as_ref(),
        )?);
    }
    if !validated.order_by.is_empty() {
        matched.sort_by(|(pk_a, row_a), (pk_b, row_b)| {
            for &(col_idx, asc, nulls_first) in &validated.order_by {
                let ord = cmp_order_value(&row_a[col_idx], &row_b[col_idx], asc, nulls_first);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            pk_a.cmp(pk_b)
        });
    }
    let columns = validated
        .projection
        .iter()
        .map(|(_, label)| label.clone())
        .collect();
    let iter = matched.into_iter().skip(stmt.offset);
    let rows = match stmt.limit {
        Some(limit) => iter
            .take(limit)
            .map(|(_, row)| {
                validated
                    .projection
                    .iter()
                    .map(|(col_idx, _)| row[*col_idx].clone())
                    .collect()
            })
            .collect(),
        None => iter
            .map(|(_, row)| {
                validated
                    .projection
                    .iter()
                    .map(|(col_idx, _)| row[*col_idx].clone())
                    .collect()
            })
            .collect(),
    };
    Ok(QueryResult::Rows { columns, rows })
}

fn execute_update(
    store: &mut PagerStore,
    table: String,
    assignments: Vec<(String, LiteralExpr)>,
    filter: Option<Predicate>,
) -> Result<QueryResult, DBError> {
    let schema = require_writable_table(store, &table)?;
    let coerced_assignments = validate_assignments(&schema, &assignments)?;
    let plan = plan_select(&schema, None, filter.as_ref())?;

    let mut planned = Vec::new();
    for part_plan in &plan.scanned_partitions {
        let rows = scan_partition(store, None, &schema, part_plan, filter.as_ref())?;
        for (old_pk, mut values) in rows {
            for (col_idx, new_value) in &coerced_assignments {
                values[*col_idx] = new_value.clone();
            }
            enforce_not_null(&schema, &values)?;
            let new_file_id = resolve_row_file_id(&schema, &values)?;
            let new_pk = encode_primary_key(&schema, &values)?;
            let new_row_bytes = RowCodec::encode_row(schema.schema_version, &values)?;
            planned.push(PlannedUpdate {
                old_file_id: part_plan.file_id,
                old_pk,
                new_file_id,
                new_pk,
                new_row_bytes,
            });
        }
    }

    if planned.is_empty() {
        return Ok(QueryResult::AffectedRows(0));
    }

    let affected = planned.len();
    let mut txn = store.begin_txn();
    for update in &planned {
        PagedBTree::delete(store, &mut txn, update.old_file_id, &update.old_pk)?;
    }
    for update in &planned {
        if PagedBTree::get(store, Some(&txn), update.new_file_id, &update.new_pk)?.is_some() {
            return Err(DBError::StorageError(format!(
                "duplicate primary key in table {}",
                schema.name
            )));
        }
        PagedBTree::put(
            store,
            &mut txn,
            update.new_file_id,
            &update.new_pk,
            &update.new_row_bytes,
        )?;
    }
    store.commit(txn)?;
    Ok(QueryResult::AffectedRows(affected))
}

fn execute_delete(
    store: &mut PagerStore,
    table: String,
    filter: Option<Predicate>,
) -> Result<QueryResult, DBError> {
    let schema = require_writable_table(store, &table)?;
    let plan = plan_select(&schema, None, filter.as_ref())?;
    let mut targets = Vec::new();
    for part_plan in &plan.scanned_partitions {
        let rows = scan_partition(store, None, &schema, part_plan, filter.as_ref())?;
        for (pk_bytes, _) in rows {
            targets.push((part_plan.file_id, pk_bytes));
        }
    }
    if targets.is_empty() {
        return Ok(QueryResult::AffectedRows(0));
    }
    let affected = targets.len();
    let mut txn = store.begin_txn();
    for (file_id, pk_bytes) in targets {
        PagedBTree::delete(store, &mut txn, file_id, &pk_bytes)?;
    }
    store.commit(txn)?;
    Ok(QueryResult::AffectedRows(affected))
}

fn require_writable_table(store: &PagerStore, table: &str) -> Result<TableSchema, DBError> {
    let (schema, target_child) = Catalog::load_target(store, None, table)?
        .ok_or_else(|| DBError::StorageError(format!("table does not exist: {table}")))?;
    if let Some(child_name) = target_child {
        return Err(DBError::StorageError(format!(
            "direct writes to child partition {child_name} are not allowed; write to parent table {}",
            schema.name
        )));
    }
    Ok(schema)
}

fn validate_and_plan_select(
    store: &PagerStore,
    stmt: &SelectStmt,
) -> Result<ValidatedSelect, DBError> {
    let (schema, target_child) = Catalog::load_target(store, None, &stmt.table)?.ok_or_else(|| {
        DBError::StorageError(format!("table or partition does not exist: {}", stmt.table))
    })?;
    if let Some(filter) = &stmt.filter {
        validate_predicate(&schema, filter)?;
    }
    let mut projection = Vec::new();
    for item in &stmt.projection {
        match item {
            ProjectionItem::All => {
                for (idx, col) in schema.columns.iter().enumerate() {
                    projection.push((idx, col.name.clone()));
                }
            }
            ProjectionItem::Column { name, alias } => {
                let idx = schema.column_index(name).ok_or_else(|| {
                    DBError::StorageError(format!("unknown column: {name}"))
                })?;
                projection.push((idx, alias.clone().unwrap_or_else(|| name.clone())));
            }
        }
    }
    let mut order_by = Vec::with_capacity(stmt.order_by.len());
    for item in &stmt.order_by {
        let idx = schema.column_index(&item.column).ok_or_else(|| {
            DBError::StorageError(format!("unknown column in ORDER BY: {}", item.column))
        })?;
        let nulls_first = item.nulls_first.unwrap_or(!item.asc);
        order_by.push((idx, item.asc, nulls_first));
    }
    let plan = plan_select(&schema, target_child.as_deref(), stmt.filter.as_ref())?;
    Ok(ValidatedSelect {
        schema,
        plan,
        projection,
        order_by,
    })
}

fn resolve_insert_columns(
    schema: &TableSchema,
    columns: Option<&[String]>,
) -> Result<Vec<usize>, DBError> {
    match columns {
        None => Ok((0..schema.columns.len()).collect()),
        Some(names) => {
            let mut seen = HashSet::new();
            let mut positions = Vec::with_capacity(names.len());
            for name in names {
                if !seen.insert(name.as_str()) {
                    return Err(DBError::StorageError(format!(
                        "duplicate column in INSERT: {name}"
                    )));
                }
                let idx = schema.column_index(name).ok_or_else(|| {
                    DBError::StorageError(format!("unknown column in INSERT: {name}"))
                })?;
                positions.push(idx);
            }
            Ok(positions)
        }
    }
}

fn validate_assignments(
    schema: &TableSchema,
    assignments: &[(String, LiteralExpr)],
) -> Result<Vec<(usize, SqlValue)>, DBError> {
    if assignments.is_empty() {
        return Err(DBError::StorageError(
            "UPDATE requires at least one assignment".to_string(),
        ));
    }
    let mut seen = HashSet::new();
    let mut resolved = Vec::with_capacity(assignments.len());
    for (col_name, literal) in assignments {
        if !seen.insert(col_name.as_str()) {
            return Err(DBError::StorageError(format!(
                "duplicate column in UPDATE SET: {col_name}"
            )));
        }
        let idx = schema
            .column_index(col_name)
            .ok_or_else(|| DBError::StorageError(format!("unknown column: {col_name}")))?;
        let col = &schema.columns[idx];
        let value = coerce_literal(literal, col.data_type)?;
        if value.is_null() && !col.nullable {
            return Err(DBError::StorageError(format!(
                "NOT NULL constraint violated for column {}",
                col.name
            )));
        }
        resolved.push((idx, value));
    }
    Ok(resolved)
}

fn enforce_not_null(schema: &TableSchema, values: &[SqlValue]) -> Result<(), DBError> {
    for (col, value) in schema.columns.iter().zip(values) {
        if !col.nullable && value.is_null() {
            return Err(DBError::StorageError(format!(
                "NOT NULL constraint violated for column {}",
                col.name
            )));
        }
    }
    Ok(())
}

fn resolve_row_file_id(schema: &TableSchema, values: &[SqlValue]) -> Result<FileId, DBError> {
    if schema.partition_strategy.is_none() {
        return schema.unpartitioned_file_id.ok_or_else(|| {
            DBError::Corrupted(format!("table {} has no storage file", schema.name))
        });
    }
    let part_col_name = schema
        .partition_column()
        .ok_or_else(|| DBError::Corrupted("partitioned table missing partition column".into()))?;
    let part_col_idx = schema
        .column_index(part_col_name)
        .ok_or_else(|| DBError::Corrupted(format!("missing partition column {part_col_name}")))?;
    let part = route_value(&schema.partitions, &values[part_col_idx]).ok_or_else(|| {
        DBError::StorageError(format!(
            "no partition of table {} found for row key {:?}",
            schema.name, values[part_col_idx]
        ))
    })?;
    Ok(part.file_id)
}

fn encode_primary_key(schema: &TableSchema, values: &[SqlValue]) -> Result<Vec<u8>, DBError> {
    let mut pk_values = Vec::with_capacity(schema.primary_key.len());
    for pk_col in &schema.primary_key {
        let idx = schema
            .column_index(pk_col)
            .ok_or_else(|| DBError::Corrupted(format!("missing PRIMARY KEY column {pk_col}")))?;
        pk_values.push(values[idx].clone());
    }
    KeyCodec::encode_key(&pk_values)
}

fn scan_partition(
    store: &PagerStore,
    txn: Option<&PageTxn>,
    schema: &TableSchema,
    part_plan: &PartitionScanPlan,
    filter: Option<&Predicate>,
) -> Result<Vec<(Vec<u8>, Vec<SqlValue>)>, DBError> {
    let raw_entries = match &part_plan.access {
        ScanAccess::PointLookup(key) => match PagedBTree::get(store, txn, part_plan.file_id, key)? {
            Some(value) => vec![(key.clone(), value)],
            None => Vec::new(),
        },
        ScanAccess::RangeScan { start, end } => PagedBTree::scan_range(
            store,
            txn,
            part_plan.file_id,
            start.as_ref().map(Vec::as_slice),
            end.as_ref().map(Vec::as_slice),
        )?,
        ScanAccess::FullScan => PagedBTree::scan_range(
            store,
            txn,
            part_plan.file_id,
            Bound::Unbounded,
            Bound::Unbounded,
        )?,
    };
    let mut matched = Vec::with_capacity(raw_entries.len());
    for (pk_bytes, value_bytes) in raw_entries {
        let row = RowCodec::decode_row(schema, &value_bytes)?;
        let keep = match filter {
            Some(pred) => eval_predicate(schema, &row, pred)?,
            None => true,
        };
        if keep {
            matched.push((pk_bytes, row));
        }
    }
    Ok(matched)
}

fn cmp_order_value(a: &SqlValue, b: &SqlValue, asc: bool, nulls_first: bool) -> Ordering {
    match (a.is_null(), b.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let ord = cmp_values(a, b);
            if asc { ord } else { ord.reverse() }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::btree::CATALOG_FILE_ID;

    fn enabled_db() -> (tempfile::TempDir, SqlDatabase) {
        let dir = tempfile::tempdir().unwrap();
        let db = SqlDatabase::open(dir.path(), SqlConfig { enabled: true }).unwrap();
        (dir, db)
    }

    #[test]
    fn disabled_config_fails_closed_without_creating_files() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("sql-data");
        let err = SqlDatabase::open(&target, SqlConfig::default());
        assert!(matches!(err, Err(DBError::StorageError(_))));
        assert!(!target.exists());
    }

    #[test]
    fn unpartitioned_crud_order_by_limit_offset() {
        let (_dir, db) = enabled_db();
        assert_eq!(
            db.execute("CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, score INT)")
                .unwrap(),
            QueryResult::DdlOk
        );
        assert_eq!(
            db.execute(
                "INSERT INTO users (id, name, score) VALUES (1, 'alice', 20), (2, 'bob', NULL), (3, 'carol', 20), (4, 'dave', 10)"
            )
            .unwrap(),
            QueryResult::AffectedRows(4)
        );

        let asc = db
            .execute("SELECT name, score FROM users ORDER BY score ASC, name ASC")
            .unwrap();
        assert_eq!(
            asc,
            QueryResult::Rows {
                columns: vec!["name".into(), "score".into()],
                rows: vec![
                    vec![SqlValue::Text("dave".into()), SqlValue::Int(10)],
                    vec![SqlValue::Text("alice".into()), SqlValue::Int(20)],
                    vec![SqlValue::Text("carol".into()), SqlValue::Int(20)],
                    vec![SqlValue::Text("bob".into()), SqlValue::Null],
                ],
            }
        );

        let desc = db
            .execute("SELECT name AS user_name FROM users ORDER BY score DESC LIMIT 2 OFFSET 1")
            .unwrap();
        assert_eq!(
            desc,
            QueryResult::Rows {
                columns: vec!["user_name".into()],
                rows: vec![
                    vec![SqlValue::Text("alice".into())],
                    vec![SqlValue::Text("carol".into())],
                ],
            }
        );

        let nulls_first = db
            .execute("SELECT id FROM users ORDER BY score ASC NULLS FIRST LIMIT 1")
            .unwrap();
        assert_eq!(
            nulls_first,
            QueryResult::Rows {
                columns: vec!["id".into()],
                rows: vec![vec![SqlValue::Int(2)]],
            }
        );

        let nulls_last = db
            .execute("SELECT id FROM users ORDER BY score DESC NULLS LAST LIMIT 1 OFFSET 3")
            .unwrap();
        assert_eq!(
            nulls_last,
            QueryResult::Rows {
                columns: vec!["id".into()],
                rows: vec![vec![SqlValue::Int(2)]],
            }
        );

        let explain = db.execute("EXPLAIN SELECT * FROM users WHERE id = 3").unwrap();
        match explain {
            QueryResult::Explain(plan) => {
                assert_eq!(plan.scanned_partitions.len(), 1);
                assert!(matches!(
                    plan.scanned_partitions[0].access,
                    ScanAccess::PointLookup(_)
                ));
            }
            other => panic!("unexpected result: {other:?}"),
        }

        assert_eq!(
            db.execute("UPDATE users SET score = 30 WHERE id = 2").unwrap(),
            QueryResult::AffectedRows(1)
        );
        assert_eq!(
            db.execute("DELETE FROM users WHERE score = 20").unwrap(),
            QueryResult::AffectedRows(2)
        );
        assert_eq!(
            db.execute("SELECT id, score FROM users ORDER BY id ASC").unwrap(),
            QueryResult::Rows {
                columns: vec!["id".into(), "score".into()],
                rows: vec![
                    vec![SqlValue::Int(2), SqlValue::Int(30)],
                    vec![SqlValue::Int(4), SqlValue::Int(10)],
                ],
            }
        );
    }

    #[test]
    fn range_and_list_partition_routing_explain_and_child_access() {
        let (_dir, db) = enabled_db();

        db.execute(
            "CREATE TABLE events (id BIGINT NOT NULL, ts BIGINT NOT NULL, PRIMARY KEY (ts, id)) PARTITION BY RANGE (ts)",
        )
        .unwrap();
        db.execute("CREATE TABLE events_p1 PARTITION OF events FOR VALUES FROM (100) TO (200)")
            .unwrap();
        db.execute("CREATE TABLE events_p2 PARTITION OF events FOR VALUES FROM (200) TO (300)")
            .unwrap();
        db.execute("CREATE TABLE events_def PARTITION OF events DEFAULT")
            .unwrap();
        db.execute("INSERT INTO events VALUES (1, 150), (2, 250), (3, 900)")
            .unwrap();

        match db
            .execute("EXPLAIN SELECT * FROM events WHERE ts >= 120 AND ts < 180")
            .unwrap()
        {
            QueryResult::Explain(plan) => {
                let scanned: Vec<&str> = plan
                    .scanned_partitions
                    .iter()
                    .map(|p| p.partition_name.as_str())
                    .collect();
                assert_eq!(scanned, vec!["events_p1"]);
                assert_eq!(plan.pruned_partitions, vec!["events_p2", "events_def"]);
            }
            other => panic!("unexpected result: {other:?}"),
        }

        assert_eq!(
            db.execute("SELECT id, ts FROM events_p1").unwrap(),
            QueryResult::Rows {
                columns: vec!["id".into(), "ts".into()],
                rows: vec![vec![SqlValue::BigInt(1), SqlValue::BigInt(150)]],
            }
        );
        assert!(db.execute("INSERT INTO events_p1 VALUES (4, 160)").is_err());
        assert!(db.execute("UPDATE events_p1 SET ts = 160").is_err());
        assert!(db.execute("DELETE FROM events_p1 WHERE id = 1").is_err());

        db.execute(
            "CREATE TABLE audit (ts TIMESTAMP NOT NULL, id INT NOT NULL, PRIMARY KEY (ts, id)) PARTITION BY RANGE (ts)",
        )
        .unwrap();
        db.execute(
            "CREATE TABLE audit_jan PARTITION OF audit FOR VALUES FROM ('2025-01-01T00:00:00Z') TO ('2025-02-01T00:00:00Z')",
        )
        .unwrap();
        db.execute(
            "CREATE TABLE audit_feb PARTITION OF audit FOR VALUES FROM ('2025-02-01T00:00:00Z') TO ('2025-03-01T00:00:00Z')",
        )
        .unwrap();
        db.execute(
            "INSERT INTO audit VALUES ('2025-01-15T12:00:00Z', 1), ('2025-02-10T00:00:00Z', 2)",
        )
        .unwrap();
        match db
            .execute("EXPLAIN SELECT * FROM audit WHERE ts = '2025-01-15T12:00:00Z'")
            .unwrap()
        {
            QueryResult::Explain(plan) => {
                assert_eq!(plan.scanned_partitions.len(), 1);
                assert_eq!(plan.scanned_partitions[0].partition_name, "audit_jan");
                assert_eq!(plan.pruned_partitions, vec!["audit_feb"]);
            }
            other => panic!("unexpected result: {other:?}"),
        }

        db.execute(
            "CREATE TABLE docs (slug TEXT NOT NULL, id INT NOT NULL, PRIMARY KEY (slug, id)) PARTITION BY RANGE (slug)",
        )
        .unwrap();
        db.execute("CREATE TABLE docs_am PARTITION OF docs FOR VALUES FROM ('a') TO ('n')")
            .unwrap();
        db.execute("CREATE TABLE docs_nz PARTITION OF docs FOR VALUES FROM ('n') TO (MAXVALUE)")
            .unwrap();
        db.execute("INSERT INTO docs VALUES ('alpha', 1), ('zeta', 2)")
            .unwrap();
        assert_eq!(
            db.execute("SELECT slug FROM docs_nz").unwrap(),
            QueryResult::Rows {
                columns: vec!["slug".into()],
                rows: vec![vec![SqlValue::Text("zeta".into())]],
            }
        );

        db.execute(
            "CREATE TABLE regions (code TEXT NOT NULL, id INT NOT NULL, PRIMARY KEY (code, id)) PARTITION BY LIST (code)",
        )
        .unwrap();
        db.execute("CREATE TABLE regions_apac PARTITION OF regions FOR VALUES IN ('sg', 'jp')")
            .unwrap();
        db.execute("CREATE TABLE regions_other PARTITION OF regions DEFAULT")
            .unwrap();
        db.execute("INSERT INTO regions VALUES ('sg', 1), ('us', 2)")
            .unwrap();
        assert_eq!(
            db.execute("SELECT code FROM regions_other").unwrap(),
            QueryResult::Rows {
                columns: vec!["code".into()],
                rows: vec![vec![SqlValue::Text("us".into())]],
            }
        );
    }

    #[test]
    fn default_partition_conflict_and_overlap_rejected() {
        let (_dir, db) = enabled_db();
        db.execute(
            "CREATE TABLE logs (bucket BIGINT NOT NULL, id INT NOT NULL, PRIMARY KEY (bucket, id)) PARTITION BY RANGE (bucket)",
        )
        .unwrap();
        db.execute("CREATE TABLE logs_p1 PARTITION OF logs FOR VALUES FROM (0) TO (10)")
            .unwrap();
        db.execute("CREATE TABLE logs_def PARTITION OF logs DEFAULT")
            .unwrap();
        db.execute("INSERT INTO logs VALUES (15, 1)").unwrap();

        assert!(
            db.execute("CREATE TABLE logs_p2 PARTITION OF logs FOR VALUES FROM (10) TO (20)")
                .is_err()
        );
        assert!(
            db.execute("CREATE TABLE logs_p3 PARTITION OF logs FOR VALUES FROM (20) TO (30)")
                .is_ok()
        );
        assert!(
            db.execute("CREATE TABLE logs_overlap PARTITION OF logs FOR VALUES FROM (5) TO (15)")
                .is_err()
        );
        assert!(
            db.execute("CREATE TABLE logs_def2 PARTITION OF logs DEFAULT")
                .is_err()
        );
        assert!(
            db.execute("CREATE TABLE logs_p1 (id INT PRIMARY KEY)")
                .is_err()
        );
    }

    #[test]
    fn cross_partition_update_swapped_pk_and_duplicate_rollback() {
        let (_dir, db) = enabled_db();
        db.execute(
            "CREATE TABLE items (bucket INT NOT NULL, id INT NOT NULL, label TEXT NOT NULL, PRIMARY KEY (bucket, id)) PARTITION BY RANGE (bucket)",
        )
        .unwrap();
        db.execute("CREATE TABLE items_low PARTITION OF items FOR VALUES FROM (0) TO (10)")
            .unwrap();
        db.execute("CREATE TABLE items_high PARTITION OF items FOR VALUES FROM (10) TO (20)")
            .unwrap();
        db.execute("INSERT INTO items VALUES (1, 10, 'one'), (2, 20, 'two')")
            .unwrap();

        assert_eq!(
            db.execute("UPDATE items SET bucket = 15 WHERE bucket = 1 AND id = 10")
                .unwrap(),
            QueryResult::AffectedRows(1)
        );
        assert_eq!(
            db.execute("SELECT id, label FROM items_low").unwrap(),
            QueryResult::Rows {
                columns: vec!["id".into(), "label".into()],
                rows: vec![vec![SqlValue::Int(20), SqlValue::Text("two".into())]],
            }
        );
        assert_eq!(
            db.execute("SELECT bucket, id, label FROM items_high").unwrap(),
            QueryResult::Rows {
                columns: vec!["bucket".into(), "id".into(), "label".into()],
                rows: vec![vec![
                    SqlValue::Int(15),
                    SqlValue::Int(10),
                    SqlValue::Text("one".into()),
                ]],
            }
        );

        assert!(
            db.execute("INSERT INTO items VALUES (3, 30, 'ok'), (2, 20, 'dup')")
                .is_err()
        );
        assert_eq!(
            db.execute("SELECT id FROM items WHERE bucket = 3").unwrap(),
            QueryResult::Rows {
                columns: vec!["id".into()],
                rows: vec![],
            }
        );

        assert!(db.execute("UPDATE items SET bucket = 15, id = 10").is_err());
        assert_eq!(
            db.execute("SELECT bucket, id, label FROM items ORDER BY id ASC")
                .unwrap(),
            QueryResult::Rows {
                columns: vec!["bucket".into(), "id".into(), "label".into()],
                rows: vec![
                    vec![
                        SqlValue::Int(15),
                        SqlValue::Int(10),
                        SqlValue::Text("one".into()),
                    ],
                    vec![
                        SqlValue::Int(2),
                        SqlValue::Int(20),
                        SqlValue::Text("two".into()),
                    ],
                ],
            }
        );

        db.execute("CREATE TABLE swap_t (id INT PRIMARY KEY, v INT NOT NULL)")
            .unwrap();
        db.execute("INSERT INTO swap_t VALUES (1, 100), (2, 200)")
            .unwrap();
        assert_eq!(
            db.execute("UPDATE swap_t SET id = 3 WHERE id = 1").unwrap(),
            QueryResult::AffectedRows(1)
        );
        assert_eq!(
            db.execute("UPDATE swap_t SET id = 1 WHERE id = 2").unwrap(),
            QueryResult::AffectedRows(1)
        );
        assert_eq!(
            db.execute("UPDATE swap_t SET id = 2 WHERE id = 3").unwrap(),
            QueryResult::AffectedRows(1)
        );
        assert_eq!(
            db.execute("SELECT id, v FROM swap_t ORDER BY id ASC")
                .unwrap(),
            QueryResult::Rows {
                columns: vec!["id".into(), "v".into()],
                rows: vec![
                    vec![SqlValue::Int(1), SqlValue::Int(200)],
                    vec![SqlValue::Int(2), SqlValue::Int(100)],
                ],
            }
        );
    }

    #[test]
    fn drop_table_cascade_and_physical_file_removal() {
        let (_dir, db) = enabled_db();
        db.execute(
            "CREATE TABLE orders (day INT NOT NULL, id INT NOT NULL, PRIMARY KEY (day, id)) PARTITION BY RANGE (day)",
        )
        .unwrap();
        db.execute("CREATE TABLE orders_d1 PARTITION OF orders FOR VALUES FROM (1) TO (2)")
            .unwrap();
        db.execute("CREATE TABLE orders_d2 PARTITION OF orders FOR VALUES FROM (2) TO (3)")
            .unwrap();
        assert_eq!(db.list_partition_files().unwrap().len(), 2);

        assert!(db.execute("DROP TABLE orders").is_err());
        assert_eq!(db.list_partition_files().unwrap().len(), 2);

        assert_eq!(
            db.execute("DROP TABLE orders_d1").unwrap(),
            QueryResult::DdlOk
        );
        assert_eq!(db.list_partition_files().unwrap().len(), 1);

        assert_eq!(
            db.execute("DROP TABLE orders CASCADE").unwrap(),
            QueryResult::DdlOk
        );
        assert!(db.list_partition_files().unwrap().is_empty());
        assert_eq!(
            db.execute("DROP TABLE IF EXISTS orders").unwrap(),
            QueryResult::DdlOk
        );
        assert!(db.execute("DROP TABLE orders").is_err());
    }

    #[test]
    fn reopen_durability_and_verify_all_trees() {
        let dir = tempfile::tempdir().unwrap();
        {
            let db = SqlDatabase::open(dir.path(), SqlConfig { enabled: true }).unwrap();
            db.execute(
                "CREATE TABLE kv (bucket INT NOT NULL, id INT NOT NULL, body TEXT, PRIMARY KEY (bucket, id)) PARTITION BY RANGE (bucket)",
            )
            .unwrap();
            db.execute("CREATE TABLE kv_p0 PARTITION OF kv FOR VALUES FROM (0) TO (100)")
                .unwrap();
            db.execute("INSERT INTO kv VALUES (1, 1, 'hello'), (2, 2, 'world')")
                .unwrap();
            let stats = db.verify_all_trees().unwrap();
            assert!(stats.contains_key(&CATALOG_FILE_ID));
            assert_eq!(stats.len(), 2);
        }

        let reopened = SqlDatabase::open(dir.path(), SqlConfig { enabled: true }).unwrap();
        assert_eq!(
            reopened
                .execute("SELECT id, body FROM kv ORDER BY id ASC")
                .unwrap(),
            QueryResult::Rows {
                columns: vec!["id".into(), "body".into()],
                rows: vec![
                    vec![SqlValue::Int(1), SqlValue::Text("hello".into())],
                    vec![SqlValue::Int(2), SqlValue::Text("world".into())],
                ],
            }
        );
        let stats = reopened.verify_all_trees().unwrap();
        assert_eq!(stats.len(), reopened.live_file_ids().unwrap().len());
        assert_eq!(reopened.list_partition_files().unwrap().len(), 1);
    }

    #[test]
    fn overflow_row_round_trip_through_sql() {
        let dir = tempfile::tempdir().unwrap();
        let big_text = "x".repeat(6000);
        let big_blob = vec![0xABu8; 6100];
        let hex_blob = "AB".repeat(6100);
        {
            let db = SqlDatabase::open(dir.path(), SqlConfig { enabled: true }).unwrap();
            db.execute("CREATE TABLE blobs (id INT PRIMARY KEY, body TEXT NOT NULL, raw BLOB NOT NULL)")
                .unwrap();
            let insert_sql = format!(
                "INSERT INTO blobs VALUES (1, '{big_text}', X'{hex_blob}')"
            );
            assert_eq!(db.execute(&insert_sql).unwrap(), QueryResult::AffectedRows(1));
            let stats = db.verify_all_trees().unwrap();
            let table_file_id = *db
                .live_file_ids()
                .unwrap()
                .iter()
                .find(|&&id| id != CATALOG_FILE_ID)
                .unwrap();
            assert!(stats[&table_file_id].overflow_pages > 0);
        }

        let reopened = SqlDatabase::open(dir.path(), SqlConfig { enabled: true }).unwrap();
        assert_eq!(
            reopened.execute("SELECT body, raw FROM blobs WHERE id = 1").unwrap(),
            QueryResult::Rows {
                columns: vec!["body".into(), "raw".into()],
                rows: vec![vec![SqlValue::Text(big_text), SqlValue::Blob(big_blob)]],
            }
        );
        assert_eq!(
            reopened.execute("DELETE FROM blobs WHERE id = 1").unwrap(),
            QueryResult::AffectedRows(1)
        );
        let stats = reopened.verify_all_trees().unwrap();
        let table_file_id = *reopened
            .live_file_ids()
            .unwrap()
            .iter()
            .find(|&&id| id != CATALOG_FILE_ID)
            .unwrap();
        assert_eq!(stats[&table_file_id].overflow_pages, 0);
    }

    #[test]
    fn create_table_rejects_invalid_keys() {
        let (_dir, db) = enabled_db();
        assert!(db.execute("CREATE TABLE no_pk (id INT)").is_err());
        assert!(db.execute("CREATE TABLE dbl_pk (id DOUBLE PRIMARY KEY)").is_err());
        assert!(
            db.execute(
                "CREATE TABLE nullable_part (id INT PRIMARY KEY, k INT) PARTITION BY RANGE (k)"
            )
            .is_err()
        );
        assert!(
            db.execute(
                "CREATE TABLE part_not_in_pk (id INT PRIMARY KEY, k INT NOT NULL) PARTITION BY RANGE (k)"
            )
            .is_err()
        );
        assert!(
            db.execute(
                "CREATE TABLE dbl_part (id INT NOT NULL, k DOUBLE NOT NULL, PRIMARY KEY (id, k)) PARTITION BY RANGE (k)"
            )
            .is_err()
        );
    }
}
