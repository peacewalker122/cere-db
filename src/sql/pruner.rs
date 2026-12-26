use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::ops::Bound;

use crate::error::DBError;
use crate::sql::parser::{CompareOp, Predicate, RawPartitionBound, RawRangeBoundValue};
use crate::sql::types::{
    IndexDef, KeyCodec, PartitionBound, PartitionInfo, PartitionStrategy, RangeBoundValue, SqlType,
    SqlValue, TableSchema, cmp_values, coerce_literal, eq_values,
};

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ScanAccess {
    PointLookup(Vec<u8>),
    RangeScan {
        start: Bound<Vec<u8>>,
        end: Bound<Vec<u8>>,
    },
    IndexScan {
        index_name: String,
        index_file_id: u64,
        start: Bound<Vec<u8>>,
        end: Bound<Vec<u8>>,
        order_matches: bool,
    },
    FullScan,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PartitionScanPlan {
    pub partition_name: String,
    pub file_id: u64,
    pub access: ScanAccess,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExplainPlan {
    pub table: String,
    pub scanned_partitions: Vec<PartitionScanPlan>,
    pub pruned_partitions: Vec<String>,
}

pub fn bind_partition_bound(
    strategy: &PartitionStrategy,
    col_type: SqlType,
    raw: &RawPartitionBound,
) -> Result<PartitionBound, DBError> {
    if col_type == SqlType::Double {
        return Err(DBError::StorageError(
            "DOUBLE cannot be used as a partition key".to_string(),
        ));
    }
    match (strategy, raw) {
        (_, RawPartitionBound::Default) => Ok(PartitionBound::Default),
        (PartitionStrategy::Range { .. }, RawPartitionBound::Range { from, to }) => {
            let from_bound = coerce_range_bound(from, col_type)?;
            let to_bound = coerce_range_bound(to, col_type)?;
            if cmp_range_bounds(&from_bound, &to_bound) != Ordering::Less {
                return Err(DBError::StorageError(
                    "RANGE partition lower bound must be strictly less than upper bound"
                        .to_string(),
                ));
            }
            Ok(PartitionBound::Range {
                from: from_bound,
                to: to_bound,
            })
        }
        (PartitionStrategy::List { .. }, RawPartitionBound::List { values }) => {
            if values.is_empty() {
                return Err(DBError::StorageError(
                    "LIST partition bound cannot be empty".to_string(),
                ));
            }
            let mut bound_values = Vec::with_capacity(values.len());
            for raw_value in values {
                let value = coerce_literal(raw_value, col_type)?;
                if value.is_null() {
                    return Err(DBError::StorageError(
                        "NULL is not allowed in LIST partition bound".to_string(),
                    ));
                }
                if bound_values.iter().any(|existing| eq_values(existing, &value)) {
                    return Err(DBError::StorageError(
                        "duplicate value in LIST partition bound".to_string(),
                    ));
                }
                bound_values.push(value);
            }
            Ok(PartitionBound::List {
                values: bound_values,
            })
        }
        _ => Err(DBError::StorageError(
            "partition bound does not match parent partition strategy".to_string(),
        )),
    }
}

fn coerce_range_bound(
    raw: &RawRangeBoundValue,
    col_type: SqlType,
) -> Result<RangeBoundValue, DBError> {
    match raw {
        RawRangeBoundValue::MinValue => Ok(RangeBoundValue::MinValue),
        RawRangeBoundValue::MaxValue => Ok(RangeBoundValue::MaxValue),
        RawRangeBoundValue::Expr(lit) => {
            let value = coerce_literal(lit, col_type)?;
            if value.is_null() {
                return Err(DBError::StorageError(
                    "NULL is not allowed in RANGE partition bound".to_string(),
                ));
            }
            Ok(RangeBoundValue::Value(value))
        }
    }
}

fn cmp_range_bounds(a: &RangeBoundValue, b: &RangeBoundValue) -> Ordering {
    match (a, b) {
        (RangeBoundValue::MinValue, RangeBoundValue::MinValue) => Ordering::Equal,
        (RangeBoundValue::MinValue, _) => Ordering::Less,
        (_, RangeBoundValue::MinValue) => Ordering::Greater,
        (RangeBoundValue::MaxValue, RangeBoundValue::MaxValue) => Ordering::Equal,
        (RangeBoundValue::MaxValue, _) => Ordering::Greater,
        (_, RangeBoundValue::MaxValue) => Ordering::Less,
        (RangeBoundValue::Value(va), RangeBoundValue::Value(vb)) => cmp_values(va, vb),
    }
}

fn cmp_bound_to_value(bound: &RangeBoundValue, value: &SqlValue) -> Ordering {
    match bound {
        RangeBoundValue::MinValue => Ordering::Less,
        RangeBoundValue::MaxValue => Ordering::Greater,
        RangeBoundValue::Value(bv) => cmp_values(bv, value),
    }
}

pub fn value_matches_bound(bound: &PartitionBound, value: &SqlValue) -> bool {
    match bound {
        PartitionBound::Default => true,
        PartitionBound::Range { from, to } => {
            if value.is_null() {
                return false;
            }
            cmp_bound_to_value(from, value) != Ordering::Greater
                && cmp_bound_to_value(to, value) == Ordering::Greater
        }
        PartitionBound::List { values } => {
            if value.is_null() {
                return false;
            }
            values.iter().any(|candidate| eq_values(candidate, value))
        }
    }
}

pub fn bounds_overlap(
    strategy: &PartitionStrategy,
    a: &PartitionBound,
    b: &PartitionBound,
) -> bool {
    match (a, b) {
        (PartitionBound::Default, PartitionBound::Default) => true,
        (PartitionBound::Default, _) | (_, PartitionBound::Default) => false,
        (
            PartitionBound::Range {
                from: a_from,
                to: a_to,
            },
            PartitionBound::Range {
                from: b_from,
                to: b_to,
            },
        ) => {
            matches!(strategy, PartitionStrategy::Range { .. })
                && cmp_range_bounds(a_from, b_to) == Ordering::Less
                && cmp_range_bounds(b_from, a_to) == Ordering::Less
        }
        (PartitionBound::List { values: a_vals }, PartitionBound::List { values: b_vals }) => {
            matches!(strategy, PartitionStrategy::List { .. })
                && a_vals
                    .iter()
                    .any(|va| b_vals.iter().any(|vb| eq_values(va, vb)))
        }
        _ => false,
    }
}

pub fn route_value<'a>(
    partitions: &'a [PartitionInfo],
    value: &SqlValue,
) -> Option<&'a PartitionInfo> {
    partitions
        .iter()
        .find(|p| !matches!(p.bound, PartitionBound::Default) && value_matches_bound(&p.bound, value))
        .or_else(|| {
            partitions
                .iter()
                .find(|p| matches!(p.bound, PartitionBound::Default))
        })
}

pub fn validate_predicate(schema: &TableSchema, predicate: &Predicate) -> Result<(), DBError> {
    match predicate {
        Predicate::Compare { column, value, .. } => {
            let col = require_column(schema, column)?;
            let _ = coerce_literal(value, col.data_type)?;
            Ok(())
        }
        Predicate::Between {
            column, low, high, ..
        } => {
            let col = require_column(schema, column)?;
            let _ = coerce_literal(low, col.data_type)?;
            let _ = coerce_literal(high, col.data_type)?;
            Ok(())
        }
        Predicate::InList { column, values, .. } => {
            let col = require_column(schema, column)?;
            for value in values {
                let _ = coerce_literal(value, col.data_type)?;
            }
            Ok(())
        }
        Predicate::IsNull { column, .. } => {
            let _ = require_column(schema, column)?;
            Ok(())
        }
        Predicate::And(left, right) | Predicate::Or(left, right) => {
            validate_predicate(schema, left)?;
            validate_predicate(schema, right)
        }
        Predicate::Not(inner) => validate_predicate(schema, inner),
        Predicate::BoolLiteral(_) => Ok(()),
    }
}

fn require_column<'a>(
    schema: &'a TableSchema,
    name: &str,
) -> Result<&'a crate::sql::types::ColumnDef, DBError> {
    schema
        .column(name)
        .ok_or_else(|| DBError::StorageError(format!("unknown column: {name}")))
}

pub fn eval_predicate(
    schema: &TableSchema,
    row: &[SqlValue],
    predicate: &Predicate,
) -> Result<bool, DBError> {
    if row.len() != schema.columns.len() {
        return Err(DBError::StorageError(format!(
            "row width {} does not match schema column count {}",
            row.len(),
            schema.columns.len()
        )));
    }
    Ok(matches!(eval_3vl(schema, row, predicate)?, Some(true)))
}

fn eval_3vl(
    schema: &TableSchema,
    row: &[SqlValue],
    predicate: &Predicate,
) -> Result<Option<bool>, DBError> {
    match predicate {
        Predicate::BoolLiteral(b) => Ok(Some(*b)),
        Predicate::Not(inner) => Ok(eval_3vl(schema, row, inner)?.map(|v| !v)),
        Predicate::And(left, right) => {
            let l = eval_3vl(schema, row, left)?;
            let r = eval_3vl(schema, row, right)?;
            Ok(match (l, r) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            })
        }
        Predicate::Or(left, right) => {
            let l = eval_3vl(schema, row, left)?;
            let r = eval_3vl(schema, row, right)?;
            Ok(match (l, r) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            })
        }
        Predicate::IsNull { column, negated } => {
            let (idx, _) = require_column_with_index(schema, column)?;
            let is_null = row[idx].is_null();
            Ok(Some(if *negated { !is_null } else { is_null }))
        }
        Predicate::Compare { column, op, value } => {
            let (idx, col) = require_column_with_index(schema, column)?;
            let target = coerce_literal(value, col.data_type)?;
            Ok(eval_compare(&row[idx], *op, &target))
        }
        Predicate::Between {
            column,
            low,
            high,
            negated,
        } => {
            let (idx, col) = require_column_with_index(schema, column)?;
            let low_val = coerce_literal(low, col.data_type)?;
            let high_val = coerce_literal(high, col.data_type)?;
            let ge_low = eval_compare(&row[idx], CompareOp::GtEq, &low_val);
            let le_high = eval_compare(&row[idx], CompareOp::LtEq, &high_val);
            let inside = match (ge_low, le_high) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            };
            Ok(if *negated { inside.map(|v| !v) } else { inside })
        }
        Predicate::InList {
            column,
            values,
            negated,
        } => {
            let (idx, col) = require_column_with_index(schema, column)?;
            let row_val = &row[idx];
            let mut saw_null = false;
            let mut coerced = Vec::with_capacity(values.len());
            for lit in values {
                coerced.push(coerce_literal(lit, col.data_type)?);
            }
            if coerced.is_empty() {
                return Ok(Some(*negated));
            }
            if row_val.is_null() {
                return Ok(None);
            }
            for candidate in &coerced {
                if candidate.is_null() {
                    saw_null = true;
                } else if eq_values(row_val, candidate) {
                    return Ok(Some(!negated));
                }
            }
            if saw_null {
                Ok(None)
            } else {
                Ok(Some(*negated))
            }
        }
    }
}

fn require_column_with_index<'a>(
    schema: &'a TableSchema,
    name: &str,
) -> Result<(usize, &'a crate::sql::types::ColumnDef), DBError> {
    let idx = schema
        .column_index(name)
        .ok_or_else(|| DBError::StorageError(format!("unknown column: {name}")))?;
    Ok((idx, &schema.columns[idx]))
}

fn eval_compare(row_val: &SqlValue, op: CompareOp, target: &SqlValue) -> Option<bool> {
    if row_val.is_null() || target.is_null() {
        return None;
    }
    let ord = cmp_values(row_val, target);
    Some(match op {
        CompareOp::Eq => ord == Ordering::Equal,
        CompareOp::NotEq => ord != Ordering::Equal,
        CompareOp::Lt => ord == Ordering::Less,
        CompareOp::LtEq => ord != Ordering::Greater,
        CompareOp::Gt => ord == Ordering::Greater,
        CompareOp::GtEq => ord != Ordering::Less,
    })
}

pub fn plan_select(
    schema: &TableSchema,
    target_child: Option<&str>,
    filter: Option<&Predicate>,
) -> Result<ExplainPlan, DBError> {
    plan_select_with_order(schema, target_child, filter, &[])
}

pub fn plan_select_with_order(
    schema: &TableSchema,
    target_child: Option<&str>,
    filter: Option<&Predicate>,
    order_by: &[(usize, bool, bool)],
) -> Result<ExplainPlan, DBError> {
    let nnf = match filter {
        Some(pred) => {
            validate_predicate(schema, pred)?;
            Some(to_nnf(schema, pred, false)?)
        }
        None => None,
    };

    let access = match &nnf {
        Some(expr) => extract_pk_access(schema, expr)?,
        None => ScanAccess::FullScan,
    };

    if let Some(child_name) = target_child {
        let child = schema
            .partitions
            .iter()
            .find(|p| p.name == child_name)
            .ok_or_else(|| {
                DBError::StorageError(format!("unknown partition: {child_name}"))
            })?;
        let pruned_partitions = schema
            .partitions
            .iter()
            .filter(|p| p.name != child_name)
            .map(|p| p.name.clone())
            .collect();
        let chosen_access =
            maybe_choose_index_access(schema, child.file_id, access, nnf.as_ref(), order_by)?;
        return Ok(ExplainPlan {
            table: schema.name.clone(),
            scanned_partitions: vec![PartitionScanPlan {
                partition_name: child.name.clone(),
                file_id: child.file_id,
                access: chosen_access,
            }],
            pruned_partitions,
        });
    }

    if schema.partition_strategy.is_none() {
        let file_id = schema.unpartitioned_file_id.ok_or_else(|| {
            DBError::StorageError(format!("table {} has no storage file", schema.name))
        })?;
        let chosen_access =
            maybe_choose_index_access(schema, file_id, access, nnf.as_ref(), order_by)?;
        return Ok(ExplainPlan {
            table: schema.name.clone(),
            scanned_partitions: vec![PartitionScanPlan {
                partition_name: schema.name.clone(),
                file_id,
                access: chosen_access,
            }],
            pruned_partitions: Vec::new(),
        });
    }

    let part_col_name = schema
        .partition_column()
        .ok_or_else(|| DBError::StorageError("missing partition column".to_string()))?;
    let part_col = require_column(schema, part_col_name)?;
    let part_col_type = part_col.data_type;

    let candidate_domain = match &nnf {
        Some(expr) => tighten_domain(expr, part_col_name, part_col_type, &KeyDomain::all()),
        None => KeyDomain::all(),
    };

    let non_default_union = schema
        .partitions
        .iter()
        .filter(|p| !matches!(p.bound, PartitionBound::Default))
        .fold(KeyDomain::empty(), |acc, p| {
            acc.union(&domain_for_bound(&p.bound), part_col_type)
        });

    let mut scanned_partitions = Vec::new();
    let mut pruned_partitions = Vec::new();

    for part in &schema.partitions {
        let part_domain = match &part.bound {
            PartitionBound::Default => KeyDomain::all().subtract(&non_default_union, part_col_type),
            bound => domain_for_bound(bound),
        };
        if candidate_domain
            .intersect(&part_domain, part_col_type)
            .is_empty(part_col_type)
        {
            pruned_partitions.push(part.name.clone());
        } else {
            let chosen_access = maybe_choose_index_access(
                schema,
                part.file_id,
                access.clone(),
                nnf.as_ref(),
                order_by,
            )?;
            scanned_partitions.push(PartitionScanPlan {
                partition_name: part.name.clone(),
                file_id: part.file_id,
                access: chosen_access,
            });
        }
    }

    Ok(ExplainPlan {
        table: schema.name.clone(),
        scanned_partitions,
        pruned_partitions,
    })
}

#[derive(Debug, Clone)]
enum Nnf {
    True,
    False,
    Unknown,
    Compare {
        column: String,
        op: CompareOp,
        value: SqlValue,
    },
    IsNull {
        column: String,
        negated: bool,
    },
    And(Box<Nnf>, Box<Nnf>),
    Or(Box<Nnf>, Box<Nnf>),
}

fn negate_op(op: CompareOp) -> CompareOp {
    match op {
        CompareOp::Eq => CompareOp::NotEq,
        CompareOp::NotEq => CompareOp::Eq,
        CompareOp::Lt => CompareOp::GtEq,
        CompareOp::LtEq => CompareOp::Gt,
        CompareOp::Gt => CompareOp::LtEq,
        CompareOp::GtEq => CompareOp::Lt,
    }
}

fn nnf_and(a: Nnf, b: Nnf) -> Nnf {
    match (a, b) {
        (Nnf::False, _) | (_, Nnf::False) => Nnf::False,
        (Nnf::True, other) | (other, Nnf::True) => other,
        (Nnf::Unknown, Nnf::Unknown) => Nnf::Unknown,
        (left, right) => Nnf::And(Box::new(left), Box::new(right)),
    }
}

fn nnf_or(a: Nnf, b: Nnf) -> Nnf {
    match (a, b) {
        (Nnf::True, _) | (_, Nnf::True) => Nnf::True,
        (Nnf::False, other) | (other, Nnf::False) => other,
        (Nnf::Unknown, Nnf::Unknown) => Nnf::Unknown,
        (left, right) => Nnf::Or(Box::new(left), Box::new(right)),
    }
}

fn to_nnf(schema: &TableSchema, pred: &Predicate, negated: bool) -> Result<Nnf, DBError> {
    match pred {
        Predicate::BoolLiteral(b) => Ok(if *b ^ negated { Nnf::True } else { Nnf::False }),
        Predicate::Not(inner) => to_nnf(schema, inner, !negated),
        Predicate::And(left, right) => {
            let l = to_nnf(schema, left, negated)?;
            let r = to_nnf(schema, right, negated)?;
            Ok(if negated { nnf_or(l, r) } else { nnf_and(l, r) })
        }
        Predicate::Or(left, right) => {
            let l = to_nnf(schema, left, negated)?;
            let r = to_nnf(schema, right, negated)?;
            Ok(if negated { nnf_and(l, r) } else { nnf_or(l, r) })
        }
        Predicate::IsNull {
            column,
            negated: is_not_null,
        } => Ok(Nnf::IsNull {
            column: column.clone(),
            negated: *is_not_null ^ negated,
        }),
        Predicate::Compare { column, op, value } => {
            let col = require_column(schema, column)?;
            let val = coerce_literal(value, col.data_type)?;
            if val.is_null() {
                return Ok(Nnf::Unknown);
            }
            Ok(Nnf::Compare {
                column: column.clone(),
                op: if negated { negate_op(*op) } else { *op },
                value: val,
            })
        }
        Predicate::Between {
            column,
            low,
            high,
            negated: is_not_between,
        } => {
            let col = require_column(schema, column)?;
            let low_val = coerce_literal(low, col.data_type)?;
            let high_val = coerce_literal(high, col.data_type)?;
            let eff_neg = *is_not_between ^ negated;
            let l = if low_val.is_null() {
                Nnf::Unknown
            } else {
                Nnf::Compare {
                    column: column.clone(),
                    op: if eff_neg {
                        CompareOp::Lt
                    } else {
                        CompareOp::GtEq
                    },
                    value: low_val,
                }
            };
            let r = if high_val.is_null() {
                Nnf::Unknown
            } else {
                Nnf::Compare {
                    column: column.clone(),
                    op: if eff_neg {
                        CompareOp::Gt
                    } else {
                        CompareOp::LtEq
                    },
                    value: high_val,
                }
            };
            Ok(if eff_neg { nnf_or(l, r) } else { nnf_and(l, r) })
        }
        Predicate::InList {
            column,
            values,
            negated: is_not_in,
        } => {
            let col = require_column(schema, column)?;
            let eff_neg = *is_not_in ^ negated;
            let mut acc = if eff_neg { Nnf::True } else { Nnf::False };
            for lit in values {
                let val = coerce_literal(lit, col.data_type)?;
                let atom = if val.is_null() {
                    Nnf::Unknown
                } else {
                    Nnf::Compare {
                        column: column.clone(),
                        op: if eff_neg {
                            CompareOp::NotEq
                        } else {
                            CompareOp::Eq
                        },
                        value: val,
                    }
                };
                acc = if eff_neg {
                    nnf_and(acc, atom)
                } else {
                    nnf_or(acc, atom)
                };
            }
            Ok(acc)
        }
    }
}

#[derive(Debug, Clone)]
struct ValueInterval {
    start: Bound<SqlValue>,
    end: Bound<SqlValue>,
}

impl ValueInterval {
    fn all() -> Self {
        Self {
            start: Bound::Unbounded,
            end: Bound::Unbounded,
        }
    }

    fn point(value: SqlValue) -> Self {
        Self {
            start: Bound::Included(value.clone()),
            end: Bound::Included(value),
        }
    }

    fn is_empty(&self, col_type: SqlType) -> bool {
        match (&self.start, &self.end) {
            (Bound::Unbounded, _) | (_, Bound::Unbounded) => false,
            (Bound::Included(s), Bound::Included(e)) => cmp_values(s, e) == Ordering::Greater,
            (Bound::Included(s), Bound::Excluded(e)) | (Bound::Excluded(s), Bound::Included(e)) => {
                cmp_values(s, e) != Ordering::Less
            }
            (Bound::Excluded(s), Bound::Excluded(e)) => {
                if cmp_values(s, e) != Ordering::Less {
                    return true;
                }
                are_adjacent_discrete(col_type, s, e)
            }
        }
    }

    fn intersect(&self, other: &Self, col_type: SqlType) -> Option<Self> {
        let start = max_lower_bound(&self.start, &other.start);
        let end = min_upper_bound(&self.end, &other.end);
        let candidate = Self { start, end };
        if candidate.is_empty(col_type) {
            None
        } else {
            Some(candidate)
        }
    }

    fn overlaps_or_touches(&self, other: &Self, col_type: SqlType) -> bool {
        if self.intersect(other, col_type).is_some() {
            return true;
        }
        bounds_touch(&self.end, &other.start, col_type)
            || bounds_touch(&other.end, &self.start, col_type)
    }

    fn merge(&self, other: &Self) -> Self {
        Self {
            start: min_lower_bound(&self.start, &other.start),
            end: max_upper_bound(&self.end, &other.end),
        }
    }

    fn subtract(&self, cut: &Self, col_type: SqlType) -> Vec<Self> {
        if self.intersect(cut, col_type).is_none() {
            return vec![self.clone()];
        }
        let mut out = Vec::new();
        if let Some(left_end) = invert_lower_bound(&cut.start) {
            let left = Self {
                start: self.start.clone(),
                end: left_end,
            };
            if !left.is_empty(col_type) {
                out.push(left);
            }
        }
        if let Some(right_start) = invert_upper_bound(&cut.end) {
            let right = Self {
                start: right_start,
                end: self.end.clone(),
            };
            if !right.is_empty(col_type) {
                out.push(right);
            }
        }
        out
    }
}

fn are_adjacent_discrete(col_type: SqlType, lower: &SqlValue, upper: &SqlValue) -> bool {
    match (col_type, lower, upper) {
        (SqlType::Int, SqlValue::Int(a), SqlValue::Int(b)) => a.checked_add(1) == Some(*b),
        (SqlType::BigInt, SqlValue::BigInt(a), SqlValue::BigInt(b)) => {
            a.checked_add(1) == Some(*b)
        }
        (SqlType::Timestamp, SqlValue::Timestamp(a), SqlValue::Timestamp(b)) => {
            a.checked_add(1) == Some(*b)
        }
        (SqlType::Boolean, SqlValue::Boolean(false), SqlValue::Boolean(true)) => true,
        _ => false,
    }
}

fn bounds_touch(left_end: &Bound<SqlValue>, right_start: &Bound<SqlValue>, col_type: SqlType) -> bool {
    match (left_end, right_start) {
        (Bound::Included(a), Bound::Excluded(b)) | (Bound::Excluded(a), Bound::Included(b)) => {
            cmp_values(a, b) == Ordering::Equal
        }
        (Bound::Included(a), Bound::Included(b)) => {
            cmp_values(a, b) == Ordering::Equal || are_adjacent_discrete(col_type, a, b)
        }
        _ => false,
    }
}

fn invert_lower_bound(bound: &Bound<SqlValue>) -> Option<Bound<SqlValue>> {
    match bound {
        Bound::Unbounded => None,
        Bound::Included(v) => Some(Bound::Excluded(v.clone())),
        Bound::Excluded(v) => Some(Bound::Included(v.clone())),
    }
}

fn invert_upper_bound(bound: &Bound<SqlValue>) -> Option<Bound<SqlValue>> {
    match bound {
        Bound::Unbounded => None,
        Bound::Included(v) => Some(Bound::Excluded(v.clone())),
        Bound::Excluded(v) => Some(Bound::Included(v.clone())),
    }
}

fn max_lower_bound(a: &Bound<SqlValue>, b: &Bound<SqlValue>) -> Bound<SqlValue> {
    match (a, b) {
        (Bound::Unbounded, other) | (other, Bound::Unbounded) => other.clone(),
        (Bound::Included(va), Bound::Included(vb)) => {
            if cmp_values(va, vb) == Ordering::Less {
                b.clone()
            } else {
                a.clone()
            }
        }
        (Bound::Excluded(va), Bound::Excluded(vb)) => {
            if cmp_values(va, vb) == Ordering::Less {
                b.clone()
            } else {
                a.clone()
            }
        }
        (Bound::Included(va), Bound::Excluded(vb)) => {
            if cmp_values(va, vb) == Ordering::Greater {
                a.clone()
            } else {
                b.clone()
            }
        }
        (Bound::Excluded(va), Bound::Included(vb)) => {
            if cmp_values(va, vb) == Ordering::Less {
                b.clone()
            } else {
                a.clone()
            }
        }
    }
}

fn min_lower_bound(a: &Bound<SqlValue>, b: &Bound<SqlValue>) -> Bound<SqlValue> {
    match (a, b) {
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => Bound::Unbounded,
        (Bound::Included(va), Bound::Included(vb)) => {
            if cmp_values(va, vb) == Ordering::Greater {
                b.clone()
            } else {
                a.clone()
            }
        }
        (Bound::Excluded(va), Bound::Excluded(vb)) => {
            if cmp_values(va, vb) == Ordering::Greater {
                b.clone()
            } else {
                a.clone()
            }
        }
        (Bound::Included(va), Bound::Excluded(vb)) => {
            if cmp_values(va, vb) == Ordering::Greater {
                b.clone()
            } else {
                a.clone()
            }
        }
        (Bound::Excluded(va), Bound::Included(vb)) => {
            if cmp_values(va, vb) == Ordering::Less {
                a.clone()
            } else {
                b.clone()
            }
        }
    }
}

fn min_upper_bound(a: &Bound<SqlValue>, b: &Bound<SqlValue>) -> Bound<SqlValue> {
    match (a, b) {
        (Bound::Unbounded, other) | (other, Bound::Unbounded) => other.clone(),
        (Bound::Included(va), Bound::Included(vb)) => {
            if cmp_values(va, vb) == Ordering::Greater {
                b.clone()
            } else {
                a.clone()
            }
        }
        (Bound::Excluded(va), Bound::Excluded(vb)) => {
            if cmp_values(va, vb) == Ordering::Greater {
                b.clone()
            } else {
                a.clone()
            }
        }
        (Bound::Included(va), Bound::Excluded(vb)) => {
            if cmp_values(va, vb) == Ordering::Less {
                a.clone()
            } else {
                b.clone()
            }
        }
        (Bound::Excluded(va), Bound::Included(vb)) => {
            if cmp_values(va, vb) == Ordering::Greater {
                b.clone()
            } else {
                a.clone()
            }
        }
    }
}

fn max_upper_bound(a: &Bound<SqlValue>, b: &Bound<SqlValue>) -> Bound<SqlValue> {
    match (a, b) {
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => Bound::Unbounded,
        (Bound::Included(va), Bound::Included(vb)) => {
            if cmp_values(va, vb) == Ordering::Less {
                b.clone()
            } else {
                a.clone()
            }
        }
        (Bound::Excluded(va), Bound::Excluded(vb)) => {
            if cmp_values(va, vb) == Ordering::Less {
                b.clone()
            } else {
                a.clone()
            }
        }
        (Bound::Included(va), Bound::Excluded(vb)) => {
            if cmp_values(va, vb) == Ordering::Less {
                b.clone()
            } else {
                a.clone()
            }
        }
        (Bound::Excluded(va), Bound::Included(vb)) => {
            if cmp_values(va, vb) == Ordering::Greater {
                a.clone()
            } else {
                b.clone()
            }
        }
    }
}

#[derive(Debug, Clone)]
struct KeyDomain {
    allow_null: bool,
    intervals: Vec<ValueInterval>,
}

impl KeyDomain {
    fn all() -> Self {
        Self {
            allow_null: true,
            intervals: vec![ValueInterval::all()],
        }
    }

    fn empty() -> Self {
        Self {
            allow_null: false,
            intervals: Vec::new(),
        }
    }

    fn is_empty(&self, col_type: SqlType) -> bool {
        !self.allow_null && self.intervals.iter().all(|iv| iv.is_empty(col_type))
    }

    fn normalize(mut self, col_type: SqlType) -> Self {
        self.intervals.retain(|iv| !iv.is_empty(col_type));
        self.intervals.sort_by(|a, b| match (&a.start, &b.start) {
            (Bound::Unbounded, Bound::Unbounded) => Ordering::Equal,
            (Bound::Unbounded, _) => Ordering::Less,
            (_, Bound::Unbounded) => Ordering::Greater,
            (Bound::Included(va), Bound::Included(vb))
            | (Bound::Excluded(va), Bound::Excluded(vb)) => cmp_values(va, vb),
            (Bound::Included(va), Bound::Excluded(vb)) => cmp_values(va, vb).then(Ordering::Less),
            (Bound::Excluded(va), Bound::Included(vb)) => {
                cmp_values(va, vb).then(Ordering::Greater)
            }
        });
        let mut merged: Vec<ValueInterval> = Vec::with_capacity(self.intervals.len());
        for iv in self.intervals {
            if let Some(last) = merged.last_mut()
                && last.overlaps_or_touches(&iv, col_type)
            {
                *last = last.merge(&iv);
            } else {
                merged.push(iv);
            }
        }
        self.intervals = merged;
        self
    }

    fn intersect(&self, other: &Self, col_type: SqlType) -> Self {
        let mut intervals = Vec::new();
        for a in &self.intervals {
            for b in &other.intervals {
                if let Some(iv) = a.intersect(b, col_type) {
                    intervals.push(iv);
                }
            }
        }
        Self {
            allow_null: self.allow_null && other.allow_null,
            intervals,
        }
        .normalize(col_type)
    }

    fn union(&self, other: &Self, col_type: SqlType) -> Self {
        let mut intervals = Vec::with_capacity(self.intervals.len() + other.intervals.len());
        intervals.extend(self.intervals.iter().cloned());
        intervals.extend(other.intervals.iter().cloned());
        Self {
            allow_null: self.allow_null || other.allow_null,
            intervals,
        }
        .normalize(col_type)
    }

    fn subtract(&self, other: &Self, col_type: SqlType) -> Self {
        let mut intervals = self.intervals.clone();
        for cut in &other.intervals {
            let mut next = Vec::new();
            for iv in intervals {
                next.extend(iv.subtract(cut, col_type));
            }
            intervals = next;
        }
        Self {
            allow_null: self.allow_null && !other.allow_null,
            intervals,
        }
        .normalize(col_type)
    }
}

fn domain_for_bound(bound: &PartitionBound) -> KeyDomain {
    match bound {
        PartitionBound::Default => KeyDomain::all(),
        PartitionBound::Range { from, to } => {
            let start = match from {
                RangeBoundValue::MinValue => Bound::Unbounded,
                RangeBoundValue::MaxValue => {
                    return KeyDomain::empty();
                }
                RangeBoundValue::Value(v) => Bound::Included(v.clone()),
            };
            let end = match to {
                RangeBoundValue::MinValue => {
                    return KeyDomain::empty();
                }
                RangeBoundValue::MaxValue => Bound::Unbounded,
                RangeBoundValue::Value(v) => Bound::Excluded(v.clone()),
            };
            KeyDomain {
                allow_null: false,
                intervals: vec![ValueInterval { start, end }],
            }
        }
        PartitionBound::List { values } => KeyDomain {
            allow_null: false,
            intervals: values.iter().cloned().map(ValueInterval::point).collect(),
        },
    }
}

fn domain_for_compare(op: CompareOp, value: &SqlValue) -> KeyDomain {
    let intervals = match op {
        CompareOp::Eq => vec![ValueInterval::point(value.clone())],
        CompareOp::NotEq => vec![
            ValueInterval {
                start: Bound::Unbounded,
                end: Bound::Excluded(value.clone()),
            },
            ValueInterval {
                start: Bound::Excluded(value.clone()),
                end: Bound::Unbounded,
            },
        ],
        CompareOp::Lt => vec![ValueInterval {
            start: Bound::Unbounded,
            end: Bound::Excluded(value.clone()),
        }],
        CompareOp::LtEq => vec![ValueInterval {
            start: Bound::Unbounded,
            end: Bound::Included(value.clone()),
        }],
        CompareOp::Gt => vec![ValueInterval {
            start: Bound::Excluded(value.clone()),
            end: Bound::Unbounded,
        }],
        CompareOp::GtEq => vec![ValueInterval {
            start: Bound::Included(value.clone()),
            end: Bound::Unbounded,
        }],
    };
    KeyDomain {
        allow_null: false,
        intervals,
    }
}

fn tighten_domain(nnf: &Nnf, part_col: &str, col_type: SqlType, current: &KeyDomain) -> KeyDomain {
    match nnf {
        Nnf::True => current.clone(),
        Nnf::False | Nnf::Unknown => KeyDomain::empty(),
        Nnf::IsNull { column, negated } => {
            if column != part_col {
                return current.clone();
            }
            if *negated {
                KeyDomain {
                    allow_null: false,
                    intervals: current.intervals.clone(),
                }
            } else {
                KeyDomain {
                    allow_null: current.allow_null,
                    intervals: Vec::new(),
                }
            }
        }
        Nnf::Compare { column, op, value } => {
            if column != part_col {
                return current.clone();
            }
            current.intersect(&domain_for_compare(*op, value), col_type)
        }
        Nnf::And(left, right) => {
            let narrowed = tighten_domain(left, part_col, col_type, current);
            tighten_domain(right, part_col, col_type, &narrowed)
        }
        Nnf::Or(left, right) => {
            let l = tighten_domain(left, part_col, col_type, current);
            let r = tighten_domain(right, part_col, col_type, current);
            l.union(&r, col_type)
        }
    }
}

#[derive(Default)]
struct ColumnKeyBounds {
    eq: Option<SqlValue>,
    lower: Option<Bound<SqlValue>>,
    upper: Option<Bound<SqlValue>>,
    conflicting_eq: bool,
}

fn collect_top_level_bounds<'a>(
    nnf: &'a Nnf,
    out: &mut BTreeMap<&'a str, ColumnKeyBounds>,
) {
    match nnf {
        Nnf::And(left, right) => {
            collect_top_level_bounds(left, out);
            collect_top_level_bounds(right, out);
        }
        Nnf::Compare { column, op, value } => {
            let entry = out.entry(column.as_str()).or_default();
            match op {
                CompareOp::Eq => {
                    if let Some(existing) = &entry.eq {
                        if !eq_values(existing, value) {
                            entry.conflicting_eq = true;
                        }
                    } else {
                        entry.eq = Some(value.clone());
                    }
                }
                CompareOp::Lt => {
                    let bound = Bound::Excluded(value.clone());
                    entry.upper = Some(match &entry.upper {
                        Some(existing) => min_upper_bound(existing, &bound),
                        None => bound,
                    });
                }
                CompareOp::LtEq => {
                    let bound = Bound::Included(value.clone());
                    entry.upper = Some(match &entry.upper {
                        Some(existing) => min_upper_bound(existing, &bound),
                        None => bound,
                    });
                }
                CompareOp::Gt => {
                    let bound = Bound::Excluded(value.clone());
                    entry.lower = Some(match &entry.lower {
                        Some(existing) => max_lower_bound(existing, &bound),
                        None => bound,
                    });
                }
                CompareOp::GtEq => {
                    let bound = Bound::Included(value.clone());
                    entry.lower = Some(match &entry.lower {
                        Some(existing) => max_lower_bound(existing, &bound),
                        None => bound,
                    });
                }
                CompareOp::NotEq => {}
            }
        }
        _ => {}
    }
}

fn extract_pk_access(schema: &TableSchema, nnf: &Nnf) -> Result<ScanAccess, DBError> {
    if schema.primary_key.is_empty() {
        return Ok(ScanAccess::FullScan);
    }
    let mut bounds_by_col = BTreeMap::new();
    collect_top_level_bounds(nnf, &mut bounds_by_col);

    let mut eq_values = Vec::new();
    for pk_col in &schema.primary_key {
        let Some(col_def) = schema.column(pk_col) else {
            return Ok(ScanAccess::FullScan);
        };
        if col_def.data_type == SqlType::Double {
            break;
        }
        match bounds_by_col.get(pk_col.as_str()) {
            Some(cb) if !cb.conflicting_eq => {
                if let Some(eq_val) = &cb.eq {
                    eq_values.push(eq_val.clone());
                } else {
                    break;
                }
            }
            _ => break,
        }
    }

    if eq_values.len() == schema.primary_key.len() {
        return Ok(ScanAccess::PointLookup(KeyCodec::encode_key(&eq_values)?));
    }

    let eq_len = eq_values.len();
    let next_col_name = &schema.primary_key[eq_len];
    let next_col_is_last = eq_len + 1 == schema.primary_key.len();
    let next_col_type = schema
        .column(next_col_name)
        .map(|c| c.data_type)
        .unwrap_or(SqlType::Double);
    let next_bounds = if next_col_type == SqlType::Double {
        None
    } else {
        bounds_by_col.get(next_col_name.as_str())
    };
    let next_lower = next_bounds.and_then(|cb| cb.lower.as_ref());
    let next_upper = next_bounds.and_then(|cb| cb.upper.as_ref());

    if eq_len == 0 && next_lower.is_none() && next_upper.is_none() {
        return Ok(ScanAccess::FullScan);
    }

    let prefix_bytes = if eq_len == 0 {
        Vec::new()
    } else {
        KeyCodec::encode_key(&eq_values)?
    };

    let start = match next_lower {
        None => {
            if eq_len == 0 {
                Bound::Unbounded
            } else {
                Bound::Included(prefix_bytes.clone())
            }
        }
        Some(Bound::Included(val)) => {
            let mut key_vals = eq_values.clone();
            key_vals.push(val.clone());
            Bound::Included(KeyCodec::encode_key(&key_vals)?)
        }
        Some(Bound::Excluded(val)) => {
            let mut key_vals = eq_values.clone();
            key_vals.push(val.clone());
            let encoded = KeyCodec::encode_key(&key_vals)?;
            if next_col_is_last {
                Bound::Excluded(encoded)
            } else if let Some(upper) = KeyCodec::encode_prefix_upper_bound(&encoded) {
                Bound::Included(upper)
            } else {
                Bound::Included(encoded)
            }
        }
        Some(Bound::Unbounded) => {
            if eq_len == 0 {
                Bound::Unbounded
            } else {
                Bound::Included(prefix_bytes.clone())
            }
        }
    };

    let end = match next_upper {
        None => {
            if eq_len == 0 {
                Bound::Unbounded
            } else {
                match KeyCodec::encode_prefix_upper_bound(&prefix_bytes) {
                    Some(upper) => Bound::Excluded(upper),
                    None => Bound::Unbounded,
                }
            }
        }
        Some(Bound::Excluded(val)) => {
            let mut key_vals = eq_values.clone();
            key_vals.push(val.clone());
            Bound::Excluded(KeyCodec::encode_key(&key_vals)?)
        }
        Some(Bound::Included(val)) => {
            let mut key_vals = eq_values.clone();
            key_vals.push(val.clone());
            let encoded = KeyCodec::encode_key(&key_vals)?;
            if next_col_is_last {
                Bound::Included(encoded)
            } else if let Some(upper) = KeyCodec::encode_prefix_upper_bound(&encoded) {
                Bound::Excluded(upper)
            } else {
                Bound::Unbounded
            }
        }
        Some(Bound::Unbounded) => {
            if eq_len == 0 {
                Bound::Unbounded
            } else {
                match KeyCodec::encode_prefix_upper_bound(&prefix_bytes) {
                    Some(upper) => Bound::Excluded(upper),
                    None => Bound::Unbounded,
                }
            }
        }
    };

    if !byte_bounds_ordered(&start, &end) {
        return Ok(ScanAccess::FullScan);
    }

    Ok(ScanAccess::RangeScan { start, end })
}

fn byte_bounds_ordered(start: &Bound<Vec<u8>>, end: &Bound<Vec<u8>>) -> bool {
    match (start, end) {
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => true,
        (Bound::Included(s), Bound::Included(e))
        | (Bound::Included(s), Bound::Excluded(e))
        | (Bound::Excluded(s), Bound::Included(e)) => s <= e,
        (Bound::Excluded(s), Bound::Excluded(e)) => s < e,
    }
}

fn maybe_choose_index_access(
    schema: &TableSchema,
    data_file_id: u64,
    pk_access: ScanAccess,
    nnf: Option<&Nnf>,
    order_by: &[(usize, bool, bool)],
) -> Result<ScanAccess, DBError> {
    if matches!(pk_access, ScanAccess::PointLookup(_)) || schema.indexes.is_empty() {
        return Ok(pk_access);
    }
    let Some(expr) = nnf else {
        return Ok(pk_access);
    };
    let mut bounds_by_col = BTreeMap::new();
    collect_top_level_bounds(expr, &mut bounds_by_col);
    let mut conjuncts = Vec::new();
    collect_and_conjuncts(expr, &mut conjuncts);

    let (pk_matched_cols, pk_order_matches) = match &pk_access {
        ScanAccess::FullScan => (0, false),
        ScanAccess::RangeScan { .. } => {
            count_key_matches(schema, &schema.primary_key, &bounds_by_col, order_by)
        }
        ScanAccess::PointLookup(_) | ScanAccess::IndexScan { .. } => return Ok(pk_access),
    };

    let mut best: Option<(usize, bool, ScanAccess)> = None;
    for index in &schema.indexes {
        let Some(&index_file_id) = index.partition_files.get(&data_file_id) else {
            continue;
        };
        let Some((matched_cols, order_matches, candidate)) = plan_index_candidate(
            schema,
            index,
            index_file_id,
            &bounds_by_col,
            &conjuncts,
            order_by,
        )?
        else {
            continue;
        };
        let beats_pk = matched_cols > pk_matched_cols
            || (matched_cols == pk_matched_cols && order_matches && !pk_order_matches);
        if !beats_pk {
            continue;
        }
        let replace = match &best {
            None => true,
            Some((best_matched, best_order, _)) => {
                matched_cols > *best_matched
                    || (matched_cols == *best_matched && order_matches && !*best_order)
            }
        };
        if replace {
            best = Some((matched_cols, order_matches, candidate));
        }
    }

    Ok(best.map(|(_, _, access)| access).unwrap_or(pk_access))
}

fn count_key_matches(
    schema: &TableSchema,
    key_cols: &[String],
    bounds_by_col: &BTreeMap<&str, ColumnKeyBounds>,
    order_by: &[(usize, bool, bool)],
) -> (usize, bool) {
    let mut eq_len = 0usize;
    for col_name in key_cols {
        let Some(col_def) = schema.column(col_name) else {
            break;
        };
        if col_def.data_type == SqlType::Double {
            break;
        }
        match bounds_by_col.get(col_name.as_str()) {
            Some(cb) if !cb.conflicting_eq && cb.eq.is_some() => eq_len += 1,
            _ => break,
        }
    }
    let has_next_range = key_cols
        .get(eq_len)
        .and_then(|next_col| {
            let col_def = schema.column(next_col)?;
            if col_def.data_type == SqlType::Double {
                return None;
            }
            bounds_by_col.get(next_col.as_str())
        })
        .map(|cb| cb.lower.is_some() || cb.upper.is_some())
        .unwrap_or(false);
    let order_matches = !order_by.is_empty()
        && order_by.len() <= key_cols.len().saturating_sub(eq_len)
        && order_by.iter().enumerate().all(|(offset, &(col_idx, asc, _))| {
            asc && schema
                .columns
                .get(col_idx)
                .map(|c| c.name.as_str() == key_cols[eq_len + offset].as_str())
                .unwrap_or(false)
        });
    (eq_len + usize::from(has_next_range), order_matches)
}

fn collect_and_conjuncts<'a>(nnf: &'a Nnf, out: &mut Vec<&'a Nnf>) {
    match nnf {
        Nnf::And(left, right) => {
            collect_and_conjuncts(left, out);
            collect_and_conjuncts(right, out);
        }
        other => out.push(other),
    }
}

fn match_gt_compare<'a>(nnf: &'a Nnf, target_col: &str) -> Option<&'a SqlValue> {
    match nnf {
        Nnf::Compare {
            column,
            op: CompareOp::Gt,
            value,
        } if column == target_col => Some(value),
        _ => None,
    }
}

fn match_eq_and_gt<'a>(nnf: &'a Nnf, col1: &str, col2: &str) -> Option<(&'a SqlValue, &'a SqlValue)> {
    let Nnf::And(left, right) = nnf else {
        return None;
    };
    let check_pair = |eq_side: &'a Nnf, gt_side: &'a Nnf| -> Option<(&'a SqlValue, &'a SqlValue)> {
        let Nnf::Compare {
            column: c1,
            op: CompareOp::Eq,
            value: v1,
        } = eq_side
        else {
            return None;
        };
        let Nnf::Compare {
            column: c2,
            op: CompareOp::Gt,
            value: v2,
        } = gt_side
        else {
            return None;
        };
        if c1 == col1 && c2 == col2 {
            Some((v1, v2))
        } else {
            None
        }
    };
    check_pair(left, right).or_else(|| check_pair(right, left))
}

fn extract_keyset_cursor(
    conjuncts: &[&Nnf],
    col1: &str,
    col2: &str,
) -> Option<(SqlValue, SqlValue)> {
    for conjunct in conjuncts {
        let Nnf::Or(left, right) = conjunct else {
            continue;
        };
        if let (Some(gt1), Some((eq1, gt2))) =
            (match_gt_compare(left, col1), match_eq_and_gt(right, col1, col2))
            && eq_values(gt1, eq1)
        {
            return Some((gt1.clone(), gt2.clone()));
        }
        if let (Some(gt1), Some((eq1, gt2))) =
            (match_gt_compare(right, col1), match_eq_and_gt(left, col1, col2))
            && eq_values(gt1, eq1)
        {
            return Some((gt1.clone(), gt2.clone()));
        }
    }
    None
}

fn plan_index_candidate(
    schema: &TableSchema,
    index: &IndexDef,
    index_file_id: u64,
    bounds_by_col: &BTreeMap<&str, ColumnKeyBounds>,
    conjuncts: &[&Nnf],
    order_by: &[(usize, bool, bool)],
) -> Result<Option<(usize, bool, ScanAccess)>, DBError> {
    if index.columns.is_empty() {
        return Ok(None);
    }

    let mut eq_values = Vec::new();
    for col_name in &index.columns {
        let Some(col_def) = schema.column(col_name) else {
            return Ok(None);
        };
        if col_def.data_type == SqlType::Double {
            break;
        }
        match bounds_by_col.get(col_name.as_str()) {
            Some(cb) if !cb.conflicting_eq => {
                if let Some(eq_val) = &cb.eq {
                    eq_values.push(eq_val.clone());
                } else {
                    break;
                }
            }
            _ => break,
        }
    }

    let eq_len = eq_values.len();
    let order_matches = !order_by.is_empty()
        && order_by.len() <= index.columns.len().saturating_sub(eq_len)
        && order_by.iter().enumerate().all(|(offset, &(col_idx, asc, _))| {
            asc && schema
                .columns
                .get(col_idx)
                .map(|c| c.name.as_str() == index.columns[eq_len + offset].as_str())
                .unwrap_or(false)
        });

    let prefix_bytes = if eq_len == 0 {
        Vec::new()
    } else {
        KeyCodec::encode_nullable_key(&eq_values)?
    };
    let prefix_end = if eq_len == 0 {
        Bound::Unbounded
    } else {
        match KeyCodec::encode_prefix_upper_bound(&prefix_bytes) {
            Some(upper) => Bound::Excluded(upper),
            None => Bound::Unbounded,
        }
    };

    if eq_len + 1 < index.columns.len() {
        let col1 = &index.columns[eq_len];
        let col2 = &index.columns[eq_len + 1];
        let col1_ok = schema
            .column(col1)
            .map(|c| c.data_type != SqlType::Double)
            .unwrap_or(false);
        let col2_ok = schema
            .column(col2)
            .map(|c| c.data_type != SqlType::Double)
            .unwrap_or(false);
        if col1_ok && col2_ok
            && let Some((v1, v2)) = extract_keyset_cursor(conjuncts, col1, col2)
        {
            let mut cursor_vals = eq_values.clone();
            cursor_vals.push(v1);
            cursor_vals.push(v2);
            let cursor_bytes = KeyCodec::encode_nullable_key(&cursor_vals)?;
            let start = match KeyCodec::encode_prefix_upper_bound(&cursor_bytes) {
                Some(upper) => Bound::Included(upper),
                None => Bound::Excluded(cursor_bytes),
            };
            if byte_bounds_ordered(&start, &prefix_end) {
                return Ok(Some((
                    eq_len + 2,
                    order_matches,
                    ScanAccess::IndexScan {
                        index_name: index.name.clone(),
                        index_file_id,
                        start,
                        end: prefix_end,
                        order_matches,
                    },
                )));
            }
        }
    }

    let next_bounds = if eq_len < index.columns.len() {
        let next_col = &index.columns[eq_len];
        let next_ok = schema
            .column(next_col)
            .map(|c| c.data_type != SqlType::Double)
            .unwrap_or(false);
        if next_ok {
            bounds_by_col.get(next_col.as_str())
        } else {
            None
        }
    } else {
        None
    };

    let next_lower = next_bounds.and_then(|cb| cb.lower.as_ref());
    let next_upper = next_bounds.and_then(|cb| cb.upper.as_ref());
    let matched_cols = eq_len + usize::from(next_lower.is_some() || next_upper.is_some());
    if matched_cols == 0 {
        return Ok(None);
    }

    let start = match next_lower {
        None | Some(Bound::Unbounded) => {
            if eq_len == 0 {
                Bound::Unbounded
            } else {
                Bound::Included(prefix_bytes.clone())
            }
        }
        Some(Bound::Included(val)) => {
            let mut key_vals = eq_values.clone();
            key_vals.push(val.clone());
            Bound::Included(KeyCodec::encode_nullable_key(&key_vals)?)
        }
        Some(Bound::Excluded(val)) => {
            let mut key_vals = eq_values.clone();
            key_vals.push(val.clone());
            let encoded = KeyCodec::encode_nullable_key(&key_vals)?;
            match KeyCodec::encode_prefix_upper_bound(&encoded) {
                Some(upper) => Bound::Included(upper),
                None => Bound::Excluded(encoded),
            }
        }
    };

    let end = match next_upper {
        None | Some(Bound::Unbounded) => prefix_end,
        Some(Bound::Excluded(val)) => {
            let mut key_vals = eq_values;
            key_vals.push(val.clone());
            Bound::Excluded(KeyCodec::encode_nullable_key(&key_vals)?)
        }
        Some(Bound::Included(val)) => {
            let mut key_vals = eq_values;
            key_vals.push(val.clone());
            let encoded = KeyCodec::encode_nullable_key(&key_vals)?;
            match KeyCodec::encode_prefix_upper_bound(&encoded) {
                Some(upper) => Bound::Excluded(upper),
                None => Bound::Unbounded,
            }
        }
    };

    if !byte_bounds_ordered(&start, &end) {
        return Ok(None);
    }

    Ok(Some((
        matched_cols,
        order_matches,
        ScanAccess::IndexScan {
            index_name: index.name.clone(),
            index_file_id,
            start,
            end,
            order_matches,
        },
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::parser::{LiteralExpr, parse_sql, SqlStatement};
    use crate::sql::types::ColumnDef;

    fn range_schema() -> TableSchema {
        TableSchema {
            name: "metrics".to_string(),
            schema_version: 1,
            columns: vec![
                ColumnDef {
                    name: "bucket".to_string(),
                    data_type: SqlType::Int,
                    nullable: false,
                },
                ColumnDef {
                    name: "id".to_string(),
                    data_type: SqlType::Int,
                    nullable: false,
                },
                ColumnDef {
                    name: "note".to_string(),
                    data_type: SqlType::Text,
                    nullable: true,
                },
            ],
            primary_key: vec!["bucket".to_string(), "id".to_string()],
            partition_strategy: Some(PartitionStrategy::Range {
                column: "bucket".to_string(),
            }),
            unpartitioned_file_id: None,
            partitions: vec![
                PartitionInfo {
                    name: "m_0".to_string(),
                    file_id: 1,
                    bound: PartitionBound::Range {
                        from: RangeBoundValue::Value(SqlValue::Int(0)),
                        to: RangeBoundValue::Value(SqlValue::Int(100)),
                    },
                },
                PartitionInfo {
                    name: "m_1".to_string(),
                    file_id: 2,
                    bound: PartitionBound::Range {
                        from: RangeBoundValue::Value(SqlValue::Int(100)),
                        to: RangeBoundValue::Value(SqlValue::Int(200)),
                    },
                },
                PartitionInfo {
                    name: "m_def".to_string(),
                    file_id: 3,
                    bound: PartitionBound::Default,
                },
            ],
            indexes: Vec::new(),
        }
    }

    fn list_schema() -> TableSchema {
        TableSchema {
            name: "orders".to_string(),
            schema_version: 1,
            columns: vec![
                ColumnDef {
                    name: "region".to_string(),
                    data_type: SqlType::Text,
                    nullable: true,
                },
                ColumnDef {
                    name: "id".to_string(),
                    data_type: SqlType::Int,
                    nullable: false,
                },
            ],
            primary_key: vec!["id".to_string()],
            partition_strategy: Some(PartitionStrategy::List {
                column: "region".to_string(),
            }),
            unpartitioned_file_id: None,
            partitions: vec![
                PartitionInfo {
                    name: "o_us".to_string(),
                    file_id: 10,
                    bound: PartitionBound::List {
                        values: vec![
                            SqlValue::Text("us".to_string()),
                            SqlValue::Text("ca".to_string()),
                        ],
                    },
                },
                PartitionInfo {
                    name: "o_eu".to_string(),
                    file_id: 11,
                    bound: PartitionBound::List {
                        values: vec![SqlValue::Text("eu".to_string())],
                    },
                },
                PartitionInfo {
                    name: "o_def".to_string(),
                    file_id: 12,
                    bound: PartitionBound::Default,
                },
            ],
            indexes: Vec::new(),
        }
    }

    fn filter_of(sql: &str) -> Predicate {
        match parse_sql(sql).unwrap() {
            SqlStatement::Select(s) => s.filter.unwrap(),
            other => panic!("expected select, got {other:?}"),
        }
    }

    #[test]
    fn binds_matches_overlaps_and_routes_partitions() {
        let strategy = PartitionStrategy::Range {
            column: "bucket".to_string(),
        };
        let b1 = bind_partition_bound(
            &strategy,
            SqlType::Int,
            &RawPartitionBound::Range {
                from: RawRangeBoundValue::Expr(LiteralExpr::Int(0)),
                to: RawRangeBoundValue::Expr(LiteralExpr::Int(10)),
            },
        )
        .unwrap();
        let b2 = bind_partition_bound(
            &strategy,
            SqlType::Int,
            &RawPartitionBound::Range {
                from: RawRangeBoundValue::Expr(LiteralExpr::Int(10)),
                to: RawRangeBoundValue::Expr(LiteralExpr::Int(20)),
            },
        )
        .unwrap();
        let b_overlap = bind_partition_bound(
            &strategy,
            SqlType::Int,
            &RawPartitionBound::Range {
                from: RawRangeBoundValue::Expr(LiteralExpr::Int(5)),
                to: RawRangeBoundValue::Expr(LiteralExpr::Int(15)),
            },
        )
        .unwrap();
        assert!(!bounds_overlap(&strategy, &b1, &b2));
        assert!(bounds_overlap(&strategy, &b1, &b_overlap));
        assert!(bounds_overlap(
            &strategy,
            &PartitionBound::Default,
            &PartitionBound::Default
        ));
        assert!(!bounds_overlap(&strategy, &PartitionBound::Default, &b1));
        assert!(value_matches_bound(&b1, &SqlValue::Int(0)));
        assert!(!value_matches_bound(&b1, &SqlValue::Int(10)));
        assert!(!value_matches_bound(&b1, &SqlValue::Null));

        assert!(
            bind_partition_bound(
                &strategy,
                SqlType::Int,
                &RawPartitionBound::Range {
                    from: RawRangeBoundValue::Expr(LiteralExpr::Int(10)),
                    to: RawRangeBoundValue::Expr(LiteralExpr::Int(10)),
                },
            )
            .is_err()
        );
        assert!(
            bind_partition_bound(&strategy, SqlType::Double, &RawPartitionBound::Default).is_err()
        );

        let schema = range_schema();
        assert_eq!(
            route_value(&schema.partitions, &SqlValue::Int(99)).unwrap().name,
            "m_0"
        );
        assert_eq!(
            route_value(&schema.partitions, &SqlValue::Int(100)).unwrap().name,
            "m_1"
        );
        assert_eq!(
            route_value(&schema.partitions, &SqlValue::Int(500)).unwrap().name,
            "m_def"
        );
        assert_eq!(
            route_value(&schema.partitions, &SqlValue::Null).unwrap().name,
            "m_def"
        );
    }

    #[test]
    fn three_valued_logic_handles_nulls_accurately() {
        let schema = list_schema();
        let null_row = vec![SqlValue::Null, SqlValue::Int(1)];
        let us_row = vec![SqlValue::Text("us".to_string()), SqlValue::Int(1)];

        let p_in_null = filter_of("SELECT * FROM orders WHERE region IN ('us', NULL)");
        assert!(eval_predicate(&schema, &us_row, &p_in_null).unwrap());
        assert!(!eval_predicate(&schema, &null_row, &p_in_null).unwrap());

        let p_not_in_null = filter_of("SELECT * FROM orders WHERE region NOT IN ('eu', NULL)");
        assert!(!eval_predicate(&schema, &us_row, &p_not_in_null).unwrap());

        let p_not_not_in_null =
            filter_of("SELECT * FROM orders WHERE NOT (region NOT IN ('us', NULL))");
        assert!(eval_predicate(&schema, &us_row, &p_not_not_in_null).unwrap());

        let p_between_null = filter_of("SELECT * FROM orders WHERE id NOT BETWEEN 5 AND NULL");
        assert!(eval_predicate(&schema, &us_row, &p_between_null).unwrap());

        let p_or_null =
            filter_of("SELECT * FROM orders WHERE region = 'us' OR region IS NULL");
        assert!(eval_predicate(&schema, &null_row, &p_or_null).unwrap());
        assert!(eval_predicate(&schema, &us_row, &p_or_null).unwrap());

        let p_and_null = filter_of("SELECT * FROM orders WHERE region = 'us' AND id = 1");
        assert!(!eval_predicate(&schema, &null_row, &p_and_null).unwrap());

        let p_not_eq_null = filter_of("SELECT * FROM orders WHERE NOT (region = 'eu')");
        assert!(!eval_predicate(&schema, &null_row, &p_not_eq_null).unwrap());
        assert!(eval_predicate(&schema, &us_row, &p_not_eq_null).unwrap());
    }

    #[test]
    fn prunes_range_list_and_default_partitions_soundly() {
        let r = range_schema();

        let p1 = plan_select(
            &r,
            None,
            Some(&filter_of("SELECT * FROM metrics WHERE bucket >= 10 AND bucket < 90")),
        )
        .unwrap();
        assert_eq!(p1.scanned_partitions.len(), 1);
        assert_eq!(p1.scanned_partitions[0].partition_name, "m_0");
        assert_eq!(p1.pruned_partitions, vec!["m_1", "m_def"]);

        let p2 = plan_select(
            &r,
            None,
            Some(&filter_of("SELECT * FROM metrics WHERE bucket BETWEEN 50 AND 150")),
        )
        .unwrap();
        let names2: Vec<&str> = p2
            .scanned_partitions
            .iter()
            .map(|p| p.partition_name.as_str())
            .collect();
        assert_eq!(names2, vec!["m_0", "m_1"]);
        assert_eq!(p2.pruned_partitions, vec!["m_def"]);

        let p3 = plan_select(
            &r,
            None,
            Some(&filter_of("SELECT * FROM metrics WHERE bucket = 50 OR note = 'x'")),
        )
        .unwrap();
        assert_eq!(p3.scanned_partitions.len(), 3);
        assert!(p3.pruned_partitions.is_empty());

        let p4 = plan_select(
            &r,
            None,
            Some(&filter_of("SELECT * FROM metrics WHERE bucket = 10 OR bucket = 250")),
        )
        .unwrap();
        let names4: Vec<&str> = p4
            .scanned_partitions
            .iter()
            .map(|p| p.partition_name.as_str())
            .collect();
        assert_eq!(names4, vec!["m_0", "m_def"]);
        assert_eq!(p4.pruned_partitions, vec!["m_1"]);

        let p_in_null = plan_select(
            &r,
            None,
            Some(&filter_of("SELECT * FROM metrics WHERE bucket NOT IN (50, NULL)")),
        )
        .unwrap();
        assert!(p_in_null.scanned_partitions.is_empty());
        assert_eq!(p_in_null.pruned_partitions, vec!["m_0", "m_1", "m_def"]);

        let l = list_schema();
        let pl1 = plan_select(
            &l,
            None,
            Some(&filter_of("SELECT * FROM orders WHERE region IN ('us', 'eu')")),
        )
        .unwrap();
        let lnames1: Vec<&str> = pl1
            .scanned_partitions
            .iter()
            .map(|p| p.partition_name.as_str())
            .collect();
        assert_eq!(lnames1, vec!["o_us", "o_eu"]);
        assert_eq!(pl1.pruned_partitions, vec!["o_def"]);

        let pl_null = plan_select(
            &l,
            None,
            Some(&filter_of("SELECT * FROM orders WHERE region IS NULL")),
        )
        .unwrap();
        assert_eq!(pl_null.scanned_partitions.len(), 1);
        assert_eq!(pl_null.scanned_partitions[0].partition_name, "o_def");

        let pl_not_eu = plan_select(
            &l,
            None,
            Some(&filter_of("SELECT * FROM orders WHERE region != 'eu'")),
        )
        .unwrap();
        let lnames_ne: Vec<&str> = pl_not_eu
            .scanned_partitions
            .iter()
            .map(|p| p.partition_name.as_str())
            .collect();
        assert_eq!(lnames_ne, vec!["o_us", "o_def"]);
        assert_eq!(pl_not_eu.pruned_partitions, vec!["o_eu"]);

        let p_child = plan_select(&r, Some("m_1"), None).unwrap();
        assert_eq!(p_child.scanned_partitions.len(), 1);
        assert_eq!(p_child.scanned_partitions[0].partition_name, "m_1");
        assert_eq!(p_child.pruned_partitions, vec!["m_0", "m_def"]);
    }

    #[test]
    fn extracts_point_lookup_and_composite_pk_range_bounds() {
        let r = range_schema();

        let pt = plan_select(
            &r,
            None,
            Some(&filter_of("SELECT * FROM metrics WHERE bucket = 10 AND id = 20")),
        )
        .unwrap();
        assert_eq!(
            pt.scanned_partitions[0].access,
            ScanAccess::PointLookup(
                KeyCodec::encode_key(&[SqlValue::Int(10), SqlValue::Int(20)]).unwrap()
            )
        );

        let rng_eq_prefix = plan_select(
            &r,
            None,
            Some(&filter_of("SELECT * FROM metrics WHERE bucket = 10 AND id >= 2 AND id < 9")),
        )
        .unwrap();
        assert_eq!(
            rng_eq_prefix.scanned_partitions[0].access,
            ScanAccess::RangeScan {
                start: Bound::Included(
                    KeyCodec::encode_key(&[SqlValue::Int(10), SqlValue::Int(2)]).unwrap()
                ),
                end: Bound::Excluded(
                    KeyCodec::encode_key(&[SqlValue::Int(10), SqlValue::Int(9)]).unwrap()
                ),
            }
        );

        let rng_lead_strict = plan_select(
            &r,
            None,
            Some(&filter_of("SELECT * FROM metrics WHERE bucket > 10 AND bucket <= 20")),
        )
        .unwrap();
        assert_eq!(
            rng_lead_strict.scanned_partitions[0].access,
            ScanAccess::RangeScan {
                start: Bound::Included(
                    KeyCodec::encode_prefix_upper_bound(
                        &KeyCodec::encode_key(&[SqlValue::Int(10)]).unwrap()
                    )
                    .unwrap()
                ),
                end: Bound::Excluded(
                    KeyCodec::encode_prefix_upper_bound(
                        &KeyCodec::encode_key(&[SqlValue::Int(20)]).unwrap()
                    )
                    .unwrap()
                ),
            }
        );

        let full = plan_select(
            &r,
            None,
            Some(&filter_of("SELECT * FROM metrics WHERE id = 20")),
        )
        .unwrap();
        assert_eq!(full.scanned_partitions[0].access, ScanAccess::FullScan);
    }

    #[test]
    fn unpartitioned_and_inverted_pk_bounds_behave_safely() {
        let schema = TableSchema {
            name: "plain".to_string(),
            schema_version: 1,
            columns: vec![ColumnDef {
                name: "id".to_string(),
                data_type: SqlType::Int,
                nullable: false,
            }],
            primary_key: vec!["id".to_string()],
            partition_strategy: None,
            unpartitioned_file_id: Some(77),
            partitions: Vec::new(),
            indexes: Vec::new(),
        };
        let plan = plan_select(
            &schema,
            None,
            Some(&filter_of("SELECT * FROM plain WHERE id > 10 AND id < 10")),
        )
        .unwrap();
        assert_eq!(plan.scanned_partitions.len(), 1);
        assert_eq!(plan.scanned_partitions[0].partition_name, "plain");
        assert_eq!(plan.scanned_partitions[0].file_id, 77);
        assert_eq!(plan.scanned_partitions[0].access, ScanAccess::FullScan);
    }
}
