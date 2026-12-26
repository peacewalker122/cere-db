use std::cmp::Ordering;
use std::collections::BTreeMap;

use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};

use crate::error::DBError;
use crate::sql::parser::LiteralExpr;
use crate::storage::btree::FileId;

const SCHEMA_CODEC_VERSION: u8 = 1;
const SCHEMA_CODEC_VERSION_V2: u8 = 2;
const ROW_CODEC_VERSION: u8 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SqlType {
    Int,
    BigInt,
    Double,
    Boolean,
    Text,
    Blob,
    Timestamp,
}

impl SqlType {
    fn tag(self) -> u8 {
        match self {
            SqlType::Int => 1,
            SqlType::BigInt => 2,
            SqlType::Double => 3,
            SqlType::Boolean => 4,
            SqlType::Text => 5,
            SqlType::Blob => 6,
            SqlType::Timestamp => 7,
        }
    }

    fn from_tag(tag: u8) -> Result<Self, DBError> {
        match tag {
            1 => Ok(SqlType::Int),
            2 => Ok(SqlType::BigInt),
            3 => Ok(SqlType::Double),
            4 => Ok(SqlType::Boolean),
            5 => Ok(SqlType::Text),
            6 => Ok(SqlType::Blob),
            7 => Ok(SqlType::Timestamp),
            _ => Err(DBError::Corrupted(format!("unknown sql type tag: {tag}"))),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            SqlType::Int => "INT",
            SqlType::BigInt => "BIGINT",
            SqlType::Double => "DOUBLE",
            SqlType::Boolean => "BOOLEAN",
            SqlType::Text => "TEXT",
            SqlType::Blob => "BLOB",
            SqlType::Timestamp => "TIMESTAMP",
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum SqlValue {
    Null,
    Int(i32),
    BigInt(i64),
    Double(f64),
    Boolean(bool),
    Text(String),
    Blob(Vec<u8>),
    Timestamp(i64),
}

impl SqlValue {
    pub fn data_type(&self) -> Option<SqlType> {
        match self {
            SqlValue::Null => None,
            SqlValue::Int(_) => Some(SqlType::Int),
            SqlValue::BigInt(_) => Some(SqlType::BigInt),
            SqlValue::Double(_) => Some(SqlType::Double),
            SqlValue::Boolean(_) => Some(SqlType::Boolean),
            SqlValue::Text(_) => Some(SqlType::Text),
            SqlValue::Blob(_) => Some(SqlType::Blob),
            SqlValue::Timestamp(_) => Some(SqlType::Timestamp),
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, SqlValue::Null)
    }

    fn type_rank(&self) -> u8 {
        match self {
            SqlValue::Int(_) => 1,
            SqlValue::BigInt(_) => 2,
            SqlValue::Double(_) => 3,
            SqlValue::Boolean(_) => 4,
            SqlValue::Text(_) => 5,
            SqlValue::Blob(_) => 6,
            SqlValue::Timestamp(_) => 7,
            SqlValue::Null => 8,
        }
    }
}

pub fn cmp_values(a: &SqlValue, b: &SqlValue) -> Ordering {
    match (a, b) {
        (SqlValue::Null, SqlValue::Null) => Ordering::Equal,
        (SqlValue::Null, _) => Ordering::Greater,
        (_, SqlValue::Null) => Ordering::Less,
        (SqlValue::Int(x), SqlValue::Int(y)) => x.cmp(y),
        (SqlValue::BigInt(x), SqlValue::BigInt(y)) => x.cmp(y),
        (SqlValue::Double(x), SqlValue::Double(y)) => x.total_cmp(y),
        (SqlValue::Boolean(x), SqlValue::Boolean(y)) => x.cmp(y),
        (SqlValue::Text(x), SqlValue::Text(y)) => x.cmp(y),
        (SqlValue::Blob(x), SqlValue::Blob(y)) => x.cmp(y),
        (SqlValue::Timestamp(x), SqlValue::Timestamp(y)) => x.cmp(y),
        _ => a.type_rank().cmp(&b.type_rank()),
    }
}

pub fn eq_values(a: &SqlValue, b: &SqlValue) -> bool {
    cmp_values(a, b) == Ordering::Equal
}

pub fn coerce_literal(literal: &LiteralExpr, target: SqlType) -> Result<SqlValue, DBError> {
    if matches!(literal, LiteralExpr::Null) {
        return Ok(SqlValue::Null);
    }
    match (target, literal) {
        (SqlType::Int, LiteralExpr::Int(v)) => i32::try_from(*v)
            .map(SqlValue::Int)
            .map_err(|_| DBError::StorageError(format!("integer literal out of INT range: {v}"))),
        (SqlType::BigInt, LiteralExpr::Int(v)) => i64::try_from(*v).map(SqlValue::BigInt).map_err(
            |_| DBError::StorageError(format!("integer literal out of BIGINT range: {v}")),
        ),
        (SqlType::Double, LiteralExpr::Float(v)) => {
            if !v.is_finite() {
                return Err(DBError::StorageError(
                    "non-finite DOUBLE literal is not allowed".to_string(),
                ));
            }
            Ok(SqlValue::Double(*v))
        }
        (SqlType::Double, LiteralExpr::Int(v)) => {
            let value = *v as f64;
            if !value.is_finite() {
                return Err(DBError::StorageError(format!(
                    "integer literal overflows DOUBLE: {v}"
                )));
            }
            Ok(SqlValue::Double(value))
        }
        (SqlType::Boolean, LiteralExpr::Boolean(v)) => Ok(SqlValue::Boolean(*v)),
        (SqlType::Text, LiteralExpr::String(v)) => Ok(SqlValue::Text(v.clone())),
        (SqlType::Blob, LiteralExpr::Blob(v)) => Ok(SqlValue::Blob(v.clone())),
        (SqlType::Blob, LiteralExpr::String(v)) => v
            .strip_prefix("\\\\x")
            .or_else(|| v.strip_prefix("\\x"))
            .and_then(crate::sql::parser::try_decode_hex)
            .map(SqlValue::Blob)
            .ok_or_else(|| {
                DBError::StorageError(format!("invalid BLOB hex literal: {v}"))
            }),
        (SqlType::Timestamp, LiteralExpr::String(v)) => {
            parse_timestamp_utc_micros(v).map(SqlValue::Timestamp)
        }
        _ => Err(DBError::StorageError(format!(
            "literal {literal:?} is not compatible with type {}",
            target.name()
        ))),
    }
}

fn parse_timestamp_utc_micros(raw: &str) -> Result<i64, DBError> {
    if raw.is_empty() {
        return Err(DBError::StorageError(
            "empty timestamp literal".to_string(),
        ));
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(raw) {
        return Ok(dt.with_timezone(&Utc).timestamp_micros());
    }
    if raw.as_bytes().get(10) == Some(&b' ') {
        let mut normalized = raw.to_string();
        normalized.replace_range(10..11, "T");
        if let Ok(dt) = DateTime::parse_from_rfc3339(&normalized) {
            return Ok(dt.with_timezone(&Utc).timestamp_micros());
        }
    }
    if let Ok(ndt) = NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S%.f") {
        return Ok(ndt.and_utc().timestamp_micros());
    }
    if let Ok(ndt) = NaiveDateTime::parse_from_str(raw, "%Y-%m-%dT%H:%M:%S%.f") {
        return Ok(ndt.and_utc().timestamp_micros());
    }
    if let Ok(date) = NaiveDate::parse_from_str(raw, "%Y-%m-%d")
        && let Some(ndt) = date.and_hms_opt(0, 0, 0)
    {
        return Ok(ndt.and_utc().timestamp_micros());
    }
    Err(DBError::StorageError(format!(
        "invalid timestamp literal: {raw}"
    )))
}

#[derive(Debug, Clone, PartialEq)]
pub struct ColumnDef {
    pub name: String,
    pub data_type: SqlType,
    pub nullable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionStrategy {
    Range { column: String },
    List { column: String },
}

#[derive(Debug, Clone, PartialEq)]
pub enum RangeBoundValue {
    MinValue,
    MaxValue,
    Value(SqlValue),
}

#[derive(Debug, Clone, PartialEq)]
pub enum PartitionBound {
    Range {
        from: RangeBoundValue,
        to: RangeBoundValue,
    },
    List {
        values: Vec<SqlValue>,
    },
    Default,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PartitionInfo {
    pub name: String,
    pub file_id: u64,
    pub bound: PartitionBound,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct IndexDef {
    pub name: String,
    pub columns: Vec<String>,
    pub partition_files: BTreeMap<FileId, FileId>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct BinaryRow {
    pub values: Vec<SqlValue>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct BinaryAppendBatch {
    pub table: String,
    pub rows: Vec<BinaryRow>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct BinaryIndexFetch {
    pub table: String,
    pub index_name: String,
    pub prefix_values: Vec<SqlValue>,
    pub after_cursor: Vec<SqlValue>,
    pub limit: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TableSchema {
    pub name: String,
    pub schema_version: u32,
    pub columns: Vec<ColumnDef>,
    pub primary_key: Vec<String>,
    pub partition_strategy: Option<PartitionStrategy>,
    pub unpartitioned_file_id: Option<u64>,
    pub partitions: Vec<PartitionInfo>,
    pub indexes: Vec<IndexDef>,
}

impl TableSchema {
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|col| col.name == name)
    }

    pub fn column(&self, name: &str) -> Option<&ColumnDef> {
        self.columns.iter().find(|col| col.name == name)
    }

    pub fn partition_column(&self) -> Option<&str> {
        match &self.partition_strategy {
            Some(PartitionStrategy::Range { column })
            | Some(PartitionStrategy::List { column }) => Some(column.as_str()),
            None => None,
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>, DBError> {
        let mut out = Vec::new();
        let version = if self.indexes.is_empty() {
            SCHEMA_CODEC_VERSION
        } else {
            SCHEMA_CODEC_VERSION_V2
        };
        out.push(version);
        write_string(&mut out, &self.name)?;
        write_u32(&mut out, self.schema_version);
        write_len(&mut out, self.columns.len())?;
        for col in &self.columns {
            write_string(&mut out, &col.name)?;
            out.push(col.data_type.tag());
            out.push(u8::from(col.nullable));
        }
        write_len(&mut out, self.primary_key.len())?;
        for col_name in &self.primary_key {
            write_string(&mut out, col_name)?;
        }
        match &self.partition_strategy {
            None => out.push(0),
            Some(PartitionStrategy::Range { column }) => {
                out.push(1);
                write_string(&mut out, column)?;
            }
            Some(PartitionStrategy::List { column }) => {
                out.push(2);
                write_string(&mut out, column)?;
            }
        }
        match self.unpartitioned_file_id {
            None => out.push(0),
            Some(file_id) => {
                out.push(1);
                write_u64(&mut out, file_id);
            }
        }
        write_len(&mut out, self.partitions.len())?;
        for part in &self.partitions {
            write_string(&mut out, &part.name)?;
            write_u64(&mut out, part.file_id);
            match &part.bound {
                PartitionBound::Range { from, to } => {
                    out.push(1);
                    write_range_bound(&mut out, from)?;
                    write_range_bound(&mut out, to)?;
                }
                PartitionBound::List { values } => {
                    out.push(2);
                    write_len(&mut out, values.len())?;
                    for value in values {
                        write_value(&mut out, value)?;
                    }
                }
                PartitionBound::Default => out.push(3),
            }
        }
        if !self.indexes.is_empty() {
            write_len(&mut out, self.indexes.len())?;
            for index in &self.indexes {
                write_string(&mut out, &index.name)?;
                write_len(&mut out, index.columns.len())?;
                for col_name in &index.columns {
                    write_string(&mut out, col_name)?;
                }
                write_len(&mut out, index.partition_files.len())?;
                for (&data_file_id, &index_file_id) in &index.partition_files {
                    write_u64(&mut out, data_file_id);
                    write_u64(&mut out, index_file_id);
                }
            }
        }
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, DBError> {
        let mut reader = ByteReader::new(bytes);
        let version = reader.read_u8()?;
        if version != SCHEMA_CODEC_VERSION && version != SCHEMA_CODEC_VERSION_V2 {
            return Err(DBError::Corrupted(format!(
                "unsupported schema codec version: {version}"
            )));
        }
        let name = reader.read_string()?;
        let schema_version = reader.read_u32()?;
        let col_count = reader.read_count(3)?;
        let mut columns = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            let col_name = reader.read_string()?;
            let data_type = SqlType::from_tag(reader.read_u8()?)?;
            let nullable = reader.read_bool()?;
            columns.push(ColumnDef {
                name: col_name,
                data_type,
                nullable,
            });
        }
        let pk_count = reader.read_count(4)?;
        let mut primary_key = Vec::with_capacity(pk_count);
        for _ in 0..pk_count {
            primary_key.push(reader.read_string()?);
        }
        let partition_strategy = match reader.read_u8()? {
            0 => None,
            1 => Some(PartitionStrategy::Range {
                column: reader.read_string()?,
            }),
            2 => Some(PartitionStrategy::List {
                column: reader.read_string()?,
            }),
            tag => {
                return Err(DBError::Corrupted(format!(
                    "unknown partition strategy tag: {tag}"
                )));
            }
        };
        let unpartitioned_file_id = match reader.read_u8()? {
            0 => None,
            1 => Some(reader.read_u64()?),
            tag => {
                return Err(DBError::Corrupted(format!(
                    "invalid optional file_id tag: {tag}"
                )));
            }
        };
        let part_count = reader.read_count(13)?;
        let mut partitions = Vec::with_capacity(part_count);
        for _ in 0..part_count {
            let part_name = reader.read_string()?;
            let file_id = reader.read_u64()?;
            let bound = match reader.read_u8()? {
                1 => PartitionBound::Range {
                    from: read_range_bound(&mut reader)?,
                    to: read_range_bound(&mut reader)?,
                },
                2 => {
                    let value_count = reader.read_count(1)?;
                    let mut values = Vec::with_capacity(value_count);
                    for _ in 0..value_count {
                        values.push(read_value(&mut reader)?);
                    }
                    PartitionBound::List { values }
                }
                3 => PartitionBound::Default,
                tag => {
                    return Err(DBError::Corrupted(format!(
                        "unknown partition bound tag: {tag}"
                    )));
                }
            };
            partitions.push(PartitionInfo {
                name: part_name,
                file_id,
                bound,
            });
        }
        let indexes = if version == SCHEMA_CODEC_VERSION_V2 {
            let index_count = reader.read_count(12)?;
            let mut decoded_indexes = Vec::with_capacity(index_count);
            for _ in 0..index_count {
                let index_name = reader.read_string()?;
                let col_count = reader.read_count(4)?;
                let mut columns = Vec::with_capacity(col_count);
                for _ in 0..col_count {
                    columns.push(reader.read_string()?);
                }
                let map_count = reader.read_count(16)?;
                let mut partition_files = BTreeMap::new();
                for _ in 0..map_count {
                    let data_file_id = reader.read_u64()?;
                    let index_file_id = reader.read_u64()?;
                    partition_files.insert(data_file_id, index_file_id);
                }
                decoded_indexes.push(IndexDef {
                    name: index_name,
                    columns,
                    partition_files,
                });
            }
            decoded_indexes
        } else {
            Vec::new()
        };
        reader.finish()?;
        Ok(TableSchema {
            name,
            schema_version,
            columns,
            primary_key,
            partition_strategy,
            unpartitioned_file_id,
            partitions,
            indexes,
        })
    }
}

pub struct KeyCodec;

impl KeyCodec {
    pub fn encode_key(values: &[SqlValue]) -> Result<Vec<u8>, DBError> {
        let mut out = Vec::new();
        for value in values {
            match value {
                SqlValue::Int(v) => {
                    let ordered = (*v as u32) ^ 0x8000_0000;
                    out.extend_from_slice(&ordered.to_be_bytes());
                }
                SqlValue::BigInt(v) | SqlValue::Timestamp(v) => {
                    let ordered = (*v as u64) ^ 0x8000_0000_0000_0000;
                    out.extend_from_slice(&ordered.to_be_bytes());
                }
                SqlValue::Boolean(v) => out.push(u8::from(*v)),
                SqlValue::Text(s) => encode_escaped_bytes(s.as_bytes(), &mut out),
                SqlValue::Blob(b) => encode_escaped_bytes(b, &mut out),
                SqlValue::Double(_) => {
                    return Err(DBError::StorageError(
                        "DOUBLE cannot be encoded in key".to_string(),
                    ));
                }
                SqlValue::Null => {
                    return Err(DBError::StorageError(
                        "NULL cannot be encoded in key".to_string(),
                    ));
                }
            }
        }
        Ok(out)
    }

    pub fn encode_nullable_key(values: &[SqlValue]) -> Result<Vec<u8>, DBError> {
        let mut out = Vec::new();
        for value in values {
            match value {
                SqlValue::Null => out.push(0x01),
                SqlValue::Double(_) => {
                    return Err(DBError::StorageError(
                        "DOUBLE cannot be encoded in key".to_string(),
                    ));
                }
                non_null => {
                    out.push(0x00);
                    let encoded = KeyCodec::encode_key(std::slice::from_ref(non_null))?;
                    out.extend_from_slice(&encoded);
                }
            }
        }
        Ok(out)
    }

    pub fn encode_prefix_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
        let pos = prefix.iter().rposition(|&b| b < 0xFF)?;
        let mut upper = prefix[..=pos].to_vec();
        upper[pos] += 1;
        Some(upper)
    }
}

fn encode_escaped_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    for &byte in bytes {
        if byte == 0x00 {
            out.push(0x00);
            out.push(0x01);
        } else {
            out.push(byte);
        }
    }
    out.push(0x00);
    out.push(0x00);
}

pub struct RowCodec;

impl RowCodec {
    pub fn encode_row(schema_version: u32, values: &[SqlValue]) -> Result<Vec<u8>, DBError> {
        let mut out = Vec::new();
        out.push(ROW_CODEC_VERSION);
        write_u32(&mut out, schema_version);
        write_len(&mut out, values.len())?;
        for value in values {
            write_value(&mut out, value)?;
        }
        Ok(out)
    }

    pub fn decode_row(schema: &TableSchema, bytes: &[u8]) -> Result<Vec<SqlValue>, DBError> {
        let mut reader = ByteReader::new(bytes);
        let version = reader.read_u8()?;
        if version != ROW_CODEC_VERSION {
            return Err(DBError::Corrupted(format!(
                "unsupported row codec version: {version}"
            )));
        }
        let schema_version = reader.read_u32()?;
        if schema_version != schema.schema_version {
            return Err(DBError::Corrupted(format!(
                "row schema version mismatch: expected {}, got {schema_version}",
                schema.schema_version
            )));
        }
        let col_count = reader.read_count(1)?;
        if col_count != schema.columns.len() {
            return Err(DBError::Corrupted(format!(
                "row column count mismatch: expected {}, got {col_count}",
                schema.columns.len()
            )));
        }
        let mut values = Vec::with_capacity(col_count);
        for col in &schema.columns {
            let value = read_value(&mut reader)?;
            match value.data_type() {
                None => {
                    if !col.nullable {
                        return Err(DBError::Corrupted(format!(
                            "NULL value in non-nullable column {}",
                            col.name
                        )));
                    }
                }
                Some(actual) => {
                    if actual != col.data_type {
                        return Err(DBError::Corrupted(format!(
                            "column {} type mismatch: expected {}, got {}",
                            col.name,
                            col.data_type.name(),
                            actual.name()
                        )));
                    }
                }
            }
            values.push(value);
        }
        reader.finish()?;
        Ok(values)
    }
}

fn write_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn write_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn write_len(out: &mut Vec<u8>, len: usize) -> Result<(), DBError> {
    let encoded = u32::try_from(len)
        .map_err(|_| DBError::StorageError(format!("length exceeds u32 max: {len}")))?;
    write_u32(out, encoded);
    Ok(())
}

fn write_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), DBError> {
    write_len(out, bytes.len())?;
    out.extend_from_slice(bytes);
    Ok(())
}

fn write_string(out: &mut Vec<u8>, s: &str) -> Result<(), DBError> {
    write_bytes(out, s.as_bytes())
}

fn write_range_bound(out: &mut Vec<u8>, bound: &RangeBoundValue) -> Result<(), DBError> {
    match bound {
        RangeBoundValue::MinValue => out.push(0),
        RangeBoundValue::MaxValue => out.push(1),
        RangeBoundValue::Value(value) => {
            out.push(2);
            write_value(out, value)?;
        }
    }
    Ok(())
}

fn read_range_bound(reader: &mut ByteReader<'_>) -> Result<RangeBoundValue, DBError> {
    match reader.read_u8()? {
        0 => Ok(RangeBoundValue::MinValue),
        1 => Ok(RangeBoundValue::MaxValue),
        2 => Ok(RangeBoundValue::Value(read_value(reader)?)),
        tag => Err(DBError::Corrupted(format!(
            "unknown range bound tag: {tag}"
        ))),
    }
}

fn write_value(out: &mut Vec<u8>, value: &SqlValue) -> Result<(), DBError> {
    match value {
        SqlValue::Null => out.push(0),
        SqlValue::Int(v) => {
            out.push(1);
            out.extend_from_slice(&v.to_be_bytes());
        }
        SqlValue::BigInt(v) => {
            out.push(2);
            out.extend_from_slice(&v.to_be_bytes());
        }
        SqlValue::Double(v) => {
            if !v.is_finite() {
                return Err(DBError::StorageError(
                    "non-finite DOUBLE cannot be encoded".to_string(),
                ));
            }
            out.push(3);
            out.extend_from_slice(&v.to_be_bytes());
        }
        SqlValue::Boolean(v) => {
            out.push(4);
            out.push(u8::from(*v));
        }
        SqlValue::Text(s) => {
            out.push(5);
            write_string(out, s)?;
        }
        SqlValue::Blob(b) => {
            out.push(6);
            write_bytes(out, b)?;
        }
        SqlValue::Timestamp(v) => {
            out.push(7);
            out.extend_from_slice(&v.to_be_bytes());
        }
    }
    Ok(())
}

fn read_value(reader: &mut ByteReader<'_>) -> Result<SqlValue, DBError> {
    match reader.read_u8()? {
        0 => Ok(SqlValue::Null),
        1 => Ok(SqlValue::Int(i32::from_be_bytes(reader.read_array::<4>()?))),
        2 => Ok(SqlValue::BigInt(i64::from_be_bytes(
            reader.read_array::<8>()?,
        ))),
        3 => {
            let value = f64::from_be_bytes(reader.read_array::<8>()?);
            if !value.is_finite() {
                return Err(DBError::Corrupted(
                    "decoded non-finite DOUBLE value".to_string(),
                ));
            }
            Ok(SqlValue::Double(value))
        }
        4 => Ok(SqlValue::Boolean(reader.read_bool()?)),
        5 => Ok(SqlValue::Text(reader.read_string()?)),
        6 => Ok(SqlValue::Blob(reader.read_bytes()?)),
        7 => Ok(SqlValue::Timestamp(i64::from_be_bytes(
            reader.read_array::<8>()?,
        ))),
        tag => Err(DBError::Corrupted(format!("unknown sql value tag: {tag}"))),
    }
}

struct ByteReader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> ByteReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.pos)
    }

    fn read_slice(&mut self, len: usize) -> Result<&'a [u8], DBError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| DBError::Corrupted("length overflow while decoding".to_string()))?;
        let slice = self
            .bytes
            .get(self.pos..end)
            .ok_or_else(|| DBError::Corrupted("unexpected end of encoded bytes".to_string()))?;
        self.pos = end;
        Ok(slice)
    }

    fn read_array<const N: usize>(&mut self) -> Result<[u8; N], DBError> {
        let slice = self.read_slice(N)?;
        slice.try_into().map_err(DBError::from)
    }

    fn read_u8(&mut self) -> Result<u8, DBError> {
        Ok(self.read_array::<1>()?[0])
    }

    fn read_bool(&mut self) -> Result<bool, DBError> {
        match self.read_u8()? {
            0 => Ok(false),
            1 => Ok(true),
            byte => Err(DBError::Corrupted(format!("invalid bool byte: {byte}"))),
        }
    }

    fn read_u32(&mut self) -> Result<u32, DBError> {
        Ok(u32::from_be_bytes(self.read_array::<4>()?))
    }

    fn read_u64(&mut self) -> Result<u64, DBError> {
        Ok(u64::from_be_bytes(self.read_array::<8>()?))
    }

    fn read_count(&mut self, min_item_bytes: usize) -> Result<usize, DBError> {
        let count = usize::try_from(self.read_u32()?)
            .map_err(|_| DBError::Corrupted("count exceeds platform usize".to_string()))?;
        let min_bytes = count
            .checked_mul(min_item_bytes)
            .ok_or_else(|| DBError::Corrupted("count byte size overflow".to_string()))?;
        if min_bytes > self.remaining() {
            return Err(DBError::Corrupted(
                "decoded count exceeds remaining bytes".to_string(),
            ));
        }
        Ok(count)
    }

    fn read_bytes(&mut self) -> Result<Vec<u8>, DBError> {
        let len = self.read_count(1)?;
        Ok(self.read_slice(len)?.to_vec())
    }

    fn read_string(&mut self) -> Result<String, DBError> {
        let bytes = self.read_bytes()?;
        String::from_utf8(bytes)
            .map_err(|err| DBError::Corrupted(format!("invalid utf-8 string: {err}")))
    }

    fn finish(&self) -> Result<(), DBError> {
        if self.pos != self.bytes.len() {
            return Err(DBError::Corrupted(format!(
                "trailing bytes after decode: {}",
                self.bytes.len() - self.pos
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_schema() -> TableSchema {
        TableSchema {
            name: "events".to_string(),
            schema_version: 3,
            columns: vec![
                ColumnDef {
                    name: "id".to_string(),
                    data_type: SqlType::BigInt,
                    nullable: false,
                },
                ColumnDef {
                    name: "bucket".to_string(),
                    data_type: SqlType::Int,
                    nullable: false,
                },
                ColumnDef {
                    name: "score".to_string(),
                    data_type: SqlType::Double,
                    nullable: true,
                },
                ColumnDef {
                    name: "active".to_string(),
                    data_type: SqlType::Boolean,
                    nullable: false,
                },
                ColumnDef {
                    name: "tag".to_string(),
                    data_type: SqlType::Text,
                    nullable: true,
                },
                ColumnDef {
                    name: "payload".to_string(),
                    data_type: SqlType::Blob,
                    nullable: true,
                },
                ColumnDef {
                    name: "ts".to_string(),
                    data_type: SqlType::Timestamp,
                    nullable: false,
                },
            ],
            primary_key: vec!["bucket".to_string(), "id".to_string()],
            partition_strategy: Some(PartitionStrategy::Range {
                column: "ts".to_string(),
            }),
            unpartitioned_file_id: None,
            partitions: vec![
                PartitionInfo {
                    name: "events_p0".to_string(),
                    file_id: 1,
                    bound: PartitionBound::Range {
                        from: RangeBoundValue::MinValue,
                        to: RangeBoundValue::Value(SqlValue::Timestamp(1_000_000)),
                    },
                },
                PartitionInfo {
                    name: "events_def".to_string(),
                    file_id: 2,
                    bound: PartitionBound::Default,
                },
            ],
            indexes: Vec::new(),
        }
    }

    #[test]
    fn key_ordering_signed_ints_and_composite_escaped_text() {
        let ints = [i32::MIN, -100, -1, 0, 1, 100, i32::MAX];
        let encoded_ints: Vec<Vec<u8>> = ints
            .iter()
            .map(|&v| KeyCodec::encode_key(&[SqlValue::Int(v)]).unwrap())
            .collect();
        for pair in encoded_ints.windows(2) {
            assert!(pair[0] < pair[1]);
        }

        let bigints = [i64::MIN, -1, 0, 1, i64::MAX];
        let encoded_bigints: Vec<Vec<u8>> = bigints
            .iter()
            .map(|&v| KeyCodec::encode_key(&[SqlValue::BigInt(v)]).unwrap())
            .collect();
        for pair in encoded_bigints.windows(2) {
            assert!(pair[0] < pair[1]);
        }

        let composite = [
            (SqlValue::Text("a".to_string()), SqlValue::Int(-1)),
            (SqlValue::Text("a".to_string()), SqlValue::Int(0)),
            (SqlValue::Text("a\0".to_string()), SqlValue::Int(-10)),
            (SqlValue::Text("a\0b".to_string()), SqlValue::Int(0)),
            (SqlValue::Text("a\x01".to_string()), SqlValue::Int(-5)),
            (SqlValue::Text("ab".to_string()), SqlValue::Int(0)),
        ];
        let encoded_composite: Vec<Vec<u8>> = composite
            .iter()
            .map(|(a, b)| KeyCodec::encode_key(&[a.clone(), b.clone()]).unwrap())
            .collect();
        for pair in encoded_composite.windows(2) {
            assert!(pair[0] < pair[1]);
        }

        assert!(KeyCodec::encode_key(&[SqlValue::Double(1.0)]).is_err());
        assert!(KeyCodec::encode_key(&[SqlValue::Null]).is_err());
        assert_eq!(
            KeyCodec::encode_prefix_upper_bound(&[0x01, 0xFE, 0xFF]),
            Some(vec![0x01, 0xFF])
        );
        assert_eq!(KeyCodec::encode_prefix_upper_bound(&[0xFF, 0xFF]), None);
    }

    #[test]
    fn timestamp_parsing_variants_and_strict_coercion() {
        let d = coerce_literal(&LiteralExpr::String("2026-01-02".to_string()), SqlType::Timestamp)
            .unwrap();
        let space = coerce_literal(
            &LiteralExpr::String("2026-01-02 00:00:00".to_string()),
            SqlType::Timestamp,
        )
        .unwrap();
        let z = coerce_literal(
            &LiteralExpr::String("2026-01-02T00:00:00Z".to_string()),
            SqlType::Timestamp,
        )
        .unwrap();
        let offset = coerce_literal(
            &LiteralExpr::String("2026-01-02T07:00:00.500000+07:00".to_string()),
            SqlType::Timestamp,
        )
        .unwrap();
        assert_eq!(d, space);
        assert_eq!(space, z);
        let SqlValue::Timestamp(base_us) = z else {
            panic!("expected timestamp");
        };
        assert_eq!(offset, SqlValue::Timestamp(base_us + 500_000));

        assert!(coerce_literal(&LiteralExpr::String("12".to_string()), SqlType::Int).is_err());
        assert!(coerce_literal(&LiteralExpr::Int(12), SqlType::Text).is_err());
        assert!(coerce_literal(&LiteralExpr::Boolean(true), SqlType::Int).is_err());
        assert!(coerce_literal(&LiteralExpr::Float(f64::NAN), SqlType::Double).is_err());
        assert!(coerce_literal(&LiteralExpr::Float(f64::INFINITY), SqlType::Double).is_err());
        assert!(coerce_literal(&LiteralExpr::Int(i64::MAX as i128 + 1), SqlType::BigInt).is_err());
        assert!(coerce_literal(&LiteralExpr::Int(i32::MAX as i128 + 1), SqlType::Int).is_err());
        assert_eq!(
            coerce_literal(&LiteralExpr::Int(7), SqlType::Double).unwrap(),
            SqlValue::Double(7.0)
        );
        assert_eq!(
            coerce_literal(&LiteralExpr::Null, SqlType::Int).unwrap(),
            SqlValue::Null
        );
        assert!(
            coerce_literal(
                &LiteralExpr::String("not-a-date".to_string()),
                SqlType::Timestamp
            )
            .is_err()
        );
    }

    #[test]
    fn schema_and_row_codec_round_trip_and_corruption_checks() {
        let schema = sample_schema();
        let encoded_schema = schema.encode().unwrap();
        assert_eq!(TableSchema::decode(&encoded_schema).unwrap(), schema);
        let mut bad_schema = encoded_schema.clone();
        bad_schema.push(0);
        assert!(matches!(
            TableSchema::decode(&bad_schema),
            Err(DBError::Corrupted(_))
        ));
        assert!(matches!(
            TableSchema::decode(&encoded_schema[..encoded_schema.len() - 1]),
            Err(DBError::Corrupted(_))
        ));

        let row = vec![
            SqlValue::BigInt(42),
            SqlValue::Int(-7),
            SqlValue::Double(3.25),
            SqlValue::Boolean(true),
            SqlValue::Text("hi\0there".to_string()),
            SqlValue::Blob(vec![0xDE, 0xAD, 0xBE, 0xEF]),
            SqlValue::Timestamp(1_234_567),
        ];
        let encoded = RowCodec::encode_row(schema.schema_version, &row).unwrap();
        assert_eq!(RowCodec::decode_row(&schema, &encoded).unwrap(), row);

        let wrong_version = RowCodec::encode_row(schema.schema_version + 1, &row).unwrap();
        assert!(matches!(
            RowCodec::decode_row(&schema, &wrong_version),
            Err(DBError::Corrupted(_))
        ));

        let mut null_in_non_null = row.clone();
        null_in_non_null[0] = SqlValue::Null;
        let encoded_null = RowCodec::encode_row(schema.schema_version, &null_in_non_null).unwrap();
        assert!(matches!(
            RowCodec::decode_row(&schema, &encoded_null),
            Err(DBError::Corrupted(_))
        ));

        let mut wrong_type = row.clone();
        wrong_type[1] = SqlValue::BigInt(-7);
        let encoded_type = RowCodec::encode_row(schema.schema_version, &wrong_type).unwrap();
        assert!(matches!(
            RowCodec::decode_row(&schema, &encoded_type),
            Err(DBError::Corrupted(_))
        ));

        let mut trailing = encoded.clone();
        trailing.push(0x99);
        assert!(matches!(
            RowCodec::decode_row(&schema, &trailing),
            Err(DBError::Corrupted(_))
        ));
    }

    #[test]
    fn cmp_values_places_null_last_and_uses_total_cmp() {
        assert_eq!(
            cmp_values(&SqlValue::Int(1), &SqlValue::Null),
            Ordering::Less
        );
        assert_eq!(
            cmp_values(&SqlValue::Null, &SqlValue::Int(1)),
            Ordering::Greater
        );
        assert_eq!(cmp_values(&SqlValue::Null, &SqlValue::Null), Ordering::Equal);
        assert!(eq_values(&SqlValue::Double(2.5), &SqlValue::Double(2.5)));
        assert_eq!(
            cmp_values(&SqlValue::Double(-0.0), &SqlValue::Double(0.0)),
            Ordering::Less
        );
    }

    #[test]
    fn hex_prefixed_strings_stay_text_and_coerce_to_blob() {
        let hex = LiteralExpr::String("\\xcafe".to_string());
        let bare = LiteralExpr::String("\\x".to_string());
        let invalid = LiteralExpr::String("not-hex".to_string());
        assert_eq!(
            coerce_literal(&hex, SqlType::Text).unwrap(),
            SqlValue::Text("\\xcafe".to_string())
        );
        assert_eq!(
            coerce_literal(&bare, SqlType::Text).unwrap(),
            SqlValue::Text("\\x".to_string())
        );
        assert_eq!(
            coerce_literal(&hex, SqlType::Blob).unwrap(),
            SqlValue::Blob(vec![0xCA, 0xFE])
        );
        assert!(coerce_literal(&invalid, SqlType::Blob).is_err());
    }
}
