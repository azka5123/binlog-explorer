use crate::{
    json,
    model::{Column, Event, Snapshot},
    rowdata::{self, Value},
};
use anyhow::{Result, bail, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    io::Read,
    path::Path,
};
pub fn validate_columns(cols: &[Column]) -> Result<()> {
    ensure!(
        !cols.is_empty() && cols.len() <= 1024,
        "invalid column metadata size"
    );
    let mut names = BTreeSet::new();
    let mut keys = BTreeSet::new();
    for c in cols {
        ensure!(
            !c.name.is_empty()
                && !c.name.contains('\0')
                && names.insert(&c.name)
                && !c.data_type.is_empty()
                && !c.column_type.is_empty()
                && c.pk_ordinal >= 0,
            "invalid column metadata"
        );
        if c.pk_ordinal > 0 {
            ensure!(
                keys.insert(c.pk_ordinal) && !c.nullable && !c.generated,
                "invalid primary metadata"
            );
        }
    }
    ensure!(
        keys.iter().copied().eq(1..=keys.len() as i64),
        "incomplete key order"
    );
    Ok(())
}
impl Snapshot {
    pub fn validate(&self) -> Result<()> {
        ensure!(self.version == 1, "unsupported snapshot version");
        validate_columns(&self.columns)?;
        let n = self.columns.len();
        ensure!(
            STANDARD.decode(&self.table_map.types)?.len() == n
                && self.table_map.meta.len() == n
                && STANDARD.decode(&self.table_map.nullable)?.len() == n.div_ceil(8),
            "incomplete snapshot table map"
        );
        Ok(())
    }
    pub fn decode(raw: &str) -> Result<Self> {
        ensure!(raw.len() <= 1048576, "snapshot exceeds 1 MiB");
        let s: Self = json::strict(raw)?;
        s.validate()?;
        Ok(s)
    }
    pub fn canonical(&self) -> Result<(String, String)> {
        self.validate()?;
        let raw = json::canonical(self)?;
        ensure!(raw.len() <= 1048576, "snapshot exceeds 1 MiB");
        let hash = json::hash(&raw);
        Ok((raw, hash))
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct KeyPart {
    pub column: String,
    pub value: Value,
}
pub fn key_json(cols: &[Column], raw: &str, version: i64) -> Result<String> {
    if raw.is_empty() {
        return Ok(String::new());
    }
    let row = rowdata::decode(raw, version)?;
    let mut keys: Vec<_> = cols.iter().filter(|c| c.pk_ordinal > 0).collect();
    keys.sort_by_key(|c| c.pk_ordinal);
    let mut parts = Vec::new();
    for c in keys {
        let v = row
            .get(&c.name)
            .ok_or_else(|| anyhow::anyhow!("key column absent"))?;
        ensure!(v.kind != "null", "NULL key column");
        parts.push(KeyPart {
            column: c.name.clone(),
            value: v.clone(),
        });
    }
    json::canonical(&parts)
}
pub fn key_filter(raw: &str) -> Result<String> {
    if raw.is_empty() {
        return Ok(String::new());
    }
    let parts: Vec<KeyPart> = json::strict(raw)?;
    let mut row = BTreeMap::new();
    for p in parts {
        ensure!(
            p.value.kind != "null" && row.insert(p.column, p.value).is_none(),
            "invalid recorded key"
        );
    }
    if row.is_empty() {
        return Ok(String::new());
    }
    rowdata::encode(&row)
}
pub fn check_event(e: &Event, cols: &[Column]) -> Result<()> {
    validate_columns(cols)?;
    ensure!(
        e.metadata_status != "verified" || e.snapshot.is_some(),
        "verified event has no snapshot"
    );
    if let Some(s) = &e.snapshot {
        s.validate()?;
        ensure!(s.columns == cols, "target definition differs from snapshot");
        for (raw, key) in [(&e.before, &e.before_key), (&e.after, &e.after_key)] {
            ensure!(
                key_json(&s.columns, raw, e.encoding)? == *key,
                "recorded key differs from image"
            );
        }
    }
    let images: Vec<&str> = match e.action.as_str() {
        "INSERT" => vec![&e.after],
        "DELETE" => vec![&e.before],
        "UPDATE" => vec![&e.before, &e.after],
        _ => bail!("unknown action"),
    };
    for raw in images {
        let row = rowdata::decode(raw, e.encoding)?;
        ensure!(row.len() == cols.len(), "target columns differ from image");
        for c in cols {
            let v = row
                .get(&c.name)
                .ok_or_else(|| anyhow::anyhow!("target column absent from image"))?;
            ensure!(
                !c.generated,
                "generated columns require separate replay support"
            );
            if v.kind == "null" {
                ensure!(c.nullable && c.pk_ordinal == 0, "column rejects NULL");
            } else {
                ensure!(
                    compatible_value(v, c, e.encoding),
                    "value type or charset differs from target"
                );
            }
        }
    }
    Ok(())
}
pub fn validate_snapshot_event(e: &Event) -> Result<()> {
    let Some(snapshot) = &e.snapshot else {
        ensure!(
            e.metadata_status != "verified"
                && e.snapshot_id == 0
                && e.table_id == 0
                && e.origin.is_empty()
                && e.before_key.is_empty()
                && e.after_key.is_empty(),
            "snapshot metadata is incomplete"
        );
        return Ok(());
    };
    ensure!(
        e.table_id < (1u64 << 48)
            && matches!(e.origin.as_str(), "live" | "provided" | "binlog")
            && !(e.metadata_status == "verified" && e.origin == "live"),
        "invalid snapshot identity/origin/status"
    );
    snapshot.validate()?;
    for (raw, key) in [(&e.before, &e.before_key), (&e.after, &e.after_key)] {
        if !raw.is_empty() {
            let row = rowdata::decode(raw, e.encoding)?;
            ensure!(
                row.len() == snapshot.columns.len()
                    && snapshot.columns.iter().all(|c| row.contains_key(&c.name)),
                "row columns differ from snapshot"
            );
        }
        ensure!(
            key_json(&snapshot.columns, raw, e.encoding)? == *key,
            "typed key differs from row image"
        );
    }
    Ok(())
}
pub fn compatible_value(v: &Value, c: &Column, version: i64) -> bool {
    let unsigned = c.column_type.to_lowercase().contains("unsigned");
    if unsigned && v.value.starts_with('-') {
        return false;
    }
    let legacy = version < 2 && matches!(v.kind.as_str(), "number" | "bool");
    match c.data_type.as_str() {
        "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" => {
            let bits = match c.data_type.as_str() {
                "tinyint" => 8,
                "smallint" => 16,
                "mediumint" => 24,
                "bigint" => 64,
                _ => 32,
            };
            if unsigned {
                v.value
                    .parse::<u64>()
                    .is_ok_and(|n| bits == 64 || n < (1u64 << bits))
                    && (legacy || v.kind == "unsigned")
            } else {
                v.value.parse::<i64>().is_ok_and(|n| {
                    bits == 64 || (n >= -(1i64 << (bits - 1)) && n < (1i64 << (bits - 1)))
                }) && (legacy || v.kind == "integer")
            }
        }
        "decimal" | "numeric" => v.kind == "decimal" || (version < 2 && v.kind == "number"),
        "float" | "double" => v.kind == "float" || (version < 2 && v.kind == "number"),
        "bit" | "set" => v.kind == "unsigned" || (version < 2 && v.kind == "number"),
        "enum" | "year" => v.kind == "integer" || (version < 2 && v.kind == "number"),
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => {
            v.kind == "binary"
        }
        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" => {
            matches!(v.kind.as_str(), "text" | "text_bytes") && v.charset == c.charset
        }
        "json" => v.kind == "json",
        "timestamp" => matches!(v.kind.as_str(), "timestamp" | "temporal"),
        "date" | "datetime" | "time" => v.kind == "temporal",
        _ => false,
    }
}
pub fn load(conn: &mut mysql::Conn, schema: &str, table: &str) -> Result<Vec<Column>> {
    use mysql::prelude::Queryable;
    type MetadataRow = (String, String, String, String, String, String, String, i64);
    let rows:Vec<MetadataRow>=conn.exec("SELECT c.COLUMN_NAME,c.DATA_TYPE,c.COLUMN_TYPE,COALESCE(c.CHARACTER_SET_NAME,''),COALESCE(c.COLLATION_NAME,''),c.IS_NULLABLE,c.EXTRA,COALESCE(k.ORDINAL_POSITION,0) FROM information_schema.columns c LEFT JOIN information_schema.key_column_usage k ON k.TABLE_SCHEMA=c.TABLE_SCHEMA AND k.TABLE_NAME=c.TABLE_NAME AND k.COLUMN_NAME=c.COLUMN_NAME AND k.CONSTRAINT_NAME='PRIMARY' WHERE c.TABLE_SCHEMA=? AND c.TABLE_NAME=? ORDER BY c.ORDINAL_POSITION",(schema,table)).map_err(|_|anyhow::anyhow!("MySQL metadata lookup failed"))?;
    let mut cols = Vec::new();
    for (name, data_type, column_type, charset, collation, nullable, extra, pk_ordinal) in rows {
        ensure!(
            matches!(nullable.as_str(), "YES" | "NO"),
            "nullable metadata missing"
        );
        cols.push(Column {
            name,
            data_type,
            column_type,
            charset,
            collation,
            nullable: nullable == "YES",
            generated: extra.to_uppercase().contains("VIRTUAL GENERATED")
                || extra.to_uppercase().contains("STORED GENERATED"),
            pk_ordinal,
        });
    }
    validate_columns(&cols)?;
    Ok(cols)
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Position {
    pub file: String,
    pub pos: i64,
}
pub fn sequence(file: &str) -> Result<(String, i64)> {
    let (prefix, suffix) = file
        .rsplit_once('.')
        .ok_or_else(|| anyhow::anyhow!("invalid binlog filename"))?;
    ensure!(
        matches!(prefix, "mysql-bin" | "binlog")
            && !suffix.is_empty()
            && suffix.bytes().all(|b| b.is_ascii_digit()),
        "invalid binlog filename"
    );
    Ok((prefix.into(), suffix.parse()?))
}
pub fn compare(a: &Position, b: &Position) -> Result<Ordering> {
    let (p, x) = sequence(&a.file)?;
    let (q, y) = sequence(&b.file)?;
    ensure!(
        p == q && a.pos >= 4 && b.pos >= 4,
        "incompatible source positions"
    );
    Ok((x, a.pos).cmp(&(y, b.pos)))
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryEntry {
    pub source_id: String,
    pub schema: String,
    pub table: String,
    pub from: Position,
    pub to: Position,
    pub snapshot: Snapshot,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct History {
    pub version: i64,
    pub entries: Vec<HistoryEntry>,
}
impl History {
    pub fn load(path: &Path) -> Result<Self> {
        let mut raw = String::new();
        std::fs::File::open(path)?
            .take(8 * 1048576 + 1)
            .read_to_string(&mut raw)?;
        ensure!(raw.len() <= 8 * 1048576, "history exceeds 8 MiB");
        let h: Self = json::strict(&raw)?;
        h.validate()?;
        Ok(h)
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.version == 1 && (1..=256).contains(&self.entries.len()),
            "invalid history size/version"
        );
        for (i, e) in self.entries.iter().enumerate() {
            ensure!(
                !e.source_id.is_empty()
                    && !e.schema.is_empty()
                    && !e.table.is_empty()
                    && compare(&e.from, &e.to)? == Ordering::Less,
                "invalid history entry"
            );
            e.snapshot.validate()?;
            for x in &self.entries[..i] {
                if (e.source_id.as_str(), e.schema.as_str(), e.table.as_str())
                    == (x.source_id.as_str(), x.schema.as_str(), x.table.as_str())
                {
                    ensure!(
                        !(compare(&e.from, &x.to).is_ok_and(|n| n == Ordering::Less)
                            && compare(&x.from, &e.to).is_ok_and(|n| n == Ordering::Less)),
                        "overlapping history entries"
                    );
                }
            }
        }
        Ok(())
    }
    pub fn lookup(
        &self,
        source: &str,
        schema: &str,
        table: &str,
        file: &str,
        pos: i64,
    ) -> Result<&Snapshot> {
        let p = Position {
            file: file.into(),
            pos,
        };
        self.entries
            .iter()
            .find(|e| {
                e.source_id == source
                    && e.schema == schema
                    && e.table == table
                    && compare(&e.from, &p).is_ok_and(|n| n != Ordering::Greater)
                    && compare(&p, &e.to).is_ok_and(|n| n == Ordering::Less)
            })
            .map(|e| &e.snapshot)
            .ok_or_else(|| anyhow::anyhow!("historical metadata does not cover row position"))
    }
}
