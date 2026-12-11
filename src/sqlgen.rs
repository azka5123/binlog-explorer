use crate::{
    model::{Event, Mapping},
    rowdata::{self, Row, Value},
};
use anyhow::{Result, bail, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
pub fn identifier(name: &str) -> Result<String> {
    ensure!(
        !name.is_empty() && !name.contains('\0'),
        "invalid identifier"
    );
    Ok(format!("`{}`", name.replace('`', "``")))
}
pub fn literal(v: &Value, version: i64) -> Result<String> {
    v.validate()?;
    let hex = |b: &[u8]| format!("X'{}'", hex::encode(b));
    Ok(match v.kind.as_str() {
        "null" => "NULL".into(),
        "integer" | "unsigned" | "number" | "decimal" | "float" | "bool" => v.value.clone(),
        "timestamp" => format!("FROM_UNIXTIME({})", v.value),
        "binary" => hex(&STANDARD.decode(&v.value)?),
        "text_bytes" => format!(
            "CONVERT({} USING {})",
            hex(&STANDARD.decode(&v.value)?),
            v.charset
        ),
        "text"
            if version >= 2
                || !v.value.is_ascii()
                || v.value.contains(['\\', '\0', '\n', '\r', '\u{1a}']) =>
        {
            format!("CONVERT({} USING {})", hex(v.value.as_bytes()), v.charset)
        }
        "text" | "temporal" => format!("'{}'", v.value.replace('\'', "''")),
        "json" => format!(
            "CAST(CONVERT({} USING utf8mb4) AS JSON)",
            hex(v.value.as_bytes())
        ),
        _ => bail!("unsupported SQL value"),
    })
}
pub fn predicate(row: &Row, version: i64, strict: bool) -> Result<String> {
    ensure!(!row.is_empty(), "empty row predicate");
    Ok(row
        .iter()
        .map(|(k, v)| {
            let c = identifier(k)?;
            Ok(if v.kind == "null" {
                format!("{c} IS NULL")
            } else if strict && matches!(v.kind.as_str(), "text" | "text_bytes") {
                format!(
                    "CAST({c} AS BINARY) = CAST({} AS BINARY)",
                    literal(v, version)?
                )
            } else {
                format!("{c} = {}", literal(v, version)?)
            })
        })
        .collect::<Result<Vec<_>>>()?
        .join(" AND "))
}
pub fn generate(e: &Event, mapping: &Mapping, reverse: bool, strict: bool) -> Result<String> {
    ensure!(
        e.metadata_status != "verified" || e.snapshot.is_some(),
        "verified event has no snapshot"
    );
    if let Some(s) = &e.snapshot {
        crate::metadata::check_event(e, &s.columns)?;
    }
    let schema = mapping
        .get(&e.schema)
        .filter(|s| !s.is_empty())
        .unwrap_or(&e.schema);
    let table = format!("{}.{}", identifier(schema)?, identifier(&e.table)?);
    let mut before = Row::new();
    let mut after = Row::new();
    if matches!(e.action.as_str(), "UPDATE" | "DELETE") {
        before = rowdata::decode(&e.before, e.encoding)?;
    }
    if matches!(e.action.as_str(), "UPDATE" | "INSERT") {
        after = rowdata::decode(&e.after, e.encoding)?;
    }
    ensure!(
        e.action != "UPDATE" || before.keys().eq(after.keys()),
        "UPDATE requires complete matching images"
    );
    let mut action = e.action.as_str();
    if reverse {
        match action {
            "INSERT" => {
                action = "DELETE";
                before = after.clone();
            }
            "DELETE" => {
                action = "INSERT";
                after = before.clone();
            }
            "UPDATE" => std::mem::swap(&mut before, &mut after),
            _ => {}
        }
    }
    Ok(match action {
        "INSERT" => {
            let cols = after
                .keys()
                .map(|k| identifier(k))
                .collect::<Result<Vec<_>>>()?
                .join(", ");
            let vals = after
                .values()
                .map(|v| literal(v, e.encoding))
                .collect::<Result<Vec<_>>>()?
                .join(", ");
            let verb = if !reverse && !strict {
                "INSERT IGNORE INTO"
            } else {
                "INSERT INTO"
            };
            format!("{verb} {table} ({cols}) VALUES ({vals})")
        }
        "DELETE" => format!(
            "DELETE FROM {table} WHERE {} LIMIT 1",
            predicate(&before, e.encoding, strict)?
        ),
        "UPDATE" => {
            let sets = after
                .iter()
                .map(|(k, v)| Ok(format!("{} = {}", identifier(k)?, literal(v, e.encoding)?)))
                .collect::<Result<Vec<_>>>()?
                .join(", ");
            format!(
                "UPDATE {table} SET {sets} WHERE {} LIMIT 1",
                predicate(&before, e.encoding, strict)?
            )
        }
        _ => bail!("unknown action"),
    })
}
