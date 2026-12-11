//! Typed row images compatible with Go row encoding v1/v2.
use anyhow::{Result, bail, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::LazyLock,
};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Value {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub value: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub charset: String,
}
pub type Row = BTreeMap<String, Value>;
static NUMBER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$").unwrap());
static CHARSET: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[a-zA-Z][a-zA-Z0-9_]*$").unwrap());
static TEMPORAL: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^-?[0-9][0-9: .-]*$").unwrap());
static TIMESTAMP: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[0-9]+(\.[0-9]{1,6})?$").unwrap());
impl Value {
    pub fn float(number: f64) -> Self {
        let scientific = format!("{number:e}");
        let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
        let exponent = exponent.parse::<i32>().unwrap_or(0);
        let value = if !(-4..6).contains(&exponent) {
            format!("{mantissa}e{exponent:+03}")
        } else {
            number.to_string()
        };
        Self::new("float", value)
    }
    pub fn new(kind: &str, value: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            value: value.into(),
            charset: String::new(),
        }
    }
    pub fn text(bytes: &[u8], charset: &str) -> Self {
        let charset = if charset.is_empty() {
            "utf8mb4"
        } else {
            charset
        };
        let utf = matches!(charset, "utf8mb4" | "utf8mb3" | "utf8" | "ascii");
        match std::str::from_utf8(bytes) {
            Ok(s) if utf => Self {
                kind: "text".into(),
                value: s.into(),
                charset: charset.into(),
            },
            _ => Self {
                kind: "text_bytes".into(),
                value: STANDARD.encode(bytes),
                charset: charset.into(),
            },
        }
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            matches!(self.kind.as_str(), "text" | "text_bytes") || self.charset.is_empty(),
            "charset only allowed for text"
        );
        match self.kind.as_str() {
            "null" => ensure!(self.value.is_empty(), "NULL contains a value"),
            "integer" => {
                self.value
                    .parse::<i64>()
                    .map_err(|_| anyhow::anyhow!("invalid signed integer"))?;
            }
            "unsigned" => {
                ensure!(!self.value.starts_with('+'), "invalid unsigned integer");
                self.value
                    .parse::<u64>()
                    .map_err(|_| anyhow::anyhow!("invalid unsigned integer"))?;
            }
            "number" | "decimal" => {
                ensure!(NUMBER.is_match(&self.value), "invalid numeric literal")
            }
            "float" => ensure!(
                NUMBER.is_match(&self.value) && self.value.parse::<f64>().is_ok_and(f64::is_finite),
                "invalid finite float"
            ),
            "bool" => ensure!(matches!(self.value.as_str(), "0" | "1"), "invalid boolean"),
            "timestamp" => {
                ensure!(TIMESTAMP.is_match(&self.value), "invalid timestamp");
                self.value.split('.').next().unwrap().parse::<i64>()?;
            }
            "text" | "text_bytes" => {
                ensure!(CHARSET.is_match(&self.charset), "invalid charset");
                if self.kind == "text_bytes" {
                    STANDARD
                        .decode(&self.value)
                        .map_err(|_| anyhow::anyhow!("invalid text base64"))?;
                } else {
                    ensure!(
                        matches!(
                            self.charset.as_str(),
                            "utf8mb4" | "utf8mb3" | "utf8" | "ascii"
                        ),
                        "text requires UTF-8 charset"
                    );
                    ensure!(
                        self.charset != "ascii" || self.value.is_ascii(),
                        "invalid ASCII text"
                    );
                }
            }
            "binary" => {
                STANDARD
                    .decode(&self.value)
                    .map_err(|_| anyhow::anyhow!("invalid binary base64"))?;
            }
            "json" => {
                serde_json::from_str::<serde_json::Value>(&self.value)
                    .map_err(|_| anyhow::anyhow!("invalid JSON value"))?;
            }
            "temporal" => ensure!(TEMPORAL.is_match(&self.value), "invalid temporal literal"),
            _ => bail!("unsupported row value type"),
        }
        Ok(())
    }
    pub fn display(&self) -> String {
        match self.kind.as_str() {
            "null" => "NULL".into(),
            "text" => serde_json::to_string(&self.value).unwrap(),
            "text_bytes" => format!(
                "{} bytes {}",
                self.charset,
                hex::encode(STANDARD.decode(&self.value).unwrap_or_default())
            ),
            "binary" => format!(
                "binary {}",
                hex::encode(STANDARD.decode(&self.value).unwrap_or_default())
            ),
            "bool" => (self.value == "1").to_string(),
            "timestamp" => {
                let (s, f) = self.value.split_once('.').unwrap_or((&self.value, ""));
                let seconds = s.parse().unwrap_or(0);
                let nanos = format!("{f:0<9}").parse().unwrap_or(0);
                chrono::DateTime::from_timestamp(seconds, nanos)
                    .map(|t| format!("{} UTC", t.format("%Y-%m-%d %H:%M:%S%.f")))
                    .unwrap_or(self.value.clone())
            }
            _ => self.value.clone(),
        }
    }
}
pub fn decode(raw: &str, version: i64) -> Result<Row> {
    ensure!(matches!(version, 0..=2), "unsupported row encoding");
    let fields = serde_json::from_str::<crate::json::Object>(raw)
        .map_err(|_| anyhow::anyhow!("invalid or duplicate row columns"))?
        .0;
    let mut row = Row::new();
    for (key, raw) in fields {
        ensure!(
            !key.is_empty() && !key.contains('\0'),
            "invalid column name"
        );
        let value = if version == 2 {
            crate::json::strict::<Value>(raw.get())?
        } else {
            match serde_json::from_str::<serde_json::Value>(raw.get())? {
                serde_json::Value::Null => Value::new("null", ""),
                serde_json::Value::Number(n) => Value::new("number", n.to_string()),
                serde_json::Value::String(s) => Value::text(s.as_bytes(), "utf8mb4"),
                serde_json::Value::Bool(b) => Value::new("bool", if b { "1" } else { "0" }),
                _ => bail!("unsupported legacy row value"),
            }
        };
        value.validate()?;
        row.insert(key, value);
    }
    ensure!(!row.is_empty(), "empty row image");
    Ok(row)
}
pub fn encode(row: &Row) -> Result<String> {
    ensure!(!row.is_empty(), "empty row image");
    for (k, v) in row {
        ensure!(!k.is_empty() && !k.contains('\0'), "invalid column");
        v.validate()?;
    }
    crate::json::canonical(row)
}
#[derive(Clone, Debug, Serialize)]
pub struct Difference {
    pub column: String,
    pub before: String,
    pub after: String,
    pub changed: bool,
}
pub fn diff(before: &Row, after: &Row, only_changed: bool) -> Vec<Difference> {
    let keys: BTreeSet<_> = before.keys().chain(after.keys()).collect();
    keys.into_iter()
        .filter_map(|k| {
            let a = before.get(k);
            let b = after.get(k);
            let changed = a != b;
            if only_changed && !changed {
                return None;
            }
            let mut left = a.map(Value::display).unwrap_or("(not recorded)".into());
            let mut right = b.map(Value::display).unwrap_or("(not recorded)".into());
            if let (Some(a), Some(b)) = (a, b) {
                if left == right && a.kind != b.kind {
                    left += &format!(" ({})", a.kind);
                    right += &format!(" ({})", b.kind);
                }
            }
            Some(Difference {
                column: k.clone(),
                before: left,
                after: right,
                changed,
            })
        })
        .collect()
}
