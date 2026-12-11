use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
pub type Mapping = BTreeMap<String, String>;
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Event {
    pub id: i64,
    pub file: String,
    pub pos: i64,
    pub timestamp: String,
    pub action: String,
    pub schema: String,
    pub table: String,
    pub pk: String,
    pub file_id: i64,
    pub source: String,
    pub prefix: String,
    pub sequence: i64,
    pub start: i64,
    pub row_index: i64,
    pub encoding: i64,
    pub metadata_status: String,
    pub snapshot_id: i64,
    pub table_id: u64,
    pub before_key: String,
    pub after_key: String,
    pub before: String,
    pub after: String,
    pub snapshot: Option<std::sync::Arc<Snapshot>>,
    pub origin: String,
    pub transaction_id: String,
    pub ordinal: i64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Column {
    pub name: String,
    pub data_type: String,
    pub column_type: String,
    pub charset: String,
    pub collation: String,
    pub nullable: bool,
    pub generated: bool,
    pub pk_ordinal: i64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableMap {
    pub types: String,
    pub meta: Vec<u16>,
    pub nullable: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub version: i64,
    pub columns: Vec<Column>,
    pub table_map: TableMap,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Filter {
    pub source: String,
    pub schema: String,
    pub table: String,
    pub action: String,
    pub from: String,
    pub to: String,
    pub pk: String,
    pub key: String,
    pub event_id: i64,
}
impl Event {
    pub fn order(&self) -> (&str, &str, i64, i64, i64, &str, i64) {
        (
            &self.source,
            &self.prefix,
            self.sequence,
            self.start,
            self.row_index,
            &self.timestamp,
            self.id,
        )
    }
}
