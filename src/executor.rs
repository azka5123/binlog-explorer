use crate::{
    metadata,
    model::{Column, Event},
    operations::{Group, Plan},
    rowdata, sqlgen,
};
use anyhow::{Result, ensure};
use mysql::{Conn, Value, prelude::Queryable};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicBool, Ordering},
};
#[derive(Clone, Debug, Default, Serialize)]
pub struct GroupResult {
    pub transaction_id: String,
    pub status: String,
    pub selected: usize,
    pub source_rows: i64,
    pub applied: usize,
    pub staged: usize,
    pub partial: bool,
    #[serde(skip_serializing_if = "is_zero")]
    pub failed_event_id: i64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub reason: String,
    #[serde(skip_serializing_if = "is_zero_u16")]
    pub mysql_code: u16,
    #[serde(skip_serializing_if = "is_false")]
    pub matching_post_state: bool,
}
fn is_zero(n: &i64) -> bool {
    *n == 0
}
fn is_zero_u16(n: &u16) -> bool {
    *n == 0
}
fn is_false(b: &bool) -> bool {
    !*b
}
#[derive(Clone, Debug, Default, Serialize)]
pub struct Report {
    pub groups: Vec<GroupResult>,
    pub applied: usize,
    pub committed: usize,
    pub rolled_back: usize,
    pub unknown: usize,
    pub session_restored: bool,
}
#[derive(Clone, Debug, Default)]
pub struct Outcome {
    pub report: Report,
    pub error: Option<String>,
}
fn mysql_code(e: &mysql::Error) -> u16 {
    if let mysql::Error::MySqlError(e) = e {
        e.code
    } else {
        0
    }
}
fn safe_error(phase: &str, reason: &str, id: &str, event: i64, code: u16) -> String {
    format!("{phase}: {reason} (transaction {id}, event {event}, MySQL code {code})")
}
pub fn execute(
    plan: &Plan,
    options: mysql::Opts,
    cancel: &AtomicBool,
    mut progress: impl FnMut(&GroupResult),
) -> Outcome {
    let mut out = Outcome::default();
    if let Err(e) = plan.validate() {
        out.error = Some(e.to_string());
        return out;
    }
    if plan.groups.is_empty() {
        return out;
    }
    let mut conn = match Conn::new(options) {
        Ok(c) => c,
        Err(e) => {
            out.error = Some(safe_error(
                "connect",
                "target_connection",
                "",
                0,
                mysql_code(&e),
            ));
            return out;
        }
    };
    if let Err(e) = preflight(&mut conn, plan, cancel) {
        out.error = Some(e.to_string());
        return out;
    }
    let mut session:Vec<Value>=match conn.query_first::<mysql::Row,_>("SELECT @@SESSION.sql_mode,@@SESSION.time_zone,@@SESSION.foreign_key_checks,@@SESSION.character_set_client,@@SESSION.character_set_results,@@SESSION.character_set_connection,@@SESSION.collation_connection"){
        Ok(Some(row))=>row.unwrap(),_=>{out.error=Some(safe_error("session","read_session","",0,0));return out;}};
    // Bind foreign_key_checks as an integer, matching Go rather than raw text protocol bytes.
    let foreign_keys = match mysql::from_value_opt::<u64>(session[2].clone()) {
        Ok(n) => n,
        Err(_) => {
            out.error = Some(safe_error("session", "read_foreign_key_checks", "", 0, 0));
            return out;
        }
    };
    session[2] = Value::UInt(foreign_keys);
    let setup = (|| -> Result<()> {
        let mut mode = String::from_utf8(match &session[0] {
            Value::Bytes(b) => b.clone(),
            _ => Vec::new(),
        })?;
        for required in ["STRICT_ALL_TABLES", "NO_AUTO_VALUE_ON_ZERO"] {
            if !mode
                .split(',')
                .any(|m| m.trim().eq_ignore_ascii_case(required))
            {
                if !mode.is_empty() {
                    mode.push(',');
                }
                mode += required;
            }
        }
        conn.exec_drop("SET SESSION sql_mode=?", (mode,))?;
        conn.query_drop("SET SESSION time_zone='+00:00'")?;
        conn.query_drop("SET SESSION foreign_key_checks=1")?;
        conn.query_drop("SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci")?;
        Ok(())
    })();
    if setup.is_err() {
        out.error = Some(safe_error("session", "setup_session", "", 0, 0));
    } else {
        for g in plan.ordered_groups() {
            let result = execute_group(&mut conn, plan, g, cancel);
            let failed = !result.reason.is_empty();
            match result.status.as_str() {
                "committed" => {
                    out.report.committed += 1;
                    out.report.applied += result.applied;
                }
                "rolled_back" => out.report.rolled_back += 1,
                "unknown" => out.report.unknown += 1,
                _ => {}
            }
            progress(&result);
            if failed && out.error.is_none() {
                out.error = Some(safe_error(
                    "execute",
                    &result.reason,
                    &result.transaction_id,
                    result.failed_event_id,
                    result.mysql_code,
                ));
            }
            let stop = failed
                && (result.status != "rolled_back"
                    || !plan.options.continue_on_error
                    || cancel.load(Ordering::Relaxed));
            out.report.groups.push(result);
            if stop {
                break;
            }
        }
    }
    let mut restored = true;
    for (name, value) in [
        "sql_mode",
        "time_zone",
        "foreign_key_checks",
        "character_set_client",
        "character_set_results",
        "character_set_connection",
        "collation_connection",
    ]
    .iter()
    .zip(session)
    {
        if conn
            .exec_drop(format!("SET SESSION {name}=?"), (value,))
            .is_err()
        {
            restored = false;
        }
    }
    out.report.session_restored = restored;
    if !restored {
        let message = "session restore failed; target connection discarded";
        out.error = Some(
            out.error
                .map_or(message.into(), |s| format!("{s}; {message}")),
        );
    }
    out
}
fn preflight(conn: &mut Conn, plan: &Plan, cancel: &AtomicBool) -> Result<()> {
    let mut cache = BTreeMap::<(String, String), Vec<Column>>::new();
    for g in &plan.groups {
        for index in &g.indexes {
            ensure!(!cancel.load(Ordering::Relaxed), "operation cancelled");
            let e = &plan.events[*index];
            let schema = plan
                .options
                .mapping
                .get(&e.schema)
                .filter(|s| !s.is_empty())
                .unwrap_or(&e.schema);
            let key = (schema.clone(), e.table.clone());
            if !cache.contains_key(&key) {
                let cols = metadata::load(conn, schema, &e.table)
                    .map_err(|_| anyhow::anyhow!("preflight: target_metadata (event {})", e.id))?;
                let engine:Option<String>=conn.exec_first("SELECT ENGINE FROM information_schema.tables WHERE TABLE_SCHEMA=? AND TABLE_NAME=?",(schema,&e.table)).map_err(|_|anyhow::anyhow!("preflight: target_engine"))?;
                ensure!(
                    engine
                        .as_ref()
                        .is_some_and(|s| s.eq_ignore_ascii_case("InnoDB")),
                    "atomic execution requires target InnoDB"
                );
                if cache.len() >= 256 {
                    cache.clear();
                }
                cache.insert(key.clone(), cols);
            }
            metadata::check_event(e, &cache[&key])?;
            sqlgen::generate(e, &plan.options.mapping, plan.options.reverse, true)?;
        }
    }
    Ok(())
}
fn execute_group(conn: &mut Conn, plan: &Plan, g: &Group, cancel: &AtomicBool) -> GroupResult {
    let mut r = GroupResult {
        transaction_id: g.transaction.id.clone(),
        status: "not_run".into(),
        selected: g.indexes.len(),
        source_rows: g.transaction.row_count,
        partial: g.partial,
        ..Default::default()
    };
    if cancel.load(Ordering::Relaxed) {
        r.reason = "canceled".into();
        return r;
    }
    if let Err(e) = conn.query_drop("START TRANSACTION") {
        r.reason = "begin_failed".into();
        r.mysql_code = mysql_code(&e);
        return r;
    }
    let events = plan.ordered_events(g);
    let mut failed = None;
    for e in events {
        r.failed_event_id = e.id;
        if cancel.load(Ordering::Relaxed) {
            r.reason = "canceled".into();
            failed = Some(e);
            break;
        }
        let statement = match sqlgen::generate(e, &plan.options.mapping, plan.options.reverse, true)
        {
            Ok(s) => s,
            Err(_) => {
                r.reason = "SQL_generation".into();
                failed = Some(e);
                break;
            }
        };
        if let Err(error) = conn.query_drop(statement) {
            r.mysql_code = mysql_code(&error);
            r.reason = if r.mysql_code == 1062 {
                "duplicate"
            } else {
                "target_error"
            }
            .into();
            failed = Some(e);
            break;
        }
        let affected = conn.affected_rows();
        match conn.query_first::<i64, _>("SHOW COUNT(*) WARNINGS") {
            Ok(Some(0)) => {}
            Ok(Some(_)) => {
                r.reason = "warning".into();
                failed = Some(e);
                break;
            }
            _ => {
                r.reason = "warning_check_failed".into();
                failed = Some(e);
                break;
            }
        }
        if affected != 1 {
            r.reason = if affected == 0 {
                "no_rows"
            } else {
                "unexpected_affected_count"
            }
            .into();
            failed = Some(e);
            break;
        }
        r.staged += 1;
    }
    if let Some(e) = failed {
        match conn.query_drop("ROLLBACK") {
            Ok(()) => {
                r.status = "rolled_back".into();
                if !cancel.load(Ordering::Relaxed)
                    && matches!(r.reason.as_str(), "duplicate" | "no_rows")
                {
                    r.matching_post_state = matching_post_state(conn, plan, e);
                }
            }
            Err(error) => {
                r.status = "unknown".into();
                r.reason = "rollback_outcome_unknown".into();
                r.mysql_code = mysql_code(&error);
            }
        }
    } else {
        r.failed_event_id = 0;
        match conn.query_drop("COMMIT") {
            Ok(()) => {
                r.status = "committed".into();
                r.applied = r.staged;
            }
            Err(error) => {
                r.status = "unknown".into();
                r.reason = "commit_outcome_unknown".into();
                r.mysql_code = mysql_code(&error);
            }
        }
    }
    r
}
fn matching_post_state(conn: &mut Conn, plan: &Plan, e: &Event) -> bool {
    let check = (|| -> Result<bool> {
        let schema = plan
            .options
            .mapping
            .get(&e.schema)
            .filter(|s| !s.is_empty())
            .unwrap_or(&e.schema);
        let cols = metadata::load(conn, schema, &e.table)?;
        metadata::check_event(e, &cols)?;
        if !cols.iter().any(|c| c.pk_ordinal > 0) {
            return Ok(false);
        }
        let (raw, present) = if plan.options.reverse {
            match e.action.as_str() {
                "INSERT" => (&e.after, false),
                _ => (&e.before, true),
            }
        } else {
            match e.action.as_str() {
                "DELETE" => (&e.before, false),
                _ => (&e.after, true),
            }
        };
        let mut row = rowdata::decode(raw, e.encoding)?;
        if !present {
            row.retain(|k, _| cols.iter().any(|c| c.name == *k && c.pk_ordinal > 0));
        }
        let q = format!(
            "SELECT 1 FROM {}.{} WHERE {} LIMIT 1",
            sqlgen::identifier(schema)?,
            sqlgen::identifier(&e.table)?,
            sqlgen::predicate(&row, e.encoding, present)?
        );
        let one: Option<i64> = conn.query_first(q)?;
        Ok(if present {
            one == Some(1)
        } else {
            one.is_none()
        })
    })();
    check.unwrap_or(false)
}
