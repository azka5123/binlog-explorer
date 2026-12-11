use crate::model::Mapping;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::{fs, path::Path};
#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Mysql {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub database: String,
}
impl Default for Mysql {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".into(),
            port: 3306,
            user: "root".into(),
            password: String::new(),
            database: "information_schema".into(),
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Sqlite {
    pub path: String,
}
impl Default for Sqlite {
    fn default() -> Self {
        Self {
            path: "binlog.db".into(),
        }
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Scan {
    pub workers: i64,
    pub batch_rows: i64,
    pub batch_bytes_mb: i64,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Resources {
    pub max_memory_mb: i64,
    pub max_procs: i64,
    pub gc_percent: i64,
}
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub mysql: Mysql,
    pub sqlite: Sqlite,
    pub schema_mapping: Mapping,
    pub metadata_file: String,
    pub scan: Scan,
    pub resources: Resources,
}
impl Config {
    pub fn normalize(&mut self) -> Result<()> {
        for (value, default) in [
            (&mut self.scan.workers, 1),
            (&mut self.scan.batch_rows, 500),
            (&mut self.scan.batch_bytes_mb, 4),
            (&mut self.resources.max_memory_mb, 96),
            (&mut self.resources.max_procs, 1),
            (&mut self.resources.gc_percent, 30),
        ] {
            if *value == 0 {
                *value = default;
            }
        }
        ensure!(
            self.scan.workers > 0
                && self.scan.batch_rows > 0
                && (1..=64).contains(&self.scan.batch_bytes_mb),
            "invalid scan settings"
        );
        ensure!(
            self.resources.max_memory_mb >= 16
                && self.resources.max_memory_mb <= i64::MAX / 1048576
                && self.resources.max_procs > 0
                && self.resources.gc_percent > 0,
            "invalid resource settings"
        );
        Ok(())
    }
    pub fn load(path: &Path) -> Result<Self> {
        let raw =
            fs::read_to_string(path).map_err(|_| anyhow::anyhow!("cannot read config file"))?;
        let mut c: Self = serde_yaml::from_str(&raw)
            .map_err(|_| anyhow::anyhow!("invalid configuration YAML"))?;
        c.normalize()?;
        Ok(c)
    }
    pub fn save(&self, path: &Path) -> Result<()> {
        let mut c = self.clone();
        c.normalize()?;
        use std::io::Write;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let temporary = parent.join(format!(".bex-config-{}.tmp", std::process::id()));
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temporary)?;
        let result = (|| -> Result<()> {
            file.write_all(serde_yaml::to_string(&c)?.as_bytes())?;
            file.sync_all()?;
            fs::rename(&temporary, path)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result
    }
    pub fn mysql_options(&self, dsn: &str) -> Result<mysql::Opts> {
        if !dsn.is_empty() {
            return parse_dsn(dsn);
        }
        Ok(mysql::OptsBuilder::new()
            .ip_or_hostname(Some(&self.mysql.host))
            .tcp_port(self.mysql.port)
            .user(Some(&self.mysql.user))
            .pass(Some(&self.mysql.password))
            .db_name(Some(&self.mysql.database))
            .read_timeout(Some(std::time::Duration::from_secs(20)))
            .write_timeout(Some(std::time::Duration::from_secs(20)))
            .into())
    }
    pub fn metadata_pool(&self, dsn: &str) -> Result<mysql::Pool> {
        let constraints = mysql::PoolConstraints::new(0, 1).expect("valid serial metadata pool");
        let options = mysql::OptsBuilder::from_opts(self.mysql_options(dsn)?)
            .pool_opts(mysql::PoolOpts::default().with_constraints(constraints));
        mysql::Pool::new(options).map_err(|_| anyhow::anyhow!("cannot initialize metadata pool"))
    }
}
pub fn parse_dsn(dsn: &str) -> Result<mysql::Opts> {
    if dsn.starts_with("mysql://") {
        return mysql::Opts::from_url(dsn).map_err(|_| anyhow::anyhow!("invalid MySQL DSN"));
    }
    let (credentials, rest) = dsn
        .rsplit_once("@tcp(")
        .ok_or_else(|| anyhow::anyhow!("DSN requires user:password@tcp(host:port)/database"))?;
    let (address, db) = rest
        .split_once(")/")
        .ok_or_else(|| anyhow::anyhow!("invalid DSN target"))?;
    let (user, password) = credentials.split_once(':').unwrap_or((credentials, ""));
    let (host, port) = address
        .rsplit_once(':')
        .ok_or_else(|| anyhow::anyhow!("DSN port required"))?;
    ensure!(
        !db.contains('?'),
        "DSN parameters are not supported; use config YAML"
    );
    Ok(mysql::OptsBuilder::new()
        .ip_or_hostname(Some(host.trim_matches(['[', ']'])))
        .tcp_port(
            port.parse()
                .map_err(|_| anyhow::anyhow!("invalid DSN port"))?,
        )
        .user(Some(user))
        .pass(Some(password))
        .db_name(Some(db))
        .read_timeout(Some(std::time::Duration::from_secs(20)))
        .write_timeout(Some(std::time::Duration::from_secs(20)))
        .into())
}
