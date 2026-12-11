//! Go-compatible canonical JSON and duplicate-field rejection.
use anyhow::{Result, ensure};
use serde::{
    Deserialize, Serialize,
    de::{DeserializeOwned, MapAccess, Visitor},
};
use serde_json::value::RawValue;
use std::{collections::BTreeMap, fmt};

pub struct Object(pub BTreeMap<String, Box<RawValue>>);
impl<'de> Deserialize<'de> for Object {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Object;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("an object with unique fields")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut m: M) -> Result<Object, M::Error> {
                let mut out = BTreeMap::new();
                while let Some(k) = m.next_key::<String>()? {
                    if out.contains_key(&k) {
                        return Err(serde::de::Error::custom("duplicate JSON field"));
                    }
                    out.insert(k, m.next_value()?);
                }
                Ok(Object(out))
            }
        }
        d.deserialize_map(V)
    }
}
fn validate(raw: &str, depth: usize) -> Result<()> {
    ensure!(depth <= 32, "JSON nesting limit exceeded");
    match raw.trim_start().chars().next() {
        Some('{') => {
            for v in serde_json::from_str::<Object>(raw)
                .map_err(|_| anyhow::anyhow!("invalid/duplicate JSON object"))?
                .0
                .values()
            {
                validate(v.get(), depth + 1)?;
            }
        }
        Some('[') => {
            for v in serde_json::from_str::<Vec<Box<RawValue>>>(raw)
                .map_err(|_| anyhow::anyhow!("invalid JSON array"))?
            {
                validate(v.get(), depth + 1)?;
            }
        }
        _ => {
            serde_json::from_str::<serde_json::Value>(raw)
                .map_err(|_| anyhow::anyhow!("invalid JSON value"))?;
        }
    }
    Ok(())
}
pub fn strict<T: DeserializeOwned>(raw: &str) -> Result<T> {
    validate(raw, 0)?;
    serde_json::from_str(raw).map_err(|_| anyhow::anyhow!("unknown or invalid JSON field"))
}
pub fn canonical<T: Serialize>(v: &T) -> Result<String> {
    Ok(serde_json::to_string(v)?
        .replace('&', "\\u0026")
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029"))
}
pub fn hash(raw: impl AsRef<[u8]>) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(raw.as_ref()))
}
pub fn path_hash(path: &std::path::Path) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        hash(path.as_os_str().as_bytes())
    }
    #[cfg(not(unix))]
    {
        hash(path.to_string_lossy().as_bytes())
    }
}
