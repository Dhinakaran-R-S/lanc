// przma-nif/src/lib.rs
//
// Enterprise pzdb NIF — crate root.
//
// Shared utilities (runtime, atoms, helpers, OCC retry) live here so both
// pzdb_nif and sync_nif can use them without duplication.

pub mod pzdb_nif;
pub mod sync_nif;
pub mod schema_registry;
pub mod uri_resolver;
pub mod cas_nif;

use std::sync::OnceLock;
use tokio::runtime::Runtime;
use rustler::{Encoder, Env, Term};
use serde::Serialize;

// ─── SHARED RUNTIME ──────────────────────────────────────────────────────────

static RUNTIME: OnceLock<Runtime> = OnceLock::new();

pub fn runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("Failed to build Tokio runtime")
    })
}

// ─── S3-AWARE CONNECT ────────────────────────────────────────────────────────
//
// Drop-in replacement for lancedb::connect(...).execute().await.
//
// For s3:// URIs applies custom endpoint from environment:
//   PZDB_S3_ENDPOINT          (highest priority — PRZMA-specific)
//   AWS_ENDPOINT_URL           (standard AWS SDK convention)
//   AWS_ENDPOINT               (legacy / object_store convention)
//
// For Linode Object Storage set:
//   PZDB_S3_ENDPOINT=https://in-maa-1.linodeobjects.com
//   AWS_DEFAULT_REGION=in-maa-1
//   AWS_ACCESS_KEY_ID=...
//   AWS_SECRET_ACCESS_KEY=...
//
// Set PZDB_S3_PATH_STYLE=true to force path-style requests.
// Default for custom endpoints is path-style (correct for Linode).

pub async fn pzdb_connect(uri: &str) -> Result<lancedb::Connection, lancedb::Error> {
    let mut builder = lancedb::connect(uri);

    if uri.starts_with("s3://") {
        // Custom endpoint — Linode, MinIO, Ceph, etc.
        if let Some(ep) = std::env::var("PZDB_S3_ENDPOINT")
            .or_else(|_| std::env::var("AWS_ENDPOINT_URL"))
            .or_else(|_| std::env::var("AWS_ENDPOINT"))
            .ok()
            .filter(|s| !s.is_empty())
        {
            builder = builder.storage_option("aws_endpoint", ep);
        }

        // Path-style vs virtual-hosted. Default: path-style when custom endpoint
        // is set (correct for Linode). Set PZDB_S3_PATH_STYLE=false to enable
        // virtual-hosted style (needed when endpoint already encodes the bucket).
        let path_style = std::env::var("PZDB_S3_PATH_STYLE")
            .map(|v| v != "false")
            .unwrap_or(true);
        if path_style {
            builder = builder.storage_option("aws_virtual_hosted_style_request", "false");
        }
    }

    builder.execute().await
}

// ─── ATOMS ───────────────────────────────────────────────────────────────────

pub mod atoms {
    rustler::atoms! {
        ok,
        error,
        nil,
    }
}

// ─── RESPONSE HELPERS ────────────────────────────────────────────────────────

pub fn ok_json<'a, T: Serialize>(env: Env<'a>, val: &T) -> Term<'a> {
    let json = serde_json::to_string(val).unwrap_or_else(|_| "null".to_string());
    (atoms::ok(), json).encode(env)
}

pub fn err_atom<'a>(env: Env<'a>, msg: &str) -> Term<'a> {
    (atoms::error(), msg).encode(env)
}

// ─── SHARED OCC RETRY ────────────────────────────────────────────────────────

const MAX_RETRIES:        u32  = 7;
const BASE_BACKOFF_MS:    u64  = 50;
const MAX_BACKOFF_MS:     u64  = 5_000;
const BACKOFF_MULTIPLIER: f64  = 2.0;
const JITTER_RANGE_MS:    u64  = 50;

pub async fn with_occ_retry<F, Fut, T>(op: F) -> Result<T, String>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<T, lancedb::Error>>,
{
    let mut attempt = 0u32;
    loop {
        match op().await {
            Ok(v)  => return Ok(v),
            Err(e) => {
                let msg = e.to_string();
                let is_conflict = msg.to_lowercase().contains("conflict")
                    || msg.to_lowercase().contains("version");

                if is_conflict && attempt < MAX_RETRIES {
                    attempt += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(
                        backoff_ms(attempt)
                    )).await;
                } else {
                    return Err(msg);
                }
            }
        }
    }
}

pub fn backoff_ms(attempt: u32) -> u64 {
    let base = BASE_BACKOFF_MS as f64 * BACKOFF_MULTIPLIER.powi(attempt as i32 - 1);
    let capped = base.min(MAX_BACKOFF_MS as f64) as u64;
    capped + rand_jitter()
}

fn rand_jitter() -> u64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut h = DefaultHasher::new();
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos()
        .hash(&mut h);
    h.finish() % JITTER_RANGE_MS
}

// ─── SHARED ROW SERIALISER ───────────────────────────────────────────────────

pub fn batch_row_to_json(
    batch: &arrow_array::RecordBatch,
    row:   usize,
) -> Result<serde_json::Value, String> {
    use arrow_array::Array;
    let mut map = serde_json::Map::new();
    for (i, field) in batch.schema().fields().iter().enumerate() {
        let col  = batch.column(i);
        let name = field.name().clone();
        let val = if col.is_null(row) {
            serde_json::Value::Null
        } else if let Some(a) = col.as_any().downcast_ref::<arrow_array::StringArray>() {
            serde_json::Value::String(a.value(row).to_string())
        } else if let Some(a) = col.as_any().downcast_ref::<arrow_array::Int64Array>() {
            serde_json::Value::Number(a.value(row).into())
        } else if let Some(a) = col.as_any().downcast_ref::<arrow_array::Int32Array>() {
            serde_json::Value::Number(a.value(row).into())
        } else if let Some(a) = col.as_any().downcast_ref::<arrow_array::Float32Array>() {
            serde_json::json!(a.value(row))
        } else if let Some(a) = col.as_any().downcast_ref::<arrow_array::BooleanArray>() {
            serde_json::Value::Bool(a.value(row))
        } else {
            serde_json::Value::Null
        };
        map.insert(name, val);
    }
    Ok(serde_json::Value::Object(map))
}

// ─── NIF REGISTRATION ────────────────────────────────────────────────────────

rustler::init!(
    "Elixir.PRZMA.Calendar.NIF",
    [
        pzdb_nif::pzdb_upsert,
        pzdb_nif::pzdb_batch_upsert,
        pzdb_nif::pzdb_read,
        pzdb_nif::pzdb_read_many,
        pzdb_nif::pzdb_soft_delete,
        pzdb_nif::pzdb_compact,
        pzdb_nif::pzdb_version,
        pzdb_nif::pzdb_provision_table,
        sync_nif::pzdb_sync_table,
        sync_nif::pzdb_read_delta,
        sync_nif::pzdb_cas_sync,
        sync_nif::pzdb_cache_evict,
        // CAS blob storage and URI dispatch (v5.1)
        cas_nif::pzdb_cas_lookup,
        cas_nif::pzdb_cas_store,
        cas_nif::pzdb_namespace_hash,
        cas_nif::pzdb_build_s3_uri,
        cas_nif::pzdb_resolve_uri,
    ]
);
