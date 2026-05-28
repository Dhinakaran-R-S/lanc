// przma-nif/src/sync_nif.rs
//
// Offline-first sync NIFs.
//
// These NIFs enable the offline→online sync pattern:
//
//   1. pzdb_sync_table  — copy all non-deleted rows from a local Lance table
//                         to a remote Lance table (local or s3://).
//                         Same merge_insert semantics as pzdb_upsert, so it
//                         is safe to run while the remote already has rows.
//
//   2. pzdb_read_delta  — read rows from a table as JSON for inspection.
//
//   3. pzdb_cas_sync    — copy BLAKE3 CAS blobs from local storage to a
//                         remote target (local path or S3 — Phase 5).
//
//   4. pzdb_cache_evict — no-op; API compatibility with the 100K-build NIF.

use arrow_array::{RecordBatch, RecordBatchIterator};
use futures::TryStreamExt;
use lancedb::query::{QueryBase, ExecutableQuery};
use arrow_schema::ArrowError;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use rustler::{Encoder, Env, Term};
use crate::{err_atom, ok_json, runtime, with_occ_retry, pzdb_connect};

// ─── SYNC TABLE ──────────────────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct SyncResult {
    pub table_path:     String,
    pub rows_synced:    usize,
    pub remote_version: u64,
    pub local_version:  u64,
    pub skipped:        bool,
    pub duration_ms:    u64,
}

/// Copy all non-deleted rows from a local Lance table to a remote Lance table.
///
/// Arguments:
///   local_base    — local vault root (e.g. "/var/przma/vaults")
///   remote_base   — remote vault root (e.g. "/tmp/remote" or "s3://bucket/vaults")
///   table_path    — relative path (e.g. "did:web:alice.com/calendar/core/events")
///   since_version — skip if local version has not advanced past this (0 = always sync)
#[rustler::nif(schedule = "DirtyIo")]
pub fn pzdb_sync_table<'a>(
    env:           Env<'a>,
    local_base:    String,
    remote_base:   String,
    table_path:    String,
    since_version: i64,
) -> Term<'a> {
    let start = std::time::Instant::now();

    runtime().block_on(async {
        let local_conn = match pzdb_connect(&local_base).await {
            Ok(c)  => c,
            Err(e) => return err_atom(env, &format!("local connect: {}", e)),
        };
        let local_table = match local_conn.open_table(&table_path).execute().await {
            Ok(t)  => t,
            Err(e) => return err_atom(env, &format!("local open_table({}): {}", table_path, e)),
        };

        let local_version = local_table.version().await.unwrap_or(0);

        if since_version > 0 && local_version <= since_version as u64 {
            return ok_json(env, &SyncResult {
                table_path,
                rows_synced:    0,
                remote_version: since_version as u64,
                local_version,
                skipped:        true,
                duration_ms:    start.elapsed().as_millis() as u64,
            });
        }

        let schema = match local_table.schema().await {
            Ok(s)  => s,
            Err(e) => return err_atom(env, &format!("schema: {}", e)),
        };

        let batches: Vec<RecordBatch> = match local_table
            .query()
            .execute()
            .await
        {
            Ok(stream) => match stream.try_collect::<Vec<RecordBatch>>().await {
                Ok(b)  => b,
                Err(e) => return err_atom(env, &format!("scan: {}", e)),
            },
            Err(e) => return err_atom(env, &format!("query: {}", e)),
        };

        let rows_synced = batches.iter().map(|b| b.num_rows()).sum::<usize>();

        // On Windows, lancedb::connect("s3://bucket/prefix") stores the prefix
        // via PathBuf, and PathBuf::join produces backslash keys on Windows.
        // Fix: connect to just the bucket and prepend the prefix to table_path
        // using an explicit '/' so object_store::Path handles the separator.
        let (remote_connect, remote_tpath) = s3_split_uri_and_table(&remote_base, &table_path);

        let remote_conn = match pzdb_connect(&remote_connect).await {
            Ok(c)  => c,
            Err(e) => return err_atom(env, &format!("remote connect: {}", e)),
        };

        let remote_table = match remote_conn.open_table(&remote_tpath).execute().await {
            Ok(t)  => t,
            Err(_) => match remote_conn
                .create_empty_table(&remote_tpath, schema)
                .execute()
                .await
            {
                Ok(t)  => t,
                Err(e) => return err_atom(env, &format!("remote create_empty_table: {}", e)),
            },
        };

        if !batches.is_empty() {
            let batch_schema = batches[0].schema();
            let result = with_occ_retry(|| {
                let bs           = batches.clone();
                let table_clone  = remote_table.clone();   // Arc clone — cheap
                let sch          = batch_schema.clone();
                async move {
                    let reader = RecordBatchIterator::new(
                        bs.into_iter().map(|b| Ok::<_, ArrowError>(b)),
                        sch,
                    );
                    let mut b = table_clone.merge_insert(&["id"]);
                    b.when_matched_update_all(None);
                    b.when_not_matched_insert_all();
                    b.execute(Box::new(reader)).await
                }
            }).await;

            if let Err(e) = result {
                return err_atom(env, &format!("remote upsert: {}", e));
            }
        }

        let remote_version = remote_table.version().await.unwrap_or(0);

        ok_json(env, &SyncResult {
            table_path,
            rows_synced,
            remote_version,
            local_version,
            skipped:     false,
            duration_ms: start.elapsed().as_millis() as u64,
        })
    })
}

// ─── READ DELTA ──────────────────────────────────────────────────────────────

#[rustler::nif(schedule = "DirtyIo")]
pub fn pzdb_read_delta<'a>(
    env:           Env<'a>,
    base_path:     String,
    table_path:    String,
    since_version: i64,
    limit:         u32,
) -> Term<'a> {
    runtime().block_on(async {
        let conn = match pzdb_connect(&base_path).await {
            Ok(c)  => c,
            Err(e) => return err_atom(env, &e.to_string()),
        };
        let table = match conn.open_table(&table_path).execute().await {
            Ok(t)  => t,
            Err(_) => return ok_json(env, &serde_json::json!({
                "records": [],
                "version": 0,
                "count":   0,
            })),
        };

        let version = table.version().await.unwrap_or(0);

        if since_version > 0 && version <= since_version as u64 {
            return ok_json(env, &serde_json::json!({
                "records": [],
                "version": version,
                "count":   0,
            }));
        }

        let batches: Vec<RecordBatch> = match table
            .query()
            .limit(limit as usize)
            .execute()
            .await
        {
            Ok(s)  => s.try_collect::<Vec<RecordBatch>>().await.unwrap_or_default(),
            Err(e) => return err_atom(env, &e.to_string()),
        };

        let records: Vec<serde_json::Value> = batches.iter()
            .flat_map(|b: &RecordBatch| {
                (0..b.num_rows()).filter_map(|i| crate::batch_row_to_json(b, i).ok())
            })
            .collect();

        let count = records.len();
        ok_json(env, &serde_json::json!({
            "records": records,
            "version": version,
            "count":   count,
        }))
    })
}

// ─── CAS SYNC ────────────────────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct CasSyncStats {
    pub uploaded:    usize,
    pub skipped:     usize,
    pub failed:      usize,
    pub duration_ms: u64,
}

#[rustler::nif(schedule = "DirtyIo")]
pub fn pzdb_cas_sync<'a>(
    env:            Env<'a>,
    local_cas_root: String,
    remote_target:  String,
    _did:           String,
    hashes_json:    String,
) -> Term<'a> {
    let hashes: Vec<String> = match serde_json::from_str(&hashes_json) {
        Ok(h)  => h,
        Err(e) => return err_atom(env, &format!("Invalid hashes JSON: {}", e)),
    };

    let start = std::time::Instant::now();

    runtime().block_on(async {
        let mut uploaded = 0usize;
        let mut skipped  = 0usize;
        let mut failed   = 0usize;

        for hash in &hashes {
            if hash.len() != 64 {
                failed += 1;
                continue;
            }
            let shard = &hash[..2];
            // Use format! to match pzdb_cas_store which also uses format! — PathBuf::join
            // produces backslashes on Windows, causing exists() to return false.
            let local_path = std::path::Path::new(&format!(
                "{}/cas/{}/{}", local_cas_root, shard, hash
            )).to_path_buf();

            if !local_path.exists() {
                failed += 1;
                continue;
            }

            let result = if remote_target.starts_with("s3://") {
                sync_cas_blob_s3(&local_path, &remote_target, shard, hash).await
            } else {
                sync_cas_blob_local(&local_path, &remote_target, shard, hash).await
            };

            match result {
                BlobSyncResult::Uploaded => uploaded += 1,
                BlobSyncResult::Skipped  => skipped  += 1,
                BlobSyncResult::Failed   => failed   += 1,
            }
        }

        ok_json(env, &CasSyncStats {
            uploaded,
            skipped,
            failed,
            duration_ms: start.elapsed().as_millis() as u64,
        })
    })
}

// ─── PATH HELPERS ────────────────────────────────────────────────────────────

/// Split "s3://bucket/prefix" + "table" → ("s3://bucket", "prefix/table").
///
/// When LanceDB connects to just the bucket root, object_store::Path (which
/// always uses '/') owns the separator — avoiding Windows PathBuf backslashes.
/// If remote_base has no sub-path (e.g. "s3://bucket"), returns unchanged.
fn s3_split_uri_and_table(s3_uri: &str, table: &str) -> (String, String) {
    if !s3_uri.starts_with("s3://") {
        return (s3_uri.to_string(), table.to_string());
    }
    let rest = &s3_uri["s3://".len()..];
    match rest.find('/') {
        Some(i) => {
            let bucket = &rest[..i];
            let prefix = rest[i + 1..].trim_end_matches('/');
            let full_table = if prefix.is_empty() {
                table.to_string()
            } else {
                format!("{}/{}", prefix, table)
            };
            (format!("s3://{}", bucket), full_table)
        }
        None => (s3_uri.to_string(), table.to_string()),
    }
}

// ─── CACHE EVICT ─────────────────────────────────────────────────────────────

#[rustler::nif]
pub fn pzdb_cache_evict<'a>(env: Env<'a>) -> Term<'a> {
    crate::atoms::ok().encode(env)
}

// ─── PRIVATE — CAS BLOB COPY ─────────────────────────────────────────────────

enum BlobSyncResult { Uploaded, Skipped, Failed }

async fn sync_cas_blob_local(
    local_path:  &PathBuf,
    remote_root: &str,
    shard:       &str,
    hash:        &str,
) -> BlobSyncResult {
    let dst = PathBuf::from(remote_root)
        .join("cas")
        .join(shard)
        .join(hash);

    if dst.exists() {
        return BlobSyncResult::Skipped;
    }

    if let Some(parent) = dst.parent() {
        if tokio::fs::create_dir_all(parent).await.is_err() {
            return BlobSyncResult::Failed;
        }
    }

    match tokio::fs::copy(local_path, &dst).await {
        Ok(_)  => BlobSyncResult::Uploaded,
        Err(_) => BlobSyncResult::Failed,
    }
}

async fn sync_cas_blob_s3(
    local_path: &PathBuf,
    s3_uri:     &str,
    shard:      &str,
    hash:       &str,
) -> BlobSyncResult {
    use object_store::{ObjectStore, path::Path as OsPath};
    use object_store::aws::AmazonS3Builder;
    use bytes::Bytes;

    // Parse "s3://bucket/prefix" → (bucket, prefix)
    let rest = match s3_uri.strip_prefix("s3://") {
        Some(s) => s,
        None    => return BlobSyncResult::Failed,
    };
    let (bucket, prefix) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i + 1..]),
        None    => (rest, ""),
    };

    let store = {
        let mut b = AmazonS3Builder::from_env().with_bucket_name(bucket);

        if let Ok(ep) = std::env::var("PZDB_S3_ENDPOINT") {
            b = b.with_endpoint(ep);
        }
        // Default path-style when a custom endpoint is configured
        let path_style = std::env::var("PZDB_S3_PATH_STYLE")
            .map(|v| v == "true")
            .unwrap_or_else(|_| std::env::var("PZDB_S3_ENDPOINT").is_ok());
        if path_style {
            b = b.with_virtual_hosted_style_request(false);
        }

        match b.build() {
            Ok(s)  => s,
            Err(e) => {
                tracing::warn!(error = %e, "pzdb_cas_sync: failed to build S3 store");
                return BlobSyncResult::Failed;
            }
        }
    };

    let key = if prefix.is_empty() {
        format!("cas/{}/{}", shard, hash)
    } else {
        format!("{}/cas/{}/{}", prefix, shard, hash)
    };
    let object_path = OsPath::from(key.as_str());

    // Skip if already present (idempotent)
    if store.head(&object_path).await.is_ok() {
        return BlobSyncResult::Skipped;
    }

    let bytes = match tokio::fs::read(local_path).await {
        Ok(b)  => Bytes::from(b),
        Err(e) => {
            tracing::warn!(error = %e, "pzdb_cas_sync: local read failed");
            return BlobSyncResult::Failed;
        }
    };

    match store.put(&object_path, bytes.into()).await {
        Ok(_)  => BlobSyncResult::Uploaded,
        Err(e) => {
            tracing::warn!(error = %e, key = %key, "pzdb_cas_sync: S3 put failed");
            BlobSyncResult::Failed
        }
    }
}
