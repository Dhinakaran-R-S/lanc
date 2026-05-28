// Offline-first sync — local vault → Phoenix pzdb server via HTTP API.
//
//   Desktop                Phoenix (file_controller.ex)
//   ───────                ────────────────────────────
//   local Lance   ──POST /api/files──▶  Files.upload()
//   local CAS                           └─ server CAS (BLAKE3, idempotent)
//                                       └─ server Lance (merge_insert)
//                                       └─ SyncQueue.enqueue()
//                                                │
//                                          SyncEngine → S3 / remote

use arrow_array::StringArray;
use futures::TryStreamExt;
use lancedb::query::{ExecutableQuery, QueryBase as _};
use serde::{Deserialize, Serialize};

use crate::lance;

// ── RESULT ────────────────────────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct SyncResult {
    pub did:          String,
    pub server_url:   String,
    pub files_synced: usize,
    pub files_failed: usize,
    pub duration_ms:  u64,
    pub error:        Option<String>,
}

// ── PUBLIC API ────────────────────────────────────────────────────────────────

/// Sync all local non-deleted files to the Phoenix pzdb server.
/// If the server's circuit breaker is open, resets it automatically and retries.
pub fn sync_vault(
    vault_base: &str,
    did:        &str,
    server_url: &str,
) -> Result<SyncResult, String> {
    let result = run_sync(vault_base, did, server_url)?;

    if is_circuit_open(&result) {
        reset_circuit(server_url);
        run_sync(vault_base, did, server_url)
    } else {
        Ok(result)
    }
}

// ── PRIVATE ───────────────────────────────────────────────────────────────────

fn is_circuit_open(r: &SyncResult) -> bool {
    r.files_failed > 0 && r.files_synced == 0
        && r.error.as_deref().map_or(false, |e| e.contains("circuit_open"))
}

fn reset_circuit(server_url: &str) {
    let server = server_url.trim_end_matches('/').to_string();
    lance::runtime().block_on(async move {
        let _ = reqwest::Client::new()
            .post(format!("{}/api/admin/reset-circuit", server))
            .send()
            .await;
        tokio::time::sleep(tokio::time::Duration::from_millis(800)).await;
    });
}

fn run_sync(vault_base: &str, did: &str, server_url: &str) -> Result<SyncResult, String> {
    let start    = std::time::Instant::now();
    let did_safe = lance::did_safe(did);
    let did_own  = did.to_string();
    let base     = vault_base.to_string();
    let server   = server_url.trim_end_matches('/').to_string();

    lance::runtime().block_on(async move {
        // ── 1. query non-deleted files from local Lance ───────────────────────
        let local_conn = lancedb::connect(&base).execute().await
            .map_err(|e| format!("local connect: {e}"))?;

        let table_name = lance::files_table_name(&did_own);

        let file_records = match local_conn.open_table(&table_name).execute().await {
            Err(_) => {
                return Ok(SyncResult {
                    did:          did_own,
                    server_url:   server,
                    files_synced: 0,
                    files_failed: 0,
                    duration_ms:  start.elapsed().as_millis() as u64,
                    error:        None,
                });
            }
            Ok(t) => {
                let batches: Vec<arrow_array::RecordBatch> = t
                    .query()
                    .only_if("deleted_at = 0")
                    .execute().await
                    .map_err(|e| format!("query files: {e}"))?
                    .try_collect::<Vec<_>>().await
                    .map_err(|e| format!("collect files: {e}"))?;

                extract_file_records(&batches)
            }
        };

        // ── 2. POST each file to Phoenix /api/files ───────────────────────────
        let client      = reqwest::Client::new();
        let mut synced      = 0usize;
        let mut failed      = 0usize;
        let mut first_error: Option<String> = None;

        for rec in &file_records {
            let hash = match rec.cas_uri.strip_prefix("cas:") {
                Some(h) if h.len() == 64 => h,
                _ => { failed += 1; continue; }
            };

            let local_path = format!("{}/{}/cas/{}/{}", base, did_safe, &hash[..2], hash);

            let bytes = match tokio::fs::read(&local_path).await {
                Ok(b)  => b,
                Err(e) => {
                    let msg = format!("local CAS read failed for {}: {e}", rec.name);
                    tracing::warn!("{msg}");
                    if first_error.is_none() { first_error = Some(msg); }
                    failed += 1;
                    continue;
                }
            };

            let file_part = reqwest::multipart::Part::bytes(bytes)
                .file_name(rec.name.clone())
                .mime_str(&rec.mime_type)
                .unwrap_or_else(|_| {
                    reqwest::multipart::Part::bytes(vec![]).file_name(rec.name.clone())
                });

            let form = reqwest::multipart::Form::new()
                .text("did",             did_own.clone())
                .text("folder",          rec.folder.clone())
                .text("tags",            rec.tags.clone())
                .text("content_preview", rec.content_preview.clone())
                .part("file", file_part);

            match client
                .post(format!("{}/api/files", server))
                .multipart(form)
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    tracing::debug!(name = %rec.name, "sync: uploaded");
                    synced += 1;
                }
                Ok(resp) => {
                    let status = resp.status();
                    let body   = resp.text().await.unwrap_or_default();
                    let msg    = format!("HTTP {status} — {body}");
                    tracing::warn!(name = %rec.name, "{msg}");
                    if first_error.is_none() { first_error = Some(msg); }
                    failed += 1;
                }
                Err(e) => {
                    let msg = format!("{e}");
                    tracing::warn!(name = %rec.name, error = %msg, "sync: HTTP error");
                    if first_error.is_none() { first_error = Some(msg); }
                    failed += 1;
                }
            }
        }

        Ok(SyncResult {
            did:          did_own,
            server_url:   server,
            files_synced: synced,
            files_failed: failed,
            duration_ms:  start.elapsed().as_millis() as u64,
            error:        first_error,
        })
    })
}

struct LocalFileRecord {
    name:            String,
    mime_type:       String,
    cas_uri:         String,
    folder:          String,
    tags:            String,
    content_preview: String,
}

fn extract_file_records(batches: &[arrow_array::RecordBatch]) -> Vec<LocalFileRecord> {
    let mut out = Vec::new();

    for batch in batches {
        let rows = batch.num_rows();
        if rows == 0 { continue; }

        let col_str = |name: &str| -> Vec<String> {
            batch.column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                .map(|a| (0..rows).map(|i| a.value(i).to_string()).collect())
                .unwrap_or_else(|| vec![String::new(); rows])
        };

        let names    = col_str("name");
        let mimes    = col_str("mime_type");
        let cas_uris = col_str("cas_uri");
        let folders  = col_str("folder");
        let tags     = col_str("tags");
        let previews = col_str("content_preview");

        for i in 0..rows {
            out.push(LocalFileRecord {
                name:            names[i].clone(),
                mime_type:       mimes[i].clone(),
                cas_uri:         cas_uris[i].clone(),
                folder:          folders[i].clone(),
                tags:            tags[i].clone(),
                content_preview: previews[i].clone(),
            });
        }
    }

    out
}
