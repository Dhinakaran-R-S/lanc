// Tauri commands — replace all Phoenix HTTP endpoints.
//
//   upload_file    → POST /api/files
//   list_files     → GET  /api/files
//   search_files   → GET  /api/files/search
//   download_file  → GET  /api/files/:id/download
//   delete_file    → DELETE /api/files/:id
//   get_config     → returns vault_base and did for the session

use serde::{Deserialize, Serialize};
use serde_json::json;
use tauri::{AppHandle, Manager};
use uuid::Uuid;

use crate::{cas, lance, sync};

fn vault_base(app: &AppHandle) -> String {
    app.path().app_data_dir()
        .map(|p: std::path::PathBuf| p.join("vault").to_string_lossy().to_string())
        .unwrap_or_else(|_| {
            std::env::temp_dir()
                .join("przma_vault")
                .to_string_lossy()
                .to_string()
        })
}

fn ensure_vault(app: &AppHandle) {
    let base = vault_base(app);
    let _ = std::fs::create_dir_all(&base);
}

// ── UPLOAD ───────────────────────────────────────────────────────────────────

#[derive(Serialize)]
pub struct UploadResult {
    pub file_id:    String,
    pub cas_hash:   String,
    pub size_bytes: usize,
    pub name:       String,
}

#[tauri::command]
pub fn upload_file(
    app:    AppHandle,
    did:    String,
    path:   String,
    folder: String,
    tags:   String,
) -> Result<UploadResult, String> {
    ensure_vault(&app);
    let base     = vault_base(&app);
    let did_safe = lance::did_safe(&did);

    let data = std::fs::read(&path).map_err(|e| format!("read: {e}"))?;
    let name = std::path::Path::new(&path)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("unknown")
        .to_string();
    let mime_type = mime_from_path(&path);

    // Store bytes in CAS — idempotent, ref-counted, with .meta.json sidecar
    let cas_uri = cas::store(&base, &did_safe, &data, Some(&mime_type), "files")?;
    let file_id = Uuid::new_v4().to_string().replace('-', "");
    let now     = now_ms();

    let record = json!({
        "id":              file_id,
        "did":             did,
        "created_at":      now,
        "updated_at":      now,
        "deleted_at":      0i64,
        "version":         1i64,
        "name":            name,
        "mime_type":       mime_type,
        "cas_uri":         cas_uri.to_string(),  // "cas:{hash}"
        "size_bytes":      data.len() as i64,
        "folder":          folder,
        "tags":            tags,
        "content_preview": "",
    });

    lance::upsert_file(&base, &record)?;

    let index_id = lance::index_id_for(&did, &file_id);
    let search_record = json!({
        "id":              index_id,
        "did":             did,
        "created_at":      now,
        "updated_at":      now,
        "deleted_at":      0i64,
        "version":         1i64,
        "source_id":       file_id,
        "source_table":    "files/core/files",
        "title":           name,
        "keywords":        tags,
        "content_snippet": "",
        "file_type":       mime_type,
    });
    let _ = lance::upsert_search(&base, &search_record);

    Ok(UploadResult {
        file_id,
        cas_hash: cas_uri.hash().to_string(),
        size_bytes: data.len(),
        name,
    })
}

fn mime_from_path(path: &str) -> String {
    let ext = std::path::Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_lowercase();
    match ext.as_str() {
        "jpg" | "jpeg" => "image/jpeg",
        "png"          => "image/png",
        "gif"          => "image/gif",
        "webp"         => "image/webp",
        "svg"          => "image/svg+xml",
        "pdf"          => "application/pdf",
        "txt"          => "text/plain",
        "md"           => "text/markdown",
        "json"         => "application/json",
        "mp4"          => "video/mp4",
        "mp3"          => "audio/mpeg",
        "wav"          => "audio/wav",
        "zip"          => "application/zip",
        _              => "application/octet-stream",
    }.to_string()
}

// ── LIST + SEARCH (paginated) ─────────────────────────────────────────────────

#[derive(Serialize)]
pub struct PagedResult {
    pub records:   Vec<serde_json::Value>,
    pub total:     usize,
    pub page:      usize,
    pub page_size: usize,
}

const DEFAULT_PAGE_SIZE: usize = 20;

#[tauri::command]
pub fn list_files(
    app:       AppHandle,
    did:       String,
    folder:    Option<String>,
    page:      Option<usize>,
    page_size: Option<usize>,
) -> Result<PagedResult, String> {
    let base      = vault_base(&app);
    let page      = page.unwrap_or(0);
    let page_size = page_size.unwrap_or(DEFAULT_PAGE_SIZE);
    let offset    = page * page_size;

    let filter = match folder.as_deref() {
        Some(f) if f != "/" => format!("folder = '{}' AND deleted_at = 0", f.replace('\'', "''")),
        _                   => "deleted_at = 0".to_string(),
    };

    let total   = lance::count_rows_files(&base, &did, &filter);
    let records = lance::query_files(&base, &did, &filter, page_size, offset)?;

    Ok(PagedResult { records, total, page, page_size })
}

#[tauri::command]
pub fn search_files(
    app:       AppHandle,
    did:       String,
    query:     String,
    page:      Option<usize>,
    page_size: Option<usize>,
) -> Result<PagedResult, String> {
    let base      = vault_base(&app);
    let page      = page.unwrap_or(0);
    let page_size = page_size.unwrap_or(DEFAULT_PAGE_SIZE);
    let offset    = page * page_size;

    if query.trim().is_empty() {
        return Ok(PagedResult { records: vec![], total: 0, page, page_size });
    }

    // FTS on search_index → resolve source_ids → fetch file records
    let index_rows = lance::query_search(&base, &did, &query, page_size, offset)?;

    let source_ids: Vec<String> = index_rows
        .iter()
        .filter_map(|r| r["source_id"].as_str().map(|s| format!("'{}'", s.replace('\'', "''"))))
        .collect();

    if source_ids.is_empty() {
        return Ok(PagedResult { records: vec![], total: 0, page, page_size });
    }

    let id_filter = format!("id IN ({}) AND deleted_at = 0", source_ids.join(", "));
    let records   = lance::query_files(&base, &did, &id_filter, page_size, 0)?;
    let total     = records.len();

    Ok(PagedResult { records, total, page, page_size })
}

// ── DOWNLOAD ─────────────────────────────────────────────────────────────────

#[tauri::command]
pub fn download_file(
    app:     AppHandle,
    did:     String,
    file_id: String,
) -> Result<Vec<u8>, String> {
    let base     = vault_base(&app);
    let did_safe = lance::did_safe(&did);

    let filter  = format!("id = '{}' AND deleted_at = 0", file_id.replace('\'', "''"));
    let records = lance::query_files(&base, &did, &filter, 1, 0)?;

    let record  = records.first().ok_or("not_found")?;
    let cas_uri = record["cas_uri"].as_str().ok_or("no_cas_uri")?;
    // URI is "cas:{hash}"
    let hash = cas_uri.strip_prefix("cas:").ok_or("invalid_cas_uri")?;

    cas::lookup(&base, &did_safe, hash)
}

// ── DELETE ───────────────────────────────────────────────────────────────────

#[tauri::command]
pub fn delete_file(
    app:     AppHandle,
    did:     String,
    file_id: String,
) -> Result<(), String> {
    let base     = vault_base(&app);
    let did_safe = lance::did_safe(&did);

    // Deref CAS blob before soft-deleting so ref_count stays accurate
    let filter  = format!("id = '{}' AND deleted_at = 0", file_id.replace('\'', "''"));
    let records = lance::query_files(&base, &did, &filter, 1, 0)?;
    if let Some(record) = records.first() {
        if let Some(cas_uri) = record["cas_uri"].as_str() {
            if let Some(hash) = cas_uri.strip_prefix("cas:") {
                cas::deref(&base, &did_safe, hash).ok();
            }
        }
    }

    lance::soft_delete_file(&base, &did, &file_id)?;
    let _ = lance::soft_delete_search(&base, &did, &file_id);
    Ok(())
}

// ── VAULT INIT ───────────────────────────────────────────────────────────────

/// Create tables + all indexes. Call once on startup — idempotent.
#[tauri::command]
pub fn init_vault(app: AppHandle, did: String) -> Result<(), String> {
    ensure_vault(&app);
    lance::init_vault(&vault_base(&app), &did)
}

// ── CONFIG ───────────────────────────────────────────────────────────────────

#[derive(Serialize, Deserialize)]
pub struct VaultConfig {
    pub vault_base: String,
    pub did:        String,
}

#[tauri::command]
pub fn get_config(app: AppHandle, did: Option<String>) -> VaultConfig {
    VaultConfig {
        vault_base: vault_base(&app),
        did: did.unwrap_or_else(|| "did:web:user1.przma.local".to_string()),
    }
}

// ── SYNC ─────────────────────────────────────────────────────────────────────

/// Sync all local non-deleted files to the Phoenix pzdb server.
///
/// `server_url` is the Phoenix server base URL:
///   e.g. "http://localhost:4000"  for local dev
///        "https://api.przma.app" for prod
///
/// Each file is POSTed to POST /api/files.
/// Phoenix handles CAS dedup, Lance write, SyncQueue → SyncEngine → S3.
#[tauri::command]
pub fn sync_vault(
    app:        AppHandle,
    did:        String,
    server_url: String,
) -> Result<sync::SyncResult, String> {
    let base = vault_base(&app);
    sync::sync_vault(&base, &did, &server_url)
}

// ── HELPERS ──────────────────────────────────────────────────────────────────

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
