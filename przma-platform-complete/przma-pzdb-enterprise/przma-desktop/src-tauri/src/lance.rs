// LanceDB table operations — full efficiency mode.
//
// Tables per DID:
//   {did_safe}_files_core_files           — file metadata
//   {did_safe}_metadata_core_search_index — search index
//
// Indexes created at init_vault():
//   files table:   BTree on (id, deleted_at, folder); FTS on (name)
//   search table:  BTree on (id, deleted_at);          FTS on (title, keywords)
//
// Query efficiency:
//   - Column projection  : only reads columns the UI needs (skips content_preview, did, updated_at)
//   - BTree filter       : deleted_at=0, folder= lookups are O(log n)
//   - FTS search         : title/keywords search uses inverted index, not LIKE scan
//   - Compaction         : OptimizeAction::All merges fragments + prunes old versions

use arrow_array::{
    Array, RecordBatch, RecordBatchIterator,
    StringArray, Int64Array,
    builder::{FixedSizeListBuilder, Float32Builder},
};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use lancedb::{
    connect,
    index::{Index, scalar::{BTreeIndexBuilder, FullTextSearchQuery, FtsIndexBuilder}},
    query::{ExecutableQuery, QueryBase, Select},
    table::OptimizeAction,
};
use once_cell::sync::OnceCell;
use serde_json::{json, Value};
use std::sync::{Arc, atomic::{AtomicU32, Ordering}};
use tokio::runtime::Runtime;

static RUNTIME:     OnceCell<Runtime> = OnceCell::new();
static WRITE_COUNT: AtomicU32         = AtomicU32::new(0);

const COMPACT_EVERY:      u32 = 50;
const MAX_RETRIES:        u32 = 7;
const BASE_BACKOFF_MS:    u64 = 50;
const MAX_BACKOFF_MS:     u64 = 5_000;
const BACKOFF_MULTIPLIER: f64 = 2.0;
const JITTER_RANGE_MS:    u64 = 50;

pub fn runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio runtime")
    })
}

// ── OCC RETRY ────────────────────────────────────────────────────────────────
//
// Mirrors with_occ_retry from przma-nif/src/lib.rs exactly.
// Lance uses optimistic concurrency control — concurrent writes to the same
// table produce a version conflict. Retrying with exponential backoff resolves
// it without locks, matching how the enterprise NIF handles the same problem.

pub(crate) async fn with_occ_retry<F, Fut, T>(op: F) -> Result<T, String>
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

fn backoff_ms(attempt: u32) -> u64 {
    let base   = BASE_BACKOFF_MS as f64 * BACKOFF_MULTIPLIER.powi(attempt as i32 - 1);
    let capped = base.min(MAX_BACKOFF_MS as f64) as u64;
    capped + rand_jitter()
}

fn rand_jitter() -> u64 {
    // Cheap jitter from subsecond nanoseconds — not cryptographic, just spread.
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

// ── TABLE NAMES ──────────────────────────────────────────────────────────────

pub fn did_safe(did: &str) -> String {
    match did.splitn(3, ':').collect::<Vec<_>>().as_slice() {
        ["did", "web", host] => host.to_string(),
        _ => did.replace(':', "_"),
    }
}

pub fn files_table_name(did: &str) -> String {
    format!("{}_files_core_files", did_safe(did))
}

pub fn search_table_name(did: &str) -> String {
    format!("{}_metadata_core_search_index", did_safe(did))
}

// ── SCHEMAS ──────────────────────────────────────────────────────────────────

fn embedding_field() -> Field {
    Field::new(
        "embedding",
        DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 768),
        true,
    )
}

fn common_fields() -> Vec<Field> {
    vec![
        Field::new("id",         DataType::Utf8,  false),
        Field::new("did",        DataType::Utf8,  false),
        Field::new("created_at", DataType::Int64, false),
        Field::new("updated_at", DataType::Int64, false),
        Field::new("deleted_at", DataType::Int64, true),
        Field::new("version",    DataType::Int64, false),
        embedding_field(),
    ]
}

pub fn files_schema() -> Arc<Schema> {
    let mut fields = common_fields();
    fields.extend([
        Field::new("name",            DataType::Utf8,  true),
        Field::new("mime_type",       DataType::Utf8,  true),
        Field::new("cas_uri",         DataType::Utf8,  true),
        Field::new("size_bytes",      DataType::Int64, true),
        Field::new("folder",          DataType::Utf8,  true),
        Field::new("tags",            DataType::Utf8,  true),
        Field::new("content_preview", DataType::Utf8,  true),
    ]);
    Arc::new(Schema::new(fields))
}

pub fn search_schema() -> Arc<Schema> {
    let mut fields = common_fields();
    fields.extend([
        Field::new("source_id",       DataType::Utf8, true),
        Field::new("source_table",    DataType::Utf8, true),
        Field::new("title",           DataType::Utf8, true),
        Field::new("keywords",        DataType::Utf8, true),
        Field::new("content_snippet", DataType::Utf8, true),
        Field::new("file_type",       DataType::Utf8, true),
    ]);
    Arc::new(Schema::new(fields))
}

// ── LOW-LEVEL HELPERS ────────────────────────────────────────────────────────

async fn open_or_create(
    vault_base: &str,
    table_name: &str,
    schema: Arc<Schema>,
) -> Result<lancedb::Table, String> {
    let conn = connect(vault_base).execute().await.map_err(|e| e.to_string())?;
    match conn.open_table(table_name).execute().await {
        Ok(table) => {
            // Check every expected field exists in the on-disk table.
            // If schema evolved (e.g. version/embedding added), drop and recreate.
            let existing = table.schema().await.map_err(|e| e.to_string())?;
            let schema_ok = schema.fields().iter()
                .all(|f| existing.field_with_name(f.name()).is_ok());
            if schema_ok {
                return Ok(table);
            }
            drop(table);
            conn.drop_table(table_name).await.map_err(|e| e.to_string())?;
            conn.create_empty_table(table_name, schema)
                .execute().await
                .map_err(|e| e.to_string())
        }
        Err(_) => conn
            .create_empty_table(table_name, schema)
            .execute().await
            .map_err(|e| e.to_string()),
    }
}

// ── INDEX SETUP ──────────────────────────────────────────────────────────────

async fn ensure_file_indexes(table: &lancedb::Table) {
    // BTree on hot filter columns — O(log n) for deleted_at=0, folder=, id= queries
    let _ = table.create_index(&["id"],         Index::BTree(BTreeIndexBuilder::default())).execute().await;
    let _ = table.create_index(&["deleted_at"], Index::BTree(BTreeIndexBuilder::default())).execute().await;
    let _ = table.create_index(&["folder"],     Index::BTree(BTreeIndexBuilder::default())).execute().await;
    // FTS on name — native inverted index for file-name search
    let _ = table.create_index(&["name"], Index::FTS(FtsIndexBuilder::default())).execute().await;
}

async fn ensure_search_indexes(table: &lancedb::Table) {
    let _ = table.create_index(&["id"],         Index::BTree(BTreeIndexBuilder::default())).execute().await;
    let _ = table.create_index(&["deleted_at"], Index::BTree(BTreeIndexBuilder::default())).execute().await;
    // FTS on title + keywords — replaces O(n) LIKE scan with O(log n) inverted lookup
    let _ = table.create_index(&["title"],    Index::FTS(FtsIndexBuilder::default())).execute().await;
    let _ = table.create_index(&["keywords"], Index::FTS(FtsIndexBuilder::default())).execute().await;
}

// ── VAULT INITIALISATION ─────────────────────────────────────────────────────

/// Create tables and all indexes. Call once on app startup — idempotent.
pub fn init_vault(vault_base: &str, did: &str) -> Result<(), String> {
    let vault_base = vault_base.to_string();
    let fn_name    = files_table_name(did);
    let sn_name    = search_table_name(did);
    let f_schema   = files_schema();
    let s_schema   = search_schema();

    runtime().block_on(async move {
        let ft = open_or_create(&vault_base, &fn_name, f_schema).await?;
        let st = open_or_create(&vault_base, &sn_name, s_schema).await?;
        ensure_file_indexes(&ft).await;
        ensure_search_indexes(&st).await;
        Ok(())
    })
}

// ── UPSERT ───────────────────────────────────────────────────────────────────

pub fn upsert_file(vault_base: &str, record: &Value) -> Result<(), String> {
    let vault_base = vault_base.to_string();
    let did        = record["did"].as_str().unwrap_or("").to_string();
    let table_name = files_table_name(&did);
    let schema     = files_schema();
    let record     = record.clone();

    runtime().block_on(async move {
        let table       = open_or_create(&vault_base, &table_name, schema.clone()).await?;
        let batch       = files_record_to_batch(&record, schema)?;
        let batch_schema = batch.schema();

        with_occ_retry(|| {
            let batch_clone  = batch.clone();
            let table_clone  = table.clone();
            let schema_clone = batch_schema.clone();
            async move {
                let reader = RecordBatchIterator::new(
                    vec![Ok(batch_clone)].into_iter(),
                    schema_clone,
                );
                let mut b = table_clone.merge_insert(&["id"]);
                b.when_matched_update_all(None);
                b.when_not_matched_insert_all();
                b.execute(Box::new(reader)).await
            }
        }).await?;

        maybe_compact(&vault_base, &did).await;
        Ok(())
    })
}

pub fn upsert_search(vault_base: &str, record: &Value) -> Result<(), String> {
    let vault_base = vault_base.to_string();
    let did        = record["did"].as_str().unwrap_or("").to_string();
    let table_name = search_table_name(&did);
    let schema     = search_schema();
    let record     = record.clone();

    runtime().block_on(async move {
        let table        = open_or_create(&vault_base, &table_name, schema.clone()).await?;
        let batch        = search_record_to_batch(&record, schema)?;
        let batch_schema = batch.schema();

        with_occ_retry(|| {
            let batch_clone  = batch.clone();
            let table_clone  = table.clone();
            let schema_clone = batch_schema.clone();
            async move {
                let reader = RecordBatchIterator::new(
                    vec![Ok(batch_clone)].into_iter(),
                    schema_clone,
                );
                let mut b = table_clone.merge_insert(&["id"]);
                b.when_matched_update_all(None);
                b.when_not_matched_insert_all();
                b.execute(Box::new(reader)).await
            }
        }).await
    })
}

// ── AUTO-COMPACTION ──────────────────────────────────────────────────────────

// Called after every write. Runs compaction + prune every COMPACT_EVERY writes.
// Fire-and-forget — errors are silently ignored so they never block the caller.
async fn maybe_compact(vault_base: &str, did: &str) {
    let count = WRITE_COUNT.fetch_add(1, Ordering::Relaxed) + 1;
    if count % COMPACT_EVERY != 0 {
        return;
    }
    let vault_base = vault_base.to_string();
    let fn_name    = files_table_name(did);
    let sn_name    = search_table_name(did);
    tokio::spawn(async move {
        if let Ok(conn) = connect(&vault_base).execute().await {
            for name in [&fn_name, &sn_name] {
                if let Ok(t) = conn.open_table(name).execute().await {
                    let _ = t.optimize(OptimizeAction::All).await;
                }
            }
        }
    });
}

// ── QUERY ────────────────────────────────────────────────────────────────────

// Column projection: only what the UI displays (skips content_preview, did, updated_at)
const FILE_COLS: &[&str] = &[
    "id", "name", "mime_type", "size_bytes",
    "folder", "tags", "created_at", "cas_uri", "deleted_at",
];

/// List files — BTree filter + column projection + pagination offset.
pub fn query_files(vault_base: &str, did: &str, filter: &str, limit: usize, offset: usize) -> Result<Vec<Value>, String> {
    let vault_base = vault_base.to_string();
    let table_name = files_table_name(did);
    let filter     = filter.to_string();

    runtime().block_on(async move {
        let conn = connect(&vault_base).execute().await.map_err(|e| e.to_string())?;
        let table = match conn.open_table(&table_name).execute().await {
            Ok(t)  => t,
            Err(_) => return Ok(vec![]),
        };

        let mut q = table.query().select(Select::columns(FILE_COLS));
        if !filter.is_empty() { q = q.only_if(filter); }
        let batches: Vec<RecordBatch> = q
            .limit(limit)
            .offset(offset)
            .execute().await.map_err(|e| e.to_string())?
            .try_collect().await.map_err(|e| e.to_string())?;

        Ok(batches_to_file_records(batches))
    })
}

/// Count rows matching a filter — for pagination totals.
pub fn count_rows_files(vault_base: &str, did: &str, filter: &str) -> usize {
    let vault_base  = vault_base.to_string();
    let table_name  = files_table_name(did);
    let filter_opt  = if filter.is_empty() { None } else { Some(filter.to_string()) };

    runtime().block_on(async move {
        let conn  = connect(&vault_base).execute().await.ok()?;
        let table = conn.open_table(&table_name).execute().await.ok()?;
        table.count_rows(filter_opt).await.ok()
    }).unwrap_or(0)
}

/// FTS search with automatic LIKE fallback if index not built yet.
pub fn query_search(vault_base: &str, did: &str, text: &str, limit: usize, offset: usize) -> Result<Vec<Value>, String> {
    let vault_base = vault_base.to_string();
    let table_name = search_table_name(did);
    let text       = text.to_string();

    runtime().block_on(async move {
        let conn = connect(&vault_base).execute().await.map_err(|e| e.to_string())?;
        let table = match conn.open_table(&table_name).execute().await {
            Ok(t)  => t,
            Err(_) => return Ok(vec![]),
        };

        // Try FTS — inverted index O(log n)
        let fts = table
            .query()
            .full_text_search(FullTextSearchQuery::new(text.clone()))
            .only_if("deleted_at = 0")
            .limit(limit)
            .offset(offset)
            .execute().await;

        let batches: Vec<RecordBatch> = match fts {
            Ok(stream) => stream.try_collect().await.map_err(|e| e.to_string())?,
            Err(_) => {
                // FTS index not ready (empty table on first run) — fall back to LIKE scan
                let q = text.replace('\'', "''");
                table
                    .query()
                    .only_if(format!(
                        "(title LIKE '%{q}%' OR keywords LIKE '%{q}%' OR content_snippet LIKE '%{q}%') AND deleted_at = 0"
                    ))
                    .limit(limit)
                    .offset(offset)
                    .execute().await.map_err(|e| e.to_string())?
                    .try_collect().await.map_err(|e| e.to_string())?
            }
        };

        Ok(batches_to_search_records(batches))
    })
}

// ── SOFT DELETE ──────────────────────────────────────────────────────────────

pub fn soft_delete_file(vault_base: &str, did: &str, file_id: &str) -> Result<(), String> {
    let vault_base = vault_base.to_string();
    let table_name = files_table_name(did);
    let filter     = format!("id = '{}'", file_id.replace('\'', "''"));
    let now        = chrono_now_ms();

    runtime().block_on(async move {
        let conn  = connect(&vault_base).execute().await.map_err(|e| e.to_string())?;
        let table = conn.open_table(&table_name).execute().await.map_err(|e| e.to_string())?;
        table
            .update()
            .only_if(filter)
            .column("deleted_at", &now.to_string())
            .execute().await
            .map_err(|e| e.to_string())
    })
}

pub fn soft_delete_search(vault_base: &str, did: &str, source_id: &str) -> Result<(), String> {
    let index_id   = index_id_for(did, source_id);
    let vault_base = vault_base.to_string();
    let table_name = search_table_name(did);
    let filter     = format!("id = '{}'", index_id);
    let now        = chrono_now_ms();

    runtime().block_on(async move {
        let conn  = connect(&vault_base).execute().await.map_err(|e| e.to_string())?;
        let table = match conn.open_table(&table_name).execute().await {
            Ok(t)  => t,
            Err(_) => return Ok(()),
        };
        let _ = table
            .update()
            .only_if(filter)
            .column("deleted_at", &now.to_string())
            .execute().await;
        Ok(())
    })
}


// ── RECORD HELPERS ───────────────────────────────────────────────────────────

fn s(v: &Value, key: &str) -> String { v[key].as_str().unwrap_or("").to_string() }
fn i(v: &Value, key: &str) -> i64    { v[key].as_i64().unwrap_or(0) }

fn null_embedding() -> Arc<dyn arrow_array::Array> {
    let mut b = FixedSizeListBuilder::new(Float32Builder::new(), 768);
    for _ in 0..768 { b.values().append_value(0.0); }
    b.append(false); // null entry
    Arc::new(b.finish())
}

fn files_record_to_batch(r: &Value, schema: Arc<Schema>) -> Result<RecordBatch, String> {
    RecordBatch::try_new(schema, vec![
        Arc::new(StringArray::from(vec![s(r, "id")])),
        Arc::new(StringArray::from(vec![s(r, "did")])),
        Arc::new(Int64Array::from(vec![i(r, "created_at")])),
        Arc::new(Int64Array::from(vec![i(r, "updated_at")])),
        Arc::new(Int64Array::from(vec![i(r, "deleted_at")])),
        Arc::new(Int64Array::from(vec![i(r, "version")])),
        null_embedding(),
        Arc::new(StringArray::from(vec![s(r, "name")])),
        Arc::new(StringArray::from(vec![s(r, "mime_type")])),
        Arc::new(StringArray::from(vec![s(r, "cas_uri")])),
        Arc::new(Int64Array::from(vec![i(r, "size_bytes")])),
        Arc::new(StringArray::from(vec![s(r, "folder")])),
        Arc::new(StringArray::from(vec![s(r, "tags")])),
        Arc::new(StringArray::from(vec![s(r, "content_preview")])),
    ]).map_err(|e| e.to_string())
}

fn search_record_to_batch(r: &Value, schema: Arc<Schema>) -> Result<RecordBatch, String> {
    RecordBatch::try_new(schema, vec![
        Arc::new(StringArray::from(vec![s(r, "id")])),
        Arc::new(StringArray::from(vec![s(r, "did")])),
        Arc::new(Int64Array::from(vec![i(r, "created_at")])),
        Arc::new(Int64Array::from(vec![i(r, "updated_at")])),
        Arc::new(Int64Array::from(vec![i(r, "deleted_at")])),
        Arc::new(Int64Array::from(vec![i(r, "version")])),
        null_embedding(),
        Arc::new(StringArray::from(vec![s(r, "source_id")])),
        Arc::new(StringArray::from(vec![s(r, "source_table")])),
        Arc::new(StringArray::from(vec![s(r, "title")])),
        Arc::new(StringArray::from(vec![s(r, "keywords")])),
        Arc::new(StringArray::from(vec![s(r, "content_snippet")])),
        Arc::new(StringArray::from(vec![s(r, "file_type")])),
    ]).map_err(|e| e.to_string())
}

fn batches_to_file_records(batches: Vec<RecordBatch>) -> Vec<Value> {
    let mut out = vec![];
    for batch in batches {
        let col_str = |name: &str| -> Vec<String> {
            batch.column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                .map(|a| (0..a.len()).map(|i| a.value(i).to_string()).collect())
                .unwrap_or_default()
        };
        let col_i64 = |name: &str| -> Vec<i64> {
            batch.column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
                .map(|a| (0..a.len()).map(|i| a.value(i)).collect())
                .unwrap_or_default()
        };

        let ids         = col_str("id");
        let names       = col_str("name");
        let mime_types  = col_str("mime_type");
        let cas_uris    = col_str("cas_uri");
        let folders     = col_str("folder");
        let tags        = col_str("tags");
        let size_bytes  = col_i64("size_bytes");
        let created_ats = col_i64("created_at");
        let deleted_ats = col_i64("deleted_at");

        for idx in 0..ids.len() {
            out.push(json!({
                "id":          ids[idx],
                "name":        names[idx],
                "mime_type":   mime_types[idx],
                "cas_uri":     cas_uris[idx],
                "folder":      folders[idx],
                "tags":        tags[idx],
                "size_bytes":  size_bytes[idx],
                "created_at":  created_ats[idx],
                "deleted_at":  deleted_ats[idx],
            }));
        }
    }
    out
}

fn batches_to_search_records(batches: Vec<RecordBatch>) -> Vec<Value> {
    let mut out = vec![];
    for batch in batches {
        let col_str = |name: &str| -> Vec<String> {
            batch.column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                .map(|a| (0..a.len()).map(|i| a.value(i).to_string()).collect())
                .unwrap_or_default()
        };
        let col_i64 = |name: &str| -> Vec<i64> {
            batch.column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
                .map(|a| (0..a.len()).map(|i| a.value(i)).collect())
                .unwrap_or_default()
        };

        let ids        = col_str("id");
        let source_ids = col_str("source_id");
        let titles     = col_str("title");
        let keywords   = col_str("keywords");
        let snippets   = col_str("content_snippet");
        let ftypes     = col_str("file_type");
        let del_ats    = col_i64("deleted_at");

        for idx in 0..ids.len() {
            out.push(json!({
                "id":              ids[idx],
                "source_id":       source_ids[idx],
                "title":           titles[idx],
                "keywords":        keywords[idx],
                "content_snippet": snippets[idx],
                "file_type":       ftypes[idx],
                "deleted_at":      del_ats[idx],
            }));
        }
    }
    out
}

pub fn index_id_for(did: &str, source_id: &str) -> String {
    let input = format!("{}:{}", did, source_id);
    blake3::hash(input.as_bytes()).to_hex()[..32].to_string()
}

fn chrono_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
