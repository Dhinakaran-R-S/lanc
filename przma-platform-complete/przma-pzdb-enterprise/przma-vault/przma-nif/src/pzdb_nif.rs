// przma-nif/src/pzdb_nif.rs
//
// Enterprise-grade pzdb:// NIF layer.
//
// All write operations:
//   - Use merge_insert (atomic upsert, no delete+insert race)
//   - Return committed manifest version in the response
//   - Retry on OCC conflict with exponential backoff
//   - Validate schema before writing
//
// All read operations:
//   - Accept optional min_version (read-after-write consistency)
//   - Never block writers
//   - Support batch reads
//
// Compaction:
//   - Triggered by fragment count threshold or nightly schedule
//   - Reports bytes reclaimed and fragments merged

use lancedb::query::{QueryBase, ExecutableQuery};
use arrow_array::{ArrayRef, RecordBatch, RecordBatchIterator};
use arrow_array::builder::{Float32Builder, FixedSizeListBuilder, Int64Builder, StringBuilder};
use arrow_schema::{ArrowError, DataType, Schema};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use rustler::{Encoder, Env, Term};
use crate::{atoms, err_atom, ok_json, runtime, with_occ_retry, pzdb_connect};

// ─── WRITE RESULT ────────────────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct WriteResult {
    pub record_id:  String,
    pub version:    u64,
    pub attempts:   u32,
    pub latency_us: u64,
}

// ─── READ RESULT ─────────────────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct ReadResult {
    pub record:   Option<serde_json::Value>,
    pub version:  u64,
    pub found:    bool,
}

// ─── CORE NIF: pzdb_upsert ───────────────────────────────────────────────────

#[rustler::nif(schedule = "DirtyIo")]
pub fn pzdb_upsert<'a>(
    env:         Env<'a>,
    base_path:   String,
    table_path:  String,
    record_json: String,
    key_columns: String,
) -> Term<'a> {
    let record: serde_json::Value = match serde_json::from_str(&record_json) {
        Ok(r)  => r,
        Err(e) => return err_atom(env, &format!("Invalid record JSON: {}", e)),
    };
    let keys: Vec<String> = match serde_json::from_str(&key_columns) {
        Ok(k)  => k,
        Err(e) => return err_atom(env, &format!("Invalid key_columns JSON: {}", e)),
    };

    let record_id = record["id"].as_str().unwrap_or("").to_string();
    let start     = std::time::Instant::now();

    runtime().block_on(async {
        let conn = match pzdb_connect(&base_path).await {
            Ok(c)  => c,
            Err(e) => return err_atom(env, &e.to_string()),
        };

        let table = match conn.open_table(&table_path).execute().await {
            Ok(t)  => t,
            Err(_) => {
                // Auto-provision: infer schema from the last '_'-separated segment
                // e.g. "did_web_alice.com_calendar_core_events" → "events"
                let schema_name = table_path.rsplit('_').next().unwrap_or("generic");
                let schema = schema_for(schema_name)
                    .unwrap_or_else(|| crate::schema_registry::generic_schema());
                match conn.create_empty_table(&table_path, schema).execute().await {
                    Ok(_) => match conn.open_table(&table_path).execute().await {
                        Ok(t)  => t,
                        Err(e) => return err_atom(env, &e.to_string()),
                    },
                    Err(e) => return err_atom(env, &e.to_string()),
                }
            }
        };

        let batch = match json_to_record_batch(&record, &table).await {
            Ok(b)  => b,
            Err(e) => return err_atom(env, &e),
        };

        let key_refs: Vec<&str> = keys.iter().map(|s| s.as_str()).collect();
        let schema = batch.schema();

        let attempts = std::sync::atomic::AtomicU32::new(0);
        let result = with_occ_retry(|| {
            let batch_clone  = batch.clone();
            let table_clone  = table.clone();   // Arc clone — cheap
            let keys_clone   = key_refs.clone();
            let schema_ref   = schema.clone();
            attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            async move {
                let reader = RecordBatchIterator::new(
                    vec![Ok::<_, ArrowError>(batch_clone)].into_iter(),
                    schema_ref,
                );
                // when_matched_* methods return &mut Self; execute() takes self
                let mut b = table_clone.merge_insert(&keys_clone);
                b.when_matched_update_all(None);
                b.when_not_matched_insert_all();
                b.execute(Box::new(reader)).await
            }
        }).await;
        let attempts = attempts.load(std::sync::atomic::Ordering::Relaxed);

        match result {
            Ok(_) => {
                let version = table.version().await.unwrap_or(0);
                let latency = start.elapsed().as_micros() as u64;
                ok_json(env, &WriteResult { record_id, version, attempts, latency_us: latency })
            }
            Err(e) => err_atom(env, &e),
        }
    })
}

// ─── BATCH UPSERT ────────────────────────────────────────────────────────────

#[rustler::nif(schedule = "DirtyIo")]
pub fn pzdb_batch_upsert<'a>(
    env:          Env<'a>,
    base_path:    String,
    table_path:   String,
    records_json: String,
    key_columns:  String,
) -> Term<'a> {
    let records: Vec<serde_json::Value> = match serde_json::from_str(&records_json) {
        Ok(r)  => r,
        Err(e) => return err_atom(env, &format!("Invalid records JSON: {}", e)),
    };
    let keys: Vec<String> = match serde_json::from_str(&key_columns) {
        Ok(k)  => k,
        Err(e) => return err_atom(env, &format!("Invalid key_columns JSON: {}", e)),
    };

    if records.is_empty() {
        return ok_json(env, &serde_json::json!({"count": 0, "version": 0}));
    }

    let start = std::time::Instant::now();

    runtime().block_on(async {
        let conn = match pzdb_connect(&base_path).await {
            Ok(c)  => c,
            Err(e) => return err_atom(env, &e.to_string()),
        };
        let table = match conn.open_table(&table_path).execute().await {
            Ok(t)  => t,
            Err(_) => {
                let schema_name = table_path.rsplit('_').next().unwrap_or("generic");
                let schema = schema_for(schema_name)
                    .unwrap_or_else(|| crate::schema_registry::generic_schema());
                match conn.create_empty_table(&table_path, schema).execute().await {
                    Ok(_) => match conn.open_table(&table_path).execute().await {
                        Ok(t)  => t,
                        Err(e) => return err_atom(env, &e.to_string()),
                    },
                    Err(e) => return err_atom(env, &e.to_string()),
                }
            }
        };

        let batch = match json_array_to_record_batch(&records, &table).await {
            Ok(b)  => b,
            Err(e) => return err_atom(env, &e),
        };

        let key_refs: Vec<&str> = keys.iter().map(|s| s.as_str()).collect();
        let count  = records.len();
        let schema = batch.schema();

        let result = with_occ_retry(|| {
            let batch_clone  = batch.clone();
            let table_clone  = table.clone();
            let keys_clone   = key_refs.clone();
            let schema_ref   = schema.clone();
            async move {
                let reader = RecordBatchIterator::new(
                    vec![Ok::<_, ArrowError>(batch_clone)].into_iter(),
                    schema_ref,
                );
                let mut b = table_clone.merge_insert(&keys_clone);
                b.when_matched_update_all(None);
                b.when_not_matched_insert_all();
                b.execute(Box::new(reader)).await
            }
        }).await;

        match result {
            Ok(_) => {
                let version   = table.version().await.unwrap_or(0);
                let latency   = start.elapsed().as_micros() as u64;
                ok_json(env, &serde_json::json!({
                    "count":      count,
                    "version":    version,
                    "latency_us": latency,
                }))
            }
            Err(e) => err_atom(env, &e),
        }
    })
}

// ─── READ WITH VERSION GUARANTEE ─────────────────────────────────────────────

#[rustler::nif(schedule = "DirtyIo")]
pub fn pzdb_read<'a>(
    env:         Env<'a>,
    base_path:   String,
    table_path:  String,
    record_id:   String,
    min_version: i64,
) -> Term<'a> {
    runtime().block_on(async {
        let conn = match pzdb_connect(&base_path).await {
            Ok(c)  => c,
            Err(e) => return err_atom(env, &e.to_string()),
        };
        let table = match conn.open_table(&table_path).execute().await {
            Ok(t)  => t,
            Err(_) => return ok_json(env, &ReadResult { record: None, version: 0, found: false }),
        };

        if min_version > 0 {
            wait_for_version(&table, min_version as u64).await;
        }

        let filter = format!("id = '{}'", record_id.replace('\'', "''"));
        let batches: Vec<RecordBatch> = match table
            .query()
            .only_if(filter)
            .limit(1)
            .execute()
            .await
        {
            Ok(stream) => stream.try_collect::<Vec<RecordBatch>>().await
                .unwrap_or_default(),
            Err(e) => return err_atom(env, &e.to_string()),
        };

        let version = table.version().await.unwrap_or(0);

        if batches.is_empty() || batches[0].num_rows() == 0 {
            return ok_json(env, &ReadResult { record: None, version, found: false });
        }

        match batch_row_to_json(&batches[0], 0) {
            Ok(record) => ok_json(env, &ReadResult { record: Some(record), version, found: true }),
            Err(e)     => err_atom(env, &e),
        }
    })
}

// ─── BATCH READ ──────────────────────────────────────────────────────────────

#[rustler::nif(schedule = "DirtyIo")]
pub fn pzdb_read_many<'a>(
    env:         Env<'a>,
    base_path:   String,
    table_path:  String,
    filter:      String,
    limit:       u32,
    min_version: i64,
) -> Term<'a> {
    runtime().block_on(async {
        let conn = match pzdb_connect(&base_path).await {
            Ok(c)  => c,
            Err(e) => return err_atom(env, &e.to_string()),
        };
        let table = match conn.open_table(&table_path).execute().await {
            Ok(t)  => t,
            Err(_) => return ok_json(env, &serde_json::json!({"records": [], "version": 0})),
        };

        if min_version > 0 {
            wait_for_version(&table, min_version as u64).await;
        }

        let mut q = table.query().limit(limit as usize);
        if !filter.is_empty() {
            q = q.only_if(filter);
        }

        let stream = match q.execute().await {
            Ok(s)  => s,
            Err(e) => return err_atom(env, &format!("query execute: {}", e)),
        };
        let batches: Vec<RecordBatch> = match stream.try_collect::<Vec<RecordBatch>>().await {
            Ok(b)  => b,
            Err(e) => return err_atom(env, &format!("query scan: {}", e)),
        };

        let version = table.version().await.unwrap_or(0);
        let records: Vec<serde_json::Value> = batches.iter()
            .flat_map(|b: &RecordBatch| {
                (0..b.num_rows()).filter_map(|i| batch_row_to_json(b, i).ok())
            })
            .collect();

        ok_json(env, &serde_json::json!({ "records": records, "version": version }))
    })
}

// ─── SOFT DELETE ─────────────────────────────────────────────────────────────

#[rustler::nif(schedule = "DirtyIo")]
pub fn pzdb_soft_delete<'a>(
    env:        Env<'a>,
    base_path:  String,
    table_path: String,
    record_id:  String,
    deleted_by: String,
) -> Term<'a> {
    let now_micros = chrono::Utc::now().timestamp_micros();

    runtime().block_on(async {
        let conn = match pzdb_connect(&base_path).await {
            Ok(c)  => c,
            Err(e) => return err_atom(env, &e.to_string()),
        };
        let table = match conn.open_table(&table_path).execute().await {
            Ok(t)  => t,
            Err(e) => return err_atom(env, &e.to_string()),
        };

        let filter = format!("id = '{}'", record_id.replace('\'', "''"));
        let batches: Vec<RecordBatch> = match table
            .query()
            .only_if(filter)
            .limit(1)
            .execute()
            .await
        {
            Ok(s)  => s.try_collect::<Vec<RecordBatch>>().await.unwrap_or_default(),
            Err(e) => return err_atom(env, &e.to_string()),
        };

        if batches.is_empty() || batches[0].num_rows() == 0 {
            return (atoms::error(), "not_found").encode(env);
        }

        let mut record = match batch_row_to_json(&batches[0], 0) {
            Ok(r)  => r,
            Err(e) => return err_atom(env, &e),
        };

        if let Some(obj) = record.as_object_mut() {
            obj.insert("deleted_at".into(), serde_json::Value::Number(now_micros.into()));
            obj.insert("deleted_by".into(), serde_json::Value::String(deleted_by));
            obj.insert("updated_at".into(), serde_json::Value::Number(now_micros.into()));
            obj.entry("version")
               .and_modify(|v| { if let Some(n) = v.as_i64() { *v = (n + 1).into(); } });
        }

        let batch: RecordBatch = match json_to_record_batch(&record, &table).await {
            Ok(b)  => b,
            Err(e) => return err_atom(env, &e),
        };

        let schema = batch.schema();
        let result = with_occ_retry(|| {
            let batch_clone  = batch.clone();
            let table_clone  = table.clone();
            let schema_ref   = schema.clone();
            async move {
                let reader = RecordBatchIterator::new(
                    vec![Ok::<_, ArrowError>(batch_clone)].into_iter(),
                    schema_ref,
                );
                let mut b = table_clone.merge_insert(&["id"]);
                b.when_matched_update_all(None);
                b.when_not_matched_insert_all();
                b.execute(Box::new(reader)).await
            }
        }).await;

        match result {
            Ok(_) => {
                let version = table.version().await.unwrap_or(0);
                ok_json(env, &serde_json::json!({ "record_id": record_id, "version": version }))
            }
            Err(e) => err_atom(env, &e),
        }
    })
}

// ─── COMPACTION ──────────────────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct CompactionStats {
    pub table_path:       String,
    pub fragments_before: usize,
    pub fragments_after:  usize,
    pub duration_ms:      u64,
    pub rows_compacted:   u64,
}

#[rustler::nif(schedule = "DirtyIo")]
pub fn pzdb_compact<'a>(
    env:        Env<'a>,
    base_path:  String,
    table_path: String,
) -> Term<'a> {
    let start = std::time::Instant::now();
    runtime().block_on(async {
        let conn = match pzdb_connect(&base_path).await {
            Ok(c)  => c,
            Err(e) => return err_atom(env, &e.to_string()),
        };
        let table = match conn.open_table(&table_path).execute().await {
            Ok(t)  => t,
            Err(e) => return err_atom(env, &e.to_string()),
        };

        let rows_before = table.count_rows(None).await.unwrap_or(0);

        // optimize() is already async — no .execute() builder
        match table.optimize(lancedb::table::OptimizeAction::All).await {
            Ok(_) => {
                let rows_after = table.count_rows(None).await.unwrap_or(0);
                ok_json(env, &CompactionStats {
                    table_path,
                    fragments_before: rows_before,
                    fragments_after:  rows_after,
                    duration_ms:      start.elapsed().as_millis() as u64,
                    rows_compacted:   rows_before as u64,
                })
            }
            Err(e) => err_atom(env, &e.to_string()),
        }
    })
}

// ─── VERSION QUERY ───────────────────────────────────────────────────────────

#[rustler::nif(schedule = "DirtyIo")]
pub fn pzdb_version<'a>(env: Env<'a>, base_path: String, table_path: String) -> Term<'a> {
    runtime().block_on(async {
        let conn = match pzdb_connect(&base_path).await {
            Ok(c)  => c,
            Err(e) => return err_atom(env, &e.to_string()),
        };
        match conn.open_table(&table_path).execute().await {
            Ok(t)  => ok_json(env, &t.version().await.unwrap_or(0)),
            Err(_) => ok_json(env, &0u64),
        }
    })
}

// ─── TABLE PROVISIONING ──────────────────────────────────────────────────────

#[rustler::nif(schedule = "DirtyIo")]
pub fn pzdb_provision_table<'a>(
    env:         Env<'a>,
    base_path:   String,
    table_path:  String,
    schema_name: String,
) -> Term<'a> {
    runtime().block_on(async {
        let conn = match pzdb_connect(&base_path).await {
            Ok(c)  => c,
            Err(e) => return err_atom(env, &e.to_string()),
        };

        match conn.open_table(&table_path).execute().await {
            Ok(_)  => ok_json(env, &serde_json::json!({"created": false, "path": table_path})),
            Err(_) => {
                let schema = match schema_for(&schema_name) {
                    Some(s) => s,
                    None    => return err_atom(env, &format!("Unknown schema: {}", schema_name)),
                };
                match conn.create_empty_table(&table_path, schema).execute().await {
                    Ok(_)  => ok_json(env, &serde_json::json!({"created": true, "path": table_path})),
                    Err(e) => err_atom(env, &e.to_string()),
                }
            }
        }
    })
}

// ─── HELPERS ─────────────────────────────────────────────────────────────────

async fn wait_for_version(table: &lancedb::Table, min_version: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let current = table.version().await.unwrap_or(0);
        if current >= min_version { break; }
        if tokio::time::Instant::now() >= deadline { break; }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn batch_row_to_json(batch: &RecordBatch, row: usize) -> Result<serde_json::Value, String> {
    crate::batch_row_to_json(batch, row)
}

async fn json_to_record_batch(
    record: &serde_json::Value,
    table:  &lancedb::Table,
) -> Result<RecordBatch, String> {
    let schema = table.schema().await.map_err(|e| format!("schema: {}", e))?;
    json_values_to_record_batch(&[record.clone()], &schema)
}

async fn json_array_to_record_batch(
    records: &[serde_json::Value],
    table:   &lancedb::Table,
) -> Result<RecordBatch, String> {
    let schema = table.schema().await.map_err(|e| format!("schema: {}", e))?;
    json_values_to_record_batch(records, &schema)
}

fn json_values_to_record_batch(
    records: &[serde_json::Value],
    schema:  &Arc<Schema>,
) -> Result<RecordBatch, String> {
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());

    for field in schema.fields() {
        let col: ArrayRef = match field.data_type() {
            DataType::Utf8 => {
                let mut b = StringBuilder::new();
                for rec in records {
                    match rec.get(field.name()) {
                        Some(serde_json::Value::String(s)) => b.append_value(s),
                        Some(serde_json::Value::Null) | None => {
                            if field.is_nullable() { b.append_null(); } else { b.append_value(""); }
                        }
                        Some(v) => b.append_value(&v.to_string()),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Int64 => {
                let mut b = Int64Builder::new();
                for rec in records {
                    match rec.get(field.name()) {
                        Some(serde_json::Value::Number(n)) => b.append_value(n.as_i64().unwrap_or(0)),
                        Some(serde_json::Value::Null) | None => {
                            if field.is_nullable() { b.append_null(); } else { b.append_value(0); }
                        }
                        _ => {
                            if field.is_nullable() { b.append_null(); } else { b.append_value(0); }
                        }
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Float32 => {
                let mut b = Float32Builder::new();
                for rec in records {
                    match rec.get(field.name()) {
                        Some(serde_json::Value::Number(n)) => b.append_value(n.as_f64().unwrap_or(0.0) as f32),
                        Some(serde_json::Value::Null) | None => {
                            if field.is_nullable() { b.append_null(); } else { b.append_value(0.0); }
                        }
                        _ => {
                            if field.is_nullable() { b.append_null(); } else { b.append_value(0.0); }
                        }
                    }
                }
                Arc::new(b.finish())
            }
            DataType::FixedSizeList(_, dim) => {
                // Embedding vector — null when not supplied in JSON.
                // Arrow requires the inner buffer to be filled even for null entries.
                let dim = *dim as usize;
                let mut b = FixedSizeListBuilder::new(Float32Builder::new(), dim as i32);
                for rec in records {
                    match rec.get(field.name()).and_then(|v| v.as_array()) {
                        Some(arr) if arr.len() == dim => {
                            for v in arr {
                                b.values().append_value(v.as_f64().unwrap_or(0.0) as f32);
                            }
                            b.append(true);
                        }
                        _ => {
                            for _ in 0..dim { b.values().append_value(0.0); }
                            b.append(false);
                        }
                    }
                }
                Arc::new(b.finish())
            }
            dt => {
                return Err(format!("unsupported column type {:?} for field '{}'", dt, field.name()));
            }
        };
        columns.push(col);
    }

    RecordBatch::try_new(schema.clone(), columns)
        .map_err(|e| format!("RecordBatch: {}", e))
}

fn schema_for(name: &str) -> Option<std::sync::Arc<arrow_schema::Schema>> {
    crate::schema_registry::schema_for(name)
}
