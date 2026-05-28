// BLAKE3 content-addressed storage — full platform CAS.
//
// Layout per DID:
//   {vault_base}/{did_safe}/cas/{hash[0..2]}/{hash[64]}
//   {vault_base}/{did_safe}/cas/{hash[0..2]}/{hash[64]}.meta.json
//
// CAS URI: cas:{blake3_hex_64}
//
// Matches PlatformCas from przma-platform/src/cas.rs:
//   - per-DID isolation (data never mixes across users)
//   - ref_count in .meta.json sidecar (deduplication + safe GC)
//   - deref() on delete → ref_count → 0 → gc() cleans up
//   - is_encrypted flag for Phase 5 AES-256-GCM layer
//   - written_by tracks which service wrote the blob

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

// ── CAS URI ───────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CasUri(pub String);

impl CasUri {
    pub fn new(hash: &str) -> Self {
        Self(format!("cas:{}", hash))
    }

    pub fn hash(&self) -> &str {
        self.0.strip_prefix("cas:").unwrap_or(&self.0)
    }

    pub fn is_valid(&self) -> bool {
        let h = self.hash();
        h.len() == 64 && h.chars().all(|c| c.is_ascii_hexdigit())
    }
}

impl std::fmt::Display for CasUri {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

// ── METADATA SIDECAR ─────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CasEntry {
    pub hash:         String,
    pub size_bytes:   u64,
    pub mime_type:    Option<String>,
    pub created_at:   i64,         // Unix micros
    pub created_by:   String,      // service that wrote the blob ("files", "calendar", ...)
    pub ref_count:    u32,         // services referencing this hash; GC when 0
    pub is_encrypted: bool,        // Phase 5: true once AES-256-GCM layer is active
}

// ── GC REPORT ─────────────────────────────────────────────────────────────────

#[derive(Debug, Default)]
pub struct GcReport {
    pub deleted_blobs: u64,
    pub freed_bytes:   u64,
    pub errors:        u64,
}

// ── PATH HELPERS ──────────────────────────────────────────────────────────────

fn cas_root(vault_base: &str, did_safe: &str) -> PathBuf {
    PathBuf::from(vault_base).join(did_safe).join("cas")
}

fn blob_path(vault_base: &str, did_safe: &str, hash: &str) -> PathBuf {
    cas_root(vault_base, did_safe).join(&hash[..2]).join(hash)
}

fn meta_path(vault_base: &str, did_safe: &str, hash: &str) -> PathBuf {
    blob_path(vault_base, did_safe, hash).with_extension("meta.json")
}

// ── WRITE ─────────────────────────────────────────────────────────────────────

/// Store bytes in CAS. Idempotent — same content always maps to the same hash.
/// Returns the CasUri and whether the blob was newly written.
/// If already present, increments ref_count.
pub fn store(
    vault_base: &str,
    did_safe:   &str,
    data:       &[u8],
    mime_type:  Option<&str>,
    written_by: &str,
) -> Result<CasUri, String> {
    let hash = blake3::hash(data).to_hex().to_string();
    let bp   = blob_path(vault_base, did_safe, &hash);

    if bp.exists() {
        incr_ref_count(vault_base, did_safe, &hash).ok();
        return Ok(CasUri::new(&hash));
    }

    if let Some(parent) = bp.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    std::fs::write(&bp, data).map_err(|e| e.to_string())?;

    let entry = CasEntry {
        hash:         hash.clone(),
        size_bytes:   data.len() as u64,
        mime_type:    mime_type.map(|s| s.to_string()),
        created_at:   now_micros(),
        created_by:   written_by.to_string(),
        ref_count:    1,
        is_encrypted: false,
    };
    let json = serde_json::to_vec(&entry).map_err(|e| e.to_string())?;
    std::fs::write(meta_path(vault_base, did_safe, &hash), json).map_err(|e| e.to_string())?;

    Ok(CasUri::new(&hash))
}

// ── READ ──────────────────────────────────────────────────────────────────────

pub fn lookup(vault_base: &str, did_safe: &str, hash: &str) -> Result<Vec<u8>, String> {
    if hash.len() != 64 {
        return Err("invalid_hash".into());
    }
    std::fs::read(blob_path(vault_base, did_safe, hash)).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            "not_found".into()
        } else {
            e.to_string()
        }
    })
}

pub fn get_meta(vault_base: &str, did_safe: &str, hash: &str) -> Option<CasEntry> {
    std::fs::read(meta_path(vault_base, did_safe, hash)).ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
}

// ── DEREF ─────────────────────────────────────────────────────────────────────

/// Decrement ref_count. When it reaches 0 the blob is eligible for gc().
/// Actual deletion is deferred to gc() — safe if multiple services share a blob.
pub fn deref(vault_base: &str, did_safe: &str, hash: &str) -> Result<u32, String> {
    let mp = meta_path(vault_base, did_safe, hash);
    if let Ok(bytes) = std::fs::read(&mp) {
        if let Ok(mut entry) = serde_json::from_slice::<CasEntry>(&bytes) {
            entry.ref_count = entry.ref_count.saturating_sub(1);
            let json = serde_json::to_vec(&entry).map_err(|e| e.to_string())?;
            std::fs::write(&mp, json).map_err(|e| e.to_string())?;
            return Ok(entry.ref_count);
        }
    }
    Ok(0)
}

// ── GC ────────────────────────────────────────────────────────────────────────

/// Delete all blobs with ref_count = 0. Safe to run at any time.
/// Runs nightly or when vault space is constrained.
pub fn gc(vault_base: &str, did_safe: &str) -> GcReport {
    let root = cas_root(vault_base, did_safe);
    let mut report = GcReport::default();

    let shards = match std::fs::read_dir(&root) {
        Ok(d)  => d,
        Err(_) => return report,
    };

    for shard in shards.flatten() {
        let entries = match std::fs::read_dir(shard.path()) {
            Ok(d)  => d,
            Err(_) => continue,
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().map(|e| e == "json").unwrap_or(false) {
                continue; // skip .meta.json sidecars
            }
            let mp = path.with_extension("meta.json");
            if let Ok(bytes) = std::fs::read(&mp) {
                if let Ok(meta) = serde_json::from_slice::<CasEntry>(&bytes) {
                    if meta.ref_count == 0 {
                        let freed = meta.size_bytes;
                        if std::fs::remove_file(&path).is_ok()
                            && std::fs::remove_file(&mp).is_ok()
                        {
                            report.deleted_blobs += 1;
                            report.freed_bytes   += freed;
                        } else {
                            report.errors += 1;
                        }
                    }
                }
            }
        }
    }

    report
}

// ── INTERNAL ──────────────────────────────────────────────────────────────────

fn incr_ref_count(vault_base: &str, did_safe: &str, hash: &str) -> Result<(), String> {
    let mp = meta_path(vault_base, did_safe, hash);
    if let Ok(bytes) = std::fs::read(&mp) {
        if let Ok(mut entry) = serde_json::from_slice::<CasEntry>(&bytes) {
            entry.ref_count += 1;
            let json = serde_json::to_vec(&entry).map_err(|e| e.to_string())?;
            std::fs::write(&mp, json).map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64
}
