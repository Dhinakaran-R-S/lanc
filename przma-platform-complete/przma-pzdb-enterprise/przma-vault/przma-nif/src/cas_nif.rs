// przma-nif/src/cas_nif.rs
//
// NIFs for:
//   pzdb_cas_lookup     — retrieve a BLAKE3-addressed blob from local CAS storage
//   pzdb_cas_store      — store a binary blob and return its BLAKE3 hash
//   pzdb_namespace_hash — BLAKE3(data)[0..n] hex — for inst_hash and user_hash
//   pzdb_build_s3_uri   — build "s3://{bucket}/{inst_hash}/{user_hash}" connect URI
//   pzdb_resolve_uri    — parse any pzdb:// URI into its components as JSON
//
// CAS on-disk layout:
//   {base_path}/cas/{hash[0..2]}/{hash[64]}
//
// Sharding on the first 2 hex chars caps any directory at ~256 entries,
// keeping readdir() fast even with millions of blobs.

use rustler::{Encoder, Env, Term};
use crate::{atoms, ok_json, err_atom};

// ── CAS LOOKUP ───────────────────────────────────────────────────────────────

/// Read a BLAKE3-addressed blob from local CAS storage.
///
/// Returns {:ok, binary} | {:error, "not_found"} | {:error, reason}.
/// The returned binary is the raw stored bytes (Arrow IPC, image data, etc.).
#[rustler::nif(schedule = "DirtyIo")]
pub fn pzdb_cas_lookup<'a>(env: Env<'a>, base_path: String, hash: String) -> Term<'a> {
    if hash.len() != 64 || !hash.chars().all(|c| c.is_ascii_hexdigit()) {
        return err_atom(env, "invalid_hash_must_be_64_hex_chars");
    }
    let blob_path = format!("{}/cas/{}/{}", base_path, &hash[..2], hash);

    match std::fs::read(&blob_path) {
        Ok(bytes) => {
            let mut owned = match rustler::OwnedBinary::new(bytes.len()) {
                Some(b) => b,
                None    => return err_atom(env, "alloc_failed"),
            };
            owned.as_mut_slice().copy_from_slice(&bytes);
            (atoms::ok(), owned.release(env)).encode(env)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound =>
            err_atom(env, "not_found"),
        Err(e) =>
            err_atom(env, &e.to_string()),
    }
}

// ── CAS STORE ────────────────────────────────────────────────────────────────

/// Store a binary blob in local CAS storage.
///
/// The blob's BLAKE3 hash is computed from the content, making storage
/// idempotent: storing the same bytes twice always produces the same hash
/// and the second store is a no-op.
///
/// Returns {:ok, hash_hex_string} where hash_hex_string is the 64-char
/// lowercase BLAKE3 hex that can be embedded in a pzdb://cas/{hash} URI.
#[rustler::nif(schedule = "DirtyIo")]
pub fn pzdb_cas_store<'a>(env: Env<'a>, base_path: String, data: rustler::Binary<'a>) -> Term<'a> {
    let bytes    = data.as_slice();
    let hash     = blake3::hash(bytes);
    let hash_hex = hash.to_hex().to_string();  // 64-char lowercase hex

    let shard     = &hash_hex[..2];
    let dir_path  = format!("{}/cas/{}", base_path, shard);
    let blob_path = format!("{}/{}", dir_path, hash_hex);

    // Idempotent: skip write if blob already present
    if std::path::Path::new(&blob_path).exists() {
        return (atoms::ok(), hash_hex).encode(env);
    }

    if let Err(e) = std::fs::create_dir_all(&dir_path) {
        return err_atom(env, &e.to_string());
    }
    if let Err(e) = std::fs::write(&blob_path, bytes) {
        return err_atom(env, &e.to_string());
    }

    (atoms::ok(), hash_hex).encode(env)
}

// ── NAMESPACE HASH ───────────────────────────────────────────────────────────

/// Compute BLAKE3(data) and return the first `length` hex characters.
///
/// Used to derive namespace prefixes from DIDs:
///   inst_hash = pzdb_namespace_hash(instance_did, 12)   → 12-char hex
///   user_hash = pzdb_namespace_hash(user_did, 16)        → 16-char hex
///
/// These are stable: same DID always produces the same prefix.
/// Returns {:ok, hex_string} | {:error, "length_out_of_range"}.
#[rustler::nif]
pub fn pzdb_namespace_hash<'a>(env: Env<'a>, data: String, length: u32) -> Term<'a> {
    let n = length as usize;
    if n == 0 || n > 64 {
        return err_atom(env, "length_out_of_range_must_be_1_to_64");
    }
    let hex: String = blake3::hash(data.as_bytes())
        .to_hex()
        .chars()
        .take(n)
        .collect();
    (atoms::ok(), hex).encode(env)
}

// ── S3 URI BUILDER ───────────────────────────────────────────────────────────

/// Build a LanceDB S3 connect URI with BLAKE3-derived namespace segments.
///
/// Returns {:ok, "s3://{bucket}/{inst_hash[12]}/{user_hash[16]}"}.
///
/// The resulting string is the correct `connect_uri` for any NIF that
/// operates on S3-backed tables for this (instance, user) pair.
#[rustler::nif]
pub fn pzdb_build_s3_uri<'a>(
    env:          Env<'a>,
    bucket:       String,
    instance_did: String,
    user_did:     String,
) -> Term<'a> {
    let inst: String = blake3::hash(instance_did.as_bytes())
        .to_hex().chars().take(12).collect();
    let user: String = blake3::hash(user_did.as_bytes())
        .to_hex().chars().take(16).collect();
    let uri = format!("s3://{bucket}/{inst}/{user}");
    (atoms::ok(), uri).encode(env)
}

// ── URI RESOLVER ─────────────────────────────────────────────────────────────

/// Parse a pzdb:// URI and return its resolved components as JSON.
///
/// Returns {:ok, json} where json is an object with keys:
///   "backend"     — "local" | "s3" | "flight" | "cas"
///   "connect_uri" — LanceDB connect string (empty for cas)
///   "table_path"  — relative path within backend (empty for cas)
///   "record_id"   — string or null
///
/// Useful for debugging URI resolution and from Elixir tests.
#[rustler::nif]
pub fn pzdb_resolve_uri<'a>(env: Env<'a>, uri: String, local_base: String) -> Term<'a> {
    match crate::uri_resolver::PzdbUri::parse(&uri) {
        Err(msg) => err_atom(env, &msg),
        Ok(p)    => {
            let out = serde_json::json!({
                "backend":     p.backend_name(),
                "connect_uri": p.connect_uri(&local_base),
                "table_path":  p.table_path,
                "record_id":   p.record_id,
            });
            ok_json(env, &out)
        }
    }
}
