# lib/przma/calendar/nif.ex
#
# Elixir wrapper for the enterprise pzdb NIF.
#
# All functions raise at runtime if the NIF binary is not loaded.
# The binary is compiled from przma-vault/przma-nif and placed in priv/.
#
# NIF registration name: "Elixir.PRZMA.Calendar.NIF"
# (matches rustler::init! in przma-nif/src/lib.rs)

defmodule PRZMA.Calendar.NIF do
  @on_load :load_nif

  def load_nif do
    path = :code.priv_dir(:przma) |> Path.join("przma_nif_enterprise")
    :erlang.load_nif(to_charlist(path), 0)
  end

  # ── pzdb WRITE ─────────────────────────────────────────────────────────────

  @doc "Upsert a single record. Returns {:ok, write_result_json} | {:error, reason}."
  def pzdb_upsert(_base_path, _table_path, _record_json, _key_cols_json),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc "Upsert a batch of records atomically. Returns {:ok, batch_result_json} | {:error, reason}."
  def pzdb_batch_upsert(_base_path, _table_path, _records_json, _key_cols_json),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc "Soft-delete a record by ID (stamps deleted_at). Returns {:ok, json} | {:error, reason}."
  def pzdb_soft_delete(_base_path, _table_path, _record_id, _deleted_by),
    do: :erlang.nif_error(:nif_not_loaded)

  # ── pzdb READ ──────────────────────────────────────────────────────────────

  @doc "Read a record by ID with optional min_version. Returns {:ok, read_result_json} | {:error, reason}."
  def pzdb_read(_base_path, _table_path, _record_id, _min_version),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc "Read multiple records with a SQL filter. Returns {:ok, json} | {:error, reason}."
  def pzdb_read_many(_base_path, _table_path, _filter, _limit, _min_version),
    do: :erlang.nif_error(:nif_not_loaded)

  # ── pzdb MAINTENANCE ───────────────────────────────────────────────────────

  @doc "Compact a Lance table (fragment merge + index rebuild). Returns {:ok, stats_json} | {:error, reason}."
  def pzdb_compact(_base_path, _table_path),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc "Return the current manifest version for a table. Returns {:ok, json} | {:error, reason}."
  def pzdb_version(_base_path, _table_path),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc "Create a Lance table with the named schema if it does not exist (idempotent). Returns {:ok, json}."
  def pzdb_provision_table(_base_path, _table_path, _schema_name),
    do: :erlang.nif_error(:nif_not_loaded)

  # ── OFFLINE SYNC ───────────────────────────────────────────────────────────

  @doc """
  Sync all non-deleted rows from a local Lance table to a remote Lance table.

  Arguments:
    local_base    — local vault root ("/var/przma/vaults")
    remote_base   — remote vault root ("s3://bucket/vaults" or "/tmp/remote")
    table_path    — relative path ("did:web:alice.com/calendar/core/events")
    since_version — skip if local version <= this value (0 = always sync)

  Returns {:ok, sync_result_json} | {:error, reason}.
  sync_result_json contains: table_path, rows_synced, remote_version,
    local_version, skipped (bool), duration_ms.
  """
  def pzdb_sync_table(_local_base, _remote_base, _table_path, _since_version),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Read rows from a Lance table as JSON.
  Returns {:ok, json} where json contains records, version, count.
  Used for sync monitoring and debug.
  """
  def pzdb_read_delta(_base_path, _table_path, _since_version, _limit),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Upload BLAKE3 CAS blobs to a remote target.

  Arguments:
    local_cas_root — vault root containing CAS ("/var/przma/vaults")
    remote_target  — remote root or S3 URI
    did            — DID owning the blobs
    hashes_json    — JSON array of 64-char BLAKE3 hex strings

  Returns {:ok, stats_json} with uploaded/skipped/failed counts.
  """
  def pzdb_cas_sync(_local_cas_root, _remote_target, _did, _hashes_json),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc "Evict stale table handles from the NIF-internal cache. Returns :ok."
  def pzdb_cache_evict,
    do: :erlang.nif_error(:nif_not_loaded)

  # ── CAS BLOB STORAGE ───────────────────────────────────────────────────────

  @doc """
  Retrieve a BLAKE3-addressed blob from local CAS storage.
  Returns {:ok, binary} | {:error, "not_found"} | {:error, reason}.
  Layout: {base_path}/cas/{hash[0..2]}/{hash[64]}
  """
  def pzdb_cas_lookup(_base_path, _hash),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Store a binary blob in local CAS storage. Idempotent.
  Returns {:ok, hash_hex_string} where hash_hex_string is the 64-char BLAKE3 hex address.
  """
  def pzdb_cas_store(_base_path, _data),
    do: :erlang.nif_error(:nif_not_loaded)

  # ── NAMESPACE HASHING ──────────────────────────────────────────────────────

  @doc """
  Compute BLAKE3(data) and return the first `length` hex characters.

    inst_hash = pzdb_namespace_hash(instance_did, 12)
    user_hash = pzdb_namespace_hash(user_did, 16)

  Returns {:ok, hex_string} | {:error, reason}.
  """
  def pzdb_namespace_hash(_data, _length),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Build a LanceDB S3 connect URI with BLAKE3-derived namespace segments.
  Returns {:ok, "s3://{bucket}/{inst_hash[12]}/{user_hash[16]}"}.
  """
  def pzdb_build_s3_uri(_bucket, _instance_did, _user_did),
    do: :erlang.nif_error(:nif_not_loaded)

  # ── URI RESOLUTION ─────────────────────────────────────────────────────────

  @doc """
  Parse a pzdb:// URI and return its resolved components as JSON.
  Returns {:ok, json} with keys: backend, connect_uri, table_path, record_id.
  Useful for debugging URI resolution.
  """
  def pzdb_resolve_uri(_uri, _local_base),
    do: :erlang.nif_error(:nif_not_loaded)
end
