# lib/przma/pzdb/dispatcher.ex
#
# Routes any pzdb:// URI to the correct storage backend and NIF.
#
# The Dispatcher is the single place where a pzdb:// URI maps to:
#   - A LanceDB connect URI  (local path or s3://)
#   - A relative table path  (within that database)
#   - The appropriate NIF call
#
# Implemented backends:
#   :local  — PRZMA.Calendar.NIF.pzdb_* (local Lance, existing NIFs)
#   :s3     — same NIFs, different connect_uri (LanceDB handles s3:// natively)
#   :cas    — PRZMA.Calendar.NIF.pzdb_cas_* (new content-addressed NIFs)
#
# Stub (Phase 5):
#   :flight — returns {:error, :not_implemented}
#
# Usage pattern in application code:
#
#   # Write
#   Dispatcher.upsert("pzdb://s3/bucket/inst/user/did:.../svc/sp/tbl/rec", record_json, key_cols_json)
#
#   # Read
#   Dispatcher.read("pzdb://local/did:.../svc/sp/tbl/rec", nil, 0)
#
#   # CAS
#   {:ok, hash} = Dispatcher.cas_store(ipc_binary)
#   {:ok, blob} = Dispatcher.cas_lookup(hash)

defmodule PRZMA.PzDb.Dispatcher do
  alias PRZMA.Calendar.NIF
  alias PRZMA.PzDb.Uri

  @base_path Application.compile_env(:przma, [:vault, :base_path], "/var/przma/vaults")

  defp vault_base_path do
    Application.get_env(:przma, :vault, [])
    |> Keyword.get(:base_path, @base_path)
  end

  # ── RESOLUTION ──────────────────────────────────────────────────────────────

  @doc """
  Resolve any pzdb:// URI to its backend components.

  Returns {:ok, %{backend, connect_uri, table_path, record_id}} | {:error, reason}.
  connect_uri is nil for CAS URIs.
  """
  def resolve(uri) do
    case Uri.parse(uri) do
      {:ok, parsed} ->
        {:ok, %{
          backend:     parsed.backend,
          connect_uri: Uri.connect_uri(parsed, vault_base_path()),
          table_path:  Uri.table_path(parsed),
          record_id:   Uri.record_id(parsed),
        }}
      {:error, reason} ->
        {:error, reason}
    end
  end

  # ── WRITE OPS ───────────────────────────────────────────────────────────────

  @doc """
  Upsert a record via the backend determined by the URI.
  Returns {:ok, write_result_json} | {:error, reason}.

  :flight → {:error, :not_implemented}
  :cas    → {:error, :invalid_operation_for_cas}  (use cas_store/1 instead)
  """
  def upsert(uri, record_json, key_cols_json) do
    with {:ok, parsed} <- Uri.parse(uri),
         :ok           <- check_table_backend(parsed) do
      NIF.pzdb_upsert(
        Uri.connect_uri(parsed, vault_base_path()),
        Uri.table_path(parsed),
        record_json,
        key_cols_json
      )
    end
  end

  @doc """
  Batch-upsert records via the backend.
  Returns {:ok, batch_result_json} | {:error, reason}.
  """
  def batch_upsert(uri, records_json, key_cols_json) do
    with {:ok, parsed} <- Uri.parse(uri),
         :ok           <- check_table_backend(parsed) do
      NIF.pzdb_batch_upsert(
        Uri.connect_uri(parsed, vault_base_path()),
        Uri.table_path(parsed),
        records_json,
        key_cols_json
      )
    end
  end

  @doc """
  Soft-delete a record (stamps deleted_at) via the backend.
  `record_id` overrides any record_id in the URI.
  Returns {:ok, json} | {:error, reason}.
  """
  def soft_delete(uri, record_id, deleted_by) do
    with {:ok, parsed} <- Uri.parse(uri),
         :ok           <- check_table_backend(parsed) do
      rid = record_id || Uri.record_id(parsed) || ""
      NIF.pzdb_soft_delete(
        Uri.connect_uri(parsed, vault_base_path()),
        Uri.table_path(parsed),
        rid,
        deleted_by
      )
    end
  end

  # ── READ OPS ────────────────────────────────────────────────────────────────

  @doc """
  Read a single record via the backend.
  `record_id` overrides any record_id in the URI.

  For :cas URIs, calls pzdb_cas_lookup and returns the raw blob binary.
  Returns {:ok, read_result_json | binary} | {:error, reason}.
  """
  def read(uri, record_id \\ nil, min_version \\ 0) do
    case Uri.parse(uri) do
      {:ok, %{backend: :flight}} ->
        {:error, :not_implemented}

      {:ok, %{backend: :cas, hash: hash}} ->
        NIF.pzdb_cas_lookup(vault_base_path(), hash)

      {:ok, parsed} ->
        rid = record_id || Uri.record_id(parsed) || ""
        NIF.pzdb_read(
          Uri.connect_uri(parsed, vault_base_path()),
          Uri.table_path(parsed),
          rid,
          min_version
        )

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  Read many records matching a filter via the backend.
  Returns {:ok, json} | {:error, reason}.
  """
  def read_many(uri, filter \\ "", limit \\ 100, min_version \\ 0) do
    with {:ok, parsed} <- Uri.parse(uri),
         :ok           <- check_table_backend(parsed) do
      NIF.pzdb_read_many(
        Uri.connect_uri(parsed, vault_base_path()),
        Uri.table_path(parsed),
        filter,
        limit,
        min_version
      )
    end
  end

  # ── TABLE OPS ───────────────────────────────────────────────────────────────

  @doc "Get the current manifest version for a table URI."
  def version(uri) do
    with {:ok, parsed} <- Uri.parse(uri),
         :ok           <- check_table_backend(parsed) do
      NIF.pzdb_version(Uri.connect_uri(parsed, vault_base_path()), Uri.table_path(parsed))
    end
  end

  @doc "Provision (create if absent) a Lance table via the backend."
  def provision_table(uri, schema_name) do
    with {:ok, parsed} <- Uri.parse(uri),
         :ok           <- check_table_backend(parsed) do
      NIF.pzdb_provision_table(
        Uri.connect_uri(parsed, vault_base_path()),
        Uri.table_path(parsed),
        schema_name
      )
    end
  end

  @doc "Compact a Lance table via the backend."
  def compact(uri) do
    with {:ok, parsed} <- Uri.parse(uri),
         :ok           <- check_table_backend(parsed) do
      NIF.pzdb_compact(Uri.connect_uri(parsed, vault_base_path()), Uri.table_path(parsed))
    end
  end

  # ── CAS BLOBS ───────────────────────────────────────────────────────────────

  @doc """
  Store a binary blob in local CAS storage.
  Returns {:ok, hash_hex_string} — the 64-char BLAKE3 hex address.

  The hash can be embedded in any record's `*_cas` field and used later
  to build a pzdb://cas/{hash} URI for retrieval.
  """
  def cas_store(data) when is_binary(data) do
    NIF.pzdb_cas_store(vault_base_path(), data)
  end

  @doc """
  Retrieve a blob from local CAS storage by its BLAKE3 hash.
  Returns {:ok, binary} | {:error, "not_found"} | {:error, reason}.
  """
  def cas_lookup(hash) when is_binary(hash) do
    NIF.pzdb_cas_lookup(vault_base_path(), hash)
  end

  # ── PRIVATE ─────────────────────────────────────────────────────────────────

  defp check_table_backend(%{backend: :flight}), do: {:error, :not_implemented}
  defp check_table_backend(%{backend: :cas}),    do: {:error, :invalid_operation_for_cas}
  defp check_table_backend(_),                   do: :ok
end
