# lib/przma/pzdb/files.ex
#
# Offline-first file storage for a DID's vault.
#
# Upload pipeline:
#   1. Read binary from source (path or raw bytes)
#   2. Store content in local BLAKE3 CAS (idempotent, content-addressed)
#   3. Write metadata record to LanceDB files table (auto-queued for S3 sync)
#   4. Index title/keywords in search_index table (async, non-blocking)
#   5. If online + remote configured, also sync the CAS blob to S3
#
# Offline behaviour:
#   Steps 1–3 always succeed locally.
#   The LanceDB table sync (step 3 side-effect) is handled by SyncEngine.
#   CAS blob sync (step 5) is best-effort; re-triggered on reconnect via
#   sync_pending_cas_blobs/1.
#
# Table URI layout:
#   pzdb://local/{did}/files/core/files/{file_id}
#   pzdb://local/{did}/metadata/core/search_index/{index_id}

defmodule PRZMA.PzDb.Files do
  alias PRZMA.PzDb
  alias PRZMA.PzDb.{SearchIndex, Namespace}
  alias PRZMA.Calendar.NIF
  require Logger

  @base_path Application.compile_env(:przma, [:vault, :base_path], "/var/przma/vaults")

  defp vault_base_path do
    Application.get_env(:przma, :vault, [])
    |> Keyword.get(:base_path, @base_path)
  end

  defp remote_base do
    Application.get_env(:przma, :sync, []) |> Keyword.get(:remote_base)
  end

  defp table_uri(did),       do: "pzdb://local/#{did}/files/core/files"
  defp record_uri(did, id),  do: "#{table_uri(did)}/#{id}"

  # ── PUBLIC API ───────────────────────────────────────────────────────────────

  @doc """
  Upload a file to a DID's vault.

  source:
    {:path, "/absolute/path"}  — read file from disk
    binary                     — raw bytes already in memory

  opts:
    name:            display name (defaults to basename for path sources)
    mime_type:       MIME type (default "application/octet-stream")
    folder:          logical folder path (default "/")
    tags:            space-separated tags for full-text search
    content_preview: first ~500 chars of text content for search snippet

  Returns {:ok, %{file_id, cas_hash, version, size_bytes}} | {:error, reason}.
  """
  def upload(did, source, opts \\ []) when is_binary(did) do
    with {:ok, data, default_name} <- read_source(source),
         {:ok, hash}               <- NIF.pzdb_cas_store(vault_base_path(), data),
         {:ok, _}                  <- PzDb.ensure_table(table_uri(did), "files") do

      file_id = generate_id()
      now     = System.os_time(:millisecond)
      name    = Keyword.get(opts, :name, default_name)
      tags    = Keyword.get(opts, :tags, "")
      preview = Keyword.get(opts, :content_preview, "")

      record = %{
        "id"              => file_id,
        "did"             => did,
        "created_at"      => now,
        "updated_at"      => now,
        "name"            => name,
        "mime_type"       => Keyword.get(opts, :mime_type, "application/octet-stream"),
        "cas_uri"         => "pzdb://cas/#{hash}",
        "size_bytes"      => byte_size(data),
        "folder"          => Keyword.get(opts, :folder, "/"),
        "tags"            => tags,
        "content_preview" => preview,
      }

      case PzDb.write(record_uri(did, file_id), record) do
        {:ok, write_result} ->
          # Index asynchronously — failure here never blocks the upload
          Task.start(fn ->
            SearchIndex.index(did, %{
              source_id:       file_id,
              source_table:    "files/core/files",
              title:           name,
              keywords:        tags,
              content_snippet: preview,
              file_type:       record["mime_type"],
            })
          end)

          # Best-effort CAS blob sync if we're online
          maybe_sync_cas_blob(hash, did)

          {:ok, %{
            file_id:    file_id,
            cas_hash:   hash,
            version:    write_result["version"] || 0,
            size_bytes: byte_size(data),
          }}

        {:error, _} = err -> err
      end
    end
  end

  @doc """
  Download file content by file ID.
  Returns {:ok, binary} | {:error, reason}.
  """
  def download(did, file_id) when is_binary(did) and is_binary(file_id) do
    with {:ok, %{record: record, found: true}} <- PzDb.read(record_uri(did, file_id)),
         cas_uri when is_binary(cas_uri)        <- Map.get(record || %{}, "cas_uri"),
         {:ok, hash}                            <- extract_cas_hash(cas_uri) do
      NIF.pzdb_cas_lookup(vault_base_path(), hash)
    else
      {:ok, %{found: false}} -> {:error, :not_found}
      {:error, _} = err      -> err
      nil                    -> {:error, :no_cas_uri}
    end
  end

  @doc """
  Soft-delete a file record. Does not remove CAS blob (content-addressed, shared).
  Returns :ok | {:error, reason}.
  """
  def delete(did, file_id) when is_binary(did) and is_binary(file_id) do
    case PzDb.delete(record_uri(did, file_id), did) do
      {:ok, _}         ->
        SearchIndex.deindex(did, file_id)
        :ok
      {:error, _} = err -> err
    end
  end

  @doc """
  List files for a DID.

  opts:
    folder: filter by folder path (e.g. "/photos")
    limit:  max records (default 100)

  Returns {:ok, %{records: [...], count: n, version: v}} | {:error, reason}.
  """
  def list(did, opts \\ []) when is_binary(did) do
    limit  = Keyword.get(opts, :limit, 100)
    # LanceDB 0.9: IS NULL on Arrow nullable columns silently returns empty
    # (DataFusion scan error swallowed by try_collect.unwrap_or_default).
    # Use no server-side filter; frontend drops records where deleted_at != null.
    filter = case Keyword.get(opts, :folder) do
      nil    -> ""
      folder -> "folder = '#{escape_string(folder)}'"
    end
    PzDb.query(table_uri(did), filter: filter, limit: limit)
  end

  @doc """
  Sync pending CAS blobs for a DID to the remote S3 target.

  hashes: list of 64-char BLAKE3 hex strings to sync.
  Returns {:ok, stats} | {:error, reason}.
  """
  def sync_cas_blobs(did, hashes) when is_binary(did) and is_list(hashes) do
    case remote_base() do
      nil    -> {:error, :no_remote_configured}
      remote ->
        hashes_json = Jason.encode!(hashes)
        case NIF.pzdb_cas_sync(vault_base_path(), remote, did, hashes_json) do
          {:ok, json}   -> {:ok, Jason.decode!(json)}
          {:error, _} = err -> err
        end
    end
  end

  # ── PRIVATE ──────────────────────────────────────────────────────────────────

  defp read_source({:path, path}) when is_binary(path) do
    case File.read(path) do
      {:ok, data}  -> {:ok, data, Path.basename(path)}
      {:error, _} = err -> err
    end
  end
  defp read_source(data) when is_binary(data) do
    {:ok, data, "upload"}
  end
  defp read_source(_), do: {:error, :invalid_source}

  defp extract_cas_hash("pzdb://cas/" <> hash), do: {:ok, hash}
  defp extract_cas_hash(_),                      do: {:error, :invalid_cas_uri}

  defp generate_id do
    :crypto.strong_rand_bytes(16) |> Base.encode16(case: :lower)
  end

  defp escape_string(s), do: String.replace(s, "'", "''")

  defp maybe_sync_cas_blob(hash, user_did) do
    case remote_base() do
      nil    -> :ok
      remote ->
        Task.start(fn ->
          effective_remote = resolve_remote(remote, user_did)
          hashes_json = Jason.encode!([hash])
          case NIF.pzdb_cas_sync(vault_base_path(), effective_remote, "", hashes_json) do
            {:ok, json} ->
              stats = Jason.decode!(json)
              if stats["failed"] > 0 do
                Logger.warning("CAS blob sync partial failure", hash: hash,
                  uploaded: stats["uploaded"], skipped: stats["skipped"], failed: stats["failed"])
              else
                Logger.debug("CAS blob sync", hash: hash,
                  uploaded: stats["uploaded"], skipped: stats["skipped"])
              end
            {:error, reason} ->
              Logger.warning("CAS blob sync failed", hash: hash, reason: reason)
          end
        end)
        :ok
    end
  end

  defp resolve_remote("s3://" <> _ = remote, user_did) do
    bucket = remote |> String.trim_leading("s3://") |> String.split("/") |> hd()
    instance_did = Application.get_env(:przma, :instance_did, "did:web:przma.app")
    Namespace.s3_connect_uri(bucket, instance_did, user_did)
  end
  defp resolve_remote(remote, _user_did), do: remote
end
