# lib/przma/pzdb/uri.ex
#
# Parses all pzdb:// URI formats and provides accessors for their components.
#
# Supported URI formats:
#
#   pzdb://local/{did}/{svc}/{space}/{table}[/{record_id}]
#     → :local backend, uses Application config for the LanceDB root path
#
#   pzdb://s3/{bucket}/{inst_hash[12]}/{user_hash[16]}/{did}/{svc}/{space}/{table}[/{record_id}]
#     → :s3 backend, connects to S3-backed LanceDB with namespace prefix
#     → inst_hash = BLAKE3(instance_did)[0..12]
#     → user_hash = BLAKE3(user_did)[0..16]
#
#   pzdb://flight/{host}:{port}/{namespace}/{did}/{svc}/{space}/{table}[/{record_id}]
#     → :flight backend, Arrow Flight gRPC (stub — Phase 5)
#
#   pzdb://cas/{hash[64]}
#     → :cas backend, BLAKE3 content-addressed blob (no table, no record_id)
#
#   pzdb://{did}/{svc}/{space}/{table}/{record_id}
#     → legacy local format — backward compatible with all existing code

defmodule PRZMA.PzDb.Uri do
  @moduledoc "Parser for all pzdb:// URI formats — local, S3, Flight, and CAS."

  # ── PARSE ───────────────────────────────────────────────────────────────────

  @doc """
  Parse a pzdb:// URI into its components.

  Returns {:ok, parsed} | {:error, reason}.

  The parsed map always contains:
    :backend     — :local | :s3 | :flight | :cas
    :table_path  — relative path within the backend, e.g. "did:web:alice.com/calendar/core/events"
                   Empty string for CAS URIs.
    :record_id   — string or nil (nil for CAS and table-only URIs)

  Additional keys per backend:
    :local, :s3, :flight — :did, :service, :space, :table
    :s3                  — :bucket, :inst_hash, :user_hash
    :flight              — :host, :port (integer), :namespace
    :cas                 — :hash (64-char hex string)
  """
  def parse("pzdb://local/" <> rest),  do: parse_did_path(rest, :local, %{})
  def parse("pzdb://s3/" <> rest),     do: parse_s3(rest)
  def parse("pzdb://flight/" <> rest), do: parse_flight(rest)
  def parse("pzdb://cas/" <> rest),    do: parse_cas(rest)

  # Legacy: pzdb://{did}/{svc}/{space}/{table}/{record_id}
  def parse("pzdb://" <> rest) do
    if String.starts_with?(rest, "did:") do
      parse_did_path(rest, :local, %{})
    else
      {:error, :unknown_backend}
    end
  end

  def parse(other), do: {:error, {:not_pzdb, other}}

  # ── ACCESSORS ───────────────────────────────────────────────────────────────

  @doc """
  LanceDB connect URI for this backend.

    :local   → local_base (e.g. "/var/przma/vaults")
    :s3      → "s3://{bucket}/{inst_hash}/{user_hash}"
    :flight  → "grpc://{host}:{port}/{namespace}"
    :cas     → nil (CAS blobs are not accessed via LanceDB connect)
  """
  def connect_uri(%{backend: :local},   local_base),      do: local_base
  def connect_uri(%{backend: :s3,    bucket: b, inst_hash: ih, user_hash: uh}, _),
    do: "s3://#{b}/#{ih}/#{uh}"
  def connect_uri(%{backend: :flight, host: h, port: p, namespace: ns}, _),
    do: "grpc://#{h}:#{p}/#{ns}"
  def connect_uri(%{backend: :cas}, _),                   do: nil

  @doc "Relative table path within the backend, e.g. \"did:web:alice.com/calendar/core/events\"."
  def table_path(%{table_path: tp}), do: tp

  @doc "Record identifier, or nil."
  def record_id(%{record_id: id}), do: id

  @doc """
  Full local filesystem path for a table.
  Equivalent to Path.join(local_base, table_path(parsed)).
  Kept for backward compatibility.
  """
  def lance_path(local_base, %{table_path: tp}),
    do: Path.join(local_base, tp)

  # Legacy signature — matches the old PRZMA.PzDb.Uri defined in supervisor.ex
  def lance_path(local_base, %{did: did, service: svc, space: sp, table: tbl}),
    do: Path.join(local_base, lance_table_name(did, svc, sp, tbl))

  @doc "Rebuild the canonical pzdb://local/ URI string from a parsed map."
  def to_uri(%{backend: :local, table_path: tp, record_id: rid}) when not is_nil(rid),
    do: "pzdb://local/#{tp}/#{rid}"
  def to_uri(%{backend: :local, table_path: tp}),
    do: "pzdb://local/#{tp}"
  def to_uri(%{backend: :s3, bucket: b, inst_hash: ih, user_hash: uh,
               table_path: tp, record_id: rid}) when not is_nil(rid),
    do: "pzdb://s3/#{b}/#{ih}/#{uh}/#{tp}/#{rid}"
  def to_uri(%{backend: :s3, bucket: b, inst_hash: ih, user_hash: uh, table_path: tp}),
    do: "pzdb://s3/#{b}/#{ih}/#{uh}/#{tp}"
  def to_uri(%{backend: :cas, hash: h}),
    do: "pzdb://cas/#{h}"

  # Legacy to_string/1 — matches the old supervisor.ex Uri module
  def to_string(%{did: did, service: s, space: sp, table: t, record_id: id}),
    do: "pzdb://#{did}/#{s}/#{sp}/#{t}/#{id}"

  # ── PRIVATE ─────────────────────────────────────────────────────────────────

  # Parse {did}/{service}/{space}/{table}[/{record_id}] with a pre-chosen backend.
  defp parse_did_path(rest, backend, extra) do
    parts = String.split(rest, "/")

    case parts do
      [did, service, space, table | tail] when did != "" and table != "" ->
        record_id = case tail do
          [id | _] when id != "" -> id
          _                       -> nil
        end
        table_path = lance_table_name(did, service, space, table)

        {:ok, Map.merge(extra, %{
          backend:    backend,
          did:        did,
          service:    service,
          space:      space,
          table:      table,
          table_path: table_path,
          record_id:  record_id,
        })}

      _ ->
        {:error, :invalid_pzdb_uri}
    end
  end

  defp parse_s3(rest) do
    case String.split(rest, "/", parts: 8) do
      [bucket, inst_hash, user_hash | did_path]
          when byte_size(inst_hash) == 12 and byte_size(user_hash) == 16 ->
        did_rest = Enum.join(did_path, "/")
        parse_did_path(did_rest, :s3, %{
          bucket:    bucket,
          inst_hash: inst_hash,
          user_hash: user_hash,
        })

      _ ->
        {:error, :invalid_s3_uri}
    end
  end

  defp parse_flight(rest) do
    case String.split(rest, "/", parts: 7) do
      [host_port, namespace | did_path] ->
        case String.split(host_port, ":", parts: 2) do
          [host, port_str] ->
            case Integer.parse(port_str) do
              {port, ""} ->
                did_rest = Enum.join(did_path, "/")
                parse_did_path(did_rest, :flight, %{
                  host:      host,
                  port:      port,
                  namespace: namespace,
                })
              _ ->
                {:error, {:invalid_flight_port, port_str}}
            end
          _ ->
            {:error, {:invalid_flight_host_port, host_port}}
        end

      _ ->
        {:error, :invalid_flight_uri}
    end
  end

  # LanceDB table names: [a-zA-Z0-9_\-.] only — no colons, no slashes.
  # Strip "did:web:" prefix so the name starts with the host.
  # did:web:alice.przma.local/files/core/files → alice.przma.local_files_core_files
  # Other DID types fall back to encoding all colons as "_".
  defp lance_table_name(did, service, space, table) do
    did_safe = case String.split(did, ":", parts: 3) do
      ["did", "web", host] -> host
      _                    -> String.replace(did, ":", "_")
    end
    "#{did_safe}_#{service}_#{space}_#{table}"
  end

  defp parse_cas(hash) do
    hash = String.trim_trailing(hash, "/")
    if byte_size(hash) == 64 and String.match?(hash, ~r/\A[0-9a-f]{64}\z/) do
      {:ok, %{backend: :cas, hash: hash, table_path: "", record_id: nil}}
    else
      {:error, {:invalid_cas_hash, hash}}
    end
  end
end
