# lib/przma/pzdb/namespace.ex
#
# BLAKE3-based namespace hashing for pzdb:// S3 URIs.
#
# S3 table layout:
#   s3://{bucket}/{inst_hash[12]}/{user_hash[16]}/{did}/{svc}/{space}/{table}/
#
#   inst_hash = BLAKE3(instance_did)[0..12]
#     Prevents cross-instance key collision when multiple PRZMA instances
#     share the same bucket. Stable across restarts.
#
#   user_hash = BLAKE3(user_did)[0..16]
#     Per-user namespace within the instance prefix. Stable and opaque
#     (the DID is not embedded in the S3 key, reducing metadata leakage).
#
# Both hashes are computed via the BLAKE3 NIF so the values match exactly
# what the Rust URI resolver produces.

defmodule PRZMA.PzDb.Namespace do
  alias PRZMA.Calendar.NIF

  @doc """
  12-char lowercase hex derived from the instance DID via BLAKE3.
  Identical to what pzdb://s3/ URI parsing expects in the inst_hash position.
  """
  def instance_hash(instance_did) when is_binary(instance_did) do
    case NIF.pzdb_namespace_hash(instance_did, 12) do
      {:ok, h} -> h
      _        -> raise "pzdb_namespace_hash NIF not loaded"
    end
  end

  @doc """
  16-char lowercase hex derived from the user DID via BLAKE3.
  Identical to what pzdb://s3/ URI parsing expects in the user_hash position.
  """
  def user_hash(user_did) when is_binary(user_did) do
    case NIF.pzdb_namespace_hash(user_did, 16) do
      {:ok, h} -> h
      _        -> raise "pzdb_namespace_hash NIF not loaded"
    end
  end

  @doc """
  Build the LanceDB S3 connect URI for an (instance, user) pair.

    bucket       — S3 bucket name (from Application config)
    instance_did — DID of this PRZMA instance
    user_did     — DID of the user whose data is being accessed

  Returns "s3://{bucket}/{inst_hash}/{user_hash}".
  This is the correct first argument for all S3-backend NIF calls.
  """
  def s3_connect_uri(bucket, instance_did, user_did) do
    case NIF.pzdb_build_s3_uri(bucket, instance_did, user_did) do
      {:ok, uri} -> uri
      _          -> raise "pzdb_build_s3_uri NIF not loaded"
    end
  end

  @doc """
  Build a full pzdb://s3/ URI for a specific table or record.

    bucket, instance_did, user_did — as for s3_connect_uri/3
    table_path — relative table path, e.g. "did:web:alice.com/calendar/core/events"
    record_id  — nil for a table URI, a string for a record URI

  Example:
    iex> Namespace.build_s3_uri("my-bucket", "did:web:instance.com", "did:web:alice.com",
    ...>   "did:web:alice.com/calendar/core/events", "event-001")
    "pzdb://s3/my-bucket/<inst_hash>/<user_hash>/did:web:alice.com/calendar/core/events/event-001"
  """
  def build_s3_uri(bucket, instance_did, user_did, table_path, record_id \\ nil) do
    ih   = instance_hash(instance_did)
    uh   = user_hash(user_did)
    base = "pzdb://s3/#{bucket}/#{ih}/#{uh}/#{table_path}"
    if record_id, do: "#{base}/#{record_id}", else: base
  end
end
