import Config

# ── LOAD .env FILE ──────────────────────────────────────────────────────────
# Reads .env from the project root and sets each key as an OS env var.
# The Rust NIF reads AWS_* and PZDB_S3_ENDPOINT directly from the OS
# environment — they must be real env vars before the NIF is loaded.
# NEVER commit .env — use .env.example as the template.
env_file = Path.join([__DIR__, "..", ".env"]) |> Path.expand()

if File.exists?(env_file) do
  env_file
  |> File.stream!()
  |> Stream.map(&String.trim/1)
  |> Stream.reject(&(String.starts_with?(&1, "#") or &1 == ""))
  |> Stream.each(fn line ->
    case String.split(line, "=", parts: 2) do
      [key, value] -> System.put_env(String.trim(key), String.trim(value))
      _            -> :ok
    end
  end)
  |> Stream.run()
end

# ── LOCAL VAULT ─────────────────────────────────────────────────────────────
# PRZMA_VAULT_BASE overrides the compiled default.
if base = System.get_env("PRZMA_VAULT_BASE") do
  config :przma, vault: [base_path: base]
end

# ── INSTANCE DID ─────────────────────────────────────────────────────────────
#
# The instance DID identifies this PRZMA deployment and is used as the first
# namespace segment in all S3 keys:
#   s3://{bucket}/{inst_hash[12]}/{user_hash[16]}/{table}
#
# PRZMA_INSTANCE_DID overrides the derived value for custom domains.
# Defaults to did:web:{PHX_HOST} (e.g. did:web:przma.app).
config :przma, :instance_did,
  System.get_env("PRZMA_INSTANCE_DID") ||
    "did:web:" <> System.get_env("PHX_HOST", "przma.app")

# ── OFFLINE SYNC ────────────────────────────────────────────────────────────
#
# PRZMA_REMOTE_BASE — S3 bucket URI or local backup path.
#
# For S3 (Linode / AWS), set to just the bucket:
#   PRZMA_REMOTE_BASE = s3://my-bucket
#
# The code automatically appends /{inst_hash[12]}/{user_hash[16]} so each
# instance×user pair gets its own isolated namespace within the bucket.
# Two instances sharing the same bucket will never collide.
#
# For local-path backup (testing / NFS):
#   PRZMA_REMOTE_BASE = /mnt/shared/przma-vaults
#
# Linode Object Storage — set these alongside PRZMA_REMOTE_BASE:
#   PZDB_S3_ENDPOINT      = https://in-maa-1.linodeobjects.com
#   AWS_DEFAULT_REGION    = in-maa-1
#   AWS_ACCESS_KEY_ID     = <key>
#   AWS_SECRET_ACCESS_KEY = <secret>
#
# The Rust NIF reads PZDB_S3_ENDPOINT automatically when connecting to s3:// URIs.

if remote_base = System.get_env("PRZMA_REMOTE_BASE") do
  config :przma, sync: [remote_base: remote_base]
end
