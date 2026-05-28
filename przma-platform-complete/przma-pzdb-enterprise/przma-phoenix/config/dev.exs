import Config

# Vault base: use PRZMA_VAULT_BASE env var if set, otherwise a temp dir that
# works on both Windows and Linux without requiring admin rights.
config :przma, vault: [
  base_path: System.get_env("PRZMA_VAULT_BASE") ||
             Path.join(System.tmp_dir!(), "przma_dev_vaults")
]

# Remote sync: read from env var (set via .env.test before starting Phoenix).
# Stays nil when env var is absent — uploads work locally, S3 sync is skipped.
config :przma, sync: [
  remote_base: System.get_env("PRZMA_REMOTE_BASE")
]

config :przma, http_port: 4000
