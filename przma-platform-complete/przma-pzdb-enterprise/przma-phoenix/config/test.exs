import Config

# Use a temp directory isolated per test run so tests never touch real data.
# Integration tests override this via setup blocks.
config :przma, vault: [
  base_path: System.tmp_dir!() |> Path.join("przma_test_vaults")
]

# Sync disabled by default in unit tests.
# Integration tests read PRZMA_REMOTE_BASE from environment.
config :przma, sync: [
  remote_base: nil
]
