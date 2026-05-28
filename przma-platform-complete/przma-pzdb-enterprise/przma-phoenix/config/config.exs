import Config

# Local Lance vault root — where all local tables live.
config :przma, vault: [
  base_path: "/var/przma/vaults"
]

# Offline-first sync config.
# remote_base nil = sync disabled (writes stay local).
# In production set via runtime.exs reading env vars.
config :przma, sync: [
  remote_base: nil
]

import_config "#{config_env()}.exs"
