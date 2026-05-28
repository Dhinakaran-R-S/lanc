# test/test_helper.exs
#
# Integration tests (tagged :integration) are excluded from normal `mix test`.
# To run them:
#   mix test.integration
#   # or:
#   mix test --include integration
#
# Integration tests require:
#   1. Compiled NIF binary in priv/przma_nif_enterprise.so (.dll on Windows)
#   2. Environment variables (copy .env.test.example → .env.test and source it)

ExUnit.configure(exclude: [:integration])
ExUnit.start()
