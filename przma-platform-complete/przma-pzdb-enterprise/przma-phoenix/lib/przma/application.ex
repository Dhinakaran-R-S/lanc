defmodule PRZMA.Application do
  use Application
  require Logger

  @impl true
  def start(_type, _args) do
    # Ensure local vault base directory exists
    base = Application.get_env(:przma, :vault, []) |> Keyword.get(:base_path, "/var/przma/vaults")
    File.mkdir_p!(base)

    remote = Application.get_env(:przma, :sync, []) |> Keyword.get(:remote_base)
    if remote do
      Logger.info("PRZMA starting — remote sync target: #{remote}")
    else
      Logger.info("PRZMA starting — local-only mode (no remote_base configured)")
    end

    port = Application.get_env(:przma, :http_port, 4000)
    Logger.info("PRZMA HTTP API listening on http://localhost:#{port}")

    children = [
      PRZMA.PzDb.Supervisor,
      {Plug.Cowboy, scheme: :http, plug: PRZMAWeb.FileController, port: port},
    ]

    opts = [strategy: :one_for_one, name: PRZMA.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
