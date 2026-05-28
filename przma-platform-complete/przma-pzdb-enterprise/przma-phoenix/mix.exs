defmodule PRZMA.MixProject do
  use Mix.Project

  def project do
    [
      app:             :przma,
      version:         "0.1.0",
      elixir:          "~> 1.15",
      start_permanent: Mix.env() == :prod,
      deps:            deps(),
      aliases:         aliases(),
      test_coverage:   [tool: ExCoveralls],
      preferred_cli_env: [
        "test.integration": :test,
      ],
    ]
  end

  def application do
    [
      extra_applications: [:logger, :crypto],
      mod: {PRZMA.Application, []},
    ]
  end

  defp deps do
    [
      {:jason,       "~> 1.4"},
      {:telemetry,   "~> 1.0"},
      {:plug,        "~> 1.16"},
      {:plug_cowboy, "~> 2.7"},
    ]
  end

  defp aliases do
    [
      # Run integration tests (requires compiled NIF + real S3)
      "test.integration": ["test --include integration"],
    ]
  end
end
