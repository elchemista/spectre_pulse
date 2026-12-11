defmodule SpectrePulse.MixProject do
  use Mix.Project

  @version "0.1.2"
  @source_url "https://github.com/elchemista/spectre_pulse"

  def project do
    [
      app: :spectre_pulse,
      name: "Spectre Pulse",
      version: @version,
      package: package(),
      elixir: "~> 1.19",
      start_permanent: Mix.env() == :prod,
      description: "A transport-independent protocol for communication between Spectre agents.",
      source_url: @source_url,
      homepage_url: @source_url,
      test_coverage: [summary: [threshold: 91]],
      docs: docs(),
      dialyzer: [plt_add_apps: [:mix]],
      deps: deps()
    ]
  end

  def application do
    [
      mod: {Spectre.Pulse.Application, []},
      extra_applications: [:logger, :crypto]
    ]
  end

  defp deps do
    [
      # Pulse deliberately depends on Spectre, never the other way around.
      spectre_dep(),
      satellite_dep(:spectre_beam),
      satellite_dep(:spectre_directive, ref: "b73b7916d4e4f1178cf79fdb7560b2afbdfb8e24"),
      satellite_dep(:spectre_kinetic),
      satellite_dep(:spectre_lens),
      satellite_dep(:spectre_mnemonic),
      satellite_dep(:spectre_prism),
      {:jason, "~> 1.4"},
      {:req, "~> 0.5"},
      {:ex_doc, "~> 0.40", only: :dev, runtime: false},
      {:credo, "~> 1.7", only: [:dev, :test], runtime: false},
      {:dialyxir, "~> 1.4", only: [:dev, :test], runtime: false}
    ]
  end

  defp satellite_dep(name, selector \\ [branch: "main"]) do
    variable = name |> Atom.to_string() |> String.upcase() |> Kernel.<>("_PATH")

    case System.get_env(variable) do
      path when is_binary(path) and path != "" ->
        {name, path: Path.expand(path, __DIR__), only: :test, runtime: false}

      _ ->
        {name, [github: "elchemista/#{name}", only: :test, runtime: false] ++ selector}
    end
  end

  defp spectre_dep do
    case System.get_env("SPECTRE_PATH") do
      path when is_binary(path) and path != "" ->
        {:spectre, path: Path.expand(path, __DIR__), override: true}

      _unset ->
        {:spectre, "~> 0.5.0"}
    end
  end

  defp docs do
    [
      assets: %{"docs/assets" => "docs/assets"},
      main: "readme",
      source_ref: @version,
      extras: [
        "README.md",
        "docs/SPECTRE_0_4.md",
        "docs/EXTERNAL_APPROVALS.md",
        "docs/MIGRATING_TO_0_4.md",
        "docs/TRANSPORTS_AND_LEGACY_RUNTIME.md",
        "docs/GETTING_STARTED.md",
        "docs/PHOENIX.md",
        "docs/STUDIO_MONITORING.md",
        "docs/STUDIO_OPERATIONS.md",
        "docs/STUDIO_INSPECTION.md",
        "docs/CONNECTIONS_AND_TRANSPORTS.md",
        "docs/DELIVERY_AND_SECURITY.md",
        "docs/GIP.md",
        "docs/ARCHITECTURE.md",
        "docs/PUBLIC_API.md",
        "CHANGELOG.md",
        "LICENSE"
      ],
      groups_for_extras: [
        "Start here": [
          "README.md",
          "docs/SPECTRE_0_4.md",
          "docs/EXTERNAL_APPROVALS.md",
          "docs/MIGRATING_TO_0_4.md",
          "docs/TRANSPORTS_AND_LEGACY_RUNTIME.md",
          "docs/GETTING_STARTED.md",
          "docs/PHOENIX.md"
        ],
        "Spectre Studio": [
          "docs/STUDIO_MONITORING.md",
          "docs/STUDIO_OPERATIONS.md",
          "docs/STUDIO_INSPECTION.md"
        ],
        "Protocol and infrastructure": [
          "docs/CONNECTIONS_AND_TRANSPORTS.md",
          "docs/DELIVERY_AND_SECURITY.md",
          "docs/GIP.md",
          "docs/ARCHITECTURE.md",
          "docs/PUBLIC_API.md"
        ],
        Project: ["CHANGELOG.md", "LICENSE"]
      ],
      groups_for_modules: [
        Protocol: [
          Spectre.Pulse,
          Spectre.Pulse.Address,
          Spectre.Pulse.Envelope,
          Spectre.Pulse.Payload,
          Spectre.Pulse.Protocol,
          Spectre.Pulse.Validator
        ],
        "Contacts and routing": [
          Spectre.Pulse.Contact,
          Spectre.Pulse.ContactBook,
          Spectre.Pulse.Connection,
          Spectre.Pulse.ConnectionSpec,
          Spectre.Pulse.AgentDescriptor,
          Spectre.Pulse.Principal,
          Spectre.Pulse.Operations,
          Spectre.Pulse.RuntimeInfo,
          Spectre.Pulse.Monitoring,
          Spectre.Pulse.Handshake,
          Spectre.Pulse.Directory,
          Spectre.Pulse.Discovery,
          Spectre.Pulse.Fabric,
          Spectre.Pulse.Local,
          Spectre.Pulse.Route,
          Spectre.Pulse.Network,
          Spectre.Pulse.Reachability
        ],
        "Spectre integration": [
          Spectre.Pulse.Config,
          Spectre.Pulse.Endpoint,
          Spectre.Pulse.Inbound,
          Spectre.Pulse.InboundContext,
          Spectre.Pulse.Approval,
          Spectre.Pulse.Executor,
          Spectre.Pulse.Expectation,
          Spectre.Pulse.Runtime,
          Spectre.Pulse.Studio,
          Spectre.Pulse.Phoenix,
          Spectre.Pulse.Stack
        ],
        Transports: [
          Spectre.Pulse.Transport,
          Spectre.Pulse.GIP,
          Spectre.Pulse.Transports.Local,
          Spectre.Pulse.Transports.Node,
          Spectre.Pulse.Transports.PubSub,
          Spectre.Pulse.Transports.REST,
          Spectre.Pulse.Transports.WebSocket
        ]
      ]
    ]
  end

  defp package do
    [
      licenses: ["Apache-2.0"],
      links: %{
        "GitHub" => @source_url,
        "Documentation" => "https://hexdocs.pm/spectre_pulse/#{@version}",
        "Changelog" => "#{@source_url}/blob/#{@version}/CHANGELOG.md"
      },
      files: ~w(lib priv docs examples mix.exs .formatter.exs README.md CHANGELOG.md LICENSE)
    ]
  end
end
