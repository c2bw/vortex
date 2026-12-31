defmodule Vortex.MixProject do
  use Mix.Project

  @version "0.1.10"
  @source_url "https://github.com/c2bw/vortex"

  def project do
    [
      app: :vortex,
      version: @version,
      elixir: "~> 1.17",
      start_permanent: Mix.env() == :prod,
      test_ignore_filters: [~r|test/support/|],
      name: "Vortex",
      description:
        "Read, query and write Vortex columnar files: filters, streams, datasets, S3, Arrow, Explorer and Nx",
      source_url: @source_url,
      homepage_url: @source_url,
      package: package(),
      docs: [
        main: "readme",
        source_url: @source_url,
        source_ref: "v#{@version}",
        extras: [
          "README.md",
          "guides/getting_started.md",
          "livebooks/vortex.livemd": [filename: "livebook_tour", title: "Livebook tour"],
          "guides/choosing.md": [title: "When to use Vortex"],
          "guides/remote_and_python_migration.md": [title: "Remote storage and Python"],
          "guides/operations.md": [],
          "guides/memory_and_metrics.md": [],
          "guides/troubleshooting.md": [],
          "guides/native_scheduling.md": [],
          "guides/errors.md": [],
          "guides/compatibility.md": [],
          "guides/capabilities.md": [],
          "guides/schema_fidelity.md": [],
          "guides/experimental.md": [],
          "examples/consumer/README.md": [
            filename: "example_applications",
            title: "Example applications"
          ],
          "CHANGELOG.md": [],
          "SECURITY.md": [],
          LICENSE: []
        ],
        groups_for_extras: [
          Guides: ~r/(getting_started|vortex|choosing|remote_and_python_migration)\.(md|livemd)$/,
          Operations:
            ~r/guides\/(operations|memory_and_metrics|native_scheduling|troubleshooting|errors)\.md/,
          Compatibility: ~r/guides\/(compatibility|capabilities|schema_fidelity|experimental)\.md/
        ],
        groups_for_modules: [
          "Query and compute": [
            Vortex.Array,
            Vortex.Expr,
            Vortex.Dataset,
            Vortex.Scan,
            Vortex.Cursor
          ],
          "Types and errors": [Vortex.DType, Vortex.Error],
          "Storage and runtime": [
            Vortex.File,
            Vortex.Writer,
            Vortex.Storage,
            Vortex.Session,
            Vortex.Runtime,
            Vortex.Telemetry
          ],
          Interoperability: [Vortex.Arrow, Vortex.IPC, Vortex.Explorer, Vortex.Nx, Vortex.Kino],
          Experimental: [Vortex.Codec, Vortex.ArrowView]
        ]
      ],
      deps: [
        {:rustler, "== 0.38.0", runtime: false},
        {:rustler_precompiled, "~> 0.10"},
        {:telemetry, "~> 1.3"},
        {:jason, "~> 1.4"},
        {:decimal, "~> 2.0 or ~> 3.0"},
        {:table, "~> 0.1.2", optional: true},
        {:ex_doc, "~> 0.40", only: :dev, runtime: false},
        {:stream_data, "~> 1.4", only: :test}
      ],
      aliases: [
        "hex.publish": [&check_release/1, "hex.publish"],
        check: [
          "format --check-formatted",
          "compile --warnings-as-errors",
          "vortex.capabilities --check",
          "run scripts/api_manifest.exs --check",
          "run scripts/schema_fidelity.exs --check",
          "test --warnings-as-errors"
        ]
      ]
    ]
  end

  defp package do
    # Listed even when it is missing, so that Hex refuses to build a package without it. Only the
    # rehearsals, which add their own file later, may leave it out.
    checksums =
      if System.get_env("VORTEX_PACKAGE_WITHOUT_CHECKSUMS") == "1",
        do: [],
        else: ["checksum-Elixir.Vortex.Native.exs"]

    [
      licenses: ["MIT"],
      links: %{
        "GitHub" => @source_url,
        "Changelog" => "https://hexdocs.pm/vortex/changelog.html",
        "Upstream Vortex" => "https://github.com/vortex-data/vortex"
      },
      files:
        [
          "lib",
          "priv/capabilities.json",
          "native/vortex_nif/src",
          "native/vortex_nif/.cargo/config.toml",
          "native/vortex_nif/Cargo.toml",
          "native/vortex_nif/Cargo.lock",
          "rust-toolchain.toml",
          "README.md",
          "CHANGELOG.md",
          "LICENSE",
          "THIRD_PARTY_NOTICES.txt",
          "SECURITY.md",
          "guides/*.md",
          "examples/consumer/README.md",
          "examples/consumer/*.exs",
          "examples/consumer/mix.*.lock",
          "examples/consumer/explorer_fidelity.json",
          "livebooks/vortex.livemd",
          "mix.exs"
        ] ++ checksums
    ]
  end

  # Refuses to publish anything but a complete release. Documentation and reverts need no check.
  defp check_release(_args) do
    if "docs" not in System.argv() and "--revert" not in System.argv() do
      {_, status} =
        System.cmd("elixir", ["scripts/check_release.exs", "package"], into: IO.stream())

      if status != 0, do: Mix.raise("Not published: the release check failed")
    end
  end

  def cli, do: [preferred_envs: [check: :test]]

  def application, do: [mod: {Vortex.Application, []}, extra_applications: [:crypto]]
end
