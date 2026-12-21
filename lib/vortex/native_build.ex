defmodule Vortex.NativeBuild do
  # Decides, while Vortex.Native is compiled, whether to download or to build the native library.
  # The release scripts read the names of the archives here too.
  @moduledoc false

  @checksum_file "checksum-Elixir.Vortex.Native.exs"
  @nif_version "2.16"
  # scripts/private_rehearsal.py reads this list.
  @targets [
    "x86_64-unknown-linux-gnu",
    "aarch64-unknown-linux-gnu",
    "x86_64-unknown-linux-musl",
    "aarch64-unknown-linux-musl",
    "aarch64-apple-darwin"
  ]

  def checksum_file, do: @checksum_file
  def nif_version, do: @nif_version
  def targets, do: @targets

  def archive(version, target),
    do: "libvortex_nif-v#{version}-nif-#{@nif_version}-#{target}.so.tar.gz"

  @doc false
  # `host` is the result of RustlerPrecompiled.target/0.
  def choose!(_root, _version, true, _host), do: source!()

  def choose!(root, version, false, host) do
    checksums = Path.join(root, @checksum_file)

    cond do
      File.exists?(checksums) ->
        archive = archive(version, target!(host))

        if not Map.has_key?(read_checksums!(checksums), archive) do
          Mix.raise("""
          #{checksums} has no checksum for #{archive}.

          In a checkout of the repository, delete that file: it belongs to another version. \
          In a package from Hex this is a mistake in the release; please report it at \
          https://github.com/c2bw/vortex/issues.

          #{source_instructions()}
          """)
        end

        :precompiled

      # Packages never contain the tests, so this is a checkout or a Git dependency.
      File.dir?(Path.join(root, "test")) ->
        source!()

      true ->
        Mix.raise("""
        This package of Vortex #{version} lacks #{@checksum_file}, without which the precompiled \
        native library cannot be verified. That is a mistake in the release; please report it at \
        https://github.com/c2bw/vortex/issues.

        #{source_instructions()}
        """)
    end
  end

  @doc false
  # Raises unless the file is a map from archive names to SHA-256 digests. It is data, so it is
  # read without evaluating it.
  def read_checksums!(path) do
    with {:ok, {:%{}, _, entries}} <- path |> File.read!() |> Code.string_to_quoted(),
         true <- Enum.all?(entries, &valid?/1) do
      Map.new(entries)
    else
      _ -> Mix.raise("#{path} is not a map from archive names to SHA-256 checksums")
    end
  end

  defp valid?({name, "sha256:" <> digest}) when is_binary(name),
    do: digest =~ ~r/\A[0-9a-f]{64}\z/

  defp valid?(_entry), do: false

  defp source! do
    if !System.find_executable("cargo") do
      Mix.raise("""
      Building the native library of Vortex needs Rust, and there is no cargo in PATH. Install it \
      from https://rustup.rs. A package from Hex needs no Rust on supported platforms: unset \
      VORTEX_BUILD_FROM_SOURCE and remove any force_build setting of :rustler_precompiled.
      """)
    end

    :source
  end

  defp target!({:ok, "nif-" <> host}) do
    [_nif_version, target] = String.split(host, "-", parts: 2)
    if target in @targets, do: target, else: unsupported!(target)
  end

  defp target!({:error, _reason}),
    do: unsupported!(to_string(:erlang.system_info(:system_architecture)))

  defp unsupported!(target) do
    Mix.raise("""
    Vortex has no precompiled native library for #{target}, only for:

    #{Enum.map_join(@targets, "\n", &"  * #{&1}")}

    #{source_instructions()}
    """)
  end

  defp source_instructions do
    """
    To build the library yourself, which takes several minutes, install Rust and a C++ compiler, then run:

        VORTEX_BUILD_FROM_SOURCE=1 mix deps.compile vortex --force
    """
    |> String.trim_trailing()
  end
end
