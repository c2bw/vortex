# Checks a release. Every problem ends it with a non-zero status.
#
#     elixir scripts/check_release.exs source
#     elixir scripts/check_release.exs package
#     elixir scripts/check_release.exs published
#
#   source    - the version is the same everywhere, the changelog has its date, and this is a clean
#               checkout of its tag
#   package   - also that the checksum file has every archive, that the archives of the GitHub
#               release match it, and that the Hex package has the right contents. `mix hex.publish`
#               runs this first.
#   published - also that the package on Hex is the one that this checkout builds
#
# VORTEX_PRECOMPILED_BASE_URL names another place for the archives.

Code.require_file("../lib/vortex/native_build.ex", __DIR__)

defmodule CheckRelease do
  alias Vortex.NativeBuild

  # Development files. The package has no use for them.
  @forbidden ~r"^(test|bench|scripts|deps|_build|tmp|release-artifacts|\.github|priv/native)/|/target/|erl_crash"
  @required ~w(mix.exs README.md CHANGELOG.md LICENSE THIRD_PARTY_NOTICES.txt lib/vortex.ex
    lib/vortex/native.ex lib/vortex/native_build.ex priv/capabilities.json rust-toolchain.toml
    native/vortex_nif/Cargo.toml native/vortex_nif/Cargo.lock native/vortex_nif/src/lib.rs
    native/vortex_nif/.cargo/config.toml)

  def run([mode]) when mode in ["source", "package", "published"] do
    File.cd!(Path.expand("..", __DIR__))
    version = version()

    work = Path.join(System.tmp_dir!(), "vortex-check-#{System.unique_integer([:positive])}")
    File.mkdir_p!(work)

    try do
      source(version)

      if mode != "source" do
        archives(version, work)
        built = package(version, work)
        if mode == "published", do: published(version, built, work)
      end
    after
      File.rm_rf!(work)
    end

    IO.puts("Release check passed: Vortex #{version}, #{mode}")
  end

  def run(_args), do: fail("usage: elixir scripts/check_release.exs source|package|published")

  defp version do
    [_, version] = Regex.run(~r/@version "([^"]+)"/, File.read!("mix.exs"))
    version
  end

  defp source(version) do
    for path <- ["native/vortex_nif/Cargo.toml", "native/vortex_nif/Cargo.lock"] do
      check(
        File.read!(path) =~ ~s(name = "vortex_nif"\nversion = "#{version}"\n),
        "#{path} has version #{version}"
      )
    end

    check(
      File.read!("CHANGELOG.md") =~ ~r/^## #{Regex.escape(version)} \(\d{4}-\d\d-\d\d\)$/m,
      "CHANGELOG.md has #{version} with a date"
    )

    check(
      "v#{version}" in String.split(command!("git", ~w(tag --points-at HEAD))),
      "HEAD is tagged v#{version}"
    )

    check(command!("git", ~w(status --porcelain --untracked-files=no)) == "", "no local changes")
  end

  defp archives(version, work) do
    file = NativeBuild.checksum_file()
    check(File.exists?(file), "#{file} exists (scripts/checksums.sh writes it)")
    checksums = NativeBuild.read_checksums!(file)
    expected = Enum.map(NativeBuild.targets(), &NativeBuild.archive(version, &1))

    check(
      Enum.sort(Map.keys(checksums)) == Enum.sort(expected),
      "#{file} has the #{length(expected)} archives of #{version} and nothing else"
    )

    base =
      System.get_env("VORTEX_PRECOMPILED_BASE_URL") ||
        "https://github.com/c2bw/vortex/releases/download/v#{version}"

    for archive <- expected do
      path = Path.join(work, archive)
      command!("curl", ["-fsSL", "--retry", "3", "-o", path, "#{base}/#{archive}"])
      check("sha256:" <> sha256(path) == checksums[archive], "#{archive} matches its checksum")

      check(
        :erl_tar.table(to_charlist(path), [:compressed]) ==
          {:ok, [archive |> String.replace_suffix(".tar.gz", "") |> to_charlist()]},
        "#{archive} has only the library"
      )
    end
  end

  defp package(version, work) do
    path = Path.join(work, "package.tar")
    command!("mix", ["hex.build", "--output", path])
    {:ok, outer} = :erl_tar.extract(to_charlist(path), [:memory])
    outer = Map.new(outer)
    files = files(outer)

    check(outer[~c"metadata.config"] =~ ~s({<<"version">>,<<"#{version}">>}), "package version")

    check(
      files[NativeBuild.checksum_file()] == File.read!(NativeBuild.checksum_file()),
      "the package has the checksum file"
    )

    missing = Enum.reject(@required, &Map.has_key?(files, &1))
    check(missing == [], "the package has every required file#{list(missing)}")
    leaked = files |> Map.keys() |> Enum.filter(&(&1 =~ @forbidden))
    check(leaked == [], "the package has no development files#{list(leaked)}")
    outer
  end

  # The checksums of the two packages may differ, because Hex records its own version in them.
  defp published(version, built, work) do
    path = Path.join(work, "published.tar")
    command!("curl", ["-fsSL", "-o", path, "https://repo.hex.pm/tarballs/vortex-#{version}.tar"])
    {:ok, outer} = :erl_tar.extract(to_charlist(path), [:memory])
    published = Map.new(outer)

    check(files(published) == files(built), "the files on Hex are the ones built here")

    check(
      metadata(published, work) == metadata(built, work),
      "the metadata on Hex is the one built here"
    )
  end

  defp files(package) do
    {:ok, files} =
      :erl_tar.extract({:binary, package[~c"contents.tar.gz"]}, [:memory, :compressed])

    Map.new(files, fn {name, content} -> {to_string(name), content} end)
  end

  defp metadata(package, work) do
    path = Path.join(work, "metadata.config")
    File.write!(path, package[~c"metadata.config"])
    {:ok, terms} = :file.consult(path)
    terms |> Map.new() |> Map.delete("build_env")
  end

  defp list([]), do: ""
  defp list(names), do: ": #{Enum.join(names, ", ")}"

  defp check(true, message), do: IO.puts("ok    #{message}")
  defp check(false, message), do: fail(message)

  defp fail(message) do
    IO.puts(:stderr, "FAIL  #{message}")
    System.halt(1)
  end

  defp command!(program, args) do
    case System.cmd(program, args, stderr_to_stdout: true) do
      {output, 0} -> output
      {output, _status} -> fail("#{program} #{Enum.join(args, " ")}\n#{output}")
    end
  end

  defp sha256(path), do: :crypto.hash(:sha256, File.read!(path)) |> Base.encode16(case: :lower)
end

CheckRelease.run(System.argv())
