defmodule Vortex.NativeBuildTest do
  use ExUnit.Case, async: true

  alias Vortex.NativeBuild

  @moduletag :tmp_dir
  @linux {:ok, "nif-2.17-x86_64-unknown-linux-gnu"}
  @digest String.duplicate("a", 64)

  defp checksums(dir, entries),
    do: File.write!(Path.join(dir, NativeBuild.checksum_file()), inspect(entries))

  test "a package without checksums fails instead of compiling Rust", %{tmp_dir: dir} do
    error = assert_raise Mix.Error, fn -> NativeBuild.choose!(dir, "1.2.3", false, @linux) end
    assert error.message =~ "lacks checksum-Elixir.Vortex.Native.exs"
    assert error.message =~ "VORTEX_BUILD_FROM_SOURCE=1"
  end

  test "a package with checksums downloads", %{tmp_dir: dir} do
    checksums(dir, %{
      NativeBuild.archive("1.2.3", "x86_64-unknown-linux-gnu") => "sha256:" <> @digest
    })

    assert :precompiled = NativeBuild.choose!(dir, "1.2.3", false, @linux)

    # Of another version, or without this platform.
    for {version, host} <- [
          {"1.2.4", @linux},
          {"1.2.3", {:ok, "nif-2.16-aarch64-apple-darwin"}}
        ] do
      assert_raise Mix.Error, ~r/has no checksum for libvortex_nif-v#{version}/, fn ->
        NativeBuild.choose!(dir, version, false, host)
      end
    end
  end

  test "an unsupported platform is named, with what to do", %{tmp_dir: dir} do
    checksums(dir, %{})

    for host <- [{:ok, "nif-2.16-x86_64-pc-windows-msvc"}, {:error, "no such target"}] do
      assert_raise Mix.Error, ~r/no precompiled native library for .*BUILD_FROM_SOURCE=1/s, fn ->
        NativeBuild.choose!(dir, "1.2.3", false, host)
      end
    end
  end

  test "a request for a source build wins, and a checkout builds from source", %{tmp_dir: dir} do
    assert :source = NativeBuild.choose!(dir, "1.2.3", true, {:error, "no such target"})
    File.mkdir!(Path.join(dir, "test"))
    assert :source = NativeBuild.choose!(dir, "1.2.3", false, @linux)
  end

  test "a checksum file is data", %{tmp_dir: dir} do
    path = Path.join(dir, "checksums.exs")

    for content <- [
          "",
          "%{",
          "[]",
          ~s(%{"a" => "sha256:123"}),
          ~s(%{"a" => "md5:#{@digest}"}),
          ~S|%{"a" => System.halt()}|
        ] do
      File.write!(path, content)
      assert_raise Mix.Error, fn -> NativeBuild.read_checksums!(path) end
    end
  end
end
