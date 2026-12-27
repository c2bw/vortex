defmodule Vortex.CompatTest do
  # Files of every encoding, written by many versions of upstream. See the README of the folder.
  use ExUnit.Case, async: true

  alias Vortex.{Array, Arrow}

  @folder "test/fixtures/compat"
  @store "https://vortex-compat-fixtures.s3.amazonaws.com"
  @limits [max_rows: 1_000_000, max_bytes: 1_000_000_000]

  # Rows and digest of the samples of real datasets, whose values are too large to keep here. Made
  # from the Arrow files of upstream's tool, as the values in `expected`.
  @datasets %{
    "clickbench_hits_5k" =>
      {5000, "c3eb7b4dad4915a7ddcb1a5fb1cc5ee1ae99a660b545e7af2d7663f8bf97cfc4"},
    "tpch_lineitem" =>
      {60175, "d51c866171daf52f7529f27c7d46741cf999cff929ba326d65b2526fcc05fee4"},
    "tpch_orders" => {15000, "a29d89a17a7c4674d76098272cde1e7a2eb18aa3f10e103bac30e8f2837c25c9"}
  }

  for folder <- Path.wildcard("#{@folder}/[0-9]*") do
    test "files of upstream #{Path.basename(folder)} have the expected values" do
      sums = unquote(folder) |> Path.join("manifest.json") |> File.read!() |> checksums()
      files = unquote(folder) |> Path.join("*.vortex") |> Path.wildcard()

      assert Enum.map(files, &Path.basename/1) ==
               sums |> Map.keys() |> Enum.reject(&dataset/1) |> Enum.sort()

      for file <- files, do: check(file, sums)
    end
  end

  # Downloads about 5 MB for each of more than 30 versions.
  @tag :compat
  @tag :tmp_dir
  @tag timeout: 1_800_000
  test "files of every upstream version have the expected values", %{tmp_dir: dir} do
    engine = Jason.decode!(File.read!("priv/capabilities.json"))["upstream"]

    versions =
      "#{@store}/versions.json"
      |> download(dir)
      |> Jason.decode!()
      |> Enum.reject(&(Version.compare(&1, engine) == :gt))

    assert engine in versions

    versions
    |> Task.async_stream(&check_version(&1, dir), max_concurrency: 4, timeout: 900_000)
    |> Enum.each(fn {:ok, line} -> IO.puts(line) end)
  end

  defp check_version(version, dir) do
    assert version =~ ~r/^\d+\.\d+\.\d+$/
    folder = Path.join(dir, version)
    File.mkdir!(folder)
    store = "#{@store}/v#{version}/arrays"
    sums = "#{store}/manifest.json" |> download(folder) |> checksums()

    for name <- Map.keys(sums) do
      download("#{store}/#{name}", folder)
      folder |> Path.join(name) |> check(sums)
    end

    File.rm_rf!(folder)
    "upstream #{version}: #{map_size(sums)} files"
  end

  defp check(file, sums) do
    name = Path.basename(file)
    assert sha256(File.read!(file)) == sums[name], "#{file} is not the published file"
    table = Vortex.read!(file, @limits)

    if dataset = dataset(name) do
      columns = Array.to_columns!(table, @limits)
      digest = columns |> :erlang.term_to_binary([:deterministic, minor_version: 2]) |> sha256()
      assert {Array.length(table), digest} == @datasets[dataset], file
    else
      expected =
        Arrow.read_ipc_file!("#{@folder}/expected/#{Path.rootname(name)}.arrow", @limits)

      assert Array.dtype(table) == Array.dtype(expected), file
      assert values(name, table) === values(name, expected), file
    end
  end

  # Maps do not convert to terms.
  defp values("map.vortex", table), do: table |> Arrow.to_ipc_stream!() |> Enum.join()
  defp values(_name, table), do: Array.to_columns!(table, @limits)

  defp dataset(name), do: Enum.find(Map.keys(@datasets), &String.starts_with?(name, &1))

  defp checksums(manifest) do
    for %{"name" => name, "sha256" => sum} <- Jason.decode!(manifest)["fixtures"], into: %{} do
      assert name =~ ~r/^[a-z0-9_.]+\.vortex$/
      {name, sum}
    end
  end

  defp download(url, folder) do
    path = Path.join(folder, Path.basename(url))
    args = ["-fsS", "--retry", "5", "--retry-all-errors", "--max-time", "120", "-o", path, url]
    assert {_, 0} = System.cmd("curl", args, stderr_to_stdout: true)
    File.read!(path)
  end

  defp sha256(bytes), do: Base.encode16(:crypto.hash(:sha256, bytes), case: :lower)
end
