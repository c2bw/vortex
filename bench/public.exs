# Compares this library with upstream Rust and Python on public datasets.
#
#   MIX_ENV=prod mix compile --force
#   VORTEX_PYTHON=.venv/bin/python MIX_ENV=prod mix run --no-compile bench/public.exs [options]
#
# Options:
#   --rounds N     Times each layer runs, in turns (default: 3)
#   --samples N    Measured calls per case and round (default: 10)
#   --data DIR     Where to keep the downloads, 225 MB (default: tmp/bench-public)
#   --summary PATH Also write the results as Markdown
#
# Datasets, checked against a pinned SHA-256:
#   powerlifting - OpenPowerlifting results (CC0), a Vortex file written by vortex-java
#   taxi         - New York yellow taxi trips of November 2023, which upstream's random access
#                  benchmark uses too. Published as Parquet, and converted here with Python.
#
# Layers, all on the same files, worker count and open handles, without a segment cache:
#   rust         - upstream Vortex; filtered rows stay lazy and keep whole chunks in memory
#   rust_decoded - upstream Vortex, also decoding the rows that a filter or take selects, as
#                  this library does when that frees most of their memory
#   engine       - the Rust code behind this library, without the BEAM
#   elixir       - this library, returning a native array
#   python       - vortex-data; needs VORTEX_PYTHON with scripts/fixtures-requirements.txt
#
# Without VORTEX_PYTHON, the taxi dataset and the python layer are skipped. Every layer must
# return the same number of rows and the same sum of one column.

defmodule VortexBenchPublic do
  alias Vortex.{Array, Expr}

  @warmup 2
  @max_rows 10_000_000
  @max_bytes 8_000_000_000
  @layers ~w(rust rust_decoded engine elixir python)

  @powerlifting %{
    name: "powerlifting",
    file: "openpowerlifting.vortex",
    url:
      "https://huggingface.co/datasets/dfa11/vortex-java-samples/resolve/e45c4a1d3507169cfda710558b998e0b5d92f679/0.19.1/openpowerlifting/openpowerlifting.vortex",
    sha256: "29642bff6339cda6b54295ba3647cf8a5609ddaaeb79795bfb5e8a0c2079f99b",
    sum: "BodyweightKg",
    columns: ["Name", "BodyweightKg"],
    filter: {:eq, "Country", "Norway"}
  }

  @taxi %{
    name: "taxi",
    file: "taxi.parquet",
    url: "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-11.parquet",
    sha256: "af203de0e73a92d640121f02a34326f25037d62380fc406237c87c2a4231ae58",
    sum: "total_amount",
    columns: ["PULocationID", "total_amount"],
    filter: {:gt, "trip_distance", 20.0}
  }

  def run(argv) do
    {opts, []} =
      OptionParser.parse!(argv,
        strict: [rounds: :integer, samples: :integer, data: :string, summary: :string]
      )

    {:ok, _} = Application.ensure_all_started(:vortex)
    data = Path.expand(opts[:data] || "tmp/bench-public")
    File.mkdir_p!(data)
    python = System.get_env("VORTEX_PYTHON")
    rust = build_rust!()
    check_nif!()

    datasets =
      if python do
        [@taxi, @powerlifting]
      else
        IO.puts("VORTEX_PYTHON is not set: skipping the taxi dataset and the python layer.")
        [@powerlifting]
      end
      |> Enum.map(&prepare(&1, data, python))

    manifest = Path.join(data, "manifest.tsv")
    File.write!(manifest, manifest(datasets, opts[:samples] || 10))
    env = [{"VORTEX_BENCH_WORKERS", "#{Vortex.Runtime.stats().worker_threads}"}]

    results =
      for round <- 1..(opts[:rounds] || 3), reduce: [] do
        results ->
          IO.puts("Round #{round}...")
          native = command!(rust, [manifest], env)
          elixir = Enum.flat_map(datasets, &elixir(&1, opts[:samples] || 10))

          python =
            if python, do: command!(python, ["bench/public.py", "run", manifest], env), else: ""

          results ++ parse(native) ++ elixir ++ parse(python)
      end

    verify!(results)
    report = report(datasets, results)
    IO.puts("\n" <> report)
    if path = opts[:summary], do: File.write!(path, report)
  end

  defp build_rust! do
    IO.puts("Building the Rust layers...")

    args =
      ~w(build --release --locked --manifest-path native/vortex_nif/Cargo.toml --example bench_public)

    {_, 0} = System.cmd("cargo", args, into: IO.stream())
    Path.expand("native/vortex_nif/target/release/examples/bench_public")
  end

  # A debug library, or another build than the engine layer, would make the comparison worthless.
  defp check_nif! do
    loaded = Application.app_dir(:vortex, "priv/native/vortex_nif.so")

    if sha256(loaded) != sha256("native/vortex_nif/target/release/libvortex_nif.so") do
      raise "#{loaded} is not the current release build; run MIX_ENV=prod mix compile --force"
    end
  end

  defp prepare(dataset, data, python) do
    path = Path.join(data, dataset.file)
    download!(dataset, path)

    vortex =
      if Path.extname(path) == ".parquet" do
        target = Path.rootname(path) <> ".vortex"

        if not File.exists?(target) do
          command!(python, ["bench/public.py", "convert", path, target <> ".part"], [])
          File.rename!(target <> ".part", target)
        end

        target
      else
        path
      end

    file = Vortex.open!(vortex)
    rows = Vortex.row_count(file)
    # One position in every thousandth of the file, at a varying distance from its start.
    indices = for i <- 0..999, do: div(i * rows, 1000) + rem(i * 7919, div(rows, 1000))
    indices_path = Path.join(data, dataset.name <> "-indices.txt")
    File.write!(indices_path, Enum.map_join(indices, "\n", &to_string/1))

    cases = [
      {"all columns", nil, nil, nil},
      {"2 columns", dataset.columns, nil, nil},
      {"filter, 2 columns", dataset.columns, dataset.filter, nil},
      {"take 1,000 rows", nil, nil, indices}
    ]

    Map.merge(dataset, %{
      path: vortex,
      open: file,
      rows: rows,
      indices_path: indices_path,
      cases: cases
    })
  end

  defp download!(%{url: url, sha256: expected}, path) do
    if not File.exists?(path) do
      IO.puts("Downloading #{url}")
      {_, 0} = System.cmd("curl", ["-fsSL", "--retry", "3", "-o", path <> ".part", url])
      File.rename!(path <> ".part", path)
    end

    actual = sha256(path)
    if actual != expected, do: raise("#{path} has SHA-256 #{actual}, expected #{expected}")
  end

  defp manifest(datasets, samples) do
    lines =
      for dataset <- datasets do
        cases =
          for {name, columns, filter, indices} <- dataset.cases do
            [
              "CASE",
              name,
              if(columns, do: Enum.join(columns, ","), else: "-"),
              if(filter, do: filter |> Tuple.to_list() |> Enum.join(":"), else: "-"),
              if(indices, do: dataset.indices_path, else: "-")
            ]
          end

        [["FILE", dataset.name, dataset.path, dataset.sum] | cases]
      end

    [["LIMITS", @max_rows, @max_bytes], ["SAMPLES", samples] | Enum.concat(lines)]
    |> Enum.map_join("\n", &Enum.join(&1, "\t"))
  end

  defp elixir(dataset, samples) do
    for {name, columns, filter, indices} <- dataset.cases do
      limits = [max_rows: @max_rows, max_bytes: @max_bytes]
      query = [columns: columns, where: expression(filter)] |> Enum.filter(&elem(&1, 1))

      read =
        if indices do
          fn -> Vortex.take!(dataset.open, indices, limits) end
        else
          fn -> Vortex.read!(dataset.open, query ++ limits) end
        end

      times = for _ <- 1..(@warmup + samples), do: time(read)
      array = read.()
      %{sum: sum} = Array.aggregate!(array, sum: {:sum, dataset.sum})

      %{
        case: {dataset.name, name},
        layer: "elixir",
        rows: Array.length(array),
        sum: sum,
        times: Enum.drop(times, @warmup)
      }
    end
  end

  defp expression(nil), do: nil
  defp expression({:gt, name, value}), do: Expr.gt(Expr.col(name), value)
  defp expression({:eq, name, value}), do: Expr.eq(Expr.col(name), value)

  # Each call runs in its own process, so that its result is released before the next.
  defp time(read) do
    Task.await(
      Task.async(fn ->
        {us, _array} = :timer.tc(read)
        us
      end),
      :infinity
    )
  end

  defp parse(output) do
    for line <- String.split(output, "\n", trim: true) do
      [dataset, name, layer, rows, sum, times] = String.split(line, "\t")

      %{
        case: {dataset, name},
        layer: layer,
        rows: String.to_integer(rows),
        sum: String.to_float(sum),
        times: times |> String.split(",") |> Enum.map(&String.to_integer/1)
      }
    end
  end

  # Layers add floats in different orders, so sums may differ in their last digits.
  defp verify!(results) do
    for {name, [first | rest]} <- Enum.group_by(results, & &1.case), other <- rest do
      if other.rows != first.rows or abs(other.sum - first.sum) > 1.0e-9 * abs(first.sum) do
        raise "#{inspect(name)}: #{other.layer} and #{first.layer} returned different results"
      end
    end
  end

  defp report(datasets, results) do
    times = Enum.group_by(results, &{&1.case, &1.layer}, & &1.times)
    layers = Enum.filter(@layers, fn layer -> Enum.any?(results, &(&1.layer == layer)) end)

    rows =
      for dataset <- datasets, {name, _, _, _} <- dataset.cases do
        medians =
          Map.new(layers, fn layer ->
            samples = Map.get(times, {{dataset.name, name}, layer}, [])
            {layer, samples |> Enum.concat() |> median()}
          end)

        ratios =
          for base <- ["rust", "rust_decoded"],
              do: medians[base] && medians["elixir"] / medians[base]

        [dataset.name, name] ++
          Enum.map(layers, &format(medians[&1], 1000, "")) ++
          Enum.map(ratios, &format(&1, 1, "x"))
      end

    header = ["Dataset", "Case"] ++ layers ++ ["elixir / rust", "elixir / rust_decoded"]
    rule = ["---", "---"] ++ List.duplicate("---:", length(header) - 2)
    table = Enum.map_join([header, rule | rows], "\n", &"| #{Enum.join(&1, " | ")} |")

    files =
      Enum.map_join(datasets, "\n", fn dataset ->
        "- #{dataset.name}: #{dataset.rows} rows, #{File.stat!(dataset.path).size} bytes, " <>
          "sha256 `#{sha256(dataset.path)}`"
      end)

    """
    # Public dataset benchmark

    Medians in milliseconds, from `bench/public.exs`, which describes the layers. \
    #{Vortex.Runtime.stats().worker_threads} workers, Elixir #{System.version()}, \
    OTP #{System.otp_release()}.

    #{table}

    #{files}
    """
  end

  defp format(nil, _divisor, _unit), do: ""

  defp format(value, divisor, unit),
    do: :erlang.float_to_binary(value / divisor, decimals: 2) <> unit

  defp median([]), do: nil

  defp median(values) do
    sorted = Enum.sort(values)
    count = length(sorted)
    (Enum.at(sorted, div(count - 1, 2)) + Enum.at(sorted, div(count, 2))) / 2
  end

  defp command!(program, args, env) do
    case System.cmd(program, args, env: env) do
      {output, 0} -> output
      {output, status} -> raise "#{program} exited with status #{status}: #{output}"
    end
  end

  defp sha256(path) do
    path
    |> File.stream!(1_048_576)
    |> Enum.reduce(:crypto.hash_init(:sha256), &:crypto.hash_update(&2, &1))
    |> :crypto.hash_final()
    |> Base.encode16(case: :lower)
  end
end

VortexBenchPublic.run(System.argv())
