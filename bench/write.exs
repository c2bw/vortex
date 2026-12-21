# Compares writing a table from Elixir with writing it from plain Rust.
#
#   MIX_ENV=prod mix run --no-compile bench/write.exs [--rows 1000000] [--samples 7]
#       [--chunk-rows 8192] [--output report.json]
#
# Both sides write the same decoded table with the same settings and without syncing it to
# disk, as one array and in batches of 65,536 rows. The run fails unless both files hold the
# same rows. Elixir is also timed from lists, rows and binaries. The two sides take turns, in
# three rounds, so that a slow moment on the machine does not favour one of them.

defmodule WriteBench do
  import Bitwise
  alias Vortex.Array

  @rounds 3
  @batch 65_536

  def run(argv) do
    {opts, []} =
      OptionParser.parse!(argv,
        strict: [rows: :integer, samples: :integer, chunk_rows: :integer, output: :string]
      )

    rows = opts[:rows] || 1_000_000
    samples = opts[:samples] || 7
    chunk = opts[:chunk_rows] || 8_192
    dir = Path.join(System.tmp_dir!(), "vortex-write-#{System.unique_integer([:positive])}")
    File.mkdir_p!(dir)

    try do
      input = Path.join(dir, "input.vortex")
      IO.puts("Generating #{rows} rows...")
      Vortex.write!(input, batches(rows), durability: :none)
      limits = [max_rows: rows, max_bytes: 1 <<< 40]
      table = input |> Vortex.read!(limits) |> Array.compact!()
      batches = for start <- 0..(rows - 1)//@batch, do: Array.slice!(table, start, @batch)
      write = [durability: :none, overwrite: true, chunk_rows: chunk, timeout: 600_000]
      build_rust!()

      native = [
        {"one_array", fn path -> Vortex.write!(path, table, write) end},
        {"batches", fn path -> Vortex.write!(path, batches, write) end}
      ]

      results =
        for _ <- 1..@rounds, reduce: %{} do
          acc ->
            rust = rust(input, dir, samples, chunk)

            elixir =
              for {name, fun} <- native, into: %{} do
                path = Path.join(dir, "elixir-#{name}.vortex")
                {{:elixir, name}, measure(samples, fn -> fun.(path) end)}
              end

            acc |> merge(rust) |> merge(elixir)
        end

      sizes = check!(dir, limits)
      extra = conversions(dir, min(rows, 1_000_000), write)
      report(rows, chunk, results, sizes, extra, opts[:output])
    after
      File.rm_rf!(dir)
    end
  end

  # Sorted and random integers, a float, a low-cardinality string and a nullable column.
  defp batches(rows) do
    0..(rows - 1)
    |> Stream.chunk_every(@batch)
    |> Stream.map(&columns/1)
    |> Stream.map(&Array.from_columns!(&1, schema: schema()))
  end

  defp schema do
    [
      id: :u64,
      at: {:timestamp, :ms, "UTC"},
      status: {:nullable, :u16},
      value: :f64,
      noise: :i64,
      region: :utf8
    ]
  end

  defp columns(ids) do
    [
      id: ids,
      at: Enum.map(ids, &(1_700_000_000_000 + &1 * 10)),
      status: Enum.map(ids, &if(rem(&1, 10) == 0, do: nil, else: 200 + rem(&1, 5) * 75)),
      value: Enum.map(ids, &(:math.sin(&1) * 100)),
      noise: Enum.map(ids, &:erlang.phash2(&1, 1 <<< 32)),
      region: Enum.map(ids, &"region-#{rem(&1, 40)}")
    ]
  end

  # Writing data that starts as Elixir terms.
  defp conversions(dir, rows, write) do
    ids = Enum.to_list(0..(rows - 1))
    columns = columns(ids)
    names = Keyword.keys(columns)
    maps = Enum.zip_with(Keyword.values(columns), &Map.new(Enum.zip(names, &1)))

    buffers = [
      id: {for(i <- ids, into: <<>>, do: <<i::64-native>>), :u64},
      value: {for(v <- columns[:value], into: <<>>, do: <<v::float-64-native>>), :f64}
    ]

    path = Path.join(dir, "terms.vortex")
    write = [schema: schema()] ++ write

    for {name, fun} <- [
          {"columns of lists", fn -> Vortex.write!(path, columns, write) end},
          {"rows as maps", fn -> Vortex.write!(path, maps, write) end},
          {"two columns of lists",
           fn ->
             schema = Keyword.take(schema(), [:id, :value])
             data = Keyword.take(columns, [:id, :value])
             Vortex.write!(path, data, Keyword.put(write, :schema, schema))
           end},
          {"two columns of binaries",
           fn ->
             data = for {n, {data, type}} <- buffers, do: {n, Array.from_buffer!(data, type)}
             Vortex.write!(path, data, Keyword.delete(write, :schema))
           end}
        ],
        do: {name, rows, measure(3, fun)}
  end

  defp measure(samples, fun) do
    # A process of its own, so that its heap does not carry over.
    Task.async(fn ->
      for _ <- 1..samples, do: elem(:timer.tc(fun), 0)
    end)
    |> Task.await(:infinity)
  end

  defp cargo(command) do
    [command, "--release", "--offline", "--locked"] ++
      ["--manifest-path", "native/vortex_nif/Cargo.toml", "--example", "bench_write"]
  end

  defp build_rust!, do: {_, 0} = System.cmd("cargo", cargo("build"), stderr_to_stdout: true)

  defp rust(input, dir, samples, chunk) do
    workers = Vortex.Runtime.stats().worker_threads
    args = ["--", input, dir, "#{samples}", "#{chunk}"]
    env = [{"VORTEX_BENCH_WORKERS", "#{workers}"}]
    {out, 0} = System.cmd("cargo", cargo("run") ++ args, env: env)

    for line <- String.split(out, "\n", trim: true), into: %{} do
      [name, times] = String.split(line, "\t")
      {{:rust, name}, times |> String.split(",") |> Enum.map(&String.to_integer/1)}
    end
  end

  defp merge(acc, more), do: Map.merge(acc, more, fn _, a, b -> a ++ b end)

  defp check!(dir, limits) do
    for name <- ["one_array", "batches"], into: %{} do
      [rust, elixir] =
        for side <- ["rust", "elixir"] do
          path = Path.join(dir, "#{side}-#{name}.vortex")
          table = Vortex.read!(path, limits)

          digest =
            for {column, _} <- Array.dtype(table) |> elem(1) do
              array = Array.child!(table, column)
              if column == "region", do: strings(array), else: Array.to_buffer!(array, limits)
            end

          {File.stat!(path).size, :erlang.phash2(digest, 1 <<< 32)}
        end

      if elem(rust, 1) != elem(elixir, 1), do: raise("#{name}: the files hold different rows")
      {name, {elem(rust, 0), elem(elixir, 0)}}
    end
  end

  defp strings(array),
    do: Array.to_list!(array, max_rows: 1 <<< 40, max_bytes: 1 <<< 40)

  defp report(rows, chunk, results, sizes, extra, output) do
    IO.puts("\n#{rows} rows, chunk_rows: #{chunk}; median (fastest) in ms\n")
    IO.puts("| Input | Rust | Elixir | Rust bytes | Elixir bytes |\n| --- | --- | --- | --- | --- |")

    for name <- ["one_array", "batches"] do
      {rust, elixir} = sizes[name]

      IO.puts(
        "| #{name} | #{ms(results[{:rust, name}])} | #{ms(results[{:elixir, name}])} | " <>
          "#{rust} | #{elixir} |"
      )
    end

    IO.puts("\n| From Elixir terms | Rows | Time |\n| --- | --- | --- |")
    for {name, rows, times} <- extra, do: IO.puts("| #{name} | #{rows} | #{ms(times)} |")

    if output do
      report = %{
        rows: rows,
        chunk_rows: chunk,
        native_us: Map.new(results, fn {{side, name}, times} -> {"#{side}/#{name}", times} end),
        bytes: Map.new(sizes, fn {name, {rust, elixir}} -> {name, %{rust: rust, elixir: elixir}} end),
        terms_us: Map.new(extra, fn {name, _, times} -> {name, times} end)
      }

      File.write!(output, Jason.encode!(report, pretty: true) <> "\n")
    end
  end

  defp ms(times) do
    sorted = Enum.sort(times)
    median = Enum.at(sorted, div(length(sorted), 2))
    "#{Float.round(median / 1000, 1)} (#{Float.round(hd(sorted) / 1000, 1)})"
  end
end

WriteBench.run(System.argv())
