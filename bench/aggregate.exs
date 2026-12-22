# Time and memory of scans, aggregates, groups, sorting, Arrow and conversions, over one file and
# over eight.
#
#     MIX_ENV=prod mix run --no-compile bench/aggregate.exs [--rows N] [--samples N] [--json PATH]
#
# Each case runs three times to warm up and then --samples times (20). The growth of resident
# memory is the peak during the samples over what was resident before them, on Linux. To compare two versions, run them in turns
# with the same file in VORTEX_BENCH_DIR, which is made when it is missing.
defmodule Bench.Aggregate do
  require Vortex
  alias Vortex.{Array, Arrow, Dataset}

  def main(args) do
    {:ok, _} = Application.ensure_all_started(:vortex)

    {opts, []} =
      OptionParser.parse!(args, strict: [rows: :integer, samples: :integer, json: :string])

    rows = opts[:rows] || 2_000_000
    samples = opts[:samples] || 20

    dir =
      System.get_env("VORTEX_BENCH_DIR") ||
        Path.join(System.tmp_dir!(), "vortex-aggregate-#{System.pid()}")

    try do
      make(dir, rows)
      file = Vortex.open!(Path.join(dir, "one.vortex"))
      dataset = Dataset.open!(Path.join(dir, "many"), concurrency: 8)

      results =
        for {name, source} <- [file: file, dataset: dataset],
            {query, run} <- queries(),
            do: measure(name, query, run, source, samples)

      if opts[:json], do: File.write!(opts[:json], Jason.encode!(results, pretty: true))
    after
      if !System.get_env("VORTEX_BENCH_DIR"), do: File.rm_rf!(dir)
    end
  end

  defp queries do
    limits = [max_bytes: 4_000_000_000, max_rows: 10_000_000, timeout: 600_000]
    time = [max_bytes: 4_000_000_000, timeout: 600_000]
    plain = [timeout: 600_000]

    some = Vortex.expr(few == 7)

    [
      {"read everything", &Vortex.collect!(&1, limits)},
      {"read two columns", &(&1 |> Vortex.select([:id, :value]) |> Vortex.collect!(limits))},
      {"read the 1% that match", &(&1 |> Vortex.filter(some) |> Vortex.collect!(limits))},
      {"the same, as Elixir lists",
       &(&1 |> Vortex.filter(some) |> Vortex.collect!(limits) |> Array.to_columns!())},
      {"stream in batches",
       fn source ->
         source |> Vortex.stream!(plain) |> Enum.reduce(0, &(Array.length(&1) + &2))
       end},
      {"to an Arrow stream",
       &(&1
         |> Vortex.scan()
         |> Arrow.to_ipc_stream!(plain)
         |> Enum.reduce(0, fn part, n -> IO.iodata_length(part) + n end))},
      {"sum of integers", &Vortex.sum!(&1, :id, plain)},
      {"sum of floats", &Vortex.sum!(&1, :value, plain)},
      {"sum, mean and deviation of floats",
       &Vortex.aggregate!(&1, [s: {:sum, :value}, m: {:mean, :value}, d: {:stddev, :value}], time)},
      {"median and p99",
       &Vortex.aggregate!(&1, [a: {:median, :value}, b: {:quantile, :value, 0.99}], time)},
      {"distinct integers", &Vortex.aggregate!(&1, [a: {:count_distinct, :id}], time)},
      {"distinct texts", &Vortex.aggregate!(&1, [a: {:count_distinct, :text}], time)},
      {"100 groups, sum of floats", &Vortex.group_by!(&1, :few, [s: {:sum, :value}], limits)},
      {"100,000 groups, sum and mean",
       &Vortex.group_by!(&1, :many, [s: {:sum, :value}, m: {:mean, :id}], limits)},
      {"100,000 groups, largest text", &Vortex.group_by!(&1, :many, [s: {:max, :text}], limits)},
      {"top 100", &Vortex.top!(&1, 100, [desc: :value], time)},
      {"top 100,000", &Vortex.top!(&1, 100_000, [desc: :value], time)},
      {"collect and sort",
       &(&1 |> Vortex.select([:value, :id]) |> Vortex.collect!(limits) |> Array.sort!(:value))},
      {"filter and count",
       &(&1 |> Vortex.filter(Vortex.expr(value > 1.0)) |> Vortex.count!(plain))}
    ]
  end

  defp measure(source_name, query, run, source, samples) do
    for _ <- 1..3, do: run.(source)
    before = resident("VmRSS")
    if before, do: File.write!("/proc/self/clear_refs", "5")

    times =
      for _ <- 1..samples do
        :erlang.garbage_collect()
        elem(:timer.tc(fn -> run.(source) end), 0) / 1000
      end

    growth = if before, do: Float.round((resident("VmHWM") - before) / 1024, 1)
    times = Enum.sort(times)
    median = middle(times)
    deviation = times |> Enum.map(&abs(&1 - median)) |> Enum.sort() |> middle()
    p95 = Enum.at(times, ceil(samples * 0.95) - 1)

    :io.format("~-8s ~-36s ~8.1f ms, p95 ~8.1f, deviation ~6.1f, memory +~p MiB~n", [
      "#{source_name}",
      query,
      median,
      p95,
      deviation,
      growth
    ])

    %{
      source: source_name,
      query: query,
      samples: samples,
      median_ms: median,
      p95_ms: p95,
      median_absolute_deviation_ms: deviation,
      fastest_ms: hd(times),
      resident_before_mib: before && Float.round(before / 1024, 1),
      peak_growth_mib: growth
    }
  end

  defp middle(sorted), do: Enum.at(sorted, div(length(sorted), 2))

  defp resident(field) do
    with {:ok, status} <- File.read("/proc/self/status"),
         [_, kib] <- Regex.run(~r/#{field}:\s+(\d+)/, status) do
      String.to_integer(kib)
    else
      _ -> nil
    end
  end

  defp make(dir, rows) do
    if !File.exists?(Path.join(dir, "one.vortex")) do
      File.mkdir_p!(Path.join(dir, "many"))
      :rand.seed(:exsss, {1, 2, 3})
      part = div(rows, 40)

      batches =
        for n <- 0..39 do
          ids = Enum.to_list((n * part)..(n * part + part - 1))

          Array.from_columns!(
            id: ids,
            value: Enum.map(ids, fn _ -> :rand.normal() end),
            few: Enum.map(ids, &rem(&1 * 7, 100)),
            many: Enum.map(ids, &rem(&1 * 7, 100_000)),
            text: Enum.map(ids, &"some text #{rem(&1 * 13, 500_000)}")
          )
        end

      for {batches, n} <- batches |> Enum.chunk_every(5) |> Enum.with_index(),
          do: Vortex.write!(Path.join(dir, "many/#{n}.vortex"), batches, durability: :none)

      Vortex.write!(Path.join(dir, "one.vortex"), batches, durability: :none)
    end
  end
end

Bench.Aggregate.main(System.argv())
