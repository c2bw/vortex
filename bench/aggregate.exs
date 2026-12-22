# Time of aggregates, groups, sorting and other queries over one file and over eight.
#
#     MIX_ENV=prod mix run --no-compile bench/aggregate.exs [--rows N] [--json PATH]
#
# Each case runs once to warm up and then nine times. To compare two versions, run them in turns
# with the same file in VORTEX_BENCH_DIR, which is made when it is missing.
defmodule Bench.Aggregate do
  require Vortex
  alias Vortex.{Array, Dataset}

  def main(args) do
    {:ok, _} = Application.ensure_all_started(:vortex)
    {opts, []} = OptionParser.parse!(args, strict: [rows: :integer, json: :string])
    rows = opts[:rows] || 2_000_000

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
            do: measure(name, query, run, source)

      if opts[:json], do: File.write!(opts[:json], Jason.encode!(results, pretty: true))
    after
      if !System.get_env("VORTEX_BENCH_DIR"), do: File.rm_rf!(dir)
    end
  end

  defp queries do
    limits = [max_bytes: 4_000_000_000, max_rows: 10_000_000, timeout: 600_000]
    time = [max_bytes: 4_000_000_000, timeout: 600_000]
    plain = [timeout: 600_000]

    [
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

  defp measure(source_name, query, run, source) do
    run.(source)

    times =
      for _ <- 1..9 do
        :erlang.garbage_collect()
        source |> then(&:timer.tc(fn -> run.(&1) end)) |> elem(0)
      end

    [low, _, _, _, median, _, _, _, high] = Enum.map(Enum.sort(times), &(&1 / 1000))
    :io.format("~-8s ~-36s ~8.1f ms (~.1f-~.1f)~n", ["#{source_name}", query, median, low, high])
    %{source: source_name, query: query, median_ms: median, fastest_ms: low, slowest_ms: high}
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
