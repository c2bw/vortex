Code.require_file("e7.exs", __DIR__)

alias Vortex.Array
alias VortexExample.E7
import Vortex.Expr, only: [col: 1, gte: 2]

events =
  Array.from_columns!(
    [
      {"id", [1, 2, 3, 4]},
      {"status", [200, 500, nil, 503]},
      {"duration_ms", [11, 72, 4, 95]}
    ],
    schema: [{"id", :u64}, {"status", {:nullable, :u16}}, {"duration_ms", :u32}]
  )

path =
  Path.join(System.tmp_dir!(), "vortex-consumer-#{System.unique_integer([:positive])}.vortex")

try do
  :ok = Vortex.write(path, events)

  Vortex.with_file!(path, fn file ->
    plan =
      file
      |> Vortex.scan()
      |> Vortex.filter(gte(col("status"), 500))
      |> Vortex.select(["id", "duration_ms"])
      |> Vortex.limit(100)

    %{"id" => [2, 4], "duration_ms" => [72, 95]} =
      plan |> Vortex.collect!() |> Array.to_columns!()

    IO.puts("Verified IDs 2 and 4 through an independent Mix consumer")
  end)
after
  File.rm(path)
end

# E7: a streaming reduction over native batches; only each batch's ID and duration
# columns become BEAM terms.
fixture = E7.fixture!(E7.dir())

E7.each_route(fixture, fn route, file ->
  1_000_003 = Vortex.row_count(file)

  result =
    file
    |> E7.plan()
    |> Vortex.stream!(batch_size: 4096)
    |> Enum.reduce(%{count: 0, first: nil, last: nil, duration_sum: 0}, fn batch, acc ->
      %{"id" => ids, "duration_ms" => durations} = Array.to_columns!(batch)

      %{
        count: acc.count + length(ids),
        first: acc.first || hd(ids),
        last: List.last(ids),
        duration_sum: acc.duration_sum + Enum.sum(durations)
      }
    end)

  E7.check!(route, "streaming reduction", result)
end)

E7.report("core")
