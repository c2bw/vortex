# G2: compares native column extraction with the former row-based path on identical
import Bitwise
# values. Each case runs in a fresh process so heap and GC counters are per sample.
# Usage: MIX_ENV=prod mix run bench/columns.exs [rows] [runs]
alias Vortex.Array

[rows, runs] =
  case System.argv() do
    [r, n] -> [String.to_integer(r), String.to_integer(n)]
    _ -> [200_000, 5]
  end

table = fn width ->
  columns =
    for c <- 0..(width - 1) do
      {"c#{c}", Enum.map(0..(rows - 1), &(&1 * (c + 1)))}
    end

  Array.from_columns!(columns, schema: Enum.map(columns, fn {name, _} -> {name, :u64} end))
end

row_reference = fn array ->
  fields = Vortex.DType.fields(Array.dtype(array))
  rows = Array.to_rows!(array, max_rows: rows, max_bytes: 1 <<< 40)
  Map.new(fields, fn {name, _} -> {name, Enum.map(rows, &Map.fetch!(&1, name))} end)
end

native = fn array -> Array.to_columns!(array, max_rows: rows, max_bytes: 1 <<< 40) end

measure = fn fun, array ->
  parent = self()

  spawn_link(fn ->
    :erlang.garbage_collect()
    {_, gc0, _} = :erlang.statistics(:garbage_collection)
    {us, result} = :timer.tc(fn -> fun.(array) end)
    {_, gc1, _} = :erlang.statistics(:garbage_collection)
    {:memory, heap} = Process.info(self(), :memory)
    send(parent, {:done, us, heap, gc1 - gc0, :erlang.phash2(result)})
  end)

  receive do
    {:done, us, heap, gcs, sum} -> %{us: us, heap: heap, gc_words: gcs, checksum: sum}
  end
end

rss = fn ->
  case File.read("/proc/self/status") do
    {:ok, text} ->
      [_, kb] = Regex.run(~r/VmHWM:\s+(\d+)/, text)
      String.to_integer(kb)

    _ ->
      nil
  end
end

results =
  for width <- [1, 4, 32], {label, fun} <- [native: native, rows: row_reference] do
    array = table.(width)
    samples = for _ <- 1..runs, do: measure.(fun, array)
    [checksum] = samples |> Enum.map(& &1.checksum) |> Enum.uniq()
    median = fn key -> samples |> Enum.map(&Map.fetch!(&1, key)) |> Enum.sort() |> Enum.at(div(runs, 2)) end

    %{
      width: width,
      path: label,
      rows: rows,
      median_us: median.(:us),
      median_heap_bytes: median.(:heap),
      median_gc_words: median.(:gc_words),
      checksum: checksum,
      peak_rss_kb_after: rss.()
    }
  end

for [a, b] <- Enum.chunk_every(results, 2) do
  if a.checksum != b.checksum, do: raise("checksum mismatch at width #{a.width}")
end

IO.puts(Jason.encode!(results, pretty: true))
