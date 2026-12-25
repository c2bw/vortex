# Times collecting ranges of rows by position, which should cost about the same as decoding them.
#
#   MIX_ENV=prod mix run --no-compile bench/ranges.exs [--rows 1000000] [--samples 600]
#
# Prints the median and the tenth percentile, and the bytes that the result keeps in memory. Run
# it on two builds in turns to compare them.

{opts, []} = OptionParser.parse!(System.argv(), strict: [rows: :integer, samples: :integer])
rows = opts[:rows] || 1_000_000
samples = opts[:samples] || 600
:rand.seed(:exsss, {1, 2, 3})

columns = [
  sequence: fn i -> i end,
  random_i64: fn _ -> :rand.uniform(1_000_000_000) end,
  random_f64: fn _ -> :rand.uniform() end
]

path = Path.join(System.tmp_dir!(), "vortex-ranges-#{System.unique_integer([:positive])}.vortex")
IO.puts(String.pad_trailing("column", 14) <> "    rows  p50 us  p10 us     nbytes")

try do
  for {name, value} <- columns do
    Vortex.write!(path, [v: Enum.map(1..rows, value)], overwrite: true, durability: :none)
    file = Vortex.open!(path)

    for size <- [1, 100, 5_000, 20_000, 100_000, 400_000], size <= rows do
      collect = fn i ->
        file |> Vortex.row_range(rem(i * 102_947, rows - size + 1), size) |> Vortex.collect!()
      end

      times =
        1..samples
        |> Enum.map(fn i -> elem(:timer.tc(fn -> collect.(i) end), 0) end)
        |> Enum.sort()

      cells = [size, Enum.at(times, div(samples, 2)), Enum.at(times, div(samples, 10))]
      cells = Enum.map(cells, &String.pad_leading("#{&1}", 8))

      IO.puts([
        String.pad_trailing("#{name}", 14),
        cells,
        String.pad_leading("#{collect.(1).nbytes}", 11)
      ])
    end

    Vortex.close(file)
  end
after
  File.rm(path)
end
