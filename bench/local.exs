alias Vortex.Array
import Vortex.Expr
rows = String.to_integer(System.get_env("VORTEX_BENCH_ROWS", "1000000"))
samples = String.to_integer(System.get_env("VORTEX_BENCH_RUNS", "10"))
path = Path.join(System.tmp_dir!(), "vortex-bench-#{System.unique_integer([:positive])}.vortex")

batches = fn ->
  0..(rows - 1)
  |> Stream.chunk_every(8192)
  |> Stream.map(fn ids ->
    Array.from_columns!(
      [
        {"id", ids},
        {"status", Enum.map(ids, &if(rem(&1, 100) == 0, do: 503, else: 200))},
        {"duration_ms", Enum.map(ids, &rem(&1, 10_000))}
      ],
      schema: [{"id", :u64}, {"status", :u16}, {"duration_ms", :u32}]
    )
  end)
end

{write_us, {:ok, write}} =
  :timer.tc(fn -> Vortex.Writer.write_stream(path, batches.(), durability: :none) end)

expected = div(rows - 1, 100) + 1

try do
  result =
    Vortex.with_file!(path, fn file ->
      plan =
        file
        |> Vortex.scan()
        |> Vortex.filter(gte(col("status"), lit(500, :u16)))
        |> Vortex.select(["id", "duration_ms"])

      scan = fn ->
        ^expected =
          plan |> Vortex.stream!() |> Enum.reduce(0, fn batch, n -> n + Array.length(batch) end)
      end

      scan.()

      timings =
        for _ <- 1..samples do
          time = elem(:timer.tc(scan), 0)

          rss =
            with {:ok, status} <- File.read("/proc/self/status"),
                 [_, value] <- Regex.run(~r/^VmRSS:\s+(\d+) kB$/m, status) do
              String.to_integer(value) * 1024
            else
              _ -> nil
            end

          %{scan_us: time, rss_bytes: rss, beam_total_bytes: :erlang.memory(:total)}
        end

      sorted = timings |> Enum.map(& &1.scan_us) |> Enum.sort()
      median = (Enum.at(sorted, div(samples, 2)) + Enum.at(sorted, div(samples - 1, 2))) / 2

      %{
        rows: rows,
        matching_rows: expected,
        samples: samples,
        sample_unit: :microsecond,
        scans: timings,
        median_us: median,
        file_bytes: write.bytes,
        write_us: write_us,
        beam_total_bytes: :erlang.memory(:total),
        os: :os.type() |> Tuple.to_list(),
        elixir: System.version(),
        otp: System.otp_release(),
        schedulers: System.schedulers_online()
      }
    end)

  json = Jason.encode!(result, pretty: true)

  if path = System.get_env("VORTEX_BENCH_OUTPUT"),
    do: File.write!(path, json <> "\n"),
    else: IO.puts(json)
after
  File.rm(path)
end
