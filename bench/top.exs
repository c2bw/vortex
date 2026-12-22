# Time and memory of `Vortex.top/4` over datasets of many files.
#
#     MIX_ENV=prod mix run --no-compile bench/top.exs [--json PATH]
#
# Every case runs in a VM of its own, so that its peak of resident memory is its own. The files are
# made once per number of files: 2,000 rows each, with a random integer key and 200 bytes of text.
defmodule Bench.Top do
  @rows 2_000
  @text 200
  @cases for files <- [1, 10, 100, 1_000], count <- [1, 10, 100, 1_000], do: {files, count}

  def main(["--case", dir, files, count]) do
    {:ok, _} = Application.ensure_all_started(:vortex)
    count = String.to_integer(count)
    dataset = dir |> Path.join(files) |> Vortex.Dataset.open!(concurrency: 8)
    # Warms up the code and the threads.
    Vortex.top!(dataset, 1, :key, timeout: 600_000)
    before = rss("VmRSS")
    File.write!("/proc/self/clear_refs", "5")
    sampler = spawn_link(fn -> sample(0) end)

    times =
      for _ <- 1..5 do
        {time, best} =
          :timer.tc(fn -> Vortex.top!(dataset, count, [desc: :key], timeout: 600_000) end)

        {time, best |> Vortex.Array.to_columns!() |> :erlang.phash2()}
      end

    send(sampler, {:stop, self()})
    native = receive do: ({:peak, bytes} -> bytes)
    [digest] = times |> Enum.map(&elem(&1, 1)) |> Enum.uniq()
    micros = times |> Enum.map(&elem(&1, 0)) |> Enum.sort()

    IO.puts(
      Jason.encode!(%{
        files: String.to_integer(files),
        count: count,
        median_ms: Enum.at(micros, 2) / 1000,
        fastest_ms: hd(micros) / 1000,
        slowest_ms: List.last(micros) / 1000,
        peak_rss_growth_mib: (rss("VmHWM") - before) / 1024,
        peak_array_mib: native / 1_048_576,
        digest: digest
      })
    )
  end

  def main(args) do
    {:ok, _} = Application.ensure_all_started(:vortex)
    dir = Path.join(System.tmp_dir!(), "vortex-top-#{System.pid()}")

    try do
      for files <- @cases |> Enum.map(&elem(&1, 0)) |> Enum.uniq(), do: make(dir, files)
      paths = Enum.flat_map(:code.get_path(), &["-pa", to_string(&1)])

      results =
        for {files, count} <- @cases do
          arguments = paths ++ [__ENV__.file, "--case", dir, "#{files}", "#{count}"]
          {output, 0} = System.cmd("elixir", arguments)
          result = output |> String.split("\n", trim: true) |> List.last() |> Jason.decode!()

          :io.format(
            "~5w files, top ~4w: ~8.1f ms (~.1f-~.1f), peak RSS +~.1f MiB, arrays ~.2f MiB~n",
            [
              files,
              count,
              result["median_ms"] / 1,
              result["fastest_ms"] / 1,
              result["slowest_ms"] / 1,
              result["peak_rss_growth_mib"] / 1,
              result["peak_array_mib"] / 1
            ]
          )

          result
        end

      with ["--json", path] <- args, do: File.write!(path, Jason.encode!(results, pretty: true))
    after
      File.rm_rf!(dir)
    end
  end

  defp make(dir, files) do
    folder = Path.join(dir, "#{files}")
    File.mkdir_p!(folder)

    1..files
    |> Task.async_stream(
      fn n ->
        :rand.seed(:exsss, n)
        keys = for _ <- 1..@rows, do: :rand.uniform(1_000_000_000)
        texts = for _ <- 1..@rows, do: Base.encode16(:rand.bytes(div(@text, 2)))
        path = Path.join(folder, "#{String.pad_leading("#{n}", 4, "0")}.vortex")
        Vortex.write!(path, [key: keys, text: texts], durability: :none)
      end,
      timeout: :infinity
    )
    |> Stream.run()
  end

  defp rss(key) do
    [_, kb] = Regex.run(~r/#{key}:\s+(\d+)/, File.read!("/proc/self/status"))
    String.to_integer(kb)
  end

  defp sample(peak) do
    peak = max(peak, Vortex.Runtime.stats().array_bytes)

    receive do
      {:stop, from} -> send(from, {:peak, peak})
    after
      1 -> sample(peak)
    end
  end
end

Bench.Top.main(System.argv())
