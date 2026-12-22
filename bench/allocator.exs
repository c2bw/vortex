# What the native allocator costs and keeps: latency and processor time of common operations, one
# at a time and twelve at once, resident memory at the end, and after 2, 10 and 60 s without work.
#
#     MIX_ENV=prod mix run --no-compile bench/allocator.exs [--idle SECONDS] [--json PATH]
defmodule Bench.Allocator do
  require Vortex
  alias Vortex.Array

  def main(args) do
    {:ok, _} = Application.ensure_all_started(:vortex)
    {opts, []} = OptionParser.parse!(args, strict: [idle: :integer, json: :string])
    rows = 200_000
    ids = Enum.to_list(1..rows)
    table = Array.from_columns!(id: ids, text: Enum.map(ids, &"text #{rem(&1 * 7, 999)}"))
    path = Path.join(System.tmp_dir!(), "vortex-allocator-#{System.pid()}.vortex")

    try do
      Vortex.write!(path, table)
      file = Vortex.open!(path)
      started = rss()

      results =
        for {name, run} <- operations(file, table), callers <- [1, 12] do
          for _ <- 1..5, do: run.()
          count = if callers == 1, do: 40, else: 10
          before = cpu_ms()

          {wall, times} =
            :timer.tc(fn ->
              1..callers
              |> Enum.map(fn _ ->
                Task.async(fn -> for _ <- 1..count, do: elem(:timer.tc(run), 0) end)
              end)
              |> Task.await_many(:infinity)
              |> List.flatten()
              |> Enum.sort()
            end)

          at = fn share -> Enum.at(times, floor((length(times) - 1) * share)) / 1_000 end

          %{
            operation: name,
            callers: callers,
            per_second: length(times) / (wall / 1.0e6),
            cpu_ms: (cpu_ms() - before) / length(times),
            median_ms: at.(0.5),
            p99_ms: at.(0.99)
          }
        end

      after_work = rss()
      for pid <- Process.list(), do: :erlang.garbage_collect(pid)
      idle = opts[:idle] || 10
      Process.sleep(2_000)
      idle_2 = rss()
      Process.sleep(max(min(idle, 10) - 2, 0) * 1_000)
      idle_10 = rss()
      Process.sleep(max(idle - 10, 0) * 1_000)

      memory = %{
        started: started,
        after_work: after_work,
        idle_2_s: idle_2,
        idle_10_s: idle_10,
        idle_60_s: if(idle >= 60, do: rss())
      }

      for r <- results,
          do:
            :io.format("~-12s x~-2w ~8.1f/s  cpu ~7.2f ms  median ~7.2f  p99 ~7.2f~n", [
              r.operation,
              r.callers,
              r.per_second,
              r.cpu_ms,
              r.median_ms,
              r.p99_ms
            ])

      IO.inspect(memory, label: "resident MiB")

      if opts[:json],
        do:
          File.write!(
            opts[:json],
            Jason.encode!(%{operations: results, resident_mib: memory}, pretty: true)
          )
    after
      File.rm(path)
    end
  end

  defp operations(file, table) do
    [
      {"read", fn -> Vortex.read!(file) end},
      {"filter",
       fn -> file |> Vortex.filter(Vortex.expr(text == "text 7")) |> Vortex.collect!() end},
      {"group", fn -> Vortex.group_by!(file, :text, n: :count, d: {:count_distinct, :id}) end},
      {"top", fn -> Vortex.top!(file, 1_000, desc: :text) end},
      {"sort", fn -> Array.sort!(table, :text) end},
      {"take", fn -> Array.take!(table, Enum.to_list(0..199_999//7)) end},
      {"to_columns", fn -> Array.to_columns!(table, max_bytes: 1_000_000_000) end},
      {"to_binary", fn -> Array.to_binary!(table) end},
      {"small",
       fn ->
         for(_ <- 1..200, do: table |> Array.slice!(5, 100) |> Array.child!("id") |> Array.sum!())
       end}
    ]
  end

  defp rss do
    [_, kb] = Regex.run(~r/VmRSS:\s+(\d+)/, File.read!("/proc/self/status"))
    div(String.to_integer(kb), 1024)
  end

  # User and system time of the process, in ticks of 10 ms.
  defp cpu_ms do
    [_, rest] = File.read!("/proc/self/stat") |> String.split(") ", parts: 2)
    fields = String.split(rest)
    (String.to_integer(Enum.at(fields, 11)) + String.to_integer(Enum.at(fields, 12))) * 10
  end
end

Bench.Allocator.main(System.argv())
