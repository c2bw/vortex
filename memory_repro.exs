# Linux, release build from source. Set REPRO_LIMIT_MIB to check a local budget.
# VORTEX_BUILD_FROM_SOURCE=1 MIX_ENV=prod mix compile --force
# VORTEX_LOW_MEMORY=1 REPRO_LIMIT_MIB=150 MIX_ENV=prod mix run --no-compile memory_repro.exs
alias Vortex.{Array, Expr}

defmodule Mem do
  def mib(bytes), do: round(bytes / 1_048_576)

  def now do
    [_, kb] = Regex.run(~r/RssAnon:\s+(\d+)/, File.read!("/proc/self/status"))

    beam =
      for a <- :erlang.system_info(:alloc_util_allocators),
          a != :sys_alloc,
          sizes = :erlang.system_info({:allocator_sizes, a}),
          is_list(sizes),
          {:instance, _, kinds} <- sizes,
          {kind, info} <- kinds,
          kind in [:mbcs, :sbcs],
          entry <- info,
          elem(entry, 0) == :carriers_size,
          reduce: 0 do
        sum -> sum + elem(entry, 1)
      end

    {String.to_integer(kb) * 1024, beam, Vortex.Runtime.stats().array_bytes}
  end

  def print(name, {rss, beam, arrays}),
    do: IO.puts("#{name}: rss #{mib(rss)}, native #{mib(rss - beam)}, arrays #{mib(arrays)} MiB")

  def peak(name, fun) do
    watcher = spawn_link(fn -> watch(now()) end)
    {us, _} = :timer.tc(fun)
    send(watcher, {:done, self()})

    receive do
      {:peak, {rss, beam, _} = peak} ->
        print("#{name}, #{div(us, 1000)} ms, peak", peak)

        if limit = System.get_env("REPRO_LIMIT_MIB") do
          if rss - beam > String.to_integer(limit) * 1_048_576 do
            raise "#{name} exceeded #{limit} MiB of estimated native memory"
          end
        end
    end
  end

  defp watch(peak) do
    receive do
      {:done, from} -> send(from, {:peak, peak})
    after
      10 ->
        {rss, beam, _} = sample = now()
        {previous_rss, previous_beam, _} = peak
        watch(if rss - beam > previous_rss - previous_beam, do: sample, else: peak)
    end
  end
end

dir = Path.join(System.get_env("REPRO_DIR", "tmp"), "memory-repro-#{System.pid()}")
File.mkdir_p!(dir)
path = &Path.join(dir, "#{&1}.vortex")
rows = 0..172_799
ts = for n <- rows, into: <<>>, do: <<n * 500_000::little-64>>
v = for n <- rows, into: <<>>, do: <<rem(n * 7, 1000) / 10::float-little-64>>
tag = Array.from_list!(for(n <- rows, do: "server-#{rem(n, 10)}"), dtype: {:nullable, :utf8})

table =
  Array.from_columns!([
    {"ts", Array.from_buffer!(ts, :i64)},
    {"tag", tag},
    {"v", Array.from_buffer!(v, :f64)}
  ])

group = fn n ->
  file = Vortex.open!(path.(rem(n, 30)))
  window = Expr.divide(Expr.col("ts"), 300_000_000)

  {:ok, _} =
    file
    |> Vortex.filter(Expr.gte(Expr.col("ts"), 1000))
    |> Vortex.group_by([{"w", window}, "tag"], s: {:sum, "v"}, n: {:count, "v"})

  Vortex.close(file)
end

try do
  Process.sleep(6000)
  Mem.print("start", Mem.now())
  Mem.peak("write 30 files", fn -> for n <- 0..29, do: :ok = Vortex.write(path.(n), table) end)
  Mem.peak("group 300 files, 1 caller", fn -> Enum.each(0..299, group) end)

  Mem.peak("group 1200 files, 8 callers", fn ->
    0..1199
    |> Task.async_stream(group, max_concurrency: 8, timeout: :infinity)
    |> Enum.each(fn {:ok, _} -> :ok end)
  end)

  Process.sleep(8000)
  Mem.print("8 s of rest", Mem.now())
after
  File.rm_rf!(dir)
end
