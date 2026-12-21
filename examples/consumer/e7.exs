# The appendix E7 integrated fixture, shared by every consumer profile.
#
# 1,000,003 synthetic HTTP events indexed from zero; rem(id, 100) == 0 marks a failure,
# giving 10,001 failures with first ID 0 and last ID 1,000,000. Each consumer reads the
# same file through a local path, immutable bytes and an HTTP range server, filters by the
# failure flag and projects ID and duration.

Code.require_file("range_server.exs", __DIR__)

defmodule VortexExample.E7 do
  alias Vortex.Array
  import Vortex.Expr, only: [col: 1, eq: 2, lit: 2]

  @rows 1_000_003
  @schema [{"id", :u64}, {"failed", :bool}, {"status", :u16}, {"duration_ms", :u32}]

  def rows, do: @rows
  def failures, do: 10_001
  def first, do: 0
  def last, do: 1_000_000

  def duration(id), do: rem(id * 7, 600)

  @doc "Writes the fixture once per directory and returns its path."
  def fixture!(dir) do
    path = Path.join(dir, "e7-events.vortex")

    unless File.exists?(path) do
      batches =
        0..(@rows - 1)
        |> Stream.chunk_every(65_536)
        |> Stream.map(fn ids ->
          Array.from_columns!(
            [
              {"id", ids},
              {"failed", Enum.map(ids, &(rem(&1, 100) == 0))},
              {"status", Enum.map(ids, &if(rem(&1, 100) == 0, do: 500, else: 200))},
              {"duration_ms", Enum.map(ids, &duration/1)}
            ],
            schema: @schema
          )
        end)

      {:ok, _} = Vortex.Writer.write_stream(path <> ".tmp", batches, schema: @schema)
      File.rename!(path <> ".tmp", path)
    end

    path
  end

  @doc "Runs `fun.(route, file)` for the local, binary and remote HTTP routes."
  def each_route(path, extra_routes \\ [], fun) do
    bytes = File.read!(path)
    server = Vortex.Test.RangeServer.start(bytes)

    try do
      {:ok, storage} =
        Vortex.Storage.new(endpoint: elem(server, 3), backend: :http, allow_http: true)

      routes = [
        local: path,
        binary: {:binary, bytes},
        http: Vortex.Storage.object(storage, "e7-events.vortex")
      ]

      results =
        for {route, source} <- routes ++ extra_routes do
          {route, Vortex.with_file!(source, &fun.(route, &1))}
        end

      {:ok, stats} = Vortex.Storage.stats(storage)

      IO.puts(
        "  http route fetched #{stats.bytes_fetched} of #{byte_size(bytes)} file bytes in #{stats.requests} range requests"
      )

      results
    after
      Vortex.Test.RangeServer.stop(server)
    end
  end

  def plan(file) do
    file
    |> Vortex.scan()
    |> Vortex.filter(eq(col("failed"), lit(true, :bool)))
    |> Vortex.select(["id", "duration_ms"])
  end

  def expected_digest do
    for(id <- 0..last()//100, do: <<id::little-unsigned-64, duration(id)::little-unsigned-32>>)
    |> then(&:crypto.hash(:sha256, &1))
    |> Base.encode16(case: :lower)
  end

  def run_file(file) do
    result =
      file
      |> plan()
      |> Vortex.stream!(batch_size: 8192)
      |> Enum.reduce(
        %{count: 0, first: nil, last: nil, duration_sum: 0, digest: :crypto.hash_init(:sha256)},
        fn batch, acc ->
          %{"id" => ids, "duration_ms" => durations} = Array.to_columns!(batch)

          data =
            Enum.zip_with(ids, durations, fn id, duration ->
              <<id::little-unsigned-64, duration::little-unsigned-32>>
            end)

          %{
            count: acc.count + length(ids),
            first: acc.first || List.first(ids),
            last: List.last(ids) || acc.last,
            duration_sum: acc.duration_sum + Enum.sum(durations),
            digest: :crypto.hash_update(acc.digest, data)
          }
        end
      )

    Map.update!(result, :digest, &Base.encode16(:crypto.hash_final(&1), case: :lower))
  end

  @doc "Asserts the projected failure set and verifies the ordered digest when supplied."
  def check!(route, label, %{count: count, first: first, last: last, duration_sum: sum} = result) do
    expected_sum = Enum.sum(for id <- 0..1_000_000//100, do: duration(id))

    unless {count, first, last, sum} == {failures(), 0, 1_000_000, expected_sum} do
      raise "#{label} via #{route}: got #{inspect({count, first, last, sum})}"
    end

    if Map.has_key?(result, :digest) and result.digest != expected_digest() do
      raise "#{label} via #{route}: ordered ID and duration digest differs"
    end

    IO.puts("E7 #{label} via #{route}: #{count} failures, IDs #{first}..#{last}")
  end

  @doc "Peak resident set size of this OS process, from /proc (Linux), in MiB."
  def peak_rss_mib do
    case File.read("/proc/self/status") do
      {:ok, status} ->
        [_, kb] = Regex.run(~r/VmHWM:\s+(\d+) kB/, status)
        Float.round(String.to_integer(kb) / 1024, 1)

      _ ->
        :unavailable
    end
  end

  def report(profile) do
    IO.puts(
      "#{profile} consumer: peak RSS #{peak_rss_mib()} MiB, BEAM binary #{div(:erlang.memory(:binary), 1_048_576)} MiB, active native jobs #{Vortex.Runtime.stats().active_jobs}"
    )
  end

  def dir do
    dir = System.get_env("VORTEX_EXAMPLE_DIR") || Path.join(System.tmp_dir!(), "vortex-consumer")
    File.mkdir_p!(dir)
    dir
  end
end
