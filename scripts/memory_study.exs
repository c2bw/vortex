# Resident memory of common workloads over files of growing size, each case in a VM of its own.
#
#     mix run --no-compile scripts/memory_study.exs FIXTURES OUTPUT.json
#
# FIXTURES is a folder for the files, which are made when missing and kept. Variables:
# VORTEX_STUDY_SIZES (1000000,10000000,100000000), _SHAPES, _WORKLOADS, _TRIALS (3), _SECONDS of
# work (8), _IDLE seconds after it in the first trial (60) and _PARALLEL VMs (3).
#
# The baseline is taken after the same workload has run on a small file, so that code, threads
# and metadata of the engine are loaded. Increments are over that baseline, and never compare
# totals.
Code.require_file("qualification.exs", __DIR__)

defmodule VortexMemoryStudy do
  require Vortex
  alias Vortex.{Array, Dataset, Writer}
  alias VortexQualification, as: Qualification

  @batch 8_192
  @warmup_rows 131_072
  @shapes ~w(fixed variable nested)
  @workloads ~w(full projection selective stream_fast stream_slow take group files short)

  def workloads, do: @workloads
  def shapes, do: @shapes

  ## Files

  def schema("fixed"), do: [id: :u64, status: :u16, amount: :f64]
  def schema("variable"), do: schema("fixed") ++ [text: {:nullable, :utf8}]
  def schema("nested"), do: schema("fixed") ++ [tags: {:list, {:nullable, :i32}}]

  def path(dir, shape, rows), do: Path.join(dir, "#{shape}-#{rows}.vortex")

  def fixture(dir, shape, rows) do
    path = path(dir, shape, rows)

    if !File.exists?(path) do
      batches =
        Stream.map(
          0..div(rows - 1, @batch),
          &batch(shape, &1 * @batch, min(@batch, rows - &1 * @batch))
        )

      opts = [schema: schema(shape), chunk_rows: @batch, durability: :none, timeout: 600_000]
      Writer.write_stream!(path <> ".part", batches, opts)
      File.rename!(path <> ".part", path)
    end

    path
  end

  # Text and lists repeat in every batch, but differ within one, so that making 100 million rows
  # takes minutes.
  defp batch(shape, first, count) do
    ids = for id <- first..(first + count - 1), into: <<>>, do: <<id::64-native>>

    status =
      for id <- first..(first + count - 1),
          into: <<>>,
          do: <<if(rem(id, 100) == 0, do: 503, else: 200)::16-native>>

    amount =
      for id <- first..(first + count - 1),
          into: <<>>,
          do: <<rem(id * 7_919, 1_000_003) / 8::float-64-native>>

    columns = [
      id: Array.from_buffer!(ids, :u64),
      status: Array.from_buffer!(status, :u16),
      amount: Array.from_buffer!(amount, :f64)
    ]

    Array.from_columns!(columns ++ extra(shape, count))
  end

  defp extra("fixed", _count), do: []

  defp extra(shape, count) do
    cached({shape, count}, fn ->
      case shape do
        "variable" ->
          texts =
            for n <- 1..count,
                do: if(rem(n, 7) != 0, do: "row #{n} " <> String.duplicate("λ", rem(n, 32)))

          [text: Array.from_list!(texts, dtype: {:nullable, :utf8})]

        "nested" ->
          lists = for n <- 1..count, do: if(rem(n, 11) == 0, do: [], else: [nil, rem(n, 127), n])
          [tags: Array.from_list!(lists, dtype: {:list, {:nullable, :i32}})]
      end
    end)
  end

  defp cached(key, make) do
    Process.get(key) || tap(make.(), &Process.put(key, &1))
  end

  ## Workloads. Each returns the rows that it covered.

  defp run("full", file, _files, _extra, rows), do: drain(file, rows, 0)
  defp run("stream_fast", file, _files, _extra, rows), do: drain(file, rows, 0, @batch)
  defp run("stream_slow", file, _files, _extra, rows), do: drain(file, rows, 2, @batch)

  defp run("projection", file, _files, _extra, rows),
    do: file |> Vortex.select([:id]) |> drain(rows, 0)

  defp run("selective", file, _files, _extra, rows) do
    file
    |> Vortex.filter(Vortex.expr(status == 503 and amount > 60_000.0))
    |> Vortex.stream!(timeout: 600_000)
    |> Enum.each(& &1)

    rows
  end

  defp run("take", file, _files, _extra, rows) do
    indices = for _ <- 1..1_000, do: :rand.uniform(rows) - 1
    1_000 = file |> Vortex.take!(indices, timeout: 600_000) |> Array.length()
  end

  defp run("group", file, _files, _extra, rows) do
    Vortex.group_by!(file, :status, [n: :count, total: {:sum, :amount}, high: {:max, :id}],
      timeout: 600_000
    )

    rows
  end

  defp run("files", _file, files, _extra, rows) do
    Vortex.aggregate!(files, [total: {:sum, :amount}, high: {:max, :id}], timeout: 600_000)
    Vortex.top!(files, 100, [desc: :amount], timeout: 600_000)
    8 * rows
  end

  defp run("short", file, _files, _extra, rows) do
    start = :rand.uniform(max(rows - 100, 1)) - 1
    100 = file |> Vortex.row_range(start, 100) |> Vortex.collect!() |> Array.length()
  end

  defp drain(source, rows, pause, size \\ 65_536) do
    source
    |> Vortex.stream!(batch_size: size, timeout: 600_000)
    |> Enum.each(fn _ -> if pause > 0, do: Process.sleep(pause) end)

    rows
  end

  ## One case

  def measure(dir, shape, rows, workload, seconds, idle) do
    work = fn rows, seconds ->
      path = path(dir, shape, rows)

      Task.async(fn ->
        :rand.seed(:exsss, {rows, 1, 2})
        file = Vortex.open!(path)
        # Eight times the same file.
        files = if workload == "files", do: Dataset.open!(List.duplicate(path, 8), concurrency: 4)
        until = Qualification.monotonic_ms() + seconds * 1_000
        covered = repeat(fn -> run(workload, file, files, nil, rows) end, until, 0)
        Vortex.close(file)
        covered
      end)
    end

    # Twice, with a pause, so that the baseline has what the allocator keeps for a small file.
    for _ <- 1..2 do
      Task.await(work.(@warmup_rows, 1), :infinity)
      Process.sleep(6_000)
    end

    baseline = Qualification.median(for _ <- 1..5, do: Process.sleep(100) && rss())
    File.write!("/proc/self/clear_refs", "5")
    {covered, samples} = sample(work.(rows, seconds), [])
    peak = Qualification.memory().hwm_bytes
    done = rss()
    after_2 = Process.sleep(2_000) && rss()
    after_10 = Process.sleep(8_000) && rss()
    after_60 = if idle >= 60, do: Process.sleep((idle - 10) * 1_000) && rss()
    steady = samples |> Enum.reverse() |> Enum.drop(div(length(samples), 2))

    # What an open file takes by itself.
    opened = rss()
    file = Vortex.open!(path(dir, shape, rows))
    Vortex.count!(Vortex.filter(file, Vortex.expr(id < 10)))
    metadata = rss() - opened
    Vortex.close(file)

    %{
      shape: shape,
      rows: rows,
      workload: workload,
      baseline: baseline,
      peak: peak - baseline,
      steady: Qualification.median(steady) - baseline,
      done: done - baseline,
      after_2_s: after_2 - baseline,
      after_10_s: after_10 - baseline,
      after_60_s: after_60 && after_60 - baseline,
      open_and_prune: metadata,
      covered_rows: covered,
      samples: length(samples),
      resources: Vortex.Runtime.stats()
    }
  end

  defp repeat(run, until, covered) do
    covered = covered + run.()
    if Qualification.monotonic_ms() < until, do: repeat(run, until, covered), else: covered
  end

  defp sample(task, samples) do
    case Task.yield(task, 100) do
      nil -> sample(task, [rss() | samples])
      {:ok, covered} -> {covered, [rss() | samples]}
    end
  end

  defp rss do
    [_, kb] = Regex.run(~r/VmRSS:\s+(\d+)/, File.read!("/proc/self/status"))
    String.to_integer(kb) * 1_024
  end
end

env = fn name, default -> System.get_env("VORTEX_STUDY_" <> name, default) end
list = &String.split(&1, ",", trim: true)

case System.argv() do
  ["--case", dir, shape, rows, workload, seconds, idle] ->
    [rows, seconds, idle] = Enum.map([rows, seconds, idle], &String.to_integer/1)
    {:ok, _} = Application.ensure_all_started(:vortex)
    result = VortexMemoryStudy.measure(dir, shape, rows, workload, seconds, idle)
    IO.puts("STUDY_JSON:" <> Jason.encode!(result))

  [dir, output] ->
    {:ok, _} = Application.ensure_all_started(:vortex)

    sizes =
      env.("SIZES", "1000000,10000000,100000000") |> list.() |> Enum.map(&String.to_integer/1)

    shapes = list.(env.("SHAPES", Enum.join(VortexMemoryStudy.shapes(), ",")))
    workloads = list.(env.("WORKLOADS", Enum.join(VortexMemoryStudy.workloads(), ",")))
    trials = String.to_integer(env.("TRIALS", "3"))
    File.mkdir_p!(dir)

    # A process for each file, since each keeps parts of it for reuse.
    for shape <- shapes, rows <- [131_072 | sizes] do
      fn -> VortexMemoryStudy.fixture(dir, shape, rows) end
    end
    |> Task.async_stream(& &1.(), max_concurrency: 3, timeout: :infinity)
    |> Stream.run()

    IO.puts("The files are ready.")
    paths = Enum.flat_map(:code.get_path(), &["-pa", to_string(&1)])

    cases =
      for trial <- 1..trials,
          rows <- sizes,
          shape <- shapes,
          workload <- workloads,
          do: {trial, rows, shape, workload}

    results =
      cases
      |> Task.async_stream(
        fn {trial, rows, shape, workload} ->
          idle = if trial == 1, do: env.("IDLE", "60"), else: "10"

          args =
            paths ++
              [
                __ENV__.file,
                "--case",
                dir,
                shape,
                "#{rows}",
                workload,
                env.("SECONDS", "8"),
                idle
              ]

          {text, 0} = System.cmd("elixir", args, stderr_to_stdout: true)
          [_, json] = Regex.run(~r/STUDY_JSON:(.*)/, text)
          result = json |> Jason.decode!() |> Map.put("trial", trial)
          mib = &if(result[&1], do: Float.round(result[&1] / 1_048_576, 1))

          IO.puts(
            "#{trial} #{shape} #{rows} #{workload}: steady #{mib.("steady")} peak #{mib.("peak")} 2s #{mib.("after_2_s")} 10s #{mib.("after_10_s")} 60s #{mib.("after_60_s")}"
          )

          result
        end,
        max_concurrency: String.to_integer(env.("PARALLEL", "3")),
        timeout: :infinity
      )
      |> Enum.map(fn {:ok, result} -> result end)

    report = %{
      generated_at: DateTime.utc_now(),
      provenance: VortexQualification.provenance(),
      harness_sha256: VortexQualification.sha256_file("scripts/memory_study.exs"),
      results: results
    }

    VortexQualification.write_json(output, report)
end
