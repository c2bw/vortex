# Executes the documentation examples (Reference Workflow, README, guides)
# without relying on any unpublished helper packages.
#
# Run directly (`mix run scripts/doc_walkthrough.exs`) or inside a clean
# consumer project pinned to the unpacked Hex package (invoked by L4 rehearsal).

alias Vortex.{Array, Arrow, Cursor, Error, IPC, Runtime, Session, Storage, Telemetry, Writer}
import Vortex.Expr, only: [col: 1, gte: 2, lit: 2]

dir = Path.join(System.tmp_dir!(), "vortex-doc-walk-#{System.unique_integer([:positive])}")
File.mkdir_p!(dir)

try do
  # 1. Reference workflow (Section 2)
  events =
    Array.from_columns!(
      [
        {"id", [1, 2, 3, 4]},
        {"status", [200, 500, nil, 503]},
        {"duration_ms", [11, 72, 4, 95]}
      ],
      schema: [{"id", :u64}, {"status", {:nullable, :u16}}, {"duration_ms", :u32}]
    )

  path = Path.join(dir, "events.vortex")
  :ok = Vortex.write(path, events)

  Vortex.with_file!(path, fn file ->
    [{"id", :u64}, {"status", {:nullable, :u16}}, {"duration_ms", :u32}] = Vortex.schema(file)
    4 = Vortex.row_count(file)
    {:ok, layout} = Vortex.layout(file)
    4 = layout.rows

    plan =
      file
      |> Vortex.scan()
      |> Vortex.filter(gte(col("status"), lit(500, :u16)))
      |> Vortex.select(["id", "duration_ms"])
      |> Vortex.limit(100)

    result = Vortex.collect!(plan)
    %{"id" => [2, 4], "duration_ms" => [72, 95]} = Array.to_columns!(result)

    {:ok, sample} = Vortex.take(file, [3, 0, 3])
    %{"id" => [4, 1, 4]} = Array.to_columns!(sample)

    2 =
      plan
      |> Vortex.stream!(batch_size: 1, prefetch: 0)
      |> Enum.reduce(0, fn batch, n -> n + Array.length(batch) end)

    Cursor.with_cursor!(plan, [batch_size: 1, prefetch: 1], fn cursor ->
      {:ok, first} = Cursor.next(cursor)
      :ok = Cursor.cancel(cursor)
      {:error, %Error{code: :cancelled}} = Cursor.next(cursor)
      %{"id" => [2]} = Array.to_columns!(first)
    end)
  end)

  # 2. Arrow IPC, Vortex-native IPC and native compute examples
  arrow_stream = Arrow.to_ipc_stream!(events, compression: :zstd)
  roundtrip = Arrow.from_ipc_stream!(arrow_stream)
  compressed = Array.compress!(roundtrip)
  {:ok, _tree} = Array.tree(compressed)
  true = Array.to_columns!(compressed) == Array.to_columns!(events)

  vortex_stream = IPC.to_stream!(events)
  ipc_roundtrip = IPC.from_stream!(vortex_stream)
  true = Array.to_columns!(ipc_roundtrip) == Array.to_columns!(events)

  # 3. Configurable writer options & create-only error handling
  %{editions: editions, default_edition: default_ed} = Writer.options()
  true = default_ed in editions
  {:error, %Error{code: :already_exists}} = Vortex.write(path, events)

  # 4. Troubleshooting: orphan staging cleanup leaves user files intact
  stage_dir = Path.join(dir, "staging")
  File.mkdir_p!(stage_dir)
  File.write!(Path.join(stage_dir, "keep.txt"), "ok")
  File.mkdir_p!(Path.join(stage_dir, ".vortex-stage-orphan"))
  {:ok, %{removed: 1}} = Storage.cleanup_staging(stage_dir)
  true = File.exists?(Path.join(stage_dir, "keep.txt"))

  # 5. Runtime metrics, session policy and telemetry catalog
  {:ok, session} = Session.new(max_active_jobs: 4)
  {:ok, %{session: %{max_active_jobs: 4}}} = Session.metrics(session)
  :ok = Session.close(session)
  0 = Runtime.stats().active_jobs
  true = length(Telemetry.events()) >= 16

  IO.puts("doc_walkthrough: PASS")
after
  File.rm_rf!(dir)
end
