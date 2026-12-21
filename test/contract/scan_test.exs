defmodule Vortex.ScanTest do
  use ExUnit.Case, async: false

  import Vortex.Expr
  alias Vortex.{Array, Cursor, Error, Scan, Writer}

  setup do
    dir =
      Path.join(System.tmp_dir!(), "vortex-scan-#{Base.encode16(:crypto.strong_rand_bytes(6))}")

    File.mkdir!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    path = Path.join(dir, "events.vortex")

    events =
      Array.from_columns!(
        [
          {"id", [1, 2, 3, 4]},
          {"status", [200, 500, nil, 503]},
          {"duration_ms", [11, 72, 4, 95]}
        ],
        schema: [{"id", :u64}, {"status", {:nullable, :u16}}, {"duration_ms", :u32}]
      )

    :ok = Vortex.write(path, events)
    file = Vortex.open!(path)
    %{opened: file, path: path}
  end

  test "C1/C2 section 2 workflow and count exclude a nullable filter column", %{opened: file} do
    plan =
      file
      |> Vortex.scan()
      |> Vortex.filter(gte(col("status"), lit(500, :u16)))
      |> Vortex.select(["id", "duration_ms"])
      |> Vortex.limit(100)

    assert Array.to_columns!(Vortex.collect!(plan)) == %{
             "id" => [2, 4],
             "duration_ms" => [72, 95]
           }

    assert 2 ==
             plan
             |> Vortex.stream!(batch_size: 1, prefetch: 0)
             |> Enum.reduce(0, fn batch, n -> n + Array.length(batch) end)

    assert {:ok, 2} = Vortex.count(plan)

    assert {:ok,
            %{
              required_fields: [["duration_ms"], ["id"], ["status"]],
              observed_pruning: :not_executed
            }} =
             Vortex.explain(plan)
  end

  test "C2 range, filter, projection and limit semantics", %{opened: file} do
    plan = Vortex.scan(file)
    predicate = gte(col("status"), lit(500, :u16))

    ids = fn query ->
      query
      |> Vortex.select(["id"])
      |> Vortex.collect!()
      |> Array.to_columns!()
      |> Map.fetch!("id")
    end

    assert ids.(plan |> Vortex.limit(1) |> Vortex.filter(predicate)) == [2]
    assert ids.(plan |> Vortex.row_range(1, 2) |> Vortex.filter(predicate)) == [2]
    assert ids.(Vortex.filter(plan, is_null(col("status")))) == [3]
    assert ids.(Vortex.filter(plan, negate(predicate))) == [1]
    assert ids.(Vortex.filter(plan, any_of(predicate, is_null(col("status"))))) == [2, 3, 4]
    assert ids.(Vortex.filter(plan, in_set(col("status"), [200, 503], :u16))) == [1, 4]

    result = Vortex.collect!(Vortex.limit(plan, 0))
    assert Array.dtype(result) == file.dtype
    assert Array.length(result) == 0

    assert {:error, %Error{code: :invalid_expression}} =
             Scan.validate(Vortex.filter(plan, col("id")))

    assert {:error, %Error{code: :invalid_expression}} =
             Scan.validate(Vortex.select(plan, ["unknown"]))

    assert_raise ArgumentError, fn -> Vortex.select(plan, []) end
  end

  test "C3 sparse take preserves order and duplicates and slice clamps", %{opened: file} do
    assert {:ok, result} = Vortex.take(file, [3, 1, 3, 0])
    assert Array.to_columns!(result)["id"] == [4, 2, 4, 1]
    assert {:error, %Error{code: :out_of_bounds}} = Vortex.take(file, [4])
    assert {:error, %Error{code: :out_of_bounds}} = Vortex.take(file, [-1])
    assert {:ok, result} = Vortex.slice(file, 3, 20)
    assert Array.to_columns!(result)["id"] == [4]
    assert {:ok, result} = Vortex.slice(file, 100, 1)
    assert Array.dtype(result) == file.dtype
    assert Array.length(result) == 0
  end

  test "C4 a cursor retains its lease and handles EOF, non-owners and cancellations", %{
    opened: file
  } do
    plan = Vortex.scan(file)
    assert {:ok, cursor} = Scan.cursor(plan, batch_size: 1)

    assert {:error, %Error{code: :not_owner}} =
             Task.await(Task.async(fn -> Cursor.next(cursor) end))

    assert :ok = Vortex.close(file)
    assert {:error, %Error{code: :closed}} = Scan.cursor(plan)
    assert {:ok, batch} = Cursor.next(cursor)
    assert Array.at!(batch, 0)["id"] == 1
    assert :ok = Cursor.cancel(cursor)
    assert {:error, %Error{code: :cancelled}} = Cursor.next(cursor)
    assert Array.at!(batch, 0)["id"] == 1
    assert :ok = Cursor.close(cursor)
    assert :ok = Cursor.close(cursor)
    assert {:error, %Error{code: :closed}} = Cursor.next(cursor)
  end

  test "C5 pulls lazily, stops early, and streams directly to a writer", %{
    opened: file,
    path: path
  } do
    plan = Vortex.scan(file)
    stream = Vortex.stream!(plan, batch_size: 3)
    assert Enum.map(stream, &Array.length/1) == [3, 1]
    assert [first] = Enum.take(stream, 1)
    assert Array.length(first) == 3
    assert {:ok, %{rows: 4}} = Writer.write_stream(path <> ".copy", stream)

    assert Vortex.read!(path <> ".copy") |> Array.to_columns!() |> Map.fetch!("id") == [
             1,
             2,
             3,
             4
           ]

    assert_raise RuntimeError, "consumer failed", fn ->
      Enum.each(stream, fn _ -> raise "consumer failed" end)
    end

    assert {:ok, cursor} = Scan.cursor(Vortex.limit(plan, 0))
    assert :eof = Cursor.next(cursor)
    assert :eof = Cursor.next(cursor)
    assert :ok = Cursor.close(cursor)
    assert Vortex.Native.active_jobs() == {:ok, 0}
  end

  test "batches cut from decoded rows keep order, ownership and cancellation" do
    ids = Enum.to_list(0..9_999)
    bytes = Array.to_binary!(Array.from_columns!([{"id", ids}]), chunk_rows: 2_500)

    Vortex.with_file!({:binary, bytes}, fn file ->
      for opts <- [[], [prefetch: 2], [max_bytes: 1_024]] do
        batches = file |> Vortex.scan() |> Vortex.stream!([batch_size: 300] ++ opts)
        assert Enum.flat_map(batches, &Array.to_columns!(&1)["id"]) == ids
        assert Enum.all?(batches, &(Array.length(&1) <= 300))
      end

      {:ok, cursor} = Vortex.Scan.cursor(Vortex.scan(file), batch_size: 10)
      assert {:ok, _} = Vortex.Cursor.next(cursor)

      assert {:error, %Error{code: :not_owner}} =
               Task.await(Task.async(fn -> Vortex.Cursor.next(cursor) end))

      :ok = Vortex.Cursor.cancel(cursor)
      assert {:error, %Error{code: :cancelled}} = Vortex.Cursor.next(cursor)
    end)
  end

  test "C5 bounded prefetch returns ordered batches and closes after an early halt", %{
    opened: file
  } do
    plan = Vortex.scan(file)
    stream = Vortex.stream!(plan, batch_size: 1, prefetch: 2)
    assert Enum.map(stream, &Array.at!(&1, 0)["id"]) == [1, 2, 3, 4]
    assert [first] = Enum.take(stream, 1)
    assert Array.at!(first, 0)["id"] == 1
    refute_receive {:vortex_reply, _request, _result}
  end
end
