defmodule Vortex.WriterTest do
  use ExUnit.Case, async: false
  alias Vortex.{Array, Error, Writer}

  setup do
    path =
      Path.join(System.tmp_dir!(), "vortex-writer-#{Base.encode16(:crypto.strong_rand_bytes(6))}")

    File.mkdir!(path)
    on_exit(fn -> File.rm_rf!(path) end)
    %{path: Path.join(path, "events.vortex"), directory: path}
  end

  test "B3 primitive boundaries and nullable bytes round-trip", %{path: path} do
    fields = [
      {"i8", :i8, -128, 127},
      {"i16", :i16, -32_768, 32_767},
      {"i32", :i32, -2_147_483_648, 2_147_483_647},
      {"i64", :i64, -9_223_372_036_854_775_808, 9_223_372_036_854_775_807},
      {"u8", :u8, 0, 255},
      {"u16", :u16, 0, 65_535},
      {"u32", :u32, 0, 4_294_967_295},
      {"u64", :u64, 0, 18_446_744_073_709_551_615}
    ]

    for {_name, dtype, min, max} <- fields do
      assert {:error, %Error{code: :overflow, details: %{row: 2}}} =
               Array.from_list([min, max, max + 1], dtype: dtype)

      assert {:error, %Error{code: :overflow}} = Array.from_list([min - 1], dtype: dtype)
    end

    types = Enum.map(fields, fn {name, dtype, _, _} -> {name, dtype} end)
    columns = Enum.map(fields, fn {name, _, min, max} -> {name, [min, max]} end)

    schema =
      types ++
        [
          {"bytes", {:nullable, :binary}},
          {"enabled", :bool},
          {"f32", :f32},
          {"f64", :f64},
          {"text", :utf8}
        ]

    columns =
      columns ++
        [
          {"bytes", [nil, <<0, 255>>]},
          {"enabled", [false, true]},
          {"f32", [-0.0, 1.5]},
          {"f64", [2.5, 1.0]},
          {"text", ["", "caffè"]}
        ]

    array = Array.from_columns!(columns, schema: schema)

    assert :ok = Vortex.write(path, array)
    assert Vortex.with_file!(path, &Vortex.schema/1) == schema
    assert Array.to_columns!(Vortex.read!(path)) == Map.new(columns)
    assert Array.to_columns!(Vortex.read!({:binary, Array.to_binary!(array)})) == Map.new(columns)
    assert {:error, %Error{code: :schema_mismatch}} = Array.from_list([<<255>>], dtype: :utf8)

    assert {:error, %Error{code: :schema_mismatch}} =
             Array.from_columns([{"x", [1]}, {"y", [2, 3]}])
  end

  test "B5 streams batches and enforces atomic create-only publication", %{path: path} do
    batch = Array.from_columns!([{"id", [1, 2]}])
    assert {:ok, %{rows: 6, bytes: bytes}} = Writer.write_stream(path, Stream.duplicate(batch, 3))
    assert bytes == File.stat!(path).size
    saved = File.read!(path)
    assert {:error, %Error{code: :already_exists}} = Vortex.write(path, batch)
    assert File.read!(path) == saved

    incompatible = Array.from_columns!([{"id", ["different"]}])

    assert {:error, %Error{code: :schema_mismatch}} =
             Writer.write_stream(path, [batch, incompatible], overwrite: true)

    assert File.read!(path) == saved

    exploding = Stream.concat([batch], Stream.map([:raise], fn _ -> raise "producer failure" end))

    assert_raise RuntimeError, "producer failure", fn ->
      Writer.write_stream(path, exploding, overwrite: true)
    end

    assert File.read!(path) == saved

    outcomes =
      for _ <- 1..2 do
        Task.async(fn -> Vortex.write(path <> ".race", batch) end)
      end
      |> Task.await_many()

    assert Enum.count(outcomes, &(&1 == :ok)) == 1
    assert Enum.any?(outcomes, &match?({:error, %Error{code: :already_exists}}, &1))
  end

  test "B5 owner-bound writer finish is idempotent and preserves empty schema", %{path: path} do
    assert {:ok, writer} = Writer.open(path, [{"id", :u64}])
    other = Task.async(fn -> Writer.finish(writer) end)
    assert {:error, %Error{code: :not_owner}} = Task.await(other)
    assert {:ok, %{rows: 0} = summary} = Writer.finish(writer)
    assert {:ok, ^summary} = Writer.finish(writer)
    assert :ok = Writer.abort(writer)
    assert Array.to_columns!(Vortex.read!(path)) == %{"id" => []}
  end
end
