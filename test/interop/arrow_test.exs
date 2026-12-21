defmodule Vortex.ArrowTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Arrow, Error}

  @fixture Path.expand("../fixtures/arrow.stream", __DIR__)

  test "D1/D2 PyArrow fixture accepts single-byte fragments and preserves nested nulls" do
    bytes = File.read!(@fixture)
    array = bytes |> :binary.bin_to_list() |> Stream.map(&<<&1>>) |> Arrow.from_ipc_stream!()

    assert Array.dtype(array) ==
             {:struct, [{"id", :u64}, {"items", {:nullable, {:list, {:nullable, :i32}}}}]}

    assert Array.to_columns!(array) == %{"id" => [1, 2, 3], "items" => [[1, nil], nil, []]}

    reencoded = array |> Arrow.to_ipc_stream!() |> Enum.to_list()
    assert length(reencoded) == 2

    roundtrip = Arrow.from_ipc_stream!(reencoded)
    assert Array.dtype(roundtrip) == Array.dtype(array)
    assert Array.to_rows!(roundtrip) == Array.to_rows!(array)

    if path = System.get_env("VORTEX_ARROW_OUTPUT") do
      File.write!(path, reencoded)
    end
  end

  test "D2 empty streams retain schema and unexpected EOF surfaces as an error" do
    array = Array.from_columns!([{"id", []}], schema: [{"id", :u64}])
    bytes = array |> Arrow.to_ipc_stream!() |> Enum.into(<<>>)
    assert Array.dtype(Arrow.from_ipc_stream!(bytes)) == Array.dtype(array)

    assert {:error, %Error{code: :invalid_format}} =
             Arrow.from_ipc_stream(binary_part(bytes, 0, byte_size(bytes) - 1))

    assert {:error, %Error{code: :resource_limit}} =
             Arrow.from_ipc_stream(<<255, 255, 255, 255, 255, 255, 255, 127>>)

    fixture = File.read!(@fixture)
    assert [_] = Arrow.stream_from_ipc!([fixture]) |> Enum.take(1)
    assert {:error, %Error{code: :schema_mismatch}} = Arrow.from_ipc_stream(fixture, strict: true)
  end

  test "D2 Arrow IPC file and IPC stream entry points reject the other format" do
    path =
      Path.join(
        System.tmp_dir!(),
        "vortex-ipc-#{Base.encode16(:crypto.strong_rand_bytes(6))}.arrow"
      )

    on_exit(fn -> File.rm(path) end)

    array = Array.from_columns!([{"id", [1, 2]}], schema: [{"id", :u64}])
    assert :ok = Arrow.write_ipc_file(path, array)
    assert {:ok, result} = Arrow.read_ipc_file(path)
    assert Array.to_columns!(result) == %{"id" => [1, 2]}
    assert {:error, %Error{code: code}} = Arrow.from_ipc_stream(File.read!(path))
    assert code in [:invalid_format, :resource_limit]

    File.write!(path, Enum.to_list(Arrow.to_ipc_stream!(array)))
    assert {:error, %Error{code: :invalid_format}} = Arrow.read_ipc_file(path)
  end

  test "D1 decimal256 and timestamp units survive Vortex term and Arrow conversion" do
    wide = Integer.pow(10, 75) + 99
    schema = [{"amount", {:decimal, 76, 2}}, {"time", {:timestamp, :ns, "Europe/Rome"}}]
    fields = [{"amount", [wide, -wide]}, {"time", [-1, 0]}]
    array = Array.from_columns!(fields, schema: schema)
    assert Array.to_columns!(array, structs: false) == Map.new(fields)
    output = array |> Arrow.to_ipc_stream!() |> Arrow.from_ipc_stream!()
    assert Array.dtype(output) == {:struct, schema}
    assert Array.to_columns!(output, structs: false) == Map.new(fields)
    assert {:error, %Error{code: :overflow}} = Array.from_list([1000], dtype: {:decimal, 3, 0})

    assert {:error, %Error{code: :schema_mismatch}} =
             Array.from_list([1], dtype: {:decimal, 3, 4})
  end
end
