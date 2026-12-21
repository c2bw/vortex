defmodule Vortex.LocalStorageTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error}

  @fixtures Path.expand("../fixtures", __DIR__)

  test "B1/B2 local and binary sources have ordered cached metadata" do
    path = fixture("reference")
    {:ok, file} = Vortex.open(path)
    {:ok, binary_file} = Vortex.open({:binary, File.read!(path)})

    assert Vortex.row_count(file) == 4
    assert Vortex.columns(file) == ["id", "status", "duration_ms"]

    assert Vortex.schema(file) == [
             {"id", :u64},
             {"status", {:nullable, :u16}},
             {"duration_ms", :u32}
           ]

    assert Vortex.schema(binary_file) == Vortex.schema(file)
    refute inspect(file) =~ path
    assert :ok = Vortex.close(file)
    assert :ok = Vortex.close(file)
    assert {:error, %Error{code: :closed}} = Vortex.read(file)
    assert :ok = Vortex.close(binary_file)
  end

  test "B3 independent empty, multi-batch and boundary fixtures" do
    assert Array.to_columns!(Vortex.read!(fixture("empty"))) ==
             %{"id" => [], "status" => [], "duration_ms" => []}

    assert Array.to_columns!(Vortex.read!(fixture("reference_batches"))) ==
             %{
               "id" => [1, 2, 3, 4],
               "status" => [200, 500, nil, 503],
               "duration_ms" => [11, 72, 4, 95]
             }

    assert Array.to_columns!(Vortex.read!(fixture("boundary"))) ==
             %{
               "max_u64" => [18_446_744_073_709_551_615, nil],
               "bytes" => [<<0, 255>>, <<>>],
               "text" => ["caffè", nil]
             }
  end

  test "B4 detached results, materialization bounds and invalid sources" do
    array = Vortex.with_file!(fixture("reference"), &Vortex.read!/1)
    assert Array.length(array) == 4
    assert Array.at!(array, 2)["status"] == nil
    assert {:error, %Error{code: :out_of_bounds}} = Array.at(array, 4)
    assert {:error, %Error{code: :resource_limit}} = Array.to_rows(array, max_rows: 3)
    assert {:error, %Error{code: :resource_limit}} = Array.to_rows(array, max_bytes: 64)

    assert {:error, %Error{code: :resource_limit}} =
             Vortex.read(fixture("reference"), max_rows: 3)

    assert {:error, %Error{code: :not_found}} = Vortex.open(fixture("missing"))
    assert {:error, %Error{code: :invalid_format}} = Vortex.open({:binary, "invalid"})
    assert_raise ArgumentError, fn -> Vortex.open("bad\0path") end
  end

  defp fixture(name), do: Path.join(@fixtures, name <> ".vortex")
end
