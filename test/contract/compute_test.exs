defmodule Vortex.ComputeTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error}
  import Vortex.Expr

  test "D4 compressed, canonical and sliced arrays preserve logical results" do
    values = Enum.map(0..4095, fn n -> if rem(n, 5) != 0, do: n end)
    original = Array.from_list!(values, dtype: {:nullable, :u32})
    compressed = Array.compress!(original)
    canonical = Array.canonicalize!(compressed)
    assert Array.dtype(compressed) == Array.dtype(original)
    assert Array.to_list!(canonical) == values
    assert Array.to_list!(Array.slice!(compressed, 4094, 20)) == Enum.slice(values, 4094, 20)
    assert Array.to_list!(Array.take!(compressed, [4095, 1, 1, 0])) == [nil, 1, 1, nil]
    assert {:error, %Error{code: :out_of_bounds}} = Array.take(compressed, [4096])
    assert {:ok, tree} = Array.tree(compressed, max_nodes: 4)
    assert tree.length == 4096
    assert tree.encoding == Array.encoding(compressed)

    assert Array.null_count(compressed) == {:ok, Enum.count(values, &is_nil/1)}
    assert Array.null_count(compressed) == {:ok, Enum.count(values, &is_nil/1)}
    assert Array.min(compressed) == {:ok, 1}
    assert Array.max(compressed) == {:ok, 4094}
    assert Array.sum(compressed) == {:ok, values |> Enum.reject(&is_nil/1) |> Enum.sum()}
    assert Array.sum(Array.from_list!([nil], dtype: {:nullable, :i64})) == {:ok, nil}

    assert Array.sum(Array.from_list!([18_446_744_073_709_551_615, 1], dtype: :u64)) ==
             {:error,
              %Error{
                code: :overflow,
                operation: :sum,
                message: "sum: the value is outside the declared numeric type"
              }}
  end

  test "D5 shared expression, exact casts, overflow and null boolean masks" do
    values = Array.from_list!([1, 2, nil], dtype: {:nullable, :u8})
    assert Array.to_list!(Array.evaluate!(values, multiply(root(), lit(2, :u8)))) == [2, 4, nil]
    assert Array.to_list!(Array.cast!(values, {:nullable, :u16})) == [1, 2, nil]
    assert Array.dtype(Array.cast!(values, :u16)) == {:nullable, :u16}
    assert {:error, %Error{code: :invalid_cast}} = Array.cast(values, :i8)
    assert Array.to_list!(Array.filter!(values, Array.from_list!([true, nil, false]))) == [1]

    assert {:error, %Error{code: :overflow}} =
             Array.evaluate(Array.from_list!([255], dtype: :u8), add(root(), lit(1, :u8)))

    assert {:error, %Error{code: :division_by_zero}} =
             Array.evaluate(Array.from_list!([10], dtype: :i8), divide(root(), lit(0, :i8)))
  end

  test "D6 retained child reads correctly after parent process exits" do
    task =
      Task.async(fn ->
        parent = Array.from_columns!([{"id", [1, 2]}, {"status", [200, 500]}])
        Array.child!(Array.compress!(parent), "id")
      end)

    child = Task.await(task)
    :erlang.garbage_collect()
    assert Array.to_list!(child) == [1, 2]
  end
end
