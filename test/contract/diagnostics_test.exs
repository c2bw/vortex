defmodule Vortex.DiagnosticsTest do
  use ExUnit.Case, async: true

  import Bitwise
  import Vortex.Expr
  alias Vortex.{Array, Error}

  @moduletag :tmp_dir

  defp mode(path), do: File.stat!(path).mode &&& 0o777

  defp table(rows) do
    Array.from_columns!([
      {"id", Enum.to_list(0..(rows - 1))},
      {"noise", Enum.map(0..(rows - 1), &:math.sin/1)},
      {"text", Enum.map(0..(rows - 1), &"a string longer than an inline view #{&1}")}
    ])
  end

  test "sparse takes and filters retain only their rows", %{tmp_dir: dir} do
    path = Path.join(dir, "sparse.vortex")
    rows = 200_000
    :ok = Vortex.write(path, table(rows), chunk_rows: 50_000)
    indices = Enum.to_list(0..(rows - 1)//10_000)

    Vortex.with_file!(path, fn file ->
      budget = [max_bytes: 64 * 1024]
      assert {:ok, taken} = Vortex.take(file, indices, budget)
      assert Array.nbytes(taken) < 16 * 1024
      assert Array.to_columns!(taken)["id"] == indices

      plan = file |> Vortex.scan() |> Vortex.filter(in_set(col("id"), indices, :i64))
      assert {:ok, filtered} = Vortex.collect(plan, budget)
      assert Array.to_rows!(filtered) == Array.to_rows!(taken)

      assert Enum.all?(Vortex.stream!(plan), &(Array.nbytes(&1) < 16 * 1024))
    end)
  end

  test "compact copies nested columns and preserves values" do
    dtype =
      {:struct,
       [
         {"b", {:nullable, :bool}},
         {"d", {:decimal, 20, 2}},
         {"t", {:nullable, {:timestamp, :us, "UTC"}}},
         {"l", {:nullable, {:list, {:nullable, :utf8}}}},
         {"f", {:fixed_size_list, :i32, 2}},
         {"s", {:nullable, {:struct, [{"x", :binary}]}}}
       ]}

    row = fn i ->
      odd = rem(i, 2) == 1

      %{
        "b" => if(rem(i, 3) > 0, do: odd),
        "d" => i,
        "t" => if(odd, do: i),
        "l" => if(odd, do: [nil, "a string longer than an inline view #{i}"]),
        "f" => [i, -i],
        "s" => if(odd, do: %{"x" => :binary.copy(<<i>>, 40)})
      }
    end

    big = Array.from_list!(Enum.map(0..9_999, row), dtype: dtype)
    slice = Array.slice!(big, 5_001, 7)
    compacted = Array.compact!(slice)
    assert Array.dtype(compacted) == dtype
    assert Array.to_list!(compacted, structs: false) == Enum.map(5_001..5_007, row)
    assert Array.nbytes(compacted) < 4_096
    assert Array.nbytes(slice) > 10 * Array.nbytes(compacted)
  end

  test "published files use the umask and overwriting keeps the mode", %{tmp_dir: dir} do
    array = table(10)
    plain = Path.join(dir, "plain")
    File.write!(plain, "")

    writers = [
      {"a.vortex", &Vortex.write(&1, array, &2)},
      {"a.arrow", &Vortex.Arrow.write_ipc_file(&1, array, &2)}
    ]

    for {name, write} <- writers do
      path = Path.join(dir, name)
      :ok = write.(path, [])
      assert mode(path) == mode(plain)

      File.chmod!(path, 0o640)
      :ok = write.(path, overwrite: true)
      assert mode(path) == 0o640
    end
  end

  test "errors name the field and dtypes, but no values", %{tmp_dir: dir} do
    path = Path.join(dir, "errors.vortex")
    :ok = Vortex.write(path, table(10))

    Vortex.with_file!(path, fn file ->
      scan = Vortex.scan(file)

      assert {:error, %Error{code: :invalid_expression} = unknown} =
               scan |> Vortex.filter(is_null(path(["missing", "x"]))) |> Vortex.collect()

      assert unknown.details == %{reason: :unknown_field, path: ["missing", "x"]}
      assert unknown.message =~ ~s("missing.x")

      assert {:error, %Error{code: :type_mismatch} = mismatch} =
               scan |> Vortex.filter(eq(col("id"), lit(77, :u16))) |> Vortex.collect()

      assert mismatch.details ==
               %{reason: :dtype_mismatch, operator: :eq, left: :i64, right: :u16}

      refute mismatch.message =~ "77"
    end)

    assert {:error, %Error{details: %{field: "bad", row: 1}} = input} =
             Array.from_columns([{"good", [1]}, {"bad", [1, "secret"]}],
               schema: [{"good", :i64}, {"bad", :i64}]
             )

    assert input.message =~ ~s("bad")
    refute input.message =~ "secret"
  end
end
