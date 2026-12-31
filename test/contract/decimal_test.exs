defmodule Vortex.DecimalTest do
  # What `Vortex.sum/3` and the aggregates promise for decimals: totals are exact, whatever the
  # precision of the decimal context, and a total with more digits than its type is an overflow.
  use ExUnit.Case, async: true

  alias Vortex.{Array, Dataset, Error}

  @moduletag :tmp_dir

  defp decimal(unscaled, scale),
    do: %Decimal{sign: if(unscaled < 0, do: -1, else: 1), coef: abs(unscaled), exp: -scale}

  defp unscaled(%Decimal{sign: sign, coef: coef, exp: exp}, scale),
    do: sign * coef * Integer.pow(10, exp + scale)

  defp sources(dir, precision, scale, values) do
    schema = [d: {:nullable, {:decimal, precision, scale}}]
    folder = Path.join(dir, "#{System.unique_integer([:positive])}")

    write = fn name, values ->
      File.mkdir_p!(Path.dirname(Path.join(folder, name)))
      values = Enum.map(values, &(&1 && decimal(&1, scale)))
      Vortex.write!(Path.join(folder, name), [d: values], schema: schema)
      Path.join(folder, name)
    end

    file = write.("one/0.vortex", values)
    third = max(div(length(values), 3), 1)

    for {part, n} <- values |> Enum.chunk_every(third) |> Enum.with_index(),
        do: write.("many/#{n}.vortex", part)

    [Vortex.open!(file), Dataset.open!(Path.join(folder, "many"))]
  end

  defp totals(source) do
    aggregate =
      with {:ok, %{t: total}} <- Vortex.aggregate(source, t: {:sum, :d}), do: {:ok, total}

    array = source |> Vortex.collect!() |> Array.child!("d") |> Array.sum()
    [Vortex.sum(source, :d), aggregate, array]
  end

  # Stored in 8, 16, 32, 64, 128 and 256 bits. Each is a test of its own, as they write a hundred
  # files together, which takes a busy machine longer than one test may take.
  for precision <- [2, 4, 9, 18, 38, 60] do
    test "totals of #{precision} digits are exact for every scale and sign", %{tmp_dir: dir} do
      precision = unquote(precision)
      :rand.seed(:exsss, {26, 12, precision})
      most = Integer.pow(10, precision) - 1

      for scale <- Enum.uniq([0, 1, div(precision, 2), precision]) do
        values =
          [most, -most, most, 0, nil, 1, -1] ++
            for(_ <- 1..60, do: :rand.uniform(2 * most + 1) - most - 1)

        total = values |> Enum.reject(&is_nil/1) |> Enum.sum()

        for source <- sources(dir, precision, scale, values), result <- totals(source) do
          assert {:ok, %Decimal{} = sum} = result
          assert unscaled(sum, scale) == total, "#{precision}, #{scale}"
        end
      end
    end
  end

  test "the decimal context of the caller changes nothing", %{tmp_dir: dir} do
    values = [12_345_678_901_234_567_890_123_456_789, 1, -3, 99]
    [file, dataset] = sources(dir, 38, 2, values)

    results =
      for precision <- [1, 5, 34, 100], source <- [file, dataset] do
        Decimal.Context.with(%Decimal.Context{precision: precision, rounding: :down}, fn ->
          {totals(source), Vortex.min(source, :d), Vortex.max(source, :d)}
        end)
      end

    assert [{[{:ok, sum} | _], {:ok, low}, {:ok, high}}] = Enum.uniq(results)
    assert unscaled(sum, 2) == Enum.sum(values)
    assert {unscaled(low, 2), unscaled(high, 2)} == {-3, hd(values)}
  end

  test "a total may use ten more digits, and 76 at most", %{tmp_dir: dir} do
    nines = fn digits -> Integer.pow(10, digits) - 1 end

    for source <- sources(dir, 76, 0, [nines.(76), 1]) ++ sources(dir, 76, 4, [-nines.(76), -1]),
        result <- totals(source),
        do: assert({:error, %Error{code: :overflow, retryable: false}} = result)

    # Leaves the range on the way and comes back, in every order.
    for values <- [[nines.(76), 5, -7], [5, nines.(76), -7], [-7, 5, nines.(76)]],
        source <- sources(dir, 76, 0, values),
        result <- totals(source) do
      assert {:ok, sum} = result
      assert unscaled(sum, 0) == nines.(76) - 2
    end
  end

  test "means are the nearest float of the exact total", %{tmp_dir: dir} do
    values = [Integer.pow(10, 30), 1, -Integer.pow(10, 30), 4]

    for source <- sources(dir, 38, 2, values) do
      assert %{m: 0.0125, v: variance} =
               Vortex.aggregate!(source, m: {:mean, :d}, v: {:variance, :d})

      assert_in_delta variance / 6.666666666666667e55, 1.0, 1.0e-12
    end
  end

  test "comparisons and groups go by value", %{tmp_dir: dir} do
    for source <- sources(dir, 38, 2, [150, -150, 150, nil, 5]) do
      groups = source |> Vortex.group_by!(:d, n: :count) |> Array.to_columns!()
      assert Enum.map(groups["d"], &(&1 && unscaled(&1, 2))) == [150, -150, nil, 5]
      assert groups["n"] == [2, 1, 1, 1]

      assert Vortex.count!(
               Vortex.filter(source, Vortex.Expr.gt(Vortex.Expr.col("d"), decimal(5, 2)))
             ) == 2
    end
  end

  # Decimals are written from their buffers, and single values through scalars.
  test "decimals of every width, below nulls, lists and structs", %{tmp_dir: dir} do
    for {precision, scale} <- [{2, 1}, {4, 0}, {9, 3}, {18, 2}, {19, 2}, {38, 38}, {76, 5}] do
      most = Integer.pow(10, precision) - 1
      edges = [2 ** 59, 2 ** 63 - 1, 2 ** 63, 2 ** 64, 2 ** 127 - 1, 2 ** 127, 2 ** 128, 2 ** 200]
      near = for n <- edges, n < most, m <- [n, -n, -n - 1], do: m
      values = [0, 1, -1, nil, most, -most] ++ near
      # Runs and few values, which a file stores in other encodings.
      values = values ++ Enum.flat_map(values, &List.duplicate(&1, 300)) ++ values
      type = {:decimal, precision, scale}

      schema = [
        d: {:nullable, type},
        l: {:nullable, {:list, {:nullable, type}}},
        s: {:struct, d: {:nullable, type}}
      ]

      columns = [
        d: values,
        l: Enum.map(values, &(&1 && [&1, nil, 1])),
        s: Enum.map(values, &%{d: &1})
      ]

      path = Path.join(dir, "#{precision}.vortex")
      Vortex.write!(path, columns, schema: schema)
      table = Array.from_columns!(columns, schema: schema)

      for table <- [table, Vortex.read!(path), Array.concat!([table, Vortex.read!(path)])] do
        times = div(Array.length(table), length(values))
        repeat = &Enum.concat(List.duplicate(&1, times))
        read = Array.to_columns!(table, structs: false)
        assert read["d"] == repeat.(values)
        assert read["l"] == repeat.(columns[:l])
        assert read["s"] == repeat.(Enum.map(values, &%{"d" => &1}))
        assert Array.to_list!(table["d"], structs: false) == read["d"]

        decimals = Enum.map(values, &(&1 && decimal(&1, scale)))
        assert Array.to_columns!(table)["d"] == repeat.(decimals)

        assert Array.to_rows!(table, keys: :atoms) ==
                 repeat.(
                   Enum.map(
                     decimals,
                     &%{d: &1, l: &1 && [&1, nil, decimal(1, scale)], s: %{d: &1}}
                   )
                 )

        for row <- 0..5, do: assert(Array.at!(table["d"], row) == Enum.at(decimals, row))
      end

      # The budget counts 32 bytes for each value.
      column = Array.from_list!(values, dtype: {:nullable, type})
      size = length(values) * 32
      assert {:ok, _} = Array.to_list(column, max_bytes: size)
      assert {:error, %Error{code: :resource_limit}} = Array.to_list(column, max_bytes: size - 1)
    end
  end
end
