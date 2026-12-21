defmodule Vortex.BufferTest do
  use ExUnit.Case, async: true
  use ExUnitProperties
  alias Vortex.{Array, Error}

  @moduletag :buffer

  defp encode(values, spec), do: for(v <- values, into: <<>>, do: spec.(v))

  test "every fixed-width dtype round-trips through list, buffer and slice" do
    cases = [
      {:u8, [0, 255], &<<&1::8>>},
      {:u16, [0, 65_535], &<<&1::16-native>>},
      {:u32, [1, 4_294_967_295], &<<&1::32-native>>},
      {:u64, [1, 18_446_744_073_709_551_615], &<<&1::64-native>>},
      {:i8, [-128, 127], &<<&1::8>>},
      {:i16, [-32_768, 5], &<<&1::16-native>>},
      {:i32, [-2_147_483_648, 5], &<<&1::32-native>>},
      {:i64, [-9_223_372_036_854_775_808, 5], &<<&1::64-native>>},
      {:f32, [1.5, -0.0], &<<&1::float-32-native>>},
      {:f64, [1.1, -0.0], &<<&1::float-64-native>>},
      {:bool, [true, false], &if(&1, do: <<1>>, else: <<0>>)},
      {{:date, :days}, [19_000, -1], &<<&1::32-native>>},
      {{:timestamp, :us, "UTC"}, [1, -1], &<<&1::64-native>>},
      {{:time, :seconds}, [1, 2], &<<&1::32-native>>},
      {{:duration, :ns}, [1, -2], &<<&1::64-native>>}
    ]

    for {dtype, values, spec} <- cases do
      data = encode(values, spec)
      array = Array.from_buffer!(data, dtype)
      assert Array.dtype(array) == dtype
      assert Array.to_list!(array, structs: false) == values
      assert Array.to_buffer!(array) == {data, nil}
      assert Array.to_buffer!(Array.from_list!(values, dtype: dtype)) == {data, nil}

      nullable = Array.from_buffer!(data, {:nullable, dtype}, validity: <<0, 1>>)
      assert Array.to_list!(nullable, structs: false) == [nil, List.last(values)]
      # The value under a null must not leak.
      assert {masked, <<0, 1>>} = Array.to_buffer!(nullable)
      first = binary_part(masked, 0, div(byte_size(masked), 2))
      assert first == :binary.copy(<<0>>, byte_size(first))

      assert Array.to_buffer!(Array.slice!(array, 1, 1)) ==
               {encode([List.last(values)], spec), nil}
    end

    half = Array.from_buffer!(<<1.5::float-16-native>>, :f16)
    assert Array.to_list!(half) == [1.5]
  end

  test "lists, compressed columns and tables" do
    lists = Array.from_buffer!(<<1, 2, 3, 4>>, {:fixed_size_list, :u8, 2})
    assert Array.to_list!(lists) == [[1, 2], [3, 4]]

    nullable =
      Array.from_list!([[1, nil], nil],
        dtype: {:nullable, {:fixed_size_list, {:nullable, :u8}, 2}}
      )

    assert Array.to_buffer!(nullable) == {<<1, 0, 0, 0>>, <<1, 0, 0, 0>>}

    values = for i <- 1..5_000, do: rem(i, 3)
    data = encode(values, &<<&1::64-native>>)
    compressed = data |> Array.from_buffer!(:i64) |> Array.compress!()
    assert Array.nbytes(compressed) < byte_size(data)
    assert Array.to_buffer!(compressed) == {data, nil}

    table = Array.from_columns!([{"x", compressed}, {"s", Enum.map(values, &"v#{&1}")}])
    assert Array.dtype(table) == {:struct, [{"x", :i64}, {"s", :utf8}]}
    assert Array.to_columns!(table)["x"] == values

    assert {:error, %Error{code: :schema_mismatch}} =
             Array.from_columns([{"x", compressed}, {"y", [1]}])

    assert {:error, %Error{code: :schema_mismatch, details: %{field: "x"}}} =
             Array.from_columns([{"x", compressed}], schema: [{"x", :u8}])
  end

  test "malformed buffers and budgets are rejected" do
    for {data, dtype, opts} <- [
          {<<1, 2, 3>>, :u16, []},
          {<<2>>, :bool, []},
          {<<1, 2>>, :u8, [validity: <<1, 0>>]},
          {<<1, 2>>, {:nullable, :u8}, [validity: <<1>>]},
          {<<1, 2, 3>>, {:fixed_size_list, :u8, 2}, []}
        ] do
      assert {:error, %Error{code: :schema_mismatch}} = Array.from_buffer(data, dtype, opts)
    end

    assert {:error, %Error{code: :unsupported_type}} = Array.from_buffer("ab", :utf8)
    strings = Array.from_list!(["a"])
    assert {:error, %Error{code: :unsupported_type}} = Array.to_buffer(strings)
    array = Array.from_buffer!(<<0::800>>, :u8)
    assert {:error, %Error{code: :resource_limit}} = Array.to_buffer(array, max_bytes: 99)
    assert {:error, %Error{code: :resource_limit}} = Array.to_buffer(array, max_rows: 99)
  end

  # The columnar encoder must agree with the scalar one, which `at/2` uses.
  property "to_list agrees with reading each element" do
    scalar =
      one_of([
        tuple({constant({:nullable, :i64}), list_of(one_of([constant(nil), integer()]))}),
        tuple({constant({:nullable, :utf8}), list_of(one_of([constant(nil), string(:utf8)]))}),
        tuple({constant({:nullable, :bool}), list_of(one_of([constant(nil), boolean()]))}),
        tuple(
          {constant({:nullable, {:decimal, 20, 2}}), list_of(one_of([constant(nil), integer()]))}
        )
      ])

    check all(
            {dtype, inner} <- scalar,
            cuts <- list_of(integer(0..max(Kernel.length(inner), 1)), min_length: 1),
            max_runs: 60
          ) do
      lists = Enum.map(cuts, &if(rem(&1, 4) == 3, do: nil, else: Enum.take(inner, &1)))

      rows =
        Enum.map(lists, fn list ->
          if list == [], do: nil, else: %{"l" => list, "n" => %{"v" => List.first(inner)}}
        end)

      type =
        {:nullable,
         {:struct, [{"l", {:nullable, {:list, dtype}}}, {"n", {:struct, [{"v", dtype}]}}]}}

      for {values, dtype} <- [{inner, dtype}, {lists, {:nullable, {:list, dtype}}}, {rows, type}] do
        array = Array.from_list!(values, dtype: dtype)

        for array <- [array, Array.compress!(array), Array.slice!(array, 1, 3)] do
          each = for i <- 0..(Array.length(array) - 1)//1, do: Array.at!(array, i)
          assert Array.to_list!(array) == each
        end

        assert Array.to_list!(array, structs: false) == values
      end
    end
  end

  test "budgets bound expansion of compressed nested data and ignore values below nulls" do
    wide = List.duplicate(List.duplicate(7, 1_000), 200)
    array = Array.from_list!(wide, dtype: {:fixed_size_list, :i64, 1_000}) |> Array.compress!()
    assert {:error, %Error{code: :resource_limit}} = Array.to_list(array, max_bytes: 1_000_000)
    assert Array.to_list!(array) == wide

    sparse = [List.duplicate(1, 1_000) | List.duplicate(nil, 999)]
    dtype = {:nullable, {:fixed_size_list, :i64, 1_000}}
    array = Array.from_list!(sparse, dtype: dtype)
    assert Array.to_list!(array, max_bytes: 100_000) == sparse
  end
end
