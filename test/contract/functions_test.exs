defmodule Vortex.FunctionsTest do
  use ExUnit.Case, async: true

  require Vortex
  alias Vortex.{Array, Error, Expr}
  import Vortex, only: [expr: 1]

  defp eval(columns, expression, opts \\ []) do
    columns |> Array.from_columns!(opts) |> Array.evaluate!(expression) |> Array.to_list!()
  end

  describe "dates" do
    test "parts and periods agree with Elixir" do
      :rand.seed(:exsss, {1, 2, 3})
      days = [nil, ~D[2000-02-29], ~D[1969-12-31], ~D[1600-03-01], ~D[2100-02-28]]

      days =
        days ++ for(_ <- 1..2_000, do: Date.add(~D[1970-01-01], :rand.uniform(200_000) - 100_000))

      map = fn fun -> Enum.map(days, &(&1 && fun.(&1))) end

      for {expression, expected} <- [
            {expr(year(d)), & &1.year},
            {expr(quarter(d)), &Date.quarter_of_year/1},
            {expr(month(d)), & &1.month},
            {expr(day(d)), & &1.day},
            {expr(weekday(d)), &Date.day_of_week/1},
            {expr(start_of(d, :week)), &Date.beginning_of_week/1},
            {expr(start_of(d, :month)), &Date.beginning_of_month/1},
            {expr(start_of(d, :quarter)),
             &Date.new!(&1.year, 3 * Date.quarter_of_year(&1) - 2, 1)},
            {expr(start_of(d, :year)), &Date.new!(&1.year, 1, 1)}
          ] do
        assert eval([d: days], expression) == map.(expected), inspect(expression)
      end
    end

    test "timestamps count in their own zone" do
      columns = [at: [~U[2026-01-01 03:30:15.250000Z], nil]]
      assert eval(columns, expr(year(at))) == [2026, nil]

      zoned = expr(convert_time_zone(at, "America/New_York"))
      assert eval(columns, Expr.year(zoned)) == [2025, nil]
      assert eval(columns, Expr.hour(zoned)) == [22, nil]
      assert eval(columns, expr(minute(at) * 100 + second(at))) == [3015, nil]
      assert eval([t: [~T[23:59:58]]], expr(hour(t))) == [23]
      assert eval([at: [~N[1969-12-31 23:59:59]]], expr(second(at))) == [59]
    end

    test "time_bucket rounds down in local time" do
      at = ~U[2026-01-01 03:52:15.250000Z]
      columns = [at: [at, nil, ~U[1969-12-31 23:59:59.999999Z]]]

      assert eval(columns, expr(time_bucket(at, 15, :minute))) ==
               [~U[2026-01-01 03:45:00.000000Z], nil, ~U[1969-12-31 23:45:00.000000Z]]

      # India is 5:30 ahead, so its hours start at half past in UTC.
      kolkata = expr(time_bucket(convert_time_zone(at, "Asia/Kolkata"), 1, :hour))

      assert eval(columns, Expr.convert_time_zone(kolkata, "UTC")) ==
               [~U[2026-01-01 03:30:00.000000Z], nil, ~U[1969-12-31 23:30:00.000000Z]]

      assert_raise ArgumentError, ~r/divide a day/, fn -> Expr.time_bucket(expr(at), 7, :hour) end
    end

    test "time_bucket follows the clocks of each zone" do
      # The hours around both changes of New York, one long before 1970, and nulls.
      days = [~U[2026-03-08 00:00:00Z], ~U[2026-11-01 00:00:00Z], ~U[1918-03-31 00:00:00Z]]
      instants = for day <- days, step <- 0..60, do: DateTime.add(day, step * 1234, :second)
      columns = [at: Enum.shuffle([nil | instants])]

      for zone <- ["UTC", "America/New_York", "Australia/Lord_Howe", "+05:45"],
          {size, unit} <- [{1, :minute}, {30, :minute}, {1, :hour}, {6, :hour}] do
        zoned = Expr.convert_time_zone(Expr.col(:at), zone)
        table = Array.from_columns!(columns)
        buckets = Array.evaluate!(table, Expr.time_bucket(zoned, size, unit))
        assert Array.dtype(buckets) == {:nullable, {:timestamp, :us, zone}}

        local = Array.evaluate!(table, Expr.replace_time_zone(zoned, nil))
        step = size * %{minute: 60_000_000, hour: 3_600_000_000}[unit]
        [at, local] = for array <- [table[:at], local], do: Array.to_list!(array, structs: false)

        assert Array.to_list!(buckets, structs: false) ==
                 Enum.zip_with(at, local, &(&1 && &1 - Integer.mod(&2, step)))
      end
    end

    test "time_bucket of a zone needs a time that the calendar has" do
      last = 253_402_207_200
      first = -377_705_023_201

      bucket = fn seconds, zone ->
        [at: seconds]
        |> Array.from_columns!(schema: [at: {:nullable, {:timestamp, :seconds, zone}}])
        |> Array.evaluate!(expr(time_bucket(at, 1, :hour)))
        |> Array.to_list(structs: false)
      end

      for zone <- ["UTC", "Etc/UTC"] do
        assert bucket.([last, nil, first], zone) == {:ok, [last, nil, first - 3599]}
        assert {:error, %Error{}} = bucket.([nil, last + 1], zone)
        assert {:error, %Error{}} = bucket.([first - 1, 0], zone)
      end

      # The local time has to fit as well.
      assert {:error, %Error{}} = bucket.([last], "Asia/Kolkata")
      assert {:ok, [_]} = bucket.([last - 19_800], "Asia/Kolkata")
      assert {:error, %Error{}} = bucket.([first], "America/New_York")
      # Without a zone, a timestamp is only a count.
      assert bucket.([last + 3601], nil) == {:ok, [last + 3600]}
    end

    test "change_time_unit keeps the type and rounds to the past" do
      table = Array.from_columns!(at: [~U[1969-12-31 23:59:59.999999Z]])
      seconds = Array.evaluate!(table, expr(change_time_unit(at, :seconds)))
      assert Array.dtype(seconds) == {:timestamp, :seconds, "UTC"}
      assert Array.to_list!(seconds, structs: false) == [-1]
      same = Array.evaluate!(table, expr(change_time_unit(at, :us)))
      assert Array.dtype(same) == {:timestamp, :us, "UTC"}
    end

    test "a wrong type is an error" do
      table = Array.from_columns!(n: [1], d: [~D[2026-01-01]])

      for expression <- [
            expr(year(n)),
            expr(hour(d)),
            expr(time_bucket(d, 1, :hour)),
            expr(upper(n))
          ] do
        assert {:error, %Error{code: :type_mismatch}} = Array.evaluate(table, expression)
      end
    end
  end

  describe "numbers" do
    test "round like Elixir" do
      :rand.seed(:exsss, {4, 5, 6})
      special = [nil, 2.675, 1.115, 0.125, -0.125, 2.5, -2.5, 1.0e300, 0.0]
      values = special ++ for(_ <- 1..5_000, do: (:rand.uniform() - 0.5) * 10 ** :rand.uniform(9))
      values = values ++ for(_ <- 1..5_000, do: Float.round(:rand.uniform() * 100, 3) + 0.0005)

      for digits <- [1, 2, 3, 6] do
        assert eval([x: values], expr(round(x, ^digits))) ==
                 Enum.map(values, &(&1 && Float.round(&1, digits)))
      end

      assert eval([x: values], expr(floor(x))) == Enum.map(values, &(&1 && Float.floor(&1)))
      assert eval([x: values], expr(ceil(x))) == Enum.map(values, &(&1 && Float.ceil(&1)))
      assert eval([x: [2.5, -0.5, :nan]], expr(round(x))) == [3.0, -1.0, :nan]
      assert eval([n: [1, -2]], expr(round(n))) == [1, -2]
    end

    test "abs and rem" do
      assert eval([n: [-3, 3, nil, 0]], expr(abs(n))) == [3, 3, nil, 0]
      assert eval([x: [-1.5, nil]], expr(abs(x))) == [1.5, nil]
      assert eval([n: [255, 0]], expr(abs(n)), schema: [n: :u8]) == [255, 0]
      low = Array.from_columns!([n: [-128]], schema: [n: :i8])

      assert {:error, %Error{code: :overflow}} =
               low |> Array.evaluate!(expr(abs(n))) |> Array.to_list()

      assert eval([n: [-7, 7, nil]], expr(rem(n, 3))) == [-1, 1, nil]
      assert eval([n: [7, 7]], expr(rem(20, n))) == [6, 6]
      table = Array.from_columns!(n: [1], z: [0])

      assert {:error, %Error{code: :division_by_zero}} =
               table |> Array.evaluate!(expr(rem(n, z))) |> Array.to_list()

      # A null row divides by nothing.
      assert eval([n: [nil, 4], z: [0, 3]], expr(rem(n, z))) == [nil, 1]
    end

    test "if_else takes two plain values" do
      columns = [n: [1, 5, nil]]
      assert eval(columns, expr(if_else(n > 3, 1, 0))) == [0, 1, 0]
      assert eval(columns, expr(if_else(n > 3, 1, 0.5))) == [0.5, 1.0, 0.5]
      assert eval(columns, expr(if_else(n > 3, "high", nil))) == [nil, "high", nil]
      assert eval(columns, expr(if_else(n > 3, n, nil))) == [nil, 5, nil]
      assert_raise ArgumentError, ~r/same type/, fn -> expr(if_else(n > 3, "a", 1)) end
    end
  end

  describe "text" do
    test "upper, trim and joins" do
      columns = [a: [" Straße ", "x", nil], b: ["é", nil, "z"]]
      assert eval(columns, expr(upper(a))) == [" STRASSE ", "X", nil]
      assert eval(columns, expr(trim(a))) == ["Straße", "x", nil]
      long = String.duplicate("y", 30)

      assert eval(columns, expr("<" <> a <> "|" <> b <> ^long)) == [
               "< Straße |é" <> long,
               nil,
               nil
             ]

      assert eval([a: ["x"]], Expr.concat([Expr.col(:a), "-", Expr.col(:a)])) == ["x-x"]
    end

    test "regular expressions" do
      columns = [s: ["error 42", "Error", "fine", nil]]
      assert eval(columns, expr(s =~ ~r/^error/i)) == [true, true, false, nil]
      assert eval(columns, expr(s =~ "[0-9]{2}$")) == [true, false, false, nil]
      table = Array.from_columns!(columns)
      bad = Expr.matches(Expr.col(:s), "(")
      assert {:error, %Error{code: :invalid_expression}} = Array.evaluate(table, bad)
    end
  end

  test "functions print, travel as portable maps and work in filters over files" do
    table =
      Array.from_columns!(
        at: [~U[2026-02-03 04:05:06Z], ~U[2025-02-03 04:05:06Z]],
        s: ["a", "b"],
        n: [1, 2]
      )

    bytes = Array.to_binary!(table)

    Vortex.with_file!({:binary, bytes}, fn file ->
      for expression <- [
            expr(year(at) == 2026),
            expr(start_of(at, :month) == ^~D[2026-02-01]),
            expr(time_bucket(at, 1, :hour) == ^~U[2026-02-03 04:00:00Z]),
            expr(change_time_unit(at, :ms) > ^~U[2026-01-01 00:00:00Z]),
            expr(upper(s) == "A"),
            expr(s =~ ~r/A/i),
            expr(s <> "!" == "a!"),
            expr(rem(n, 2) == 1),
            expr(abs(n) == 1),
            expr(round(n / 1, 2) == 1)
          ] do
        assert Vortex.count!(Vortex.filter(file, expression)) == 1, inspect(expression)
        portable = expression |> Expr.to_portable() |> Jason.encode!() |> Jason.decode!()
        assert {:ok, ^expression} = Expr.from_portable(portable)
      end
    end)

    assert inspect(expr(round(x, 2))) == ~s|#Vortex.Expr<round_to(col("x"), 2)>|
    assert inspect(expr(time_bucket(x, 1, :minute))) =~ "60, :second"
    assert inspect(expr(a <> "b")) == ~s|#Vortex.Expr<concat([col("a"), "b"])>|
  end

  test "to_upstream takes a schema, and refuses functions of this library" do
    schema = [{"n", :i64}, {"x", :f64}]
    assert {:ok, bytes} = Expr.to_upstream(expr(n > 1), schema)
    assert {:ok, ^bytes} = Expr.to_upstream(expr(n > 1), {:struct, schema})
    assert {:error, %Error{}} = Expr.to_upstream(expr(round(x)), schema)
  end

  test "a date written as text says how to write it" do
    table = Array.from_columns!(at: [~U[2026-02-03 04:05:06Z]], d: [~D[2026-02-03]])
    assert {:error, %Error{message: message}} = Array.evaluate(table, expr(at > "2026-01-01"))
    assert message =~ "~U[2026"
    assert {:error, %Error{message: message}} = Array.evaluate(table, expr(d > "2026-01-01"))
    assert message =~ "~D[2026"
  end
end
