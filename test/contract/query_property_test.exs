defmodule Vortex.QueryPropertyTest do
  use ExUnit.Case, async: true

  alias Vortex.Array
  import Vortex.Expr

  test "C2 seeded query cases agree with a row evaluator" do
    :rand.seed(:exsss, {26, 12, 20})
    schema = [{"id", :u64}, {"status", {:nullable, :u16}}, {"payload", :utf8}]

    rows =
      Enum.map(0..255, fn id ->
        status = if :rand.uniform(6) == 1, do: nil, else: 100 + :rand.uniform(500)
        %{"id" => id, "status" => status, "payload" => "payload-#{id}"}
      end)

    bytes = rows |> Array.from_rows!(schema: schema) |> Array.to_binary!()

    Vortex.with_file!({:binary, bytes}, fn file ->
      for _ <- 1..16 do
        start = :rand.uniform(300) - 1
        length = :rand.uniform(100) - 1
        limit = :rand.uniform(50) - 1
        threshold = 200 + :rand.uniform(400)

        expected =
          rows
          |> Enum.slice(start, length)
          |> Enum.filter(fn row ->
            status = row["status"]
            not is_nil(status) and status >= threshold
          end)
          |> Enum.take(limit)
          |> Enum.map(& &1["id"])

        plan =
          file
          |> Vortex.scan()
          |> Vortex.limit(limit)
          |> Vortex.filter(gte(col("status"), lit(threshold, :u16)))
          |> Vortex.select([alias_as(col("id"), "row_id")])
          |> Vortex.row_range(start, length)

        assert Array.to_columns!(Vortex.collect!(plan)) == %{"row_id" => expected}
      end
    end)
  end
end
