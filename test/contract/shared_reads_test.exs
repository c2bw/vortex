defmodule Vortex.SharedReadsTest do
  # The queries on one open file share the readers of its dictionaries and zone maps.
  use ExUnit.Case, async: true

  import Vortex.Expr
  alias Vortex.{Array, Error}

  @rows 60_000

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    hosts = for i <- 0..(@rows - 1), do: if(rem(i, 97) != 0, do: "host-#{rem(i * 7, 501)}")
    table = Array.from_columns!([{"id", Enum.to_list(0..(@rows - 1))}, {"host", hosts}])
    path = Path.join(dir, "hosts.vortex")
    :ok = Vortex.write(path, table)
    %{path: path, hosts: List.to_tuple(hosts)}
  end

  defp open(:path, path), do: Vortex.open!(path)
  defp open(:binary, path), do: Vortex.open!({:binary, File.read!(path)})

  for kind <- [:path, :binary] do
    test "many queries on one #{kind}, more than its readers last for", context do
      %{path: path, hosts: hosts} = context
      file = open(unquote(kind), path)
      # A reader that starts before and ends after they were replaced.
      {:ok, cursor} = Vortex.Scan.cursor(Vortex.scan(file), batch_size: 1_000)
      assert {:ok, first} = Vortex.Cursor.next(cursor)

      1..600
      |> Task.async_stream(
        fn n ->
          at = rem(n * 7_919, @rows)
          name = "host-#{rem(n, 501)}"
          one = file |> Vortex.select(["host"]) |> Vortex.row_range(at, 1) |> Vortex.collect!()
          assert Array.to_columns!(one) == %{"host" => [elem(hosts, at)]}

          range = at..min(at + 999, @rows - 1)

          assert file
                 |> Vortex.filter(eq(col("host"), lit(name, :utf8)))
                 |> Vortex.row_range(at, 1_000)
                 |> Vortex.count!() == Enum.count(range, &(elem(hosts, &1) == name))
        end,
        max_concurrency: 8,
        timeout: 60_000
      )
      |> Stream.run()

      rest = Stream.repeatedly(fn -> Vortex.Cursor.next(cursor) end)
      rest = for {:ok, batch} <- Enum.take_while(rest, &(&1 != :eof)), do: batch
      assert Enum.flat_map([first | rest], &Array.to_columns!(&1)["host"]) == Tuple.to_list(hosts)

      :ok = Vortex.close(file)
      assert {:error, %Error{code: :closed}} = Vortex.count(Vortex.filter(file, gt(col("id"), 1)))
    end
  end
end
