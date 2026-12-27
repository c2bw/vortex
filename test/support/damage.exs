defmodule Vortex.Test.Damage do
  @moduledoc false
  # Feeds damaged files to every reader. A reader may accept or refuse them, but must answer:
  # `run/2` returns what else happened, as `{reader, outcome, mutation}`. It goes on for some
  # seconds, and longer if by then there were not `at_least` so many files.

  require Vortex
  alias Vortex.{Array, Error}

  def inputs do
    table =
      Array.from_columns!(
        [
          id: 1..3000,
          name: Enum.map(1..3000, &if(rem(&1, 7) > 0, do: "name-of-some-length-#{rem(&1, 50)}")),
          ms: Enum.map(1..3000, &(&1 / 8)),
          day: Enum.map(1..3000, &Date.add(~D[2026-01-01], div(&1, 100))),
          tags: Enum.map(1..3000, &List.duplicate("t", rem(&1, 3))),
          user: Enum.map(1..3000, &%{id: &1, ok: rem(&1, 2) == 0}),
          price: Enum.map(1..3000, &Decimal.new(1, &1, -2))
        ],
        []
      )

    file = &Array.to_binary!(table, [metadata: [note: "text"]] ++ &1)

    folder =
      Path.join(System.tmp_dir!(), "vortex-damage-#{Base.encode16(:crypto.strong_rand_bytes(6))}")

    File.mkdir_p!(folder)
    arrow = Path.join(folder, "table.arrow")
    :ok = Vortex.Arrow.write_ipc_file(arrow, table)
    arrow_file = File.read!(arrow)
    File.rm_rf!(folder)

    [
      vortex: file.([]),
      vortex: file.(compression: :compact),
      vortex: file.(compression: :none, chunk_rows: 500),
      arrow_stream: table |> Vortex.Arrow.to_ipc_stream!() |> Enum.join(),
      arrow_file: arrow_file,
      vortex_ipc: table |> Vortex.IPC.to_stream!() |> Enum.join()
    ]
  end

  def run(inputs, opts) do
    seconds = Keyword.fetch!(opts, :seconds)
    least = Keyword.get(opts, :at_least, 0)
    stop = System.monotonic_time(:millisecond) + round(seconds * 1000)
    :rand.seed(:exsss, :rand.uniform(1_000_000_000))
    loop(inputs, {stop, least}, 0, [])
  end

  defp loop(inputs, {stop, least} = until, count, odd) do
    if count >= least and System.monotonic_time(:millisecond) >= stop do
      {count, Enum.reverse(odd)}
    else
      {kind, bytes} = Enum.random(inputs)
      {mutation, damaged} = mutate(bytes)

      found =
        for {reader, fun} <- readers(kind),
            outcome = attempt(fun, damaged),
            outcome not in [:ok, :refused],
            do: {reader, outcome, mutation}

      loop(inputs, until, count + 1, found ++ odd)
    end
  end

  # Most of what decides how a file is read sits at its end, so half of the damage goes there.
  defp mutate(bytes) do
    size = byte_size(bytes)
    near_end = max(size - 4096, 0)

    at =
      if :rand.uniform(2) == 1,
        do: near_end + :rand.uniform(size - near_end) - 1,
        else: :rand.uniform(size) - 1

    left = size - at

    case :rand.uniform(6) do
      1 ->
        {{:truncate, at}, binary_part(bytes, 0, at)}

      2 ->
        {{:drop, at}, binary_part(bytes, at, left)}

      3 ->
        {{:flip, at},
         patch(
           bytes,
           at,
           <<Bitwise.bxor(:binary.at(bytes, at), Bitwise.bsl(1, :rand.uniform(8) - 1))>>
         )}

      4 ->
        {{:ones, at},
         patch(bytes, at, :binary.copy(<<255>>, min(left, Enum.random([1, 2, 4, 8]))))}

      5 ->
        {{:zeros, at},
         patch(bytes, at, :binary.copy(<<0>>, min(left, Enum.random([1, 4, 16, 64]))))}

      6 ->
        {{:noise, at}, patch(bytes, at, :crypto.strong_rand_bytes(min(left, 8)))}
    end
  end

  defp patch(bytes, at, new) do
    size = byte_size(new)
    <<before::binary-size(^at), _::binary-size(^size), rest::binary>> = bytes
    before <> new <> rest
  end

  defp attempt(fun, bytes) do
    case fun.(bytes) do
      {:error, %Error{code: :timeout}} -> :timeout
      {:error, %Error{}} -> :refused
      _ -> :ok
    end
  rescue
    error in Error -> if(error.code == :timeout, do: :timeout, else: :refused)
    error -> {:raised, error.__struct__, Exception.message(error) |> String.slice(0, 200)}
  end

  defp readers(:vortex) do
    with_file = fn fun ->
      fn bytes ->
        with {:ok, file} <- Vortex.open({:binary, bytes}, timeout: 10_000) do
          try do
            fun.(file)
          after
            Vortex.close(file)
          end
        end
      end
    end

    [
      rows:
        with_file.(fn file ->
          with {:ok, data} <- Vortex.read(file, timeout: 10_000), do: Array.to_rows(data)
        end),
      filter:
        with_file.(
          &Vortex.count(
            Vortex.filter(&1, Vortex.expr(id > 1500 and name == "name-of-some-length-3")),
            timeout: 10_000
          )
        ),
      group:
        with_file.(
          &Vortex.group_by(&1, :name, [n: :count, last: {:last, :price}], timeout: 10_000)
        ),
      extreme: with_file.(&Vortex.max(&1, :ms, timeout: 10_000)),
      stream:
        with_file.(
          &Enum.each(Vortex.stream!(&1, batch_size: 700), fn batch -> Array.to_columns!(batch) end)
        ),
      take: with_file.(&Vortex.take(&1, [0, 2999, 1500], timeout: 10_000)),
      layout: with_file.(&Vortex.layout/1),
      metadata: with_file.(&Vortex.metadata/1)
    ]
  end

  defp readers(:arrow_stream), do: [arrow_stream: &rows(Vortex.Arrow.from_ipc_stream([&1]))]
  defp readers(:vortex_ipc), do: [vortex_ipc: &rows(Vortex.IPC.from_stream([&1]))]

  defp readers(:arrow_file) do
    [
      arrow_file: fn bytes ->
        path =
          Path.join(
            System.tmp_dir!(),
            "vortex-damage-#{System.unique_integer([:positive])}.arrow"
          )

        File.write!(path, bytes)

        try do
          rows(Vortex.Arrow.read_ipc_file(path))
        after
          File.rm(path)
        end
      end
    ]
  end

  defp rows({:ok, array}), do: Array.to_rows(array)
  defp rows(error), do: error
end
