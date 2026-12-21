defmodule Vortex.Test.Provider do
  @moduledoc false

  alias Vortex.{Array, Storage}
  alias VortexExample.E7

  def e7(client, key, dir, route) do
    path = E7.fixture!(dir)

    {:ok, _} =
      Vortex.with_file!(path, fn file ->
        event_batches = file |> Vortex.scan() |> Vortex.stream!(batch_size: 8192)
        Storage.write_stream(client, key, event_batches, schema: file.dtype)
      end)

    results =
      E7.each_route(path, [{route, Storage.object(client, key)}], fn _, file ->
        E7.run_file(file)
      end)

    expected = Keyword.fetch!(results, :local)

    for {name, result} <- results do
      E7.check!(name, "provider comparison", result)
      ^expected = result
    end

    expected
  end

  def large_batches(rows \\ 96) do
    seed = :rand.seed_s(:exsss, {34, 21, 97})

    {payloads, _} =
      Enum.map_reduce(1..rows, seed, fn _, state -> :rand.bytes_s(128 * 1024, state) end)

    schema = [{"payload", :binary}]

    batches =
      payloads
      |> Stream.chunk_every(8)
      |> Stream.map(&Array.from_columns!([{"payload", &1}], schema: schema))

    {payloads, batches, schema}
  end

  def digest(payloads), do: Base.encode16(:crypto.hash(:sha256, payloads), case: :lower)

  def signal(name) do
    System.fetch_env!("VORTEX_PROVIDER_SIGNALS") |> Path.join(name)
  end

  def await_signal(name), do: await(fn -> File.exists?(signal(name)) end)

  def await(fun), do: await(fun, System.monotonic_time(:millisecond) + 10_000)

  defp await(fun, deadline) do
    cond do
      fun.() ->
        true

      System.monotonic_time(:millisecond) >= deadline ->
        false

      true ->
        Process.sleep(10)
        await(fun, deadline)
    end
  end
end
