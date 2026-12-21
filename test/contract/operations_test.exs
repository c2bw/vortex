defmodule Vortex.OperationsTest do
  use ExUnit.Case, async: false

  @fixture Path.expand("../fixtures/reference.vortex", __DIR__)

  test "F3 reports sanitized operation events in native monotonic units" do
    id = {__MODULE__, make_ref()}
    events = [[:vortex, :open, :start], [:vortex, :open, :stop], [:vortex, :scan, :stop]]

    :ok = :telemetry.attach_many(id, events, &__MODULE__.receive_event/4, self())
    on_exit(fn -> :telemetry.detach(id) end)

    assert {:ok, _} = Vortex.read(@fixture)
    assert_received {[:vortex, :open, :start], %{system_time: time}, %{backend: :local}}
    assert is_integer(time)
    assert_received {[:vortex, :open, :stop], %{duration: duration}, %{backend: :local}}
    assert duration >= 0
    assert_received {[:vortex, :scan, :stop], %{duration: duration, rows: 4}, %{backend: :local}}
    assert duration >= 0
  end

  test "F3 malformed bytes return a typed error in a disposable BEAM" do
    paths = Enum.flat_map(:code.get_path(), &["-pa", to_string(&1)])

    body = ~S"""
    {:ok, _} = Application.ensure_all_started(:vortex)
    for bytes <- [<<>>, <<0, 0, 0, 0>>, "VXTR", <<255, 0, 0, 0, 0, 0, 0, 0>>] do
      {:error, %Vortex.Error{code: :invalid_format}} = Vortex.open({:binary, bytes})
    end
    IO.puts("vortex-malformed-ok")
    """

    assert {output, 0} =
             System.cmd("elixir", ["--erl", "+S 2:2" | paths] ++ ["-e", body],
               stderr_to_stdout: true
             )

    assert output =~ "vortex-malformed-ok"
  end

  test "session closure blocks new opens and preserves existing file leases" do
    {:ok, session} = Vortex.Session.new(timeout: 5_000)
    assert {:ok, file} = Vortex.open(@fixture, session: session)
    assert {:ok, %{scope: :runtime}} = Vortex.Session.metrics(session)
    assert :ok = Vortex.Session.close(session)
    assert {:error, %Vortex.Error{code: :closed}} = Vortex.open(@fixture, session: session)
    assert {:ok, array} = Vortex.read(file)
    assert Vortex.Array.length(array) == 4
    assert :ok = Vortex.close(file)
  end

  @tag :stress
  @tag timeout: 180_000
  test "M4 10,000 open/stream/halt cycles release all native requests" do
    start = System.monotonic_time()

    for _ <- 1..10_000 do
      Vortex.with_file!(@fixture, fn file ->
        [first] = file |> Vortex.scan() |> Vortex.stream!(batch_size: 1) |> Enum.take(1)
        assert Vortex.Array.length(first) == 1
      end)
    end

    assert {:ok, 0} = Vortex.Native.active_jobs()
    elapsed = System.convert_time_unit(System.monotonic_time() - start, :native, :millisecond)
    IO.puts("10,000 open, read and halt cycles in #{elapsed} ms")
  end

  def receive_event(name, measurements, metadata, caller),
    do: send(caller, {name, measurements, metadata})
end
