defmodule Vortex.FaultTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error, Native, Runtime, Session}

  @fixture Path.expand("../fixtures/reference.vortex", __DIR__)

  setup do
    Native.test_fault_reset()
    on_exit(fn -> Native.test_fault_reset() end)
    :ok
  end

  test "K3 isolated BEAM rejects corrupt Vortex, Arrow IPC and Vortex IPC inputs without crashing" do
    paths = Enum.flat_map(:code.get_path(), &["-pa", to_string(&1)])
    valid_bytes = File.read!(@fixture)

    # Flip bytes in header, middle and footer of a real file, plus truncated/garbage frames.
    body = """
    {:ok, _} = Application.ensure_all_started(:vortex)
    valid = File.read!(#{inspect(@fixture)})
    size = byte_size(valid)

    corrupt_open = [
      <<>>,
      <<0, 0, 0, 0>>,
      "VTXF" <> :binary.copy(<<0>>, 12),
      binary_part(valid, 0, div(size, 2)),
      binary_part(valid, 0, size - 4) <> <<0xFF, 0xFF, 0xFF, 0xFF>>,
      binary_part(valid, 0, size - 8) <> "BADMAGIC"
    ]

    for bytes <- corrupt_open do
      case Vortex.open({:binary, bytes}) do
        {:error, %Vortex.Error{code: code}} when code in [:invalid_format, :unsupported_encoding, :io] -> :ok
        other -> raise "unexpected vortex open result: \#{inspect(other)}"
      end
    end

    # Corrupted payload/header byte must never crash the VM on open or read.
    flipped = <<Bitwise.bxor(:binary.at(valid, 0), 0xFF)>> <> binary_part(valid, 1, size - 1)
    case Vortex.open({:binary, flipped}) do
      {:ok, f} ->
        _ = Vortex.read(f)
        Vortex.close(f)
      {:error, %Vortex.Error{}} -> :ok
    end

    corrupt_arrow = [
      <<0xFF, 0xFF, 0xFF, 0xFF, 0x7F, 0xFF, 0xFF, 0xFF>>,
      <<1, 2, 3, 4, 5>>,
      "ARROW1" <> :binary.copy(<<0>>, 20)
    ]

    for bytes <- corrupt_arrow do
      case Vortex.Arrow.from_ipc_stream(bytes) do
        {:error, %Vortex.Error{code: code}} when code in [:invalid_format, :resource_limit] -> :ok
        other -> raise "unexpected arrow result: \#{inspect(other)}"
      end
    end

    corrupt_vipc = [
      <<0xFF, 0xFF, 0xFF, 0xFF>>,
      <<16, 0, 0, 0>> <> :binary.copy(<<0xAA>>, 16),
      <<1, 2, 3>>
    ]

    for bytes <- corrupt_vipc do
      case Vortex.IPC.from_stream(bytes) do
        {:error, %Vortex.Error{code: code}} when code in [:invalid_format, :resource_limit] -> :ok
        other -> raise "unexpected vortex ipc result: \#{inspect(other)}"
      end
    end

    0 = Vortex.Runtime.stats().active_jobs
    IO.puts("isolated-malformed-ok")
    """

    assert byte_size(valid_bytes) > 16

    assert {output, 0} =
             System.cmd("elixir", ["--erl", "+S 2:2" | paths] ++ ["-e", body],
               stderr_to_stdout: true
             )

    assert output =~ "isolated-malformed-ok"
  end

  test "K3 injected executor panic and executor unavailability return :internal without leaking slots" do
    {:ok, session} = Session.new(max_active_jobs: 2)
    on_exit(fn -> Session.close(session) end)

    # 1. Task panic inside Tokio is caught by catch_unwind, returns :internal, releases permit.
    {:ok, :ok} = Native.test_fault_arm(:task_panic)
    assert {:error, %Error{code: :internal}} = Vortex.open(@fixture, session: session)
    assert Runtime.stats().active_jobs == 0
    assert {:ok, %{session: %{active_jobs: 0}}} = Session.metrics(session)

    # Subsequent calls succeed normally after a caught panic.
    assert {:ok, file} = Vortex.open(@fixture, session: session)
    assert {:ok, arr} = Vortex.read(file)
    assert Array.length(arr) == 4

    # 2. Executor unavailable returns :internal and releases session admission slot.
    {:ok, :ok} = Native.test_fault_arm(:executor_unavailable)
    assert {:error, %Error{code: :internal}} = Vortex.read(file)
    assert Runtime.stats().active_jobs == 0
    assert {:ok, %{session: %{active_jobs: 0}}} = Session.metrics(session)

    # Still healthy afterwards.
    assert {:ok, arr2} = Vortex.read(file)
    assert Array.length(arr2) == 4
    :ok = Vortex.close(file)
  end

  test "K3 isolated BEAM shuts down cleanly while a native scan is parked" do
    paths = Enum.flat_map(:code.get_path(), &["-pa", to_string(&1)])

    body = """
    {:ok, _} = Application.ensure_all_started(:vortex)
    file = Vortex.open!(#{inspect(@fixture)})
    {:ok, :ok} = Vortex.Native.test_barrier_arm(:first_poll, self())
    spawn(fn -> Vortex.read(file) end)
    receive do
      {:vortex_barrier, :first_poll, _gate} ->
        IO.puts("parked-before-shutdown")
        System.stop(0)
    after
      3_000 -> System.halt(2)
    end
    Process.sleep(:infinity)
    """

    assert {output, 0} =
             System.cmd("elixir", ["--erl", "+S 2:2" | paths] ++ ["-e", body],
               stderr_to_stdout: true
             )

    assert output =~ "parked-before-shutdown"
  end
end
