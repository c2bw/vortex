defmodule Vortex.FoundationTest do
  use ExUnit.Case, async: false

  alias Vortex.Native

  @fixtures Path.expand("../fixtures", __DIR__)

  test "A1/A5 projected native resource survives its original process" do
    parent = self()

    {pid, monitor} =
      spawn_monitor(fn ->
        started = System.monotonic_time()
        {:ok, job} = Native.reference_submit(fixture("reference"), self(), nil, 5_000)

        receive do
          {:vortex_reply, ^job, {:ok, array}} ->
            elapsed = System.monotonic_time() - started
            send(parent, {:array, array, elapsed})
        end
      end)

    assert_receive {:array, array, elapsed}, 5_000
    assert_receive {:DOWN, ^monitor, :process, ^pid, :normal}, 5_000
    assert Native.reference_ids(array) == {:ok, [2, 4]}

    if System.get_env("VORTEX_MEASURE"),
      do:
        IO.inspect(System.convert_time_unit(elapsed, :native, :microsecond),
          label: "first BEAM scan in us"
        )
  end

  test "A3/A4 cancel while a range read is pending and regain admission" do
    {:ok, job} = Native.reference_submit(fixture("gated"), self(), self(), 5_000)
    assert_receive :vortex_read_started, 5_000

    {:ok, other} = Native.reference_submit(fixture("reference"), self(), nil, 5_000)
    assert_receive {:vortex_reply, ^other, {:ok, array}}, 5_000
    assert Native.reference_ids(array) == {:ok, [2, 4]}

    assert Native.job_cancel(job) == :ok
    assert_receive {:vortex_reply, ^job, {:error, :cancelled}}, 5_000
    assert Native.active_jobs() == {:ok, 0}
    refute_receive {:vortex_reply, ^job, _}
  end

  test "A4 owner exit cancels a pending native read" do
    {owner, monitor} = spawn_monitor(fn -> Process.sleep(:infinity) end)
    {:ok, job} = Native.reference_submit(fixture("gated"), owner, self(), 5_000)
    assert_receive :vortex_read_started, 5_000

    Process.exit(owner, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^owner, :killed}
    assert_receive {:vortex_reply, ^job, {:error, :cancelled}}, 5_000
    assert Native.active_jobs() == {:ok, 0}
  end

  test "A4 bad input returns a sanitized error" do
    {:ok, job} = Native.reference_submit(__ENV__.file, self(), nil, 5_000)
    assert_receive {:vortex_reply, ^job, {:error, :invalid_format}}, 5_000
  end

  defp fixture(name), do: Path.join(@fixtures, name <> ".vortex")
end
