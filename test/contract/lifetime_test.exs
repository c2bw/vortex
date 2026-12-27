defmodule Vortex.LifetimeTest do
  use ExUnit.Case, async: true

  @moduletag :tmp_dir
  @moduletag timeout: 180_000

  # Each runs in a VM of its own, see `Vortex.Test.Lifetime`.
  for {name, scenario} <- [
        {"slices and columns outlive their tables, and tables their columns",
         :parents_and_children},
        {"results and cursors outlive a closed file", :closed_files},
        {"a producer that dies leaves no file and no writer", :dead_producer},
        {"a dataset scan ends with its consumer", :dead_consumers},
        {"binaries keep the native memory that they share", :shared_binaries},
        {"files and arrays survive a restart of the application", :restarts},
        {"more callers than slots, half of them killed", :saturation},
        {"cursors are cancelled at any moment", :cancellations},
        {"a storage client is closed while it is read", :closed_clients}
      ] do
    test name, %{tmp_dir: dir} do
      run(unquote(scenario), dir)
    end
  end

  @tag skip: if(:os.type() != {:unix, :linux}, do: "reads /proc")
  test "free memory goes back to the system when there is no work", %{tmp_dir: dir} do
    {busy, idle} = run(:idle_memory, dir)
    assert busy > 0 or idle == 0
    # The table that the scenario holds takes about 5 MiB. Before the threads gave up their
    # memory, 100 MiB and more stayed on a machine with many cores.
    assert idle < 64, "#{round(idle)} of #{round(busy)} MiB stayed"
  end

  # A VM with one scheduler, which is therefore the thread that loaded the library.
  test "slow calls on the scheduler that loaded the library", %{tmp_dir: dir} do
    assert run(:slow_calls, dir, [~c"+S", ~c"1:1"]) == :ok
  end

  defp run(scenario, dir, args \\ []) do
    paths = args ++ Enum.flat_map(:code.get_path(), &[~c"-pa", &1])
    {:ok, peer, _node} = :peer.start_link(%{connection: :standard_io, args: paths})

    try do
      {:ok, _} = :peer.call(peer, :application, :ensure_all_started, [:ex_unit], 60_000)
      {:ok, _} = :peer.call(peer, :application, :ensure_all_started, [:vortex], 60_000)

      for file <- ["../../examples/consumer/range_server.exs", "../support/lifetime.exs"],
          do: :peer.call(peer, Code, :require_file, [Path.expand(file, __DIR__)], 60_000)

      :peer.call(peer, Vortex.Test.Lifetime, scenario, [dir], 170_000)
    after
      :peer.stop(peer)
    end
  end
end
