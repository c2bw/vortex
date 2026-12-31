defmodule Vortex.Window do
  @moduledoc false
  # Runs a function on many items at the same time and gives the results in order, like
  # `Task.async_stream/3`. That one starts another item whenever one ends, so a slow first item
  # leaves the results of all others waiting in memory. Here, at most twice as many items as may
  # run are started and not yet consumed.

  defstruct [:items, :fun, :most, :window, :widest, next: 0, started: 0, running: %{}, done: %{}]

  @doc """
  Returns a stream of results. The function runs in linked tasks, which stop with the caller or
  when the stream ends early. An exception in one is raised when the stream gets to its item.

  With `first`, only that many items start at once, and twice as many after each result, for a
  reader that may need few of them.
  """
  def stream(items, most, fun, first \\ nil) do
    Stream.resource(
      fn ->
        widest = if most == 1, do: 1, else: 2 * most
        window = min(first || widest, widest)
        %__MODULE__{items: items, fun: fun, most: most, window: window, widest: widest}
      end,
      &next/1,
      &stop/1
    )
    # `Stream.resource/3` cleans up with an old state when `next` raises, so this is outside.
    |> Stream.map(fn
      {:done, result} -> result
      {:raised, exception, stacktrace} -> reraise(exception, stacktrace)
      {:exit, reason} -> exit(reason)
    end)
  end

  defp next(%{done: done, next: next} = state) when is_map_key(done, next) do
    {result, done} = Map.pop!(done, next)
    window = min(2 * state.window, state.widest)
    {[result], %{state | done: done, next: next + 1, window: window}}
  end

  defp next(%{items: [item | items], running: running, started: started} = state)
       when map_size(running) < state.most and started - state.next < state.window do
    fun = state.fun

    task =
      Task.async(fn ->
        try do
          {:done, fun.(item)}
        rescue
          exception -> {:raised, exception, __STACKTRACE__}
        end
      end)

    running = Map.put(running, task.ref, {started, task.pid})
    next(%{state | items: items, running: running, started: started + 1})
  end

  defp next(%{items: [], running: running} = state) when running == %{}, do: {:halt, state}

  defp next(%{running: running} = state) do
    receive do
      {ref, result} when is_map_key(running, ref) ->
        Process.demonitor(ref, [:flush])
        finished(state, ref, result)

      {:DOWN, ref, :process, _pid, reason} when is_map_key(running, ref) ->
        finished(state, ref, {:exit, reason})
    end
  end

  defp finished(state, ref, result) do
    {{index, pid}, running} = Map.pop!(state.running, ref)
    unlink(pid)
    next(%{state | running: running, done: Map.put(state.done, index, result)})
  end

  # Leaves no exit message behind in a caller that traps exits.
  defp unlink(pid) do
    Process.unlink(pid)

    receive do
      {:EXIT, ^pid, _reason} -> :ok
    after
      0 -> :ok
    end
  end

  defp stop(%{running: running}) do
    for {_ref, {_index, pid}} <- running do
      unlink(pid)
      Process.exit(pid, :kill)
    end

    for {ref, _} <- running do
      receive do
        {:DOWN, ^ref, :process, _pid, _reason} -> :ok
      end

      # The result of a task that was done before it was stopped.
      receive do
        {^ref, _result} -> :ok
      after
        0 -> :ok
      end
    end
  end
end
