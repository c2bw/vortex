defmodule Vortex.Test.Barrier do
  @moduledoc false
  alias Vortex.Native

  def arm(stage), do: {:ok, :ok} = Native.test_barrier_arm(stage, self())

  def await(stage, timeout \\ 5_000) do
    receive do
      {:vortex_barrier, ^stage, gate} -> gate
    after
      timeout -> raise "barrier #{stage} not reached"
    end
  end

  def release(gate), do: :ok = Native.test_barrier_release(gate)
  def reset, do: {:ok, :ok} = Native.test_barrier_reset()
end
