Code.require_file("../support/damage.exs", __DIR__)

defmodule Vortex.DamageTest do
  use ExUnit.Case, async: true

  alias Vortex.Test.Damage

  test "every reader answers for damaged files" do
    # Other tests keep the engine busy, so a small machine may need more than the 3 seconds.
    assert {count, []} = Damage.run(Damage.inputs(), seconds: 3, at_least: 11)
    assert count > 10
  end

  @tag :stress
  @tag timeout: 300_000
  test "every reader answers for damaged files, for a minute" do
    inputs = Damage.inputs()

    results =
      1..4
      |> Enum.map(fn _ -> Task.async(fn -> Damage.run(inputs, seconds: 60) end) end)
      |> Task.await_many(200_000)

    IO.puts("damaged files: #{results |> Enum.map(&elem(&1, 0)) |> Enum.sum()}")
    assert Enum.flat_map(results, &elem(&1, 1)) == []
  end
end
