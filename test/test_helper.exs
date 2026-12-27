ExUnit.start()

Code.require_file("../examples/consumer/e7.exs", __DIR__)
Code.require_file("support/barrier.exs", __DIR__)
Code.require_file("support/provider.exs", __DIR__)
Code.require_file("support/fidelity.exs", __DIR__)

interop = if System.get_env("VORTEX_PYTHON"), do: [], else: [:interop]
ExUnit.configure(exclude: [:s3, :r2, :stress, :compat] ++ interop)
