ExUnit.start()

Code.require_file("../examples/consumer/e7.exs", __DIR__)
Code.require_file("support/barrier.exs", __DIR__)
Code.require_file("support/provider.exs", __DIR__)
Code.require_file("support/fidelity.exs", __DIR__)

interop = if System.get_env("VORTEX_PYTHON"), do: [], else: [:interop]
ExUnit.configure(exclude: [:s3, :r2, :stress, :compat] ++ interop)
# A debug build with few cores, as in CI, needs more than the usual minute for some tests while
# others run. A test that hangs still fails.
ExUnit.configure(timeout: 300_000)
# On a busy machine it can take longer than the usual 100 ms until a process runs.
ExUnit.configure(assert_receive_timeout: 5_000)
