defmodule Vortex.RuntimeConfig do
  @moduledoc false

  # Read once, when the native library is loaded. See `Vortex.Runtime`.

  @doc false
  def load_data do
    {limit!(:worker_threads, nil, 1, 256), limit!(:max_queued_jobs, 1024, 0, 65_536)}
  end

  defp limit!(key, default, min, max) do
    case Application.get_env(:vortex, key, default) do
      ^default ->
        default

      value when is_integer(value) and value in min..max//1 ->
        value

      value ->
        raise ArgumentError,
              "config :vortex, #{key}: expected an integer from #{min} to #{max}, " <>
                "got: #{inspect(value)}"
    end
  end
end
