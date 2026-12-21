defmodule Vortex.Telemetry do
  @moduledoc """
  Emits low-cardinality telemetry events for Vortex operations.

  All durations and timestamps use native monotonic/system units; convert with
  `System.convert_time_unit(value, :native, :microsecond)`. Per-row operations
  are never instrumented.

  ## Redaction

  Event names, measurements and metadata never include file paths, object keys,
  endpoints, credentials, session tokens, query literals or row values. Metadata
  is restricted to low-cardinality atoms and places in the engine's own source.

  ## Events

    * `[:vortex, :open | :scan | :take | :write, :start]`
      * Measurements: `%{system_time: integer()}` (unit `:native`)
      * Metadata: `%{backend: :local | :binary | :http | :s3}`

    * `[:vortex, :open | :scan | :take | :write, :stop]`
      * Measurements: `%{duration: non_neg_integer()}` (unit `:native`), plus
        optional `:rows` (`:count`), `:estimated_bytes` (`:byte`), `:bytes_written` (`:byte`)
      * Metadata: `%{backend: :local | :binary | :http | :s3}`

    * `[:vortex, :open | :scan | :take | :write, :exception]`
      * Measurements: `%{duration: non_neg_integer()}` (unit `:native`)
      * Metadata: `%{backend: :local | :binary | :http | :s3, code: atom()}`

    * `[:vortex, :storage, :transfer]`
      * Measurements: `%{attempts: non_neg_integer(), bytes_transferred: non_neg_integer(), cache_hits: non_neg_integer()}`
        (units `:count`, `:byte`, `:count`)
      * Metadata: `%{backend: :http | :s3, operation: atom(), outcome: :ok | :error}`

    * `[:vortex, :runtime, :admission_rejected]`
      * Measurements: `%{count: 1}` (unit `:count`)
      * Metadata: `%{operation: atom(), scope: :session | :runtime}`

    * `[:vortex, :runtime, :cancelled]`
      * Measurements: `%{count: 1}` (unit `:count`)
      * Metadata: `%{operation: atom(), reason: :explicit | :timeout | :native}`

    * `[:vortex, :runtime, :panic]`: the native engine failed on something it did not expect,
      most likely damaged data. The call returns an `:internal` error.
      * Measurements: `%{count: 1}` (unit `:count`)
      * Metadata: `%{operation: atom(), location: String.t()}`, where `location` is a place in the
        source of the engine, such as `"vortex-array-0.97.0/src/array/mod.rs:10"`

    * `[:vortex, :writer, :outcome]`
      * Measurements: `%{duration: non_neg_integer()}` (unit `:native`), plus
        optional `:rows` (`:count`) and `:bytes_written` (`:byte`)
      * Metadata: `%{backend: :local | :s3, outcome: :committed | :aborted | :rolled_back | :commit_unknown | :failed, code: atom() | nil}`
  """

  alias Vortex.{Array, Error, Storage}

  @doc "Returns the catalog of telemetry events, measurement units and metadata keys."
  @spec events() :: [%{event: [atom()], measurements: %{atom() => atom()}, metadata: [atom()]}]
  def events do
    span_ops = [:open, :scan, :take, :write]

    spans =
      Enum.flat_map(span_ops, fn op ->
        [
          %{
            event: [:vortex, op, :start],
            measurements: %{system_time: :native},
            metadata: [:backend]
          },
          %{
            event: [:vortex, op, :stop],
            measurements: stop_units(op),
            metadata: [:backend]
          },
          %{
            event: [:vortex, op, :exception],
            measurements: %{duration: :native},
            metadata: [:backend, :code]
          }
        ]
      end)

    spans ++
      [
        %{
          event: [:vortex, :storage, :transfer],
          measurements: %{attempts: :count, bytes_transferred: :byte, cache_hits: :count},
          metadata: [:backend, :operation, :outcome]
        },
        %{
          event: [:vortex, :runtime, :admission_rejected],
          measurements: %{count: :count},
          metadata: [:operation, :scope]
        },
        %{
          event: [:vortex, :runtime, :cancelled],
          measurements: %{count: :count},
          metadata: [:operation, :reason]
        },
        %{
          event: [:vortex, :runtime, :panic],
          measurements: %{count: :count},
          metadata: [:operation, :location]
        },
        %{
          event: [:vortex, :writer, :outcome],
          measurements: %{duration: :native, rows: :count, bytes_written: :byte},
          metadata: [:backend, :outcome, :code]
        }
      ]
  end

  defp stop_units(:write), do: %{duration: :native, rows: :count, bytes_written: :byte}
  defp stop_units(:open), do: %{duration: :native}
  defp stop_units(_), do: %{duration: :native, rows: :count, estimated_bytes: :byte}

  @doc false
  def span(operation, backend, fun) do
    started = System.monotonic_time()
    metadata = %{backend: backend}

    :telemetry.execute(
      [:vortex, operation, :start],
      %{system_time: System.system_time()},
      metadata
    )

    try do
      result = fun.()
      duration = System.monotonic_time() - started

      case result do
        {:error, %Error{code: code}} ->
          :telemetry.execute(
            [:vortex, operation, :exception],
            %{duration: duration},
            Map.put(metadata, :code, code)
          )

        _ ->
          measurements = Map.put(measurements(result), :duration, duration)
          :telemetry.execute([:vortex, operation, :stop], measurements, metadata)
      end

      result
    rescue
      exception ->
        duration = System.monotonic_time() - started

        :telemetry.execute(
          [:vortex, operation, :exception],
          %{duration: duration},
          Map.put(metadata, :code, exception_code(exception))
        )

        reraise exception, __STACKTRACE__
    catch
      kind, reason ->
        duration = System.monotonic_time() - started

        :telemetry.execute(
          [:vortex, operation, :exception],
          %{duration: duration},
          Map.put(metadata, :code, :internal)
        )

        :erlang.raise(kind, reason, __STACKTRACE__)
    end
  end

  @doc false
  def with_storage(nil, _operation, fun), do: fun.()

  def with_storage(%Storage{} = client, operation, fun) do
    before = snapshot(client)

    try do
      result = fun.()
      outcome = if match?({:error, _}, result), do: :error, else: :ok
      emit_transfer(client, operation, before, outcome)
      result
    rescue
      exception ->
        emit_transfer(client, operation, before, :error)
        reraise exception, __STACKTRACE__
    catch
      kind, reason ->
        emit_transfer(client, operation, before, :error)
        :erlang.raise(kind, reason, __STACKTRACE__)
    end
  end

  @doc false
  def admission_rejected(operation, scope) when scope in [:session, :runtime] do
    :telemetry.execute(
      [:vortex, :runtime, :admission_rejected],
      %{count: 1},
      %{operation: operation, scope: scope}
    )
  end

  @doc false
  def cancelled(operation, reason) when reason in [:explicit, :timeout, :native] do
    :telemetry.execute(
      [:vortex, :runtime, :cancelled],
      %{count: 1},
      %{operation: operation, reason: reason}
    )
  end

  @doc false
  # Reports the panics behind an error. Under concurrent failures, one call may report those of
  # another, but each is reported once.
  def panics(operation) do
    for location <- Vortex.Native.take_panics() do
      :telemetry.execute(
        [:vortex, :runtime, :panic],
        %{count: 1},
        %{operation: operation, location: location}
      )
    end

    :ok
  end

  @doc false
  def writer_outcome(backend, started, result) do
    duration = System.monotonic_time() - started

    {measurements, metadata} =
      case result do
        {:ok, %{rows: rows, bytes: bytes}} ->
          {%{duration: duration, rows: rows, bytes_written: bytes},
           %{backend: backend, outcome: :committed, code: nil}}

        :aborted ->
          {%{duration: duration}, %{backend: backend, outcome: :aborted, code: nil}}

        {:error, %Error{code: :commit_unknown}} ->
          {%{duration: duration},
           %{backend: backend, outcome: :commit_unknown, code: :commit_unknown}}

        {:error, %Error{code: code, details: %{published: false}}} ->
          {%{duration: duration}, %{backend: backend, outcome: :rolled_back, code: code}}

        {:error, %Error{code: code}} ->
          {%{duration: duration}, %{backend: backend, outcome: :failed, code: code}}
      end

    :telemetry.execute([:vortex, :writer, :outcome], measurements, metadata)
  end

  defp snapshot(client) do
    case Storage.stats(client) do
      {:ok, stats} -> stats
      _ -> nil
    end
  end

  defp emit_transfer(_client, _operation, nil, _outcome), do: :ok

  defp emit_transfer(client, operation, before, outcome) do
    case snapshot(client) do
      nil ->
        :ok

      after_stats ->
        attempts = max(after_stats.requests - before.requests, 0)
        bytes = max(after_stats.bytes_fetched - before.bytes_fetched, 0)
        hits = max(after_stats.cache_hits - before.cache_hits, 0)

        if attempts > 0 or bytes > 0 or hits > 0 do
          :telemetry.execute(
            [:vortex, :storage, :transfer],
            %{attempts: attempts, bytes_transferred: bytes, cache_hits: hits},
            %{backend: client.backend, operation: operation, outcome: outcome}
          )
        end

        :ok
    end
  end

  defp exception_code(%Error{code: code}), do: code
  defp exception_code(_), do: :internal

  defp measurements({:ok, %Array{} = array}),
    do: %{rows: Array.length(array), estimated_bytes: Array.nbytes(array)}

  defp measurements({:ok, %{rows: rows, bytes: bytes}}), do: %{rows: rows, bytes_written: bytes}
  defp measurements(_result), do: %{}
end
