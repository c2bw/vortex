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

  @transfer_event [:vortex, :storage, :transfer]
  @admission_rejected_event [:vortex, :runtime, :admission_rejected]
  @cancelled_event [:vortex, :runtime, :cancelled]
  @panic_event [:vortex, :runtime, :panic]
  @writer_outcome_event [:vortex, :writer, :outcome]

  @doc false
  def probe, do: {true, :ignore}

  @doc false
  def writer_outcome_enabled?, do: has_handlers?(@writer_outcome_event)

  defp has_handlers?(event), do: :telemetry.execute_lazy(event, false, &__MODULE__.probe/0)

  defp span_events(:open),
    do: {[:vortex, :open, :start], [:vortex, :open, :stop], [:vortex, :open, :exception]}

  defp span_events(:scan),
    do: {[:vortex, :scan, :start], [:vortex, :scan, :stop], [:vortex, :scan, :exception]}

  defp span_events(:take),
    do: {[:vortex, :take, :start], [:vortex, :take, :stop], [:vortex, :take, :exception]}

  defp span_events(:write),
    do: {[:vortex, :write, :start], [:vortex, :write, :stop], [:vortex, :write, :exception]}

  defp span_events(:compute),
    do: {[:vortex, :compute, :start], [:vortex, :compute, :stop], [:vortex, :compute, :exception]}

  defp span_events(operation),
    do:
      {[:vortex, operation, :start], [:vortex, operation, :stop],
       [:vortex, operation, :exception]}

  @doc false
  def span(operation, backend, fun) do
    {start_event, stop_event, exception_event} = span_events(operation)
    start? = has_handlers?(start_event)
    stop? = has_handlers?(stop_event)
    exception? = has_handlers?(exception_event)

    if not (start? or stop? or exception?) do
      fun.()
    else
      started = if stop? or exception?, do: System.monotonic_time()
      metadata = %{backend: backend}

      if start? do
        :telemetry.execute(
          start_event,
          %{system_time: System.system_time()},
          metadata
        )
      end

      try do
        result = fun.()

        case result do
          {:error, %Error{code: code}} ->
            if exception? do
              duration = System.monotonic_time() - started

              :telemetry.execute(
                exception_event,
                %{duration: duration},
                Map.put(metadata, :code, code)
              )
            end

          _ ->
            if stop? do
              duration = System.monotonic_time() - started
              measurements = Map.put(measurements(result), :duration, duration)
              :telemetry.execute(stop_event, measurements, metadata)
            end
        end

        result
      rescue
        exception ->
          if exception? do
            duration = System.monotonic_time() - started

            :telemetry.execute(
              exception_event,
              %{duration: duration},
              Map.put(metadata, :code, exception_code(exception))
            )
          end

          reraise exception, __STACKTRACE__
      catch
        kind, reason ->
          if exception? do
            duration = System.monotonic_time() - started

            :telemetry.execute(
              exception_event,
              %{duration: duration},
              Map.put(metadata, :code, :internal)
            )
          end

          :erlang.raise(kind, reason, __STACKTRACE__)
      end
    end
  end

  @doc false
  def with_storage(nil, _operation, fun), do: fun.()

  def with_storage(%Storage{} = client, operation, fun) do
    if has_handlers?(@transfer_event) do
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
    else
      fun.()
    end
  end

  @doc false
  # For several requests at once, whose counts cannot be told apart. Take what `transfers/1` returns
  # before the first, and pass it on from one `transferred/4` to the next, so that every request is
  # counted once, though perhaps with another one that ran beside it.
  def transfers(client), do: if(has_handlers?(@transfer_event), do: snapshot(client))

  @doc false
  def transferred(client, operation, before, outcome),
    do: emit_transfer(client, operation, before, outcome)

  @doc false
  def admission_rejected(operation, scope) when scope in [:session, :runtime] do
    if has_handlers?(@admission_rejected_event) do
      :telemetry.execute(
        @admission_rejected_event,
        %{count: 1},
        %{operation: operation, scope: scope}
      )
    end

    :ok
  end

  @doc false
  def cancelled(operation, reason) when reason in [:explicit, :timeout, :native] do
    if has_handlers?(@cancelled_event) do
      :telemetry.execute(
        @cancelled_event,
        %{count: 1},
        %{operation: operation, reason: reason}
      )
    end

    :ok
  end

  @doc false
  # Reports the panics behind an error. Under concurrent failures, one call may report those of
  # another, but each is reported once.
  def panics(operation) do
    locations = Vortex.Native.take_panics()

    if locations != [] and has_handlers?(@panic_event) do
      for location <- locations do
        :telemetry.execute(
          @panic_event,
          %{count: 1},
          %{operation: operation, location: location}
        )
      end
    end

    :ok
  end

  @doc false
  def writer_outcome(backend, started, result) do
    if has_handlers?(@writer_outcome_event) do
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

      :telemetry.execute(@writer_outcome_event, measurements, metadata)
    end

    :ok
  end

  defp snapshot(client) do
    case Storage.stats(client) do
      {:ok, stats} -> stats
      _ -> nil
    end
  end

  defp emit_transfer(_client, _operation, nil, _outcome), do: nil

  defp emit_transfer(client, operation, before, outcome) do
    case snapshot(client) do
      nil ->
        nil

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

        after_stats
    end
  end

  defp exception_code(%Error{code: code}), do: code
  defp exception_code(_), do: :internal

  defp measurements({:ok, %Array{} = array}),
    do: %{rows: Array.length(array), estimated_bytes: Array.nbytes(array)}

  defp measurements({:ok, %{rows: rows, bytes: bytes}}), do: %{rows: rows, bytes_written: bytes}
  defp measurements(_result), do: %{}
end
