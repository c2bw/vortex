defmodule Vortex.Request do
  @moduledoc false

  # Deadline model
  #
  # Admission to the session and to the native runtime waits within the same deadline. Every
  # native job carries its own timer started on submission and always sends exactly
  # one terminal reply. The caller waits for that reply until the operation deadline plus a
  # bounded grace. Only if no reply arrives does it cancel the job, then waits one more grace
  # period for the terminal reply. Whatever terminal reply arrives is the single public
  # outcome, so a result that raced the deadline is never dropped. An operation with several
  # steps has one deadline for all of them and gives each step what is left, see `within/3`.
  # Steps that run outside of a job, such as merging and sorting, get it as `left` and check it
  # between their own steps. The reply is received by
  # an isolated task, so a late reply can never land in the caller's mailbox. Durations are
  # computed from BEAM monotonic time only and passed to native code as relative
  # milliseconds; the two clocks are never compared.

  alias Vortex.Error

  @grace 250

  @doc false
  def grace, do: @grace

  @doc "Returns an absolute monotonic deadline in milliseconds."
  def deadline(timeout), do: System.monotonic_time(:millisecond) + timeout

  @doc "Remaining milliseconds before `deadline`, or `:expired`."
  def remaining(deadline) do
    case deadline - System.monotonic_time(:millisecond) do
      left when left > 0 -> left
      _ -> :expired
    end
  end

  @doc """
  Runs one step of an operation that has several, with the milliseconds that are left for it.
  Without time left, the step does not start.
  """
  def within(deadline, operation, step) do
    case remaining(deadline) do
      :expired -> {:error, Error.new(:timeout, operation)}
      left -> step.(left)
    end
  end

  @doc """
  Makes `owner` the process whose exit cancels the requests of this one. Unlike a process that is
  killed itself, this one then stays until its request has given back its places, and exits.

  With `extra: true`, its requests only make an operation faster. They then do not count toward the
  requests that may wait, so that no other request is turned away because of them. Only finishing
  a writer and publishing a staged file can be extra requests.
  """
  def owned_by(owner, opts \\ []) do
    Process.put(:vortex_request_owner, owner)
    Process.put(:vortex_request_extra, Keyword.get(opts, :extra, false))
  end

  defp owner, do: Process.get(:vortex_request_owner, self())

  # The owner as native code takes it.
  defp native(owner),
    do: if(Process.get(:vortex_request_extra, false), do: {owner, :extra}, else: owner)

  # As if it had been killed with its owner: nobody waits for the result, and events about a
  # request that did not fail would mislead.
  defp stop_with(owner) do
    if owner != self() and not Process.alive?(owner), do: Process.exit(self(), :kill)
  end

  def call(operation, timeout, submit, fallback \\ :timeout, session \\ nil)

  def call(operation, :expired, _submit, fallback, _session),
    do: Error.translate({:error, fallback}, operation)

  def call(operation, timeout, submit, fallback, nil) do
    owner = owner()
    result = run(operation, submit, native(owner), timeout, fallback)
    stop_with(owner)
    if result == {:error, :cancelled}, do: Vortex.Telemetry.cancelled(operation, :native)
    Error.translate(result, operation)
  end

  def call(operation, timeout, submit, fallback, session) do
    owner = owner()
    native = native(owner)
    deadline = deadline(timeout)

    # The isolated task holds the session admission until the native terminal reply arrives,
    # so work stays accounted to its session even after the caller exits.
    task =
      Task.Supervisor.async_nolink(Vortex.RequestSupervisor, fn ->
        with {:ok, release} <- admit(operation, session, native, timeout) do
          try do
            run(operation, submit, native, remaining(deadline), fallback)
          after
            release.()
          end
        end
      end)

    result =
      case Task.yield(task, timeout + 3 * @grace) || Task.shutdown(task, :brutal_kill) do
        {:ok, result} -> result
        {:exit, _} -> {:error, if(fallback == :timeout, do: :internal, else: fallback)}
        nil -> {:error, fallback}
      end

    stop_with(owner)
    if result == {:error, :cancelled}, do: Vortex.Telemetry.cancelled(operation, :native)
    Error.translate(result, operation)
  end

  defp admit(operation, session, owner, timeout) do
    with {:error, code} <- Vortex.Session.admit(session, owner, timeout),
         do: rejected(operation, code, :session)
  end

  defp run(operation, _submit, _owner, :expired, _fallback),
    do: rejected(operation, :queue_expired, :runtime)

  defp run(operation, submit, owner, timeout, fallback) do
    case submit.(owner, timeout) do
      {:ok, job} ->
        case await(operation, job, timeout, fallback) do
          {:error, :queue_expired} -> rejected(operation, :queue_expired, :runtime)
          result -> result
        end

      {:error, code} ->
        rejected(operation, code, :runtime)
    end
  end

  # A request turned away by a full queue, or by its deadline while it was still queued, has
  # not started.
  defp rejected(operation, code, scope) when code in [:busy, :queue_expired] do
    Vortex.Telemetry.admission_rejected(operation, scope)
    {:error, if(code == :busy, do: :busy, else: {:busy, %{queued: true}})}
  end

  defp rejected(_operation, code, _scope), do: {:error, code}

  defp await(operation, job, timeout, fallback) do
    receive do
      {:vortex_reply, ^job, result} -> result
    after
      timeout + @grace ->
        Vortex.Telemetry.cancelled(operation, :timeout)
        Vortex.Native.job_cancel(job)

        receive do
          # Cancelled by the line above because of the deadline, not by the caller. A
          # publication that may have happened replies :commit_unknown instead.
          {:vortex_reply, ^job, {:error, :cancelled}} -> {:error, :timeout}
          {:vortex_reply, ^job, result} -> result
        after
          @grace ->
            case Vortex.Native.job_abandon(job) do
              :sent ->
                receive do
                  {:vortex_reply, ^job, {:error, :cancelled}} -> {:error, :timeout}
                  {:vortex_reply, ^job, result} -> result
                after
                  50 -> {:error, fallback}
                end

              _ ->
                {:error, fallback}
            end
        end
    end
  end
end
