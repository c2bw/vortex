defmodule Vortex.Session do
  @moduledoc """
  A policy scope for opens, reads, writes and storage clients.

  A session supplies a default `:timeout` and an optional `:max_active_jobs` limit that
  applies beneath the process-wide native cap of #{16} active jobs. Requests beyond the
  limit wait in arrival order until their own deadline, and return `:busy` if they are
  still waiting then. Create the session with `max_queued: 0` to fail fast instead.
  `Vortex.Runtime` documents the process-wide queue.

  The session propagates to everything opened under it: files (and their scans,
  collects, takes, counts and cursors), datasets, writers and storage clients. Closing a session
  blocks new opens, writers and storage clients. Handles that already exist keep their
  leases and continue to serve requests, still subject to the session's job limit.

  `metrics/1` separates `:session` values (this session only) from `:runtime` values
  (process-wide, all sessions).
  """

  alias Vortex.{Error, Native, Options}

  @runtime_cap 16
  @closed 1
  @admitted 2
  @busy 3

  @enforce_keys [:state, :limiter, :timeout, :max_active_jobs, :max_queued]
  defstruct @enforce_keys

  @opaque t :: %__MODULE__{
            state: :atomics.atomics_ref(),
            timeout: pos_integer(),
            limiter: reference(),
            max_active_jobs: pos_integer(),
            max_queued: non_neg_integer()
          }

  @doc """
  Creates a session.

    * `:timeout` - default request timeout in milliseconds (30,000).
    * `:max_active_jobs` - concurrent native jobs admitted for this session, 1 to 16
      (default 16, the runtime cap).
    * `:max_queued` - requests that may wait for this session, 0 to 65,536 (default
      1,024). `0` returns `:busy` at once when the session is at its limit.
  """
  @spec new(keyword()) :: {:ok, t()}
  def new(opts \\ []) do
    opts = Options.request!(opts, max_active_jobs: @runtime_cap, max_queued: 1024)
    max = Options.uint!(opts[:max_active_jobs], :max_active_jobs, 1, @runtime_cap)
    max_queued = Options.uint!(opts[:max_queued], :max_queued, 0, 65_536)

    {:ok,
     %__MODULE__{
       state: :atomics.new(3, signed: true),
       limiter: Native.limiter_new(max, max_queued),
       timeout: opts[:timeout],
       max_active_jobs: max,
       max_queued: max_queued
     }}
  end

  @doc "Closes the session to new opens, writers and storage clients. Idempotent."
  @spec close(t()) :: :ok
  def close(%__MODULE__{state: state}), do: :atomics.put(state, @closed, 1)

  @doc "Returns compiled capabilities for an open session."
  @spec capabilities(t()) :: {:ok, map()} | {:error, Error.t()}
  def capabilities(%__MODULE__{} = session) do
    with :ok <- check(session), do: {:ok, Vortex.capabilities()}
  end

  @doc """
  Returns session and runtime counters.

  `:busy_rejections` counts requests that this session's limit turned away.

  The top-level `:active_jobs` and `:prefetch_workers` keys are process-wide, as
  indicated by `scope: :runtime`. The `:session` map counts only requests admitted under
  this session. The `:runtime` map is `Vortex.Runtime.stats/0` and spans all sessions.
  """
  @spec metrics(t()) :: {:ok, map()} | {:error, Error.t()}
  def metrics(%__MODULE__{state: state} = session) do
    with :ok <- check(session) do
      runtime = Vortex.Runtime.stats()
      {active, queued} = Native.limiter_stats(session.limiter)

      {:ok,
       %{
         active_jobs: runtime.active_jobs,
         prefetch_workers: runtime.prefetch_workers,
         scope: :runtime,
         runtime: runtime,
         session: %{
           active_jobs: active,
           queued_jobs: queued,
           admitted: :atomics.get(state, @admitted),
           busy_rejections: :atomics.get(state, @busy),
           max_active_jobs: session.max_active_jobs,
           max_queued: session.max_queued
         }
       }}
    end
  end

  @doc false
  def options(%__MODULE__{} = session, opts) do
    with :ok <- check(session) do
      {:ok, Keyword.put_new(opts, :timeout, session.timeout)}
    end
  end

  @doc false
  def check(nil), do: :ok

  def check(%__MODULE__{state: state}) do
    if :atomics.get(state, @closed) == 0, do: :ok, else: {:error, Error.new(:closed, :session)}
  end

  @doc false
  def validate!(nil), do: nil
  def validate!(%__MODULE__{} = session), do: session
  def validate!(_), do: raise(ArgumentError, "expected a Vortex.Session or nil for :session")

  # An operation takes more than one job at a time only where this many requests may wait. With a
  # smaller queue, requests are to start or fail soon, not to wait for jobs that only make another
  # one faster.
  @spare 16

  @doc false
  def spare?(session) do
    {:ok, {_queued, most, _workers}} = Native.runtime_limits()
    most >= @spare and (session == nil or session.max_queued >= @spare)
  end

  @doc false
  # Whether an operation with `running` jobs may take another one only to be faster: when a place
  # is free and nobody waits for it. Requests that come later may have to wait for that job, but
  # it is an extra one, which takes no place in the queue. See `Vortex.Request.owned_by/2`.
  def room?(session, running) do
    {:ok, {queued, _most, _workers}} = Native.runtime_limits()
    {:ok, active} = Native.active_jobs()

    spare?(session) and queued == 0 and max(active, running) < @runtime_cap and
      session_room?(session, running)
  end

  defp session_room?(nil, _running), do: true

  defp session_room?(session, running) do
    {active, queued} = Native.limiter_stats(session.limiter)
    queued == 0 and max(active, running) < session.max_active_jobs
  end

  @doc false
  # Admits a request made by the calling process on behalf of `owner`, waiting up to
  # `timeout` ms. Returns a release function, or an error code. A wait leaves its reply in
  # the calling process, so only the isolated request task may call this. An extra request,
  # with `{owner, :extra}` as its owner, does not count toward `:max_queued`.
  def admit(nil, _owner, _timeout), do: {:ok, fn -> :ok end}

  def admit(%__MODULE__{state: state, limiter: limiter}, owner, timeout) do
    result =
      case Native.limiter_acquire(limiter, owner, timeout) do
        {:ok, {:permit, permit}} ->
          {:ok, permit}

        {:ok, {:queued, nil}} ->
          receive do
            {:vortex_reply, ^limiter, result} -> result
          end

        error ->
          error
      end

    case result do
      {:ok, permit} ->
        :atomics.add(state, @admitted, 1)
        {:ok, fn -> Native.permit_release(permit) end}

      {:error, code} ->
        if code in [:busy, :queue_expired], do: :atomics.add(state, @busy, 1)
        {:error, code}
    end
  end
end
