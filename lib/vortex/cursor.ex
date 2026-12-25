defmodule Vortex.Cursor do
  @moduledoc """
  A pull cursor owned by its creating process. Each successful `next/2`
  returns a detached native batch. The cursor holds a read lease until it is
  exhausted, cancelled, closed or its owner exits.
  """

  alias Vortex.{Array, Error, Native, Options, Request}

  @enforce_keys [:reference]
  defstruct @enforce_keys ++ [session: nil]
  @opaque t :: %__MODULE__{reference: reference(), session: Vortex.Session.t() | nil}

  @doc false
  def new(reference, session \\ nil), do: %__MODULE__{reference: reference, session: session}

  @doc "Requests the next batch or returns `:eof`."
  @spec next(t(), keyword()) :: {:ok, Array.t()} | :eof | {:error, Error.t()}
  def next(%__MODULE__{reference: reference} = cursor, opts \\ []) do
    timeout =
      case opts do
        [] -> 30_000
        [timeout: t] when is_integer(t) and t >= 1 and t <= 3_600_000 -> t
        _ -> Options.request!(opts)[:timeout]
      end

    # Rows that are already decoded need no native job.
    result =
      case Native.cursor_ready(reference) do
        {:ok, nil} ->
          submit = &Native.cursor_next(reference, &1, &2)
          Request.call(:next, timeout, submit, :timeout, cursor.session)

        ready ->
          Error.translate(ready, :next)
      end

    case result do
      {:ok, nil} ->
        :eof

      {:ok, batch} ->
        {:ok, Array.wrap(batch)}

      {:error, %Error{code: :timeout}} = error ->
        cancel(cursor)
        error

      error ->
        error
    end
  end

  @doc "Closes the cursor. Subsequent reads return a typed closed error."
  @spec close(t()) :: :ok | {:error, Error.t()}
  def close(%__MODULE__{} = cursor), do: stop(cursor, true)

  @doc "Cancels the cursor. Delivered batch resources remain valid."
  @spec cancel(t()) :: :ok | {:error, Error.t()}
  def cancel(%__MODULE__{} = cursor) do
    case stop(cursor, false) do
      :ok ->
        Vortex.Telemetry.cancelled(:cursor, :explicit)
        :ok

      error ->
        error
    end
  end

  @doc "Runs a callback with a cursor and closes it when the callback exits."
  @spec with_cursor!(Vortex.Scan.t(), keyword(), (t() -> result)) :: result when result: var
  def with_cursor!(plan, opts \\ [], fun) when is_function(fun, 1) do
    cursor = plan |> Vortex.Scan.cursor(opts) |> Error.unwrap!()

    try do
      fun.(cursor)
    after
      close(cursor)
    end
  end

  defp stop(cursor, close) do
    case Native.cursor_stop(cursor.reference, close) do
      {:ok, :ok} -> :ok
      error -> Error.translate(error, if(close, do: :close, else: :cancel))
    end
  end
end
