defmodule Vortex.Batches do
  @moduledoc false
  # The stream behind `Vortex.stream!/2`: pulls one batch per demand, from one open file or from
  # the files of a dataset in turn. Enumeration owns the cursor and the files it opens.

  alias Vortex.{Array, Cursor, Dataset, Error, Request, Scan}

  # `due` is when the next batch must be there, from the demand for it until its delivery.
  defstruct [:plan, :pending, :open, :left, :timeout, :deadline, :due, :opts] ++
              [ahead: 0, queue: []]

  def stream(%Scan{} = plan, opts, timeout, total) do
    Stream.resource(
      fn ->
        state = %__MODULE__{plan: plan, opts: opts, timeout: timeout, left: plan.limit}
        state = %{state | deadline: total && Request.deadline(total)}

        case plan.file do
          %Dataset{} ->
            {files, plan} = Dataset.prune(plan)
            %{state | plan: plan, pending: files, left: plan.limit, ahead: ahead(plan)}

          _file ->
            %{state | pending: [], open: {nil, cursor(plan, opts)}}
        end
      end,
      &next(demand(&1)),
      &close/1
    )
  end

  # A demand may go through several files before it finds a batch.
  defp demand(%{due: nil} = state), do: %{state | due: Request.deadline(state.timeout)}
  defp demand(state), do: state

  defp next(%{open: nil, queue: [], pending: []} = state), do: {:halt, state}
  defp next(%{open: nil, left: 0} = state), do: {:halt, state}

  defp next(%{open: nil, queue: [%Error{} = error | _]}), do: raise(error)

  defp next(%{open: nil, queue: [open | queue]} = state),
    do: {[], read_ahead(%{state | open: open, queue: queue})}

  defp next(%{open: nil, pending: [source | pending]} = state),
    do: {[], read_ahead(%{state | open: open!(state, source, demand!(state)), pending: pending})}

  defp next(%{open: {_file, cursor}} = state) do
    case Cursor.next(cursor, timeout: demand!(state)) do
      {:ok, batch} ->
        {[batch], %{state | left: state.left && state.left - Array.length(batch), due: nil}}

      :eof ->
        {[], close_open(state)}

      {:error, error} ->
        raise error
    end
  end

  # A filter can take a whole file to fill one batch, so the next files start on theirs. Without
  # one, a consumer is rarely faster than a file, and a limit may never reach the next.
  @files_ahead 3
  defp ahead(%{limit: nil, predicate: predicate, file: dataset}) when predicate != nil,
    do: min(@files_ahead, dataset.concurrency - 1)

  defp ahead(_plan), do: 0

  # The files that start early are in the state, which enumeration cleans up.
  defp read_ahead(%{pending: [source | pending], queue: queue, ahead: ahead} = state)
       when length(queue) < ahead do
    # It leaves half of the time to the current file. A failure is for when the stream gets to
    # this file, except running out of time, after which it is opened again then.
    opened =
      try do
        open!(state, source, max(div(demand!(state), 2), 1))
      rescue
        error in Error -> error
      end

    ahead = %{state | pending: pending, queue: queue ++ [opened]}

    case opened do
      %Error{code: code} when code in [:timeout, :busy] -> state
      %Error{} -> ahead
      _ -> read_ahead(ahead)
    end
  end

  defp read_ahead(state), do: state

  defp open!(%{plan: plan} = state, source, timeout) do
    plan = plan |> Dataset.open_file(source, timeout) |> Error.unwrap!()

    # Enumeration only cleans up what is in the state, so a failure here closes the file.
    try do
      {plan.file, dataset_cursor(%{plan | limit: state.left}, state)}
    rescue
      error ->
        Vortex.close(plan.file)
        reraise error, __STACKTRACE__
    end
  end

  # Only a cursor that prefetches starts before it is asked. All of them share a few workers.
  defp dataset_cursor(plan, %{ahead: ahead, opts: opts}) do
    with true <- ahead > 0 and Keyword.get(opts, :prefetch, 0) == 0,
         {:ok, cursor} <- Scan.cursor(plan, Keyword.put(opts, :prefetch, 1)) do
      cursor
    else
      _ -> cursor(plan, opts)
    end
  end

  # The time that this demand may take.
  defp demand!(%{deadline: deadline, due: due, open: open}) do
    case Request.remaining(min(deadline || due, due)) do
      :expired ->
        with {_file, cursor} <- open, do: Cursor.cancel(cursor)
        raise Error.new(:timeout, :next)

      left ->
        left
    end
  end

  defp cursor(plan, opts), do: plan |> Scan.cursor(opts) |> Error.unwrap!()

  defp close(state) do
    for {file, cursor} <- state.queue, do: close_open(%{open: {file, cursor}})
    close_open(state)
  end

  defp close_open(%{open: nil} = state), do: state

  defp close_open(%{open: {file, cursor}} = state) do
    Cursor.close(cursor)
    if file, do: Vortex.close(file)
    %{state | open: nil}
  end
end
