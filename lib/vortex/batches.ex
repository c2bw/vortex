defmodule Vortex.Batches do
  @moduledoc false
  # The stream behind `Vortex.stream!/2`: pulls one batch per demand, from one open file or from
  # the files of a dataset in turn. Enumeration owns the cursor and the files it opens.

  alias Vortex.{Array, Cursor, Dataset, Error, Request, Scan}

  # `due` is when the next batch must be there, from the demand for it until its delivery.
  defstruct [:plan, :pending, :open, :left, :timeout, :deadline, :due, :opts] ++
              [ahead: 0, most: 0, queue: [], again: nil, skip: 0]

  # With a limit, a file that starts early has the limit known then. When that turns out too high,
  # `again` has the source and the limit it should have had. Extra rows are cut off, and after a
  # failure, which may come from rows that are not needed, the file is read again.

  def stream(%Scan{} = plan, opts, timeout, total) do
    Stream.resource(
      fn ->
        state = %__MODULE__{plan: plan, opts: opts, timeout: timeout, left: plan.limit}
        state = %{state | deadline: total && Request.deadline(total)}

        case plan.file do
          %Dataset{} ->
            {files, plan} = Dataset.prune(plan)
            most = most_ahead(plan)
            # Often the first file is enough for a limit.
            ahead = if plan.limit, do: 0, else: most
            %{state | plan: plan, pending: files, left: plan.limit, most: most, ahead: ahead}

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

  defp next(%{open: nil, queue: [{_, _, %Error{} = error} | _]}), do: raise(error)

  defp next(%{open: nil, queue: [{source, limit, open} | queue]} = state) do
    again = if limit != state.left, do: {source, state.left}
    {[], read_ahead(%{state | open: open, queue: queue, again: again})}
  end

  defp next(%{open: nil, pending: [source | pending]} = state),
    do: {[], read_ahead(%{state | open: open!(state, source, demand!(state)), pending: pending})}

  defp next(%{left: 0, again: {_, _}} = state), do: {[], close_open(state)}

  defp next(%{open: {_file, cursor}} = state) do
    case Cursor.next(cursor, timeout: demand!(state)) do
      {:ok, batch} ->
        deliver(state, batch)

      :eof ->
        {[], close_open(%{state | ahead: min(2 * state.ahead + 1, state.most)})}

      {:error, error} ->
        if state.again, do: {[], read_again(state)}, else: raise(error)
    end
  end

  defp deliver(%{again: nil, skip: 0} = state, batch),
    do: {[batch], %{state | left: state.left && state.left - Array.length(batch), due: nil}}

  defp deliver(%{skip: skip} = state, batch) do
    case Array.length(batch) - skip do
      rows when rows <= 0 ->
        {[], %{state | skip: -rows}}

      rows ->
        rows = min(rows, state.left)
        {[Array.slice!(batch, skip, rows)], %{state | left: state.left - rows, skip: 0, due: nil}}
    end
  end

  # Opens the current file with the right limit, to pass over the rows already returned.
  defp read_again(%{again: {source, limit}, left: left} = state) do
    state = close_open(state)
    open = open!(%{state | left: limit}, source, demand!(state))
    %{state | open: open, skip: limit - left}
  end

  # A filter can take a whole file to fill one batch, so the next files start on theirs. Without
  # one, a consumer is rarely faster than a file, and a limit may never reach the next.
  @files_ahead 3
  defp most_ahead(%{predicate: predicate, file: dataset}) when predicate != nil,
    do: min(@files_ahead, dataset.concurrency - 1)

  defp most_ahead(_plan), do: 0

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

    ahead = %{state | pending: pending, queue: queue ++ [{source, state.left, opened}]}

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
    for {_, _, {file, cursor}} <- state.queue, do: close_open(%{open: {file, cursor}, again: nil})
    close_open(state)
  end

  defp close_open(%{open: nil} = state), do: state

  defp close_open(%{open: {file, cursor}} = state) do
    Cursor.close(cursor)
    if file, do: Vortex.close(file)
    %{state | open: nil, again: nil}
  end
end
