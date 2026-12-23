defmodule Vortex.Nx do
  @moduledoc """
  Optional Nx conversion for homogeneous numeric columns and fixed-size lists.

  Add Nx to the consuming application's dependencies. Conversion copies the column
  buffers into a binary and gives it to the requested Nx backend, without building BEAM
  numbers. The default null policy is `:raise`. Use `{:replace, value}` or
  `:mask` for an explicit alternative.
  """

  alias Vortex.{Array, Error, Options, Scan}
  @nx Elixir.Nx

  @types %{
    u8: {:u, 8},
    u16: {:u, 16},
    u32: {:u, 32},
    u64: {:u, 64},
    i8: {:s, 8},
    i16: {:s, 16},
    i32: {:s, 32},
    i64: {:s, 64},
    f16: {:f, 16},
    f32: {:f, 32},
    f64: {:f, 64}
  }

  @doc """
  Builds a tensor from a native vector or fixed-size list. A `:mask` policy
  returns `{tensor, validity_tensor}` with the same shape.
  """
  @spec to_tensor(Array.t(), keyword()) :: {:ok, term()} | {:error, Error.t()}
  def to_tensor(%Array{} = array, opts \\ []) do
    {limits, opts} = Options.limits!(opts, nulls: :raise, backend: nil)

    with :ok <- available(),
         {:ok, tensors} <-
           tensors([array], {limits, opts[:nulls], opts[:backend], nil}, :to_tensor) do
      {:ok, tensors}
    end
  end

  @doc "Builds a tensor or raises a typed error. See `to_tensor/2`."
  @spec to_tensor!(Array.t(), keyword()) :: term()
  def to_tensor!(array, opts \\ []), do: Error.unwrap!(to_tensor(array, opts))

  @doc """
  Streams tensors from a plan. Select an ordered list of homogeneous numeric
  `:columns` for a dense matrix or one column for a vector. By default, they are all columns
  that the plan returns. The final batch
  is kept by default. Use `final: :drop` to skip short batches or
  `final: {:pad, value}` for a fixed leading dimension and a row mask.
  """
  @spec to_batches!(Scan.t(), keyword()) :: Enumerable.t()
  def to_batches!(%Scan{} = plan, opts \\ []) do
    opts =
      Options.validate!(opts,
        columns: nil,
        batch_size: 8192,
        max_bytes: 64 * 1024 * 1024,
        timeout: 30_000,
        nulls: :raise,
        backend: nil,
        final: :keep
      )

    Error.unwrap!(
      case available() do
        :ok -> :ok
        error -> error
      end
    )

    names = opts[:columns] || selected(plan)
    names = if is_list(names), do: Enum.map(names, &Options.name!/1), else: names

    if !is_list(names) or names == [] or Enum.uniq(names) != names do
      raise ArgumentError, "columns must be a nonempty ordered list without duplicates"
    end

    validate_final!(opts[:final])

    plan
    |> Vortex.stream!(Keyword.take(opts, [:batch_size, :max_bytes, :timeout]))
    |> Stream.transform(
      fn -> [] end,
      fn batch, pending ->
        batches = [batch | pending]
        rows = Enum.reduce(batches, 0, &(Array.length(&1) + &2))

        if rows >= opts[:batch_size] do
          merged = join_batches(Enum.reverse(batches), opts)
          output = Array.slice!(merged, 0, opts[:batch_size])

          remaining =
            if rows > opts[:batch_size],
              do: [Array.slice!(merged, opts[:batch_size], rows)],
              else: []

          {[convert_batch(output, names, opts)], remaining}
        else
          {[], batches}
        end
      end,
      fn pending ->
        outputs =
          if pending == [] or opts[:final] == :drop do
            []
          else
            [pending |> Enum.reverse() |> join_batches(opts) |> convert_batch(names, opts)]
          end

        {outputs, []}
      end,
      fn _pending -> :ok end
    )
  end

  defp selected(%Scan{projection: nil, file: file}), do: Vortex.columns(file)
  defp selected(%Scan{projection: fields}), do: Enum.map(fields, &elem(&1, 0))

  defp join_batches([batch], _opts), do: batch

  defp join_batches([schema | _] = batches, opts) do
    refs = Enum.map(batches, & &1.reference)
    limits = {2 * opts[:batch_size], 2 * opts[:max_bytes]}

    Vortex.Native.array_concat(schema.reference, refs, limits)
    |> Array.from_native(:to_batches)
    |> Error.unwrap!()
  end

  defp convert_batch(batch, names, opts) do
    columns = Enum.map(names, &Array.child!(batch, &1))
    limits = {opts[:batch_size], opts[:max_bytes]}

    pad =
      case opts[:final] do
        {:pad, value} -> {value, opts[:batch_size]}
        _ -> nil
      end

    Error.unwrap!(tensors(columns, {limits, opts[:nulls], opts[:backend], pad}, :to_batches))
  end

  defp validate_final!(final) when final in [:keep, :drop], do: :ok
  defp validate_final!({:pad, value}) when is_number(value), do: :ok

  defp validate_final!(_),
    do: raise(ArgumentError, "expected final: :keep, :drop or {:pad, number}")

  # Several columns become the columns of a matrix, one fixed-size list column its rows.
  defp tensors([first | _] = columns, {limits, nulls, backend, pad}, operation) do
    rows = Array.length(first)

    with {:ok, {type, width}} <- nx_dtype(Array.dtype(first)),
         {:ok, shape} <- shape(width, Kernel.length(columns), operation),
         :ok <- if(rows == 0, do: unsupported(operation), else: :ok),
         {:ok, {data, validity}} <-
           columns
           |> Enum.map(& &1.reference)
           |> Vortex.Native.array_buffer(fill(nulls, type), limits)
           |> Error.translate(operation),
         :ok <- if(validity && nulls == :raise, do: nulls(operation), else: :ok) do
      cells = Enum.product(shape)
      {total, data} = pad(data, rows, cells, type, pad)
      tensor = &tensor(&1, &2, List.to_tuple([total | shape]), backend)

      result =
        if nulls == :mask do
          mask = validity || :binary.copy(<<1>>, rows * cells)
          mask = mask <> :binary.copy(<<0>>, (total - rows) * cells)
          {tensor.(data, type), tensor.(mask, {:u, 8})}
        else
          tensor.(data, type)
        end

      if pad do
        row_mask = :binary.copy(<<1>>, rows) <> :binary.copy(<<0>>, total - rows)
        {:ok, %{data: result, row_mask: tensor(row_mask, {:u, 8}, {total}, backend)}}
      else
        {:ok, result}
      end
    end
  end

  defp shape(nil, 1, _operation), do: {:ok, []}
  defp shape(nil, count, _operation), do: {:ok, [count]}
  defp shape(width, 1, _operation), do: {:ok, [width]}
  defp shape(_width, _count, operation), do: {:error, Error.new(:unsupported_type, operation)}

  defp unsupported(operation), do: {:error, Error.new(:unsupported_operation, operation)}
  defp nulls(operation), do: {:error, Error.new(:schema_mismatch, operation)}

  defp pad(data, rows, _cells, _type, nil), do: {rows, data}

  defp pad(data, rows, cells, type, {value, size}) do
    missing = max(size - rows, 0)
    {rows + missing, data <> :binary.copy(encode(value, type), missing * cells)}
  end

  defp fill(nulls, _type) when nulls in [:raise, :mask], do: nil
  defp fill({:replace, value}, type) when is_number(value), do: encode(value, type)

  defp fill(_, _type),
    do: raise(ArgumentError, "expected nulls: :raise, :mask or {:replace, number}")

  defp encode(value, {:f, size}), do: <<value::float-size(size)-native>>

  defp encode(value, {kind, size}) when is_integer(value) do
    limit = Integer.pow(2, if(kind == :s, do: size - 1, else: size))

    if value >= limit or value < if(kind == :s, do: -limit, else: 0),
      do: raise(ArgumentError, "#{value} does not fit in #{kind}#{size}")

    <<value::integer-size(size)-native>>
  end

  defp encode(value, _type),
    do: raise(ArgumentError, "expected an integer for an integer column, got: #{value}")

  defp nx_dtype({:nullable, dtype}), do: nx_dtype(dtype)

  defp nx_dtype({:fixed_size_list, dtype, width}) do
    with {:ok, {type, nil}} <- nx_dtype(dtype), do: {:ok, {type, width}}
  end

  defp nx_dtype(dtype) do
    case Map.fetch(@types, dtype) do
      {:ok, type} -> {:ok, {type, nil}}
      :error -> {:error, Error.new(:unsupported_type, :to_tensor)}
    end
  end

  defp tensor(data, type, shape, backend) do
    opts = if backend, do: [backend: backend], else: []
    apply(@nx, :reshape, [apply(@nx, :from_binary, [data, type, opts]), shape])
  end

  defp available do
    if Code.ensure_loaded?(@nx),
      do: :ok,
      else:
        {:error,
         Error.new(:unsupported_operation, :to_tensor, %{hint: "add :nx to your dependencies"})}
  end
end
