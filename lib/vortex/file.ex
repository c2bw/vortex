defmodule Vortex.File do
  @moduledoc "A shareable file handle with cached schema and row count."

  @enforce_keys [:reference, :source, :dtype, :row_count]
  defstruct @enforce_keys ++ [session: nil, storage: nil]

  @opaque t :: %__MODULE__{
            reference: reference(),
            source: :local | :binary | :http | :s3,
            dtype: Vortex.DType.t(),
            row_count: non_neg_integer(),
            session: Vortex.Session.t() | nil,
            storage: Vortex.Storage.t() | nil
          }

  @doc false
  def new(file, source, session \\ nil, storage \\ nil)

  def new({reference, rows, dtype}, source, session, storage) when is_reference(reference) do
    %__MODULE__{
      reference: reference,
      source: source,
      dtype: dtype,
      row_count: rows,
      session: session,
      storage: storage
    }
  end

  def new(reference, source, session, storage) when is_reference(reference) do
    {rows, dtype} = Vortex.Native.file_info(reference)

    %__MODULE__{
      reference: reference,
      source: source,
      dtype: dtype,
      row_count: rows,
      session: session,
      storage: storage
    }
  end
end

defimpl Inspect, for: Vortex.File do
  import Inspect.Algebra

  def inspect(file, opts) do
    {label, type} =
      case file.dtype do
        {:struct, fields} -> {", schema: ", fields}
        dtype -> {", dtype: ", dtype}
      end

    concat([
      "#Vortex.File<",
      Atom.to_string(file.source),
      ", rows: ",
      to_doc(file.row_count, opts),
      label,
      to_doc(type, opts),
      ">"
    ])
  end
end
