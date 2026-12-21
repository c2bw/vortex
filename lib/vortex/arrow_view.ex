defmodule Vortex.ArrowView do
  @moduledoc """
  Experimental immutable Arrow values as a resource-backed BEAM binary.

  Conversion to Arrow can allocate. The subsequent handoff shares the values
  buffer. Keeping even a slice alive may retain the entire allocation.
  """

  @doc "Borrows native-endian, non-null 64-bit values up to the supplied byte limit."
  @spec values(Vortex.Array.t(), pos_integer()) :: {:ok, binary()} | {:error, Vortex.Error.t()}
  def values(%Vortex.Array{dtype: type, reference: ref}, limit)
      when type in [:i64, :u64, :f64] and is_integer(limit) and limit > 0 do
    Vortex.Error.translate(Vortex.Native.arrow_values(ref, limit), :arrow_values)
  end

  def values(%Vortex.Array{}, _), do: {:error, Vortex.Error.new(:unsupported_type, :arrow_values)}
end
