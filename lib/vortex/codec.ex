defmodule Vortex.Codec do
  @moduledoc """
  Experimental application codecs backed by Vortex extension storage.
  The caller chooses a trusted module explicitly. Files never select executable code.
  Use a versioned identifier or metadata when changing the storage convention.
  """

  alias Vortex.Array

  @callback id() :: String.t()
  @callback encode(term()) :: {Array.t(), binary() | nil}
  @callback decode(Array.t(), binary() | nil) :: term()

  @doc "Wraps a codec's native storage with its logical identifier."
  @spec encode!(module(), term()) :: Array.t()
  def encode!(codec, values) do
    {%Array{} = storage, metadata} = codec.encode(values)
    Array.from_storage!(storage, {:extension, codec.id(), metadata, Array.dtype(storage)})
  end

  @doc "Checks the extension identity before invoking the selected decoder."
  @spec decode!(module(), Array.t()) :: term()
  def decode!(codec, array) do
    id = codec.id()

    case Array.dtype(array) do
      {:extension, ^id, metadata, _} -> codec.decode(Array.extension_storage!(array), metadata)
      _ -> raise ArgumentError, "unexpected extension dtype"
    end
  end
end
