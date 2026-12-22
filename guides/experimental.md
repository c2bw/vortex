# Experimental APIs

These interfaces can change in any version, as the [compatibility guide](compatibility.md) says.
`Vortex.Kino` is experimental too: what it shows in a notebook may change.

## Application-defined codecs

```elixir
defmodule DeltaIDs do
  @behaviour Vortex.Codec
  def id, do: "example.delta_ids"
  def encode(ids) do
    {diffs, _} = Enum.map_reduce(ids, 0, fn id, prior -> {id - prior, id} end)
    {Vortex.Array.from_list!(diffs, dtype: :i64), "v1"}
  end
  def decode(storage, "v1"), do: Enum.scan(Vortex.Array.to_list!(storage), &+/2)
end

encoded = Vortex.Codec.encode!(DeltaIDs, [10, 12, 19])
[10, 12, 19] = Vortex.Codec.decode!(DeltaIDs, encoded)
```

This example encodes one complete sequence. Decode before slicing or filtering deltas. Validate metadata in the trusted module. For an unknown extension on disk, explicitly opt in with allow_unknown_extensions: true when writing. Storage uses existing upstream physical encodings. Registering new Rust vtables remains outside this adapter.

## Arrow values

```elixir
array = Vortex.Array.from_list!([10, 20], dtype: :u64)
{:ok, <<10::native-64, 20::native-64>>} = Vortex.ArrowView.values(array, 16)
```

The second argument limits visible bytes. Only required i64, u64 and f64 columns are accepted. Arrow conversion may decompress or allocate. The Arrow-to-BEAM handoff borrows immutable bytes through a Rustler resource. The binary can outlive the array and retain the original backing allocation. Use :binary.copy/1 to detach a small slice. This is native-endian, in-process data. Use IPC for portable interchange.
