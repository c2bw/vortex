# H2/B6: writes the reference table under every advertised edition and compression preset.
# Usage: mix run scripts/writer_matrix.exs OUTPUT_DIR
# Verify with scripts/verify_writer_matrix.py OUTPUT_DIR using each Python reader to test.
import Bitwise
alias Vortex.{Array, Writer}

[dir] = System.argv()
File.mkdir_p!(dir)
n = 20_000
ids = Enum.to_list(0..(n - 1))

schema = [
  {"id", :u64},
  {"text", :utf8},
  {"maybe", {:nullable, :i64}},
  {"amount", {:decimal, 12, 2}},
  {"items", {:list, :i32}}
]

table =
  Array.from_columns!(
    [
      {"id", ids},
      {"text", Enum.map(ids, &"status-#{rem(&1, 7)}-#{String.duplicate("x", 40)}")},
      {"maybe", Enum.map(ids, &if(rem(&1, 5) == 0, do: nil, else: &1 * 3))},
      {"amount", Enum.map(ids, &(&1 * 100 + 7))},
      {"items", Enum.map(ids, &Enum.to_list(0..rem(&1, 3)))}
    ],
    schema: schema
  )

expected = Array.to_columns!(table, max_bytes: 1 <<< 30)
batches = [Array.slice!(table, 0, 9000), Array.slice!(table, 9000, 11_000)]

for edition <- Writer.options().editions, compression <- Writer.options().compression do
  path = Path.join(dir, "#{edition}-#{compression}.vortex")
  File.rm(path)

  {:ok, %{bytes: bytes, edition: ^edition}} =
    Writer.write_stream(path, batches, edition: edition, compression: compression, chunk_rows: 4096)

  true = Array.to_columns!(Vortex.read!(path), max_bytes: 1 <<< 30) == expected
  IO.puts("#{edition} #{compression} bytes=#{bytes} elixir_roundtrip=ok")
end
