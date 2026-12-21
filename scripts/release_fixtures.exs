# Writes the files that every later version must be able to read, with their expected rows:
#
#     MIX_ENV=test mix run scripts/release_fixtures.exs
#
# Run it once per released version. Files of released versions must never be written again.

alias Vortex.Array

folder = Path.join("test/fixtures/release", Mix.Project.config()[:version])
File.mkdir_p!(folder)

if File.ls!(folder) != [] and System.argv() != ["--force"],
  do: raise("#{folder} has files already; pass --force if this version is not released")

numbers = [
  id: Enum.to_list(1..300),
  small: Enum.map(1..300, &rem(&1, 100)),
  big: Enum.map(1..300, &(18_446_744_073_709_551_615 - &1)),
  low: Enum.map(1..300, &(-9_223_372_036_854_775_808 + &1)),
  single: Enum.map(1..300, &(&1 / 4)),
  double: [:nan, :infinity, :neg_infinity, nil | Enum.map(5..300, &(&1 / 7))],
  flag: Enum.map(1..300, &if(rem(&1, 5) > 0, do: rem(&1, 2) == 0))
]

values = [
  text: ["", nil, "caffè", String.duplicate("long text ", 20)],
  bytes: [<<0, 255>>, "", nil, <<1>>],
  uuid: ["550e8400-e29b-41d4-a716-446655440000", nil, nil, "00000000-0000-0000-0000-000000000001"],
  price: [Decimal.new("1.10"), Decimal.new("-99999.99"), nil, Decimal.new("0.00")],
  day: [~D[1969-12-31], ~D[2026-12-31], nil, ~D[0001-01-01]],
  time: [~T[00:00:00.000000], ~T[23:59:59.999999], nil, ~T[12:00:00.000000]],
  at: [
    ~U[1969-12-31 23:59:59.999999Z],
    nil,
    ~U[2026-02-28 12:00:00.000000Z],
    ~U[2100-01-01 00:00:00.000000Z]
  ],
  local: [
    ~N[2026-01-01 00:00:00.000],
    nil,
    ~N[2026-01-02 00:00:00.123],
    ~N[1900-01-01 00:00:00.000]
  ],
  tags: [["a", nil], [], nil, ["b"]],
  point: [[1.0, 2.0], [3.0, 4.0], [5.0, 6.0], [7.0, 8.0]],
  user: [
    %{"name" => "a", "langs" => ["x"]},
    nil,
    %{"name" => nil, "langs" => []},
    %{"name" => "d", "langs" => ["y", "z"]}
  ]
]

tables = %{
  "numbers" =>
    {numbers,
     [
       id: :i64,
       small: :u8,
       big: :u64,
       low: :i64,
       single: :f32,
       double: {:nullable, :f64},
       flag: {:nullable, :bool}
     ]},
  "values" =>
    {values,
     [
       text: {:nullable, :utf8},
       bytes: {:nullable, :binary},
       uuid: {:nullable, :uuid},
       price: {:nullable, {:decimal, 10, 2}},
       day: {:nullable, {:date, :days}},
       time: {:nullable, {:time, :us}},
       at: {:nullable, {:timestamp, :us, "UTC"}},
       local: {:nullable, {:timestamp, :ms, nil}},
       tags: {:nullable, {:list, {:nullable, :utf8}}},
       point: {:fixed_size_list, :f64, 2},
       user: {:nullable, {:struct, [name: {:nullable, :utf8}, langs: {:list, :utf8}]}}
     ]},
  "empty" => {[id: []], [id: :i64]}
}

expected =
  for {name, {columns, schema}} <- tables,
      compression <- [:default, :compact, :none],
      into: %{} do
    table = Array.from_columns!(columns, schema: schema)
    file = "#{name}-#{compression}.vortex"

    File.write!(
      Path.join(folder, file),
      Array.to_binary!(table,
        compression: compression,
        chunk_rows: 128,
        metadata: [origin: "test"]
      )
    )

    {file, {Array.dtype(table), Array.to_rows!(table)}}
  end

text = inspect(expected, limit: :infinity, printable_limit: :infinity, pretty: true, width: 98)
File.write!(Path.join(folder, "expected.txt"), text <> "\n")
