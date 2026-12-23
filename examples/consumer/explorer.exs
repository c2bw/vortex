Code.require_file("e7.exs", __DIR__)

alias Vortex.{Array, Explorer}
alias VortexExample.E7
alias Elixir.Explorer.{DataFrame, Series}

frame = DataFrame.new(id: [1, 2, 3], score: [nil, 2.5, 1.0])
{:ok, array} = Explorer.from_dataframe(frame)
%{"id" => [1, 2, 3], "score" => [nil, 2.5, 1.0]} = Array.to_columns!(array)
{:ok, output} = Explorer.to_dataframe(array)
true = DataFrame.to_columns(frame) == DataFrame.to_columns(output)

# Schema fidelity through Explorer (the matrix's Explorer route). Each dtype goes
# Vortex -> Explorer -> Vortex; values are compared with === so -0.0 and NaN count.
cases = [
  {:bool, [true, false]},
  {{:nullable, :i64}, [-9_223_372_036_854_775_808, nil]},
  {:u64, [0, 18_446_744_073_709_551_615]},
  {:u8, [0, 255]},
  {{:nullable, :f64}, [-0.0, :nan, :infinity, nil]},
  {:f32, [1.5, -0.0]},
  {{:nullable, :utf8}, ["ü", nil, "<b>&amp;</b>"]},
  {:binary, [<<0, 255>>]},
  {{:decimal, 38, 4}, [123_456, -1]},
  {{:timestamp, :us, nil}, [0, 1_700_000_000_000_000]},
  {{:timestamp, :ms, "UTC"}, [1_700_000_000_000]},
  {{:timestamp, :ns, "America/New_York"}, [5]},
  {{:date, :days}, [19_000]},
  {{:time, :us}, [1]},
  {{:duration, :ms}, [-5]},
  {{:list, {:nullable, :i32}}, [[1, nil], []]},
  {{:struct, [{"a", {:nullable, :utf8}}]}, [%{"a" => "x"}]}
]

rows =
  for {dtype, values} <- cases do
    source = Array.from_columns!([{"x", values}], schema: [{"x", dtype}])
    {:ok, frame} = Explorer.to_dataframe(source)
    series_dtype = frame |> DataFrame.pull("x") |> Series.dtype() |> inspect()
    {:ok, back} = Explorer.from_dataframe(frame)
    [{"x", back_dtype}] = Vortex.DType.fields(Array.dtype(back))

    strict =
      case Explorer.to_dataframe(source, strict: true) do
        {:ok, _} -> "accepted"
        {:error, %{details: %{path: path, reason: reason}}} -> "#{path}: #{reason}"
      end

    %{
      "dtype" => inspect(dtype),
      "explorer" => series_dtype,
      "back" => inspect(back_dtype),
      "values_preserved" => Enum.map(Array.to_list!(back, structs: false), & &1["x"]) === values,
      "strict" => strict
    }
  end

# The checked-in rows render into guides/schema_fidelity.md; VORTEX_UPDATE=1 rewrites them.
expected_path = Path.join(__DIR__, "explorer_fidelity.json")

if System.get_env("VORTEX_UPDATE") == "1" do
  File.write!(expected_path, [:json.format(rows), "\n"])
end

^rows = expected_path |> File.read!() |> :json.decode()
lossy = Enum.count(rows, &(&1["strict"] != "accepted"))
IO.puts("Explorer fidelity: #{length(rows)} dtypes match explorer_fidelity.json; strict rejects #{lossy}")

# E7: an Explorer import of the projected failures; IPC bytes are allocated once per
# frame and copied into Polars.
fixture = E7.fixture!(E7.dir())

E7.each_route(fixture, fn route, file ->
  {:ok, frame} = file |> E7.plan() |> Explorer.to_dataframe(max_bytes: 64 * 1024 * 1024)
  ids = DataFrame.pull(frame, "id")

  E7.check!(route, "Explorer import", %{
    count: DataFrame.n_rows(frame),
    first: Series.first(ids),
    last: Series.last(ids),
    duration_sum: frame |> DataFrame.pull("duration_ms") |> Series.sum()
  })

  frames = file |> E7.plan() |> Explorer.stream_dataframes!(batch_size: 4096, timeout: 60_000) |> Enum.to_list()
  10_001 = frames |> Enum.map(&DataFrame.n_rows/1) |> Enum.sum()
end)

E7.report("explorer")
