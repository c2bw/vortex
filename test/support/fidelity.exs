defmodule Vortex.Test.Fidelity do
  @moduledoc false
  # Computes the schema fidelity matrix. Shared by scripts/schema_fidelity.exs (which writes
  # test/fixtures/schema_fidelity.json and the guide table) and the contract test (which
  # checks the checked-in matrix still matches the engine).

  alias Vortex.{Array, Arrow, Error, Native}

  # {dtype, sample values}: values cover nulls, extremes, signed zero and NaN where relevant.
  def vortex_cases do
    [
      {:null, [nil, nil]},
      {:bool, [true, false]},
      {{:nullable, :bool}, [true, nil]},
      {:i8, [-128, 127]},
      {:u64, [0, 18_446_744_073_709_551_615]},
      {:i64, [-9_223_372_036_854_775_808, 0]},
      {:f16, [1.5]},
      {:f32, [-0.0, :nan, :infinity]},
      {{:nullable, :f64}, [-0.0, :nan, :neg_infinity, nil]},
      {:utf8, ["", "ü\0x"]},
      {{:nullable, :binary}, [<<0, 255>>, nil]},
      {{:decimal, 10, 2}, [12_345, -1]},
      {{:decimal, 38, 4}, [Integer.pow(10, 37), -5]},
      {{:decimal, 76, 0}, [Integer.pow(10, 75), -Integer.pow(10, 75)]},
      {{:timestamp, :us, nil}, [0, 1_700_000_000_000_000]},
      {{:timestamp, :ns, "UTC"}, [-1, 5]},
      {{:timestamp, :ms, "America/New_York"}, [1_700_000_000_000]},
      {{:date, :days}, [19_000]},
      {{:date, :ms}, [86_400_000]},
      {{:time, :us}, [1]},
      {{:time, :seconds}, [59]},
      {{:duration, :ns}, [-5]},
      {{:list, :i32}, [[1, 2], []]},
      {{:nullable, {:list, {:nullable, :i32}}}, [[1, nil], nil]},
      {{:fixed_size_list, :f32, 3}, [[1.0, -0.0, :nan]]},
      {{:struct, [{"a", {:nullable, :utf8}}, {"b", {:struct, [{"c", :i8}]}}]},
       [%{"a" => nil, "b" => %{"c" => 1}}]},
      {{:nullable, {:struct, [{"a", :i32}]}}, [%{"a" => 1}, nil]},
      {:uuid, [:binary.copy(<<7>>, 16)]},
      {{:extension, "acme.custom", <<1>>, :i64}, [5]}
    ]
  end

  def vortex_rows do
    for {dtype, values} <- vortex_cases() do
      {arrow, arrow_nullable, back} =
        case Native.arrow_fidelity(dtype) do
          {:ok, {arrow, nullable, back}} -> {arrow, nullable, inspect(back)}
          {:error, code} -> {"error: #{code}", nil, nil}
        end

      %{
        "dtype" => inspect(dtype),
        "arrow" => arrow,
        "arrow_nullable" => arrow_nullable,
        "arrow_back" => back,
        "dtype_preserved" => back == inspect(dtype),
        "values_preserved" => arrow_values(dtype, values),
        "beam" => beam(dtype, values)
      }
    end
  end

  # Values through Vortex -> Arrow IPC -> Vortex, compared with === (signed zero, NaN).
  defp arrow_values(dtype, values) do
    with {:ok, array} <- Array.from_columns([{"x", values}], schema: [{"x", dtype}]),
         {:ok, bytes} <- encode(array),
         {:ok, back} <- Arrow.from_ipc_stream(bytes),
         {:ok, rows} <- Array.to_list(back, structs: false) do
      Enum.map(rows, & &1["x"]) === values
    else
      {:error, %Error{code: code}} -> "error: #{code}"
    end
  end

  defp encode(array) do
    {:ok, array |> Arrow.to_ipc_stream!() |> Enum.join()}
  rescue
    error in Error -> {:error, error}
  end

  defp beam(dtype, values) do
    case Array.from_list(values, dtype: dtype) do
      {:ok, array} ->
        case Array.to_list(array, structs: false) do
          {:ok, ^values} -> inspect(hd(values), limit: 4)
          {:ok, other} -> "changes to #{inspect(other, limit: 4)}"
          {:error, error} -> "error: #{error.code}"
        end

      {:error, error} ->
        "error: #{error.code}"
    end
  end

  @doc "Arrow-origin rows, from streams written by scripts/schema_fidelity.py."
  def arrow_rows(python, directory) do
    {names, 0} = System.cmd(python, ["-I", "scripts/schema_fidelity.py", "produce", directory])

    imported =
      for name <- Jason.decode!(names), into: %{} do
        bytes = File.read!(Path.join(directory, "#{name}.arrows"))

        strict =
          case Arrow.from_ipc_stream(bytes, strict: true) do
            {:ok, _} ->
              "accepted"

            {:error, %Error{code: :schema_mismatch, details: %{path: path, reason: reason}}} ->
              "#{path}: #{reason}"

            {:error, %Error{code: code}} ->
              "error: #{code}"
          end

        permissive =
          with {:ok, array} <- Arrow.from_ipc_stream(bytes) do
            File.write!(
              Path.join(directory, "#{name}.back.arrows"),
              Arrow.to_ipc_stream!(array) |> Enum.join()
            )

            [{"x", dtype}] = Vortex.DType.fields(Array.dtype(array))
            inspect(dtype)
          else
            {:error, %Error{code: code}} -> "error: #{code}"
          end

        {name, %{"case" => name, "vortex" => permissive, "strict" => strict}}
      end

    {verified, 0} = System.cmd(python, ["-I", "scripts/schema_fidelity.py", "verify", directory])

    for {name, back} <- Jason.decode!(verified) do
      row = Map.fetch!(imported, name)

      case back do
        nil ->
          Map.merge(row, %{"arrow_back" => nil, "values_preserved" => nil})

        %{"type" => type, "values" => ok} ->
          Map.merge(row, %{"arrow_back" => type, "values_preserved" => ok})
      end
    end
    |> Enum.sort_by(& &1["case"])
  end
end
