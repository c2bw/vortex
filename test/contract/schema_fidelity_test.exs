defmodule Vortex.SchemaFidelityTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Arrow, Error}
  alias Vortex.Test.Fidelity

  @fixture "test/fixtures/schema_fidelity.json"

  setup_all do
    Code.require_file("test/support/fidelity.exs")
    %{stored: @fixture |> File.read!() |> Jason.decode!()}
  end

  test "I2 Vortex-origin rows match the checked-in matrix", %{stored: stored} do
    assert Fidelity.vortex_rows() == stored["vortex"]

    lossy = for r <- stored["vortex"], r["dtype_preserved"] != true, do: r["dtype"]
    assert lossy == [~s({:extension, "acme.custom", <<1>>, :i64})]
  end

  test "I2 strict import accepts Vortex's own normalized Arrow output" do
    nested =
      Array.from_columns!([{"x", [%{"b" => [1, nil]}]}],
        schema: [{"x", {:struct, [{"b", {:list, {:nullable, :i32}}}]}}]
      )

    bytes = nested |> Arrow.to_ipc_stream!() |> Enum.join()
    # Vortex's own Arrow output is already normalized, so strict import accepts it.
    assert {:ok, _} = Arrow.from_ipc_stream(bytes, strict: true)
  end

  test "I4 dtype differences name the first lossy field for Explorer strict mode" do
    alias Vortex.DType
    assert DType.first_difference(:i32, :i32) == nil

    assert DType.first_difference(
             {:struct, [{"x", :bool}]},
             {:struct, [{"x", {:nullable, :bool}}]}
           ) ==
             {"x", "nullable false becomes true"}

    expected = {:struct, [{"a", {:struct, [{"t", {:list, {:time, :us}}}]}}]}
    actual = {:struct, [{"a", {:struct, [{"t", {:list, {:time, :ns}}}]}}]}

    assert DType.first_difference(expected, actual) ==
             {"a.t[]", "type {:time, :us} becomes {:time, :ns}"}

    assert DType.first_difference({:struct, [{"a", :u8}]}, {:struct, [{"b", :u8}]}) ==
             {"a", ~s(field name becomes "b")}
  end

  @tag :interop
  test "I2 Arrow-origin rows match the checked-in matrix", %{stored: stored} do
    python = System.get_env("VORTEX_PYTHON") || flunk("set VORTEX_PYTHON")

    dir =
      Path.join(System.tmp_dir!(), "vortex-fid-#{Base.encode16(:crypto.strong_rand_bytes(6))}")

    File.mkdir_p!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)

    rows = Fidelity.arrow_rows(python, dir)
    assert rows == stored["arrow"]
    assert Enum.all?(rows, &(&1["values_preserved"] == true))

    nested = File.read!(Path.join(dir, "struct_nested.arrows"))

    assert {:error,
            %Error{
              code: :schema_mismatch,
              details: %{path: "x.b.c", reason: "type Utf8 becomes Utf8View"}
            }} =
             Arrow.from_ipc_stream(nested, strict: true)

    list_name = File.read!(Path.join(dir, "list_element_name.arrows"))

    assert {:error, %Error{details: %{path: "x[]", reason: ~s(field name becomes "item")}}} =
             Arrow.from_ipc_stream(list_name, strict: true)
  end
end
