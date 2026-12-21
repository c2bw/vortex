defmodule Vortex.DoctestTest do
  # Apart from the tests that need a folder: Elixir 1.17 gives doctests none.
  use ExUnit.Case, async: true

  require Vortex
  import Vortex.Expr

  doctest Vortex.Array
  doctest Vortex.Expr
end
