defmodule Vortex.Expr.Syntax do
  @moduledoc false
  # Compiles the operator syntax of `Vortex.expr/1` into calls of `Vortex.Expr`.

  alias Vortex.Expr

  @binary %{
    ==: :eq,
    !=: :neq,
    >: :gt,
    >=: :gte,
    <: :lt,
    <=: :lte,
    +: :add,
    -: :subtract,
    *: :multiply,
    /: :float_divide,
    div: :divide
  }

  # Argument kinds: an expression, or a plain Elixir value.
  @functions %{
    {:is_nil, 1} => {:is_null, [:expr]},
    {:is_null, 1} => {:is_null, [:expr]},
    {:is_valid, 1} => {:is_valid, [:expr]},
    {:is_nan, 1} => {:is_nan, [:expr]},
    {:lower, 1} => {:lower, [:expr]},
    {:byte_length, 1} => {:byte_length, [:expr]},
    {:date, 1} => {:date, [:expr]},
    {:time, 1} => {:time, [:expr]},
    {:convert_time_zone, 2} => {:convert_time_zone, [:expr, :value]},
    {:replace_time_zone, 2} => {:replace_time_zone, [:expr, :value]},
    {:list_length, 1} => {:list_length, [:expr]},
    {:list_sum, 1} => {:list_sum, [:expr]},
    {:list_contains, 2} => {:list_contains, [:expr, :expr]},
    {:coalesce, 2} => {:coalesce, [:expr, :expr]},
    {:between, 3} => {:between, [:expr, :expr, :expr]},
    {:if_else, 3} => {:if_else, [:expr, :expr, :expr]},
    {:like, 2} => {:like, [:expr, :value]},
    {:ilike, 2} => {:ilike, [:expr, :value]},
    {:starts_with, 2} => {:starts_with, [:expr, :value]},
    {:ends_with, 2} => {:ends_with, [:expr, :value]},
    {:contains, 2} => {:contains, [:expr, :value]},
    {:strpos, 2} => {:strpos, [:expr, :value]},
    {:cast, 2} => {:cast, [:expr, :value]},
    {:lit, 2} => {:lit, [:value, :value]},
    {:col, 1} => {:col, [:value]},
    {:path, 1} => {:path, [:value]},
    {:upper, 1} => {:upper, [:expr]},
    {:trim, 1} => {:trim, [:expr]},
    {:abs, 1} => {:absolute, [:expr]},
    {:floor, 1} => {:round_down, [:expr]},
    {:ceil, 1} => {:round_up, [:expr]},
    {:round, 1} => {:round_to, [:expr]},
    {:round, 2} => {:round_to, [:expr, :value]},
    {:rem, 2} => {:remainder, [:expr, :expr]},
    {:start_of, 2} => {:start_of, [:expr, :value]},
    {:time_bucket, 3} => {:time_bucket, [:expr, :value, :value]},
    {:change_time_unit, 2} => {:change_time_unit, [:expr, :value]},
    {:year, 1} => {:year, [:expr]},
    {:quarter, 1} => {:quarter, [:expr]},
    {:month, 1} => {:month, [:expr]},
    {:day, 1} => {:day, [:expr]},
    {:weekday, 1} => {:weekday, [:expr]},
    {:hour, 1} => {:hour, [:expr]},
    {:minute, 1} => {:minute, [:expr]},
    {:second, 1} => {:second, [:expr]}
  }

  @doc "Compiles the quoted argument of `Vortex.expr/1`."
  def compile({:^, _, [value]}, _env), do: value
  def compile({:__block__, _, [inner]}, env), do: compile(inner, env)

  def compile({op, _, [lhs, rhs]}, env) when op in [:and, :or] do
    for side <- [lhs, rhs], literal?(side), do: fail(env, "`#{op}` needs two conditions")
    name = if op == :and, do: :all_of, else: :any_of
    call(name, [compile(lhs, env), compile(rhs, env)])
  end

  def compile({:not, _, [input]}, env), do: call(:negate, [compile(input, env)])

  def compile({:==, _, [input, nil]}, env), do: call(:is_null, [compile(input, env)])
  def compile({:==, _, [nil, input]}, env), do: call(:is_null, [compile(input, env)])
  def compile({:!=, _, [input, nil]}, env), do: call(:is_valid, [compile(input, env)])
  def compile({:!=, _, [nil, input]}, env), do: call(:is_valid, [compile(input, env)])

  def compile({:in, _, [input, {:.., _, [first, last]}]}, env),
    do: call(:between, [compile(input, env), compile(first, env), compile(last, env)])

  def compile({:in, _, [input, values]}, env),
    do:
      quote(
        do: unquote(__MODULE__).member(unquote(compile(input, env)), unquote(value(values, env)))
      )

  def compile({:-, _, [number]} = literal, _env) when is_number(number), do: literal
  def compile({:-, _, [input]}, env), do: call(:subtract, [0, compile(input, env)])

  def compile({op, _, [lhs, rhs]}, env) when is_map_key(@binary, op) do
    if literal?(lhs) and literal?(rhs), do: fail(env, "`#{op}` needs a field on one side")
    call(@binary[op], [compile(lhs, env), compile(rhs, env)])
  end

  def compile({:<>, _, [lhs, rhs]}, env) do
    if literal?(lhs) and literal?(rhs), do: fail(env, "`<>` needs a field on one side")
    call(:concat, [[compile(lhs, env), compile(rhs, env)]])
  end

  def compile({:=~, _, [input, pattern]}, env),
    do: call(:matches, [compile(input, env), value(pattern, env)])

  # A field: `status`, or `request.status` for a nested one.
  def compile({name, _, context}, _env) when is_atom(name) and is_atom(context),
    do: call(:col, [Atom.to_string(name)])

  def compile({{:., _, [parent, name]}, meta, []} = access, env) when is_atom(name) do
    case meta[:no_parens] && field(parent, [Atom.to_string(name)]) do
      [_ | _] = names -> call(:path, [names])
      _ -> unsupported(access, env)
    end
  end

  def compile({name, _, arguments} = node, env) when is_atom(name) and is_list(arguments) do
    case Map.fetch(@functions, {name, length(arguments)}) do
      {:ok, {function, kinds}} ->
        arguments =
          Enum.zip_with(arguments, kinds, fn
            argument, :expr -> compile(argument, env)
            argument, :value -> value(argument, env)
          end)

        call(function, arguments)

      :error ->
        value(node, env)
    end
  end

  def compile(literal, env), do: value(literal, env)

  @doc "Tests membership in a value known at run time."
  def member(%Expr{} = input, %Range{first: first, last: last, step: 1}) when first <= last,
    do: Expr.between(input, first, last)

  def member(%Expr{} = input, values) do
    case Enum.to_list(values) do
      [] -> Expr.lit(false, :bool)
      values -> Expr.in_set(input, values)
    end
  end

  defp field({name, _, context}, names) when is_atom(name) and is_atom(context),
    do: [Atom.to_string(name) | names]

  defp field({{:., _, [parent, name]}, _, []}, names) when is_atom(name),
    do: field(parent, [Atom.to_string(name) | names])

  defp field(_, _names), do: nil

  # Values are written out or pinned, so that a field is never mistaken for a variable.
  defp value({:^, _, [value]}, _env), do: value
  defp value(value, _env) when is_number(value) or is_binary(value) or is_atom(value), do: value
  defp value(values, env) when is_list(values), do: Enum.map(values, &value(&1, env))
  defp value({left, right}, env), do: {value(left, env), value(right, env)}
  defp value({:{}, meta, items}, env), do: {:{}, meta, Enum.map(items, &value(&1, env))}
  defp value({:-, _, [number]} = literal, _env) when is_number(number), do: literal
  defp value({:@, _, _} = attribute, _env), do: attribute

  defp value({name, _, arguments} = node, env) when is_atom(name) and is_list(arguments) do
    if String.starts_with?(Atom.to_string(name), "sigil_"),
      do: node,
      else: unsupported(node, env)
  end

  defp value(node, env), do: unsupported(node, env)

  defp literal?(node), do: is_number(node) or is_binary(node) or is_atom(node)

  defp call(name, arguments),
    do: quote(do: unquote(Expr).unquote(name)(unquote_splicing(arguments)))

  defp unsupported(node, env) do
    code = Macro.to_string(node)

    fail(
      env,
      "`#{code}` is not supported in Vortex.expr/1; write ^(#{code}) to use its Elixir value, " <>
        "or see Vortex.Expr for the available functions"
    )
  end

  defp fail(env, message),
    do: raise(CompileError, file: env.file, line: env.line, description: message)
end
