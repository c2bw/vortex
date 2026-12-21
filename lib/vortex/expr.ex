defmodule Vortex.Expr do
  @moduledoc """
  Expressions for scan predicates, projections and native arrays.

  `Vortex.expr/1` writes them with Elixir's operators, as in
  `Vortex.expr(status >= 500 and not is_nil(name))`. The functions here build the same
  expressions, for example when the field names are only known at run time:

      import Vortex.Expr
      all_of(gte(col("status"), 500), is_valid(col("name")))

  Fields are named with strings or atoms. Use `col("a.b")` for a field whose name contains a
  dot and `path(["a", "b"])` for a nested field.

  ## Plain values

  A plain value can stand beside an expression and takes that expression's dtype:

      gte(col("status"), 500)
      eq(col("name"), "ada")
      lt(col("at"), ~U[2026-01-01 00:00:00Z])
      gt(col("amount"), Decimal.new("9.99"))

  A string is always a value; use `col/1` for a field. Conversion is exact: a value that the
  dtype cannot hold gives an error with `details.reason` `:literal_mismatch`. Integers fit
  float columns, but a decimal column needs a `Decimal`, because its integers are unscaled.
  `Date` fits dates, `Time` times, `NaiveDateTime` timestamps without a zone and `DateTime`
  timestamps with one, whatever its own zone. Use `lit/2` to state a dtype.
  """

  @enforce_keys [:ast]
  defstruct @enforce_keys
  @opaque t :: %__MODULE__{ast: term()}

  @typedoc "A value that takes the dtype of the expression beside it."
  @type value ::
          number()
          | boolean()
          | binary()
          | :nan
          | :infinity
          | :neg_infinity
          | Date.t()
          | Time.t()
          | NaiveDateTime.t()
          | DateTime.t()
          | struct()

  @type operand :: t() | value()

  @doc "References the entire input value."
  @spec root() :: t()
  def root, do: %__MODULE__{ast: :expr_root}

  @doc "References a top-level field."
  @spec col(String.t() | atom()) :: t()
  def col(name), do: path([name])

  @doc "References a field by its path segments."
  @spec path([String.t() | atom(), ...]) :: t()
  def path([_ | _] = fields) do
    fields = Enum.map(fields, &Vortex.Options.name!/1)

    if Enum.all?(fields, &String.valid?/1) do
      %__MODULE__{ast: {:path, fields}}
    else
      raise ArgumentError, "expected UTF-8 field names"
    end
  end

  @doc "Constructs a scalar literal with the declared dtype."
  @spec lit(term(), Vortex.DType.t()) :: t()
  def lit(value, dtype), do: %__MODULE__{ast: {:literal, value, Vortex.DType.normalize(dtype)}}

  for {function, description} <- [
        eq: "Tests equality",
        neq: "Tests inequality",
        gt: "Tests greater-than",
        gte: "Tests greater-than-or-equal",
        lt: "Tests less-than",
        lte: "Tests less-than-or-equal",
        add: "Adds",
        subtract: "Subtracts",
        multiply: "Multiplies"
      ] do
    @doc "#{description} two operands, at least one of them an expression."
    @spec unquote(function)(operand(), operand()) :: t()
    def unquote(function)(lhs, rhs) do
      {lhs, rhs} = operands(lhs, rhs)
      %__MODULE__{ast: {unquote(function), lhs, rhs}}
    end
  end

  @doc """
  Divides two operands of the same dtype. Integers divide as `div/2`: they truncate toward
  zero, and a zero divisor is an error. Floats follow IEEE 754.
  """
  @spec divide(operand(), operand()) :: t()
  def divide(lhs, rhs) do
    {lhs, rhs} = operands(lhs, rhs)
    %__MODULE__{ast: {:divide, lhs, rhs}}
  end

  @doc """
  Divides two numbers as Elixir's `/` does: integers become `:f64` first and so does the
  result. Dividing by zero gives an infinity or NaN, as IEEE 754 defines.

      iex> import Vortex.Expr
      iex> Vortex.Array.from_list!([1500, 250])
      ...> |> Vortex.Array.evaluate!(float_divide(root(), 1000))
      ...> |> Vortex.Array.to_list!()
      [1.5, 0.25]
  """
  @spec float_divide(operand(), operand()) :: t()
  def float_divide(lhs, rhs) do
    {lhs, rhs} = operands(lhs, rhs)
    %__MODULE__{ast: {:float_divide, lhs, rhs}}
  end

  @doc "Tests that a value lies between two bounds, both included."
  @spec between(t(), operand(), operand()) :: t()
  def between(%__MODULE__{} = input, lower, upper),
    do: all_of(gte(input, lower), lte(input, upper))

  @doc "Combines two predicates with three-valued AND."
  @spec all_of(t(), t()) :: t()
  def all_of(%__MODULE__{ast: lhs}, %__MODULE__{ast: rhs}),
    do: %__MODULE__{ast: {:and, lhs, rhs}}

  @doc "Combines two predicates with three-valued OR."
  @spec any_of(t(), t()) :: t()
  def any_of(%__MODULE__{ast: lhs}, %__MODULE__{ast: rhs}),
    do: %__MODULE__{ast: {:or, lhs, rhs}}

  @doc "Combines a nonempty list of predicates with AND."
  @spec all_of([t(), ...]) :: t()
  def all_of([%__MODULE__{} = first | rest]), do: Enum.reduce(rest, first, &all_of(&2, &1))

  @doc "Combines a nonempty list of predicates with OR."
  @spec any_of([t(), ...]) :: t()
  def any_of([%__MODULE__{} = first | rest]), do: Enum.reduce(rest, first, &any_of(&2, &1))

  @doc "Negates a predicate. Unknown remains unknown."
  @spec negate(t()) :: t()
  def negate(%__MODULE__{ast: input}), do: %__MODULE__{ast: {:negate, input}}

  @doc "Tests for a null value."
  @spec is_null(t()) :: t()
  def is_null(%__MODULE__{ast: input}), do: %__MODULE__{ast: {:is_null, input}}

  @doc "Tests for a present value."
  @spec is_valid(t()) :: t()
  def is_valid(%__MODULE__{ast: input}), do: %__MODULE__{ast: {:is_valid, input}}

  @doc """
  Tests membership in a nonempty list of non-null values. They take the dtype of the
  expression, or the given one.
  """
  @spec in_set(t(), [value()], Vortex.DType.t()) :: t()
  def in_set(input, values, dtype \\ :infer)

  def in_set(%__MODULE__{ast: input}, values, :infer) when is_list(values),
    do: %__MODULE__{ast: {:in_set, input, :infer, Enum.map(values, &plain!/1)}}

  def in_set(%__MODULE__{ast: input}, values, dtype) when is_list(values),
    do: %__MODULE__{ast: {:in_set, input, Vortex.DType.normalize(dtype), values}}

  @doc """
  Converts to another dtype. Integers and floats convert to wider ones, and any integer to
  `:f64`, exactly up to 2^53 and to the nearest float beyond, as in Elixir. Casts that could
  drop information, such as `:f64` to `:i64`, return `:invalid_cast`.

  Nulls stay null: the result of casting a nullable expression is nullable.
  """
  @spec cast(t(), Vortex.DType.t()) :: t()
  def cast(%__MODULE__{ast: input}, dtype),
    do: %__MODULE__{ast: {:cast, input, Vortex.DType.normalize(dtype)}}

  @doc """
  Selects `then_value` where `condition` is true and `else_value` where it is false or null.
  Both branches must have the same dtype; the result is nullable if either branch is. Either
  may be a plain value, and `nil` gives a null.

      iex> import Vortex.Expr
      iex> Vortex.Array.from_list!([1, 5])
      ...> |> Vortex.Array.evaluate!(if_else(gt(root(), 3), "high", "low"))
      ...> |> Vortex.Array.to_list!()
      ["low", "high"]
  """
  @spec if_else(t(), operand() | nil, operand() | nil) :: t()
  def if_else(%__MODULE__{ast: condition}, then_value, else_value) do
    {then_value, else_value} =
      case {then_value, else_value} do
        {%__MODULE__{ast: lhs}, nil} -> {lhs, {:literal, nil, :infer}}
        {nil, %__MODULE__{ast: rhs}} -> {{:literal, nil, :infer}, rhs}
        {%__MODULE__{}, _} -> operands(then_value, else_value)
        {_, %__MODULE__{}} -> operands(then_value, else_value)
        _ -> two_values(then_value, else_value)
      end

    %__MODULE__{ast: {:if_else, condition, then_value, else_value}}
  end

  # Without an expression to follow, plain values have the dtype that a column of them gets.
  defp two_values(first, second) do
    case Vortex.DType.infer([first, second]) do
      {:ok, dtype} ->
        number =
          &if(is_integer(&1) and dtype in [:f64, {:nullable, :f64}], do: &1 * 1.0, else: &1)

        {{:literal, number.(first), dtype}, {:literal, number.(second), dtype}}

      :error ->
        raise ArgumentError, "both values of if_else/3 must have the same type"
    end
  end

  @doc "Replaces nulls in the first expression with the second. Both must have the same dtype."
  @spec coalesce(t(), operand()) :: t()
  def coalesce(%__MODULE__{} = input, fallback) do
    {input, fallback} = operands(input, fallback)
    %__MODULE__{ast: {:coalesce, input, fallback}}
  end

  @doc "Coalesces a nonempty list of expressions from left to right."
  @spec coalesce([operand(), ...]) :: t()
  def coalesce([%__MODULE__{} = first | rest]), do: Enum.reduce(rest, first, &coalesce(&2, &1))

  @doc """
  Tests a UTF-8 expression against a SQL LIKE pattern: `%` matches any run of characters,
  `_` one character and `\\` escapes the next character.
  """
  @spec like(t(), String.t()) :: t()
  def like(%__MODULE__{} = input, pattern) when is_binary(pattern),
    do: string_op(:like, input, pattern)

  @doc "Case-insensitive `like/2`."
  @spec ilike(t(), String.t()) :: t()
  def ilike(%__MODULE__{} = input, pattern) when is_binary(pattern),
    do: string_op(:ilike, input, pattern)

  @doc "Tests whether a UTF-8 expression starts with a literal prefix."
  @spec starts_with(t(), String.t()) :: t()
  def starts_with(input, prefix) when is_binary(prefix), do: like(input, escape(prefix) <> "%")

  @doc "Tests whether a UTF-8 expression ends with a literal suffix."
  @spec ends_with(t(), String.t()) :: t()
  def ends_with(input, suffix) when is_binary(suffix), do: like(input, "%" <> escape(suffix))

  @doc "Tests whether a UTF-8 expression contains a literal substring."
  @spec contains(t(), String.t()) :: t()
  def contains(input, part) when is_binary(part), do: like(input, "%" <> escape(part) <> "%")

  @doc "Returns the one-based character position of a literal substring, or 0 when absent."
  @spec strpos(t(), String.t()) :: t()
  def strpos(%__MODULE__{} = input, search) when is_binary(search),
    do: string_op(:strpos, input, search)

  @doc """
  Returns the calendar date of a timestamp, in its own time zone when it has one.

      Vortex.filter(file, Vortex.expr(date(at) == ^~D[2026-12-21]))
  """
  @spec date(t()) :: t()
  def date(%__MODULE__{ast: input}), do: %__MODULE__{ast: {:timestamp_to_date, input}}

  @doc "Returns the time of day of a timestamp, in its own time zone when it has one."
  @spec time(t()) :: t()
  def time(%__MODULE__{ast: input}), do: %__MODULE__{ast: {:timestamp_to_time, input}}

  @doc """
  Moves a timestamp that has a time zone to another one. The instant stays the same, so
  `date(convert_time_zone(at, "Europe/Paris"))` is the date in Paris.
  """
  @spec convert_time_zone(t(), String.t()) :: t()
  def convert_time_zone(%__MODULE__{ast: input}, zone) when is_binary(zone),
    do: %__MODULE__{ast: {:convert_time_zone, input, zone}}

  @doc """
  Gives a timestamp another time zone, or none with `nil`, keeping the date and time that it
  shows. Use it for timestamps that were stored without their zone. A local time that a clock
  change skips or repeats is an error.
  """
  @spec replace_time_zone(t(), String.t() | nil) :: t()
  def replace_time_zone(%__MODULE__{ast: input}, zone) when is_binary(zone) or is_nil(zone),
    do: %__MODULE__{ast: {:replace_time_zone, input, zone}}

  @doc "Lowercases a UTF-8 expression."
  @spec lower(t()) :: t()
  def lower(%__MODULE__{ast: input}), do: %__MODULE__{ast: {:lower, input}}

  @doc "Returns the byte length of a UTF-8 or binary expression as `:u64`."
  @spec byte_length(t()) :: t()
  def byte_length(%__MODULE__{ast: input}), do: %__MODULE__{ast: {:byte_length, input}}

  @doc "Returns the element count of a list expression."
  @spec list_length(t()) :: t()
  def list_length(%__MODULE__{ast: input}), do: %__MODULE__{ast: {:list_length, input}}

  @doc "Tests whether a list expression contains a value of its element dtype."
  @spec list_contains(t(), operand()) :: t()
  def list_contains(%__MODULE__{} = list, value) do
    {list, value} = operands(list, value)
    %__MODULE__{ast: {:list_contains, list, value}}
  end

  @doc """
  Sums the elements of each list, widening the dtype and skipping nulls and NaNs. The result
  is null for a null list, for a list without values and when the sum overflows.
  """
  @spec list_sum(t()) :: t()
  def list_sum(%__MODULE__{ast: input}), do: %__MODULE__{ast: {:list_sum, input}}

  @periods [:week, :month, :quarter, :year]
  @units [:ns, :us, :ms, :seconds]
  @bucket_seconds %{second: 1, minute: 60, hour: 3600}

  for {part, description} <- [
        year: "Returns the year",
        quarter: "Returns the quarter, 1 to 4,",
        month: "Returns the month",
        day: "Returns the day of the month",
        weekday: "Returns the day of the week, from 1 for Monday to 7 for Sunday,"
      ] do
    @doc """
    #{description} of a date or a timestamp, as `:i64`. A timestamp counts in its own time zone.
    """
    @spec unquote(part)(t()) :: t()
    def unquote(part)(%__MODULE__{} = input), do: function(unquote(part), nil, [input])
  end

  for part <- [:hour, :minute, :second] do
    @doc """
    Returns the #{part} of a time or a timestamp, as `:i64`. A timestamp counts in its own time
    zone.
    """
    @spec unquote(part)(t()) :: t()
    def unquote(part)(%__MODULE__{} = input), do: function(unquote(part), nil, [input])
  end

  @doc """
  Returns the first day of the `:week`, `:month`, `:quarter` or `:year` of a date or timestamp,
  as a date. Weeks start on Monday.

      Vortex.group_by(file, [month: Vortex.expr(start_of(at, :month))], orders: :count)
  """
  @spec start_of(t(), :week | :month | :quarter | :year) :: t()
  def start_of(%__MODULE__{} = input, period) when period in @periods,
    do: function(:start_of, period, [input])

  def start_of(%__MODULE__{}, _period),
    do: raise(ArgumentError, "expected :week, :month, :quarter or :year; for days use date/1")

  @doc """
  Rounds a timestamp down to a multiple of some `:second`s, `:minute`s or `:hour`s since the
  start of its day, in its own time zone. The size must divide a day evenly.

      Vortex.group_by(file, [slot: Vortex.expr(time_bucket(at, 15, :minute))], hits: :count)

  On a day when the clocks change, a bucket of several hours can fall apart in two.
  """
  @spec time_bucket(t(), pos_integer(), :second | :minute | :hour) :: t()
  def time_bucket(%__MODULE__{} = input, size, unit)
      when is_integer(size) and size > 0 and is_map_key(@bucket_seconds, unit) do
    seconds = size * @bucket_seconds[unit]

    if rem(86_400, seconds) != 0,
      do: raise(ArgumentError, "a bucket must divide a day evenly; for days use date/1")

    function(:time_bucket, seconds, [input])
  end

  def time_bucket(%__MODULE__{}, _size, _unit),
    do: raise(ArgumentError, "expected a positive size and :second, :minute or :hour")

  @doc """
  Stores a timestamp, time or duration in another unit: `:ns`, `:us`, `:ms` or `:seconds`. A
  coarser unit rounds down to the past.
  """
  @spec change_time_unit(t(), :ns | :us | :ms | :seconds) :: t()
  def change_time_unit(%__MODULE__{} = input, unit) when unit in @units,
    do: function(:change_time_unit, unit, [input])

  def change_time_unit(%__MODULE__{}, _unit),
    do: raise(ArgumentError, "expected :ns, :us, :ms or :seconds")

  @doc """
  Rounds a float to a number of decimal digits, 0 to 15, half away from zero as `Float.round/2`
  does. The result stays a float, and integers stay as they are. Written `round(x)` or
  `round(x, 2)` in `Vortex.expr/1`.
  """
  @spec round_to(t(), 0..15) :: t()
  def round_to(input, digits \\ 0)

  def round_to(%__MODULE__{} = input, digits) when digits in 0..15,
    do: function(:round, digits, [input])

  def round_to(%__MODULE__{}, _digits), do: raise(ArgumentError, "expected 0 to 15 digits")

  @doc "Rounds a float down. The result stays a float. Written `floor(x)` in `Vortex.expr/1`."
  @spec round_down(t()) :: t()
  def round_down(%__MODULE__{} = input), do: function(:floor, nil, [input])

  @doc "Rounds a float up. The result stays a float. Written `ceil(x)` in `Vortex.expr/1`."
  @spec round_up(t()) :: t()
  def round_up(%__MODULE__{} = input), do: function(:ceil, nil, [input])

  @doc "Returns the absolute value of a number. Written `abs(x)` in `Vortex.expr/1`."
  @spec absolute(t()) :: t()
  def absolute(%__MODULE__{} = input), do: function(:abs, nil, [input])

  @doc """
  Returns the remainder of an integer division, with the sign of the dividend as `rem/2` does.
  A zero divisor is an error. Written `rem(a, b)` in `Vortex.expr/1`.
  """
  @spec remainder(operand(), operand()) :: t()
  def remainder(lhs, rhs) do
    {lhs, rhs} = operands(lhs, rhs)
    %__MODULE__{ast: {:call, :rem, nil, [lhs, rhs]}}
  end

  @doc "Uppercases a UTF-8 expression."
  @spec upper(t()) :: t()
  def upper(%__MODULE__{} = input), do: function(:upper, nil, [input])

  @doc "Removes whitespace from both ends of a UTF-8 expression."
  @spec trim(t()) :: t()
  def trim(%__MODULE__{} = input), do: function(:trim, nil, [input])

  @doc """
  Joins text. The result is null where any part is. Written `a <> " " <> b` in `Vortex.expr/1`.

      concat([col(:first), " ", col(:last)])
  """
  @spec concat([t() | String.t(), ...]) :: t()
  def concat([_ | _] = parts) do
    if not Enum.any?(parts, &is_struct(&1, __MODULE__)),
      do: raise(ArgumentError, "expected at least one expression")

    parts =
      Enum.flat_map(parts, fn
        # A chain of <> is one join.
        %__MODULE__{ast: {:call, :concat, nil, inner}} -> inner
        %__MODULE__{ast: ast} -> [ast]
        text when is_binary(text) -> [{:literal, plain!(text), :infer}]
        _ -> raise ArgumentError, "expected expressions and strings"
      end)

    %__MODULE__{ast: {:call, :concat, nil, parts}}
  end

  @doc """
  Tests text against a regular expression, anywhere in the text. Written `name =~ ~r/^a/i` in
  `Vortex.expr/1`.

  The pattern is a `Regex` or a string in the syntax of Rust's `regex` crate, which has no
  look-around or back-references. An invalid pattern is an `:invalid_expression` error.
  `starts_with/2` and `contains/2` are faster for plain text.
  """
  @spec matches(t(), Regex.t() | String.t()) :: t()
  def matches(%__MODULE__{} = input, %Regex{} = regex),
    do: matches(input, flags(Regex.opts(regex)) <> Regex.source(regex))

  def matches(%__MODULE__{} = input, pattern) when is_binary(pattern) do
    if not String.valid?(pattern), do: raise(ArgumentError, "expected a UTF-8 pattern")
    function(:matches, pattern, [input])
  end

  defp flags(options) do
    flags =
      Enum.map_join(options, fn
        :caseless -> "i"
        :multiline -> "m"
        :dotall -> "s"
        {:newline, :anycrlf} -> ""
        :extended -> "x"
        :ungreedy -> "U"
        option when option in [:unicode, :ucp] -> ""
        option -> raise ArgumentError, "the regex option #{inspect(option)} is not supported"
      end)

    if flags == "", do: "", else: "(?#{flags})"
  end

  defp function(name, option, inputs),
    do: %__MODULE__{ast: {:call, name, option, Enum.map(inputs, & &1.ast)}}

  @doc false
  # Rebuilds an expression with other columns: `column` gets each path, and `root` stands for
  # the whole row.
  def rewrite({:path, path}, column, _root), do: column.(path)
  def rewrite(:expr_root, _column, root), do: root
  def rewrite({:literal, _, _} = ast, _column, _root), do: ast
  def rewrite({:upstream, _} = ast, _column, _root), do: ast

  def rewrite({:pack, fields}, column, root),
    do: {:pack, for({name, ast} <- fields, do: {name, rewrite(ast, column, root)})}

  # The other operands of these are not expressions.
  def rewrite({:in_set, input, dtype, values}, column, root),
    do: {:in_set, rewrite(input, column, root), dtype, values}

  def rewrite({:call, name, option, args}, column, root),
    do: {:call, name, option, Enum.map(args, &rewrite(&1, column, root))}

  def rewrite({op, input, argument}, column, root)
      when op in [:cast, :exclude, :convert_time_zone, :replace_time_zone],
      do: {op, rewrite(input, column, root), argument}

  def rewrite(ast, column, root) do
    [op | operands] = Tuple.to_list(ast)
    List.to_tuple([op | Enum.map(operands, &rewrite(&1, column, root))])
  end

  @doc "Builds a struct from an ordered, nonempty list of `{name, expression}` pairs."
  @spec pack([{String.t() | atom(), t()}, ...]) :: t()
  def pack([_ | _] = fields) do
    fields =
      Enum.map(fields, fn
        {name, %__MODULE__{ast: ast}} -> {Vortex.Options.name!(name), ast}
        _ -> raise ArgumentError, "expected {name, expression} pairs"
      end)

    if Enum.uniq_by(fields, &elem(&1, 0)) != fields,
      do: raise(ArgumentError, "duplicate struct field")

    %__MODULE__{ast: {:pack, fields}}
  end

  def pack(_), do: raise(ArgumentError, "pack requires a nonempty list of fields")

  @doc """
  Removes fields from a struct expression, for example `exclude(root(), ["raw"])`. Naming a
  field that does not exist is an error when the expression is applied.
  """
  @spec exclude(t(), [String.t() | atom()]) :: t()
  def exclude(%__MODULE__{ast: input}, names) when is_list(names) do
    %__MODULE__{ast: {:exclude, input, Enum.map(names, &Vortex.Options.name!/1)}}
  end

  @doc "Tests a floating-point expression for NaN."
  @spec is_nan(t()) :: t()
  def is_nan(%__MODULE__{ast: input}), do: %__MODULE__{ast: {:is_nan, input}}

  defp operands(%__MODULE__{ast: lhs}, %__MODULE__{ast: rhs}), do: {lhs, rhs}
  defp operands(%__MODULE__{ast: lhs}, rhs), do: {lhs, {:literal, plain!(rhs), :infer}}
  defp operands(lhs, %__MODULE__{ast: rhs}), do: {{:literal, plain!(lhs), :infer}, rhs}

  defp operands(_, _),
    do: raise(ArgumentError, "one operand must be an expression; use lit/2 to state a dtype")

  defp plain!(value)
       when is_number(value) or is_boolean(value) or is_binary(value) or
              value in [:nan, :infinity, :neg_infinity],
       do: value

  defp plain!(%module{} = value)
       when module in [Date, Time, NaiveDateTime, DateTime, Decimal],
       do: value

  defp plain!(nil),
    do: raise(ArgumentError, "nothing equals null; use is_null/1, is_valid/1 or lit(nil, dtype)")

  defp plain!(_), do: raise(ArgumentError, "expected an expression or a plain value")

  defp string_op(op, %__MODULE__{ast: input}, literal) do
    unless String.valid?(literal), do: raise(ArgumentError, "expected a UTF-8 pattern")
    %__MODULE__{ast: {op, input, {:literal, literal, :utf8}}}
  end

  defp escape(literal), do: String.replace(literal, ["\\", "%", "_"], &("\\" <> &1))

  @doc """
  Serializes an expression as an upstream `vortex.expr` protobuf (the format the pinned
  Rust and Python bindings read with `Expression::from_proto` and `vortex.expr.deserialize`).
  The expression is type checked against `scope`, the dtype it will be applied to. Integer
  division is exported as plain upstream division, without this library's zero-divisor
  check.
  """
  @spec to_upstream(t(), Vortex.DType.t() | Vortex.DType.fields()) ::
          {:ok, binary()} | {:error, Vortex.Error.t()}
  def to_upstream(%__MODULE__{} = expression, fields) when is_list(fields),
    do: to_upstream(expression, {:struct, fields})

  def to_upstream(%__MODULE__{ast: ast}, scope) do
    Vortex.Native.expr_to_upstream(ast, scope) |> Vortex.Error.translate(:to_upstream)
  end

  @doc """
  Wraps upstream protobuf bytes (at most 1 MiB) as an expression. The bytes are decoded and
  validated when the expression is applied: every function must be registered in this
  library's session, the tree shares the usual node budget and integer divisors gain the
  zero-divisor check.
  """
  @spec from_upstream(binary()) :: t()
  def from_upstream(bytes) when is_binary(bytes), do: %__MODULE__{ast: {:upstream, bytes}}

  @doc """
  Returns a versioned, JSON-compatible map of the expression: `%{"version" => 1, "expr" =>
  node}` with explicit `"op"` tags and typed literals. This format belongs to this library;
  it is not an upstream protocol.
  """
  @spec to_portable(t()) :: map()
  def to_portable(%__MODULE__{ast: ast}), do: Vortex.Expr.Portable.encode(ast)

  @doc """
  Reads a map produced by `to_portable/1`. Unknown versions, operators, dtypes and invalid
  field paths return `:invalid_expression` with `details.reason` and `details.path`. Depth
  is capped at 32 and nodes at 1,024.
  """
  @spec from_portable(map()) :: {:ok, t()} | {:error, Vortex.Error.t()}
  def from_portable(map) do
    with {:ok, ast} <- Vortex.Expr.Portable.decode(map), do: {:ok, %__MODULE__{ast: ast}}
  end

  @doc false
  # Renders the calls that build an expression.
  def to_doc(ast, opts)
  def to_doc(:expr_root, _opts), do: "root()"
  def to_doc({:path, [name]}, opts), do: call("col", [Inspect.Algebra.to_doc(name, opts)])
  def to_doc({:path, names}, opts), do: call("path", [Inspect.Algebra.to_doc(names, opts)])
  def to_doc({:literal, value, :infer}, opts), do: Inspect.Algebra.to_doc(value, opts)

  def to_doc({:literal, value, dtype}, opts),
    do: call("lit", [Inspect.Algebra.to_doc(value, opts), Inspect.Algebra.to_doc(dtype, opts)])

  def to_doc({:upstream, bytes}, _opts), do: "from_upstream(<<#{byte_size(bytes)} bytes>>)"

  def to_doc({:in_set, input, dtype, values}, opts) do
    dtype = if dtype == :infer, do: [], else: [Inspect.Algebra.to_doc(dtype, opts)]
    call("in_set", [to_doc(input, opts), Inspect.Algebra.to_doc(values, opts) | dtype])
  end

  def to_doc({op, input, argument}, opts) when op in [:cast, :exclude],
    do: call(Atom.to_string(op), [to_doc(input, opts), Inspect.Algebra.to_doc(argument, opts)])

  def to_doc({op, input, {:literal, pattern, :utf8}}, opts) when op in [:like, :ilike, :strpos],
    do: call(Atom.to_string(op), [to_doc(input, opts), Inspect.Algebra.to_doc(pattern, opts)])

  def to_doc({op, input, zone}, opts) when op in [:convert_time_zone, :replace_time_zone],
    do: call(Atom.to_string(op), [to_doc(input, opts), Inspect.Algebra.to_doc(zone, opts)])

  def to_doc({:timestamp_to_date, input}, opts), do: call("date", [to_doc(input, opts)])
  def to_doc({:timestamp_to_time, input}, opts), do: call("time", [to_doc(input, opts)])

  @names %{
    round: "round_to",
    floor: "round_down",
    ceil: "round_up",
    abs: "absolute",
    rem: "remainder"
  }
  def to_doc({:call, name, option, args}, opts) do
    args = Enum.map(args, &to_doc(&1, opts))
    args = if name == :concat, do: [join(args, "[", "]")], else: args

    options =
      case {name, option} do
        {_, nil} -> []
        {:time_bucket, seconds} -> [Integer.to_string(seconds), ":second"]
        _ -> [Inspect.Algebra.to_doc(option, opts)]
      end

    call(Map.get(@names, name, Atom.to_string(name)), args ++ options)
  end

  def to_doc({:pack, fields}, opts), do: call("pack", [fields_doc(fields, opts)])
  def to_doc({:and, lhs, rhs}, opts), do: call("all_of", [to_doc(lhs, opts), to_doc(rhs, opts)])
  def to_doc({:or, lhs, rhs}, opts), do: call("any_of", [to_doc(lhs, opts), to_doc(rhs, opts)])

  def to_doc(node, opts) do
    [op | arguments] = Tuple.to_list(node)
    call(Atom.to_string(op), Enum.map(arguments, &to_doc(&1, opts)))
  end

  @doc false
  # A projection as `Vortex.select/2` takes it: a plain name stands for its own column.
  def fields_doc(fields, opts, short \\ false) do
    fields
    |> Enum.map(fn
      {name, {:path, [name]}} when short ->
        Inspect.Algebra.to_doc(name, opts)

      {name, ast} ->
        Inspect.Algebra.concat([
          "{",
          Inspect.Algebra.to_doc(name, opts),
          ", ",
          to_doc(ast, opts),
          "}"
        ])
    end)
    |> join("[", "]")
  end

  defp call(name, arguments), do: join(arguments, name <> "(", ")")

  defp join(docs, open, close),
    do: Inspect.Algebra.concat([open | Enum.intersperse(docs, ", ")] ++ [close])

  @doc "Names an expression for a scan projection."
  @spec alias_as(t(), String.t() | atom()) :: {String.t(), t()}
  def alias_as(%__MODULE__{} = expr, name), do: {Vortex.Options.name!(name), expr}
end

defimpl Inspect, for: Vortex.Expr do
  import Inspect.Algebra

  def inspect(%{ast: ast}, opts),
    do: concat(["#Vortex.Expr<", Vortex.Expr.to_doc(ast, opts), ">"])
end
