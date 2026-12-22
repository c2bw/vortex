# Errors

Functions return `{:error, %Vortex.Error{}}`, and those ending in `!` raise it. Match on `:code`.
`:operation` says which step failed, `:source` which file or object, and `:details` holds facts such
as the limit that was reached. Messages never contain values of the data or credentials, but they
do contain paths and object keys.

Mistakes in the call itself, such as an unknown option, a wrong type of argument or a negative
count, raise `ArgumentError` or `FunctionClauseError`. They are errors in the program, not in the data.

## Codes

| Code | Meaning | What to do |
| --- | --- | --- |
| `:busy` | No slot became free, and nothing was done | Retry after a pause, or raise the limits of the session. `retryable: true` |
| `:timeout` | The deadline passed | Retry with more time. A write that gives it published nothing. `retryable: true` |
| `:commit_unknown` | A write may have been published | Do not repeat it. See [recovery](troubleshooting.md#recovery-checklist-for-uncertain-commits) |
| `:cancelled` | The cursor or its request was cancelled, or timed out before | Start again if the result is still needed |
| `:closed` | The file, cursor, writer, client or session was closed | Open it again |
| `:not_owner` | Another process tried to use a cursor or writer | Use it in the process that opened it |
| `:resource_limit` | A limit such as `:max_rows` or `:max_bytes` was reached; `details` names it | Read less, stream, or raise the limit |
| `:not_found` | No such file, object, folder or bucket | |
| `:already_exists` | The destination exists | Choose another, or pass `overwrite: true` |
| `:permission_denied` | The system or the server refused access | Check the rights, or `Vortex.Storage.update_credentials/2` |
| `:source_changed` | A remote object was replaced or deleted after it was opened | Open it again. Results read before are complete |
| `:io` | Reading, writing or the server failed, or an S3 key cannot be used | Reads can be repeated. The message says when the key is at fault |
| `:invalid_format` | Not a Vortex file or stream, or a damaged one | |
| `:schema_mismatch` | Values or files do not fit the schema; `details` names the field | |
| `:type_mismatch` | Two operands have types that do not go together | Cast one, or give the literal a type |
| `:invalid_cast` | The cast could lose information | Cast to a wider type |
| `:invalid_expression` | The expression does not fit the schema, as with an unknown field | |
| `:overflow` | An integer or decimal does not fit its type | Cast to a wider type first |
| `:division_by_zero` | An integer was divided by zero | Filter such rows, or divide floats |
| `:arithmetic` | Another calculation failed | |
| `:out_of_bounds` | A position is outside the array | |
| `:unsupported_type` | The operation does not exist for this data type | |
| `:unsupported_operation` | The engine, the storage backend or a missing optional package cannot do it | |
| `:internal` | The engine failed, most often on damaged data | Please report it if the file is sound |

## Retrying

`error.retryable` is true for `:busy` and `:timeout`. Reads from a server already repeat short
failures by themselves, so `:io` means that several attempts failed.

```elixir
defmodule Retry do
  def run(fun, attempts \\ 3) do
    case fun.() do
      {:error, %Vortex.Error{retryable: true}} when attempts > 1 ->
        Process.sleep(200)
        run(fun, attempts - 1)

      result ->
        result
    end
  end
end

{:ok, 0} = Retry.run(fn -> {:ok, 0} end)
```

Repeating a write is safe after every code except `:commit_unknown`, because a write replaces
nothing unless you pass `overwrite: true`: if an earlier attempt did succeed, the next one gives
`:already_exists`.

A failed partitioned write removes the files it had made. If it cannot, `details.remaining` lists
them.
