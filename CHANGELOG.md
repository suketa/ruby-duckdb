# Changelog

All notable changes to this project will be documented in this file.

# Unreleased
- drop support for DuckDB 1.4.x, which reached end of community support on 2026-11-17. ruby-duckdb now requires DuckDB 1.5.0 or later (issue #1595).
- add `DuckDB::TableFunction#local_init` to set a callback that runs once for each thread of a scan (wraps `duckdb_table_function_set_local_init`). `InitInfo#init_data=` called in it stores the data of that thread (issue #1556).
- add `DuckDB::TableFunction::FunctionInfo#local_init_data` to return the object stored in the local init callback (wraps `duckdb_function_get_local_init_data`) (issue #1556).
- fix use-after-free when converting the value passed to `DuckDB::DataChunk#set_value` (e.g. its `to_s` or `to_int`) re-initializes the same chunk. `set_value` now converts the value before it writes to the chunk, and raises `DuckDB::Error` instead of writing if the chunk was re-initialized meanwhile (issue #1561).
- fix `DuckDB::Error#message` being an ASCII-8BIT `String` when the message comes from DuckDB. It is now UTF-8, the same as query results, so a message with non-ASCII text (e.g. the `±` in a timestamp conversion error, or a non-ASCII identifier echoed by a binder error) can be passed to `JSON.generate` or interpolated into a UTF-8 `String` without raising. Invalid UTF-8 bytes that DuckDB repeats from the input (e.g. from a query containing them) are replaced with U+FFFD, so the message is always valid UTF-8.
- `DuckDB::PreparedStatement#column_name`, `DuckDB::PreparedStatement#parameter_name`, `DuckDB::LogicalType#child_name_at` and `DuckDB::LogicalType#member_name_at` now return UTF-8 `String`s instead of ASCII-8BIT ones, the same as the column names of query results. A name that is not valid UTF-8 (DuckDB does not check names given through its C API, or in queries before DuckDB 2.0) stays ASCII-8BIT, keeping its bytes. `DuckDB::Column#name` and the names in `DuckDB::TableDescription#column_descriptions` now do the same, instead of returning such a name as an invalid UTF-8 `String`. `DuckDB::Value.create_union` compares its tag with the member names byte for byte, so a tag given in another encoding (e.g. ASCII-8BIT) still finds its member.
- fix `DuckDB::LogicalType.create_enum` accepting a member that is not valid UTF-8, after which reading the member (e.g. `dictionary_value_at`) aborted the Ruby process. It now raises `ArgumentError`. `DuckDB::Value.create_enum` now finds a member given in another encoding (e.g. ASCII-8BIT), comparing it with the members byte for byte.
- fix `EncodingError` when a STRUCT value (in query results or `DuckDB::Value#to_ruby`) has a field name that is not valid UTF-8. Its key is now an ASCII-8BIT `Symbol`, keeping the name's bytes, as the other names do.
- fix deadlock when `DuckDB::PendingResult#execute_task` / `#execute_pending` run a query that calls a Ruby UDF on DuckDB worker threads, and when the GC frees an abandoned `DuckDB::PendingResult` while such a query is running.
- fix `TIMESTAMP_S`, `TIMESTAMP_MS` and `TIMESTAMP_NS` values being returned with the wrong wall-clock time (e.g. one hour off for dates in daylight saving time) when `DuckDB.default_timezone` is `:local` and the local UTC offset differs from the one on 1970-01-01. The values now match `TIMESTAMP` (issue #1574).
- add `DuckDB::Connection#profiling_info` to return the profiling tree of the last query as a frozen `DuckDB::ProfilingInfo` snapshot (`#metrics`, `#children`), or `nil` when profiling is disabled (wraps `duckdb_get_profiling_info`) (issue #1267).
- add `DuckDB::TableFunction::BindInfo#client_context` to return the client context of the bind phase as a `DuckDB::ClientContext` object (wraps `duckdb_table_function_get_client_context`) (issue #1557).
- fix UDF (scalar, aggregate and table function) queries hanging forever in a forked child process, or after the internal executor thread was killed. The executor is now restarted in the child after `fork`, and when a function callback is set (`set_function` and the like) after the executor thread ended.
- fix use-after-free when the `DuckDB::ClientContext` returned by `DuckDB::ScalarFunction::BindInfo#client_context` or `DuckDB::TableFunction::BindInfo#client_context` is kept and used (`connection_id`, `DuckDB::Expression#fold`) after the bind callback returns. Such use now raises `DuckDB::Error`. `DuckDB::ClientContext.new` now raises `TypeError` (PR #1571).
- fix out-of-bounds memory access: `DuckDB::Vector#assign_string_element`, `#assign_string_element_len` and `#set_validity` now raise `IndexError` when the index is `DuckDB.vector_size` or larger, `DuckDB::DataChunk#size=` raises `ArgumentError` when the size exceeds `DuckDB.vector_size`, and `DuckDB::Appender#append_varchar_length` raises `ArgumentError` when the length exceeds the string's bytesize.
- fix `DuckDB::Interval.iso8601_parse` losing the minus sign when the seconds are between -1 and 0 (e.g. `PT-0.5S`).
- fix `TIMESTAMPTZ` values `infinity` and `-infinity` being returned as a `Time` in the year 294247 or -290308. They are now returned as `'infinity'` and `'-infinity'`, the same as for `TIMESTAMP` and `DATE`.
- fix `DuckDB::PreparedStatement#bind_timestamp_tz` converting the given `Time` itself to UTC, which raised `FrozenError` for a frozen `Time`.
- fix DECIMAL return values of UDFs (and `DuckDB::DataChunk#set_value`) being truncated instead of rounded to the scale, e.g. the `Float` `19.99` was stored as `19.98`. They are now rounded, as DuckDB rounds a value cast to DECIMAL.
- fix values that do not fit into the DECIMAL type of a UDF or `DuckDB::DataChunk#set_value` being stored anyway, e.g. `400` for `DECIMAL(4,2)` came back as `-255.36`. They now raise `RangeError` (`DuckDB::Error` in a query).

# 2.0.1.0 - 2026-11-27
- bump up DuckDB 2.0.1 on CI.
- bump Ruby to 3.3.14, 3.4.13 and 4.0.10 on CI.
- drop x64-mingw32 (MSVCRT) Ruby from Windows CI and Gemfile.lock platforms.
- fix use-after-free when `DuckDB::TableFunction::BindInfo`, `DuckDB::ScalarFunction::BindInfo`, or the `DuckDB::DataChunk` (and its `DuckDB::Vector`s) passed to `TableFunction#execute` is kept and used after its callback returns. Such use now raises `DuckDB::Error`. A `DuckDB::Vector` also keeps its `DataChunk` alive and raises `DuckDB::Error` once the chunk is re-initialized (issue #1559).
- add `DuckDB::TableFunction::InitInfo#init_data=` to store an arbitrary Ruby object as a custom table function's global init data (issue #1554).
- add `DuckDB::TableFunction::FunctionInfo#init_data` to retrieve, during execution, the object stored by `InitInfo#init_data=` (issue #1555).
- add `DuckDB::TableFunction#supports_projection_pushdown=` to enable projection pushdown. When enabled, the output chunk passed to the execute callback holds only the columns referenced by the query, as reported by `InitInfo#column_count` / `InitInfo#column_index` (issue #1539).
- fix BIGNUM values in query results (and scalar/aggregate function arguments) being returned as `nil` with an "Unknown type" warning; they are now converted to `Integer` (issue #1545).
- `DuckDB::Value#to_ruby` (and table function parameters / `Expression#fold`) now returns VARCHAR values as UTF-8 `String`, the same as query results (issue #1545).
- fix ENUM values with more than 255 members being returned as `nil` in query results, function arguments and `DuckDB::Value#to_ruby` (issue #1545).
- STRUCT field names containing non-ASCII characters are now returned as UTF-8 `Symbol`s in query results and `DuckDB::Value#to_ruby` (issue #1545).
- internal: move the DuckDB vector → Ruby conversion out of `result.c` into `vector_reader.c`, make `DuckDB::Value#to_ruby` use it for every type, and rename `conveter.c` to `converter.c` (issue #1545).
- `DuckDB::DataChunk#set_value` (TableFunction output, `Appender#append_data_chunk`) now uses the same C writer as ScalarFunction/AggregateFunction return values, so it accepts the same types: HUGEINT, UHUGEINT, UUID, DECIMAL, TIME, TIME_NS, TIME_TZ, INTERVAL and TIMESTAMP_S/MS/NS are newly supported. It is also about 4x faster and raises `IndexError` for an out-of-range column or row index instead of writing out of bounds (issue #1543).
- ScalarFunction/AggregateFunction return values for a DATE column accept any object that responds to `year`, `month` and `day`, not only `Date` (issue #1543).
- fix TIMESTAMP_NS return values of ScalarFunction dropping the sub-microsecond part of the `Time` (issue #1543).
- internal: rename `function_vector.c` to `vector_writer.c` (issue #1543).
- internal: move the "untyped Ruby object -> DuckDB type" decision tables of `PreparedStatement#bind` and `Appender#append` into one private module, `DuckDB::RubyTypeInference` (`Appender#append` keeps a fast path for Integer/String), with their current differences marked. No behaviour change (issue #1544).

## Breaking Changes
- `DuckDB::DataChunk#set_value` for a TIMESTAMP column now stores the wall-clock components of the `Time` as-is (like `bind_timestamp`, `Appender#append_timestamp` and ScalarFunction), instead of converting it to the local time zone first. `Time.utc(2024, 1, 1, 0, 0, 0)` is stored as `2024-01-01 00:00:00` regardless of `TZ` (issue #1543).
- ScalarFunction/AggregateFunction return values for a TIMESTAMP_TZ column now honor the `Time`'s `utc_offset` (store the instant, like `DataChunk#set_value` and `bind_timestamp_tz`). Previously the wall-clock components were stored as if they were UTC (issue #1543).

# 2.0.0.1 - 2026-10-25
- `DuckDB::PreparedStatement#bind_decimal` (and `#bind` with a `BigDecimal`) raises `ArgumentError` when the DECIMAL width is out of range (1..38), instead of aborting the process or binding a wrong value.
- raise `RangeError` instead of aborting the process when a result contains a TIMESTAMP value before `-9223372022400000000` microseconds (near INT64_MIN).
- raise `RangeError` instead of aborting the process when an out-of-range date or timestamp is passed to `bind_date`, `bind_timestamp`, `bind_timestamp_tz`, `Appender#append_date`, `Appender#append_timestamp`, `DuckDB::Value.create_date`, `DuckDB::Value.create_timestamp*`, or returned from a UDF.

# 2.0.0.0 - 2026-10-24
- bump Ruby to 4.0.9 on CI (Ubuntu and macOS).
- bump up DuckDB 2.0.0 on CI.
- add `DuckDB::PendingResult#destroy` (issue #1497).
- add block form to `DuckDB::Connection#async_query` that destroys the `DuckDB::PendingResult` after the block (issue #1498).

## Breaking Changes
- remove `DuckDB::BindInfo`, `DuckDB::InitInfo` and `DuckDB::FunctionInfo` (deprecated aliases). Use `DuckDB::TableFunction::BindInfo`, `DuckDB::TableFunction::InitInfo` and `DuckDB::TableFunction::FunctionInfo`.
- remove the positional config form `DuckDB::Database.open(path, config)`. Use `DuckDB::Database.open(path, config: config)`.
- remove the 3-argument form `DuckDB::Appender.new(con, schema, table)`. Use `DuckDB::Appender.new(con, table, schema: schema)`.
- `DuckDB::Appender.new`, `DuckDB::Connection#appender` and `DuckDB::TableDescription.new` no longer split dot-notation table names such as `'schema.table'`. A name containing a dot is used literally as the table name. Use the `schema:` and `catalog:` keyword arguments to qualify a table. Quoted names (`'"a.b"'` / `"'a.b'"`) still have their quotes stripped.
- remove the private methods `DuckDB::Result#_enum_dictionary_size`, `#_enum_dictionary_value` and `#_column_type`. Use `columns[i].logical_type.dictionary_size`, `columns[i].logical_type.dictionary_value_at(j)` and `columns[i].type`.
- `DuckDB::PendingResult.new` takes exactly one argument (the prepared statement); the meaningless second argument was removed.

# 1.5.6.1 - 2026-10-17
- fix `DuckDB::ExtractedStatements.new`, `Connection#query` and `Connection#extract` raising `Failed to extract statements(Database connection closed?).` for SQL that contains no statements, such as only a comment, whitespace or `;` (issue #1490). `ExtractedStatements#size` is now `0`, `Connection#query` returns `nil` and `Connection#extract` returns `[]`. Calling `ExtractedStatements.new` on a closed connection now raises `Database connection closed`.

# 1.5.6.0 - 2026-10-11
- bump up DuckDB 1.5.6 on CI.

# 1.5.5.1 - 2026-08-29
- fix `DuckDB::Database#close` deadlocking when DuckDB tears down a pipeline that still owes a UDF callback, as a failed aggregate window query does on DuckDB 1.4.x. `duckdb_close` joins DuckDB's worker threads, and a worker running a callback waits for the executor thread, which waits for the GVL the closing thread was holding. The GVL is now released for the duration of `duckdb_close`.
- fix a segfault when an aggregate UDF was used as a window function over a constant frame, such as `OVER ()` or `OVER (PARTITION BY x)` (issue #1446). DuckDB's `CAPIAggregateUpdate` does not flatten the state vector the way its combine and finalize counterparts do, so it hands the update callback a single state while reporting the partition's full row count; reading one state per row then ran off the end of the allocation. Such a chunk is now recognised and every row aggregated into the one state DuckDB supplied.
- fix an aggregate UDF state that has lost its registry entry being passed to the user's `update`/`combine`/`finalize` proc as `nil`, indistinguishable from an `init` proc that legitimately returned `nil`. Such a state now reports an internal error instead of silently producing wrong results (issue #1445).
- fix `DuckDB::Appender.create_query` reading past the end of its column name array when the array is shorter than the types array, and freeing a column name before DuckDB copies it when the array holds `to_str` objects. A column name array whose size differs from the types array now raises `ArgumentError` (PR #1453).
- fix a bound or appended `VARCHAR` being silently truncated at an embedded NUL byte, so that a String validated on the Ruby side is now stored in full (PR #1451). Affects `Connection#query(sql, *args)`, `PreparedStatement#bind`/`#bind_varchar` and `Appender#append_varchar`.
- fix an exception raised while converting a row for an aggregate UDF's update callback — including the `Timeout::Error` from wrapping a query in `Timeout.timeout` — unwinding into DuckDB instead of aborting the query, which could wedge the process for good (PR #1450).
- fix a permanent hang when a UDF callback raised an exception whose message contained a NUL byte (or whose `#message` raised): the error reporter raised while reporting, killing the callback executor thread and stranding every later UDF callback in the process (PR #1448).
- add `DuckDB::TableFunction::BindInfo#bind_data=` to store an arbitrary Ruby object as a custom table function's bind data.
- add `DuckDB::TableFunction::FunctionInfo#bind_data` to retrieve, during execution, the object stored by `BindInfo#bind_data=`.
- add `DuckDB::TableFunction::InitInfo#bind_data` to retrieve, during the init phase, the object stored by `BindInfo#bind_data=`.
- support the statement types added in DuckDB 1.5.5: `#statement_type` now returns `:copy_database`, `:update_extensions` and `:merge_into` instead of raising `DuckDB::Error: Unknown statement type`.
- fix a use-after-free when a function was registered through `DuckDB::InstanceCache`: two `get_or_create` calls on the same path returned separate `DuckDB::Database` objects over one shared instance, so collecting either one freed functions the other's connections could still resolve. `get_or_create` now returns the same `DuckDB::Database` for the same path.

# 1.5.5.0 - 2026-07-27

- bump up DuckDB 1.5.5 on CI.
- support TIME_NS columns in `DuckDB::ScalarFunction` and `DuckDB::AggregateFunction`: TIME_NS can now be used as parameter and return type (with `DuckDB::LogicalType::TIME_NS`). Requires DuckDB >= 1.5.0 for full TIME_NS support in the C API.
- bump Ruby to 3.4.10 on CI.
- add `DuckDB::Connection#table_names(sql, qualified: false)` returning the table names referenced by a SQL query without executing it (binds `duckdb_get_table_names`). With `qualified: true`, names are returned as written in the query (including schema/catalog prefixes and aliases). Result order is unspecified.
- add `DuckDB::Value.create_list(child_type, values)` and `DuckDB::Value.create_array(child_type, values)` to create LIST/ARRAY values from an element type (a Symbol like `:integer` or a `DuckDB::LogicalType`) and an Array of `DuckDB::Value` elements. The created values can be bound to prepared statements with `#bind_value`.
- add `DuckDB::Value#list_size` and `DuckDB::Value#list_child(index)` to read LIST value elements as `DuckDB::Value`.
- add `DuckDB::Value#to_ruby` converting a `DuckDB::Value` to a Ruby object. LIST/ARRAY values are converted to Ruby Arrays recursively; NULL becomes `nil`.
- add `DuckDB::Value.create_struct(struct_type, values)` to create STRUCT values from a field spec (a Hash like `{ a: :integer, b: :varchar }` or a STRUCT `DuckDB::LogicalType`) and an Array of `DuckDB::Value` field values (positional, matching field order).
- add `DuckDB::Value#struct_child(index)` to read STRUCT fields as `DuckDB::Value`. `DuckDB::Value#to_ruby` converts STRUCT values to a Hash with Symbol keys recursively.
- add `DuckDB::Value.create_map(map_type, entries)` to create MAP values from a type spec (a one-pair Hash like `{ varchar: :integer }` or a MAP `DuckDB::LogicalType`) and a Hash of `DuckDB::Value` keys to `DuckDB::Value` values.
- add `DuckDB::Value#map_size`, `#map_key(index)` and `#map_value(index)` to read MAP entries as `DuckDB::Value`. `DuckDB::Value#to_ruby` converts MAP values to a Hash recursively (keys keep their natural Ruby type).
- add `DuckDB::PreparedStatement#column_count`, `#column_name(col_index)`, `#column_type(col_index)` and `#column_logical_type(col_index)` to get the result-set column metadata of a prepared statement without executing it (column index is 0-based). Useful for PG-style statement caching where column types must be known before execution.
- add `DuckDB::Error#error_type` returning the DuckDB error category as a Symbol (e.g. `:constraint`, `:catalog`, `:parser`), or `nil` for errors not originating from a query result. Helps the ActiveRecord adapter map failures to `RecordNotUnique` / `NotNullViolation` etc. without parsing error messages.
- add `DuckDB::PreparedStatement#param_logical_type(param_index)` returning the `DuckDB::LogicalType` of a bind parameter (1-based index), giving richer type information than `#param_type` (e.g. decimal width/scale, nested types).
- add `DuckDB::Value.create_date(value)` to create DATE values from a Date, a Time, or a parseable String (same lenient input as `Appender#append_date`).
- add `DuckDB::Value.create_time(value)` to create TIME values (microsecond precision) from a Time or a parseable String.
- add `DuckDB::Value.create_time_ns(value)` to create TIME_NS values (nanosecond precision) from a Time or a parseable String. TIME_NS values are now converted to Ruby Time with full nanosecond precision (previously truncated to microseconds).
- add `DuckDB::Value.create_time_tz(value)` to create TIMETZ values from a Time (the UTC offset is taken from the Time) or a parseable String with offset.
- add `DuckDB::Value.create_timestamp(value)` to create TIMESTAMP values (microsecond precision) from a Time, a Date, or a parseable String (same lenient input as `Appender#append_timestamp`).
- add `DuckDB::Value.create_timestamp_s(value)` to create TIMESTAMP_S values (second precision; sub-second input is truncated).
- add `DuckDB::Value.create_timestamp_ms(value)` to create TIMESTAMP_MS values (millisecond precision).
- add `DuckDB::Value.create_timestamp_ns(value)` to create TIMESTAMP_NS values (nanosecond precision). TIMESTAMP_NS values (including query results) are now converted to Ruby Time with full nanosecond precision (previously truncated to microseconds).
- add `DuckDB::Value.create_timestamp_tz(value)` to create TIMESTAMP WITH TIME ZONE values; the instant is stored correctly regardless of the input UTC offset.
- add `DuckDB::Value.create_interval(value)` to create INTERVAL values from a `DuckDB::Interval`.
- add `DuckDB::Value.create_enum(enum_type, member)` to create ENUM values from an Array of member names (or an ENUM `DuckDB::LogicalType`) and a member name or 0-based index.
- `DuckDB::Value#to_ruby` converts ENUM values to the member String.
- add `DuckDB::Value.create_union(union_type, tag, value)` to create UNION values from a member spec Hash like `{ num: :integer, str: :varchar }` (or a UNION `DuckDB::LogicalType`), a member tag, and a `DuckDB::Value`. `DuckDB::Value#to_ruby` converts UNION values to the member value.
- add `DuckDB::Value.create_bit(value)` to create BIT values from a String of '0'/'1' characters.
- `DuckDB::Value#to_ruby` converts BIT values to a String of '0'/'1' characters.
- add `DuckDB::Value.create_bignum(value)` to create BIGNUM (arbitrary-precision integer) values from a Ruby Integer.
- `DuckDB::Value#to_ruby` converts BIGNUM values to a Ruby Integer.
- `DuckDB::Value#to_ruby` converts BLOB values to a BINARY-encoded String.
- `DuckDB::Value#to_ruby` converts DECIMAL values to a BigDecimal.

# 1.5.4.0 - 2026-06-20
- bump up DuckDB 1.5.4 and 1.4.5 on CI.
- add experimental `DuckDB::Result#arrow_c_stream` returning `DuckDB::ArrowArrayStream` to export a query result as an Arrow C stream (Arrow C Data Interface). The stream can be consumed directly by ruby-polars (`Polars::DataFrame.new(result)`) and red-arrow (`Arrow::RecordBatchReader.import(stream.to_i)`).
- add experimental `DuckDB::Connection#append_arrow(table, producer)` to import an Arrow producer (any object responding to `#arrow_c_stream`, such as a Polars `DataFrame` or a `DuckDB::Result`) into an existing table, returning the number of rows appended.
- drop Ruby 3.2.
- add `DuckDB::TableFunction::InitInfo#max_threads=` (and `#set_max_threads`) to hint DuckDB how many worker threads can execute a custom table function concurrently.
- add `DuckDB::TableFunction::InitInfo#column_count` to get the number of projected result columns of a custom table function scan.
- add `DuckDB::TableFunction::InitInfo#column_index` to get the source column index of a given projected result column of a custom table function scan.
- add `DuckDB::Appender#append_uuid(value)` to append a UUID value to a `UUID` column. `value` must be a String in canonical UUID format (`xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`).
- add `DuckDB::PreparedStatement#bind_uuid(index, value)` to bind a UUID parameter. `value` must be a String in canonical UUID format.

# 1.5.3.0 - 2026-05-24
- bump up DuckDB 1.5.3 on CI.
- add `DuckDB::AggregateFunctionSet` class and `DuckDB::Connection#register_aggregate_function_set` to register multiple overloads of a custom aggregate function under one SQL name.
- add `DuckDB::Appender#append_default_to_chunk`.
- add `DuckDB::TableNameParser` module with shared table name parsing logic (quoting and dot-notation), included by `DuckDB::Appender` and `DuckDB::TableDescription`.
- add `DuckDB::PreparedStatement#bind_timestamp_tz` to bind a `TIMESTAMP WITH TIME ZONE` (TIMESTAMPTZ) parameter from a `Time` or timestamp string.
- `DuckDB::AggregateFunction#name=` and `DuckDB::ScalarFunction#name=` now accept Symbol arguments (coerced to String).
## Breaking Changes
- `DuckDB::ScalarFunction.create`: `name:` is now a required keyword argument (previously optional with `nil` default). Parameter order changed to `name:, return_type:, ...`.
- `DuckDB::ScalarFunctionSet#add`: no longer overrides the scalar function's name with the set's name. The individual function must have its own name set before being added to the set.
- `DuckDB::TableDescription.new`: the 2nd argument now parses dot-notation and quoting:
  - `'schema.table'` is interpreted as schema-qualified (deprecated; use `schema:` keyword instead).
  - `'"schema.table"'` or `"'schema.table'"` — quotes are stripped and the name is treated as a literal table name containing a dot.
- `DuckDB::Appender.new`: the 2nd argument now parses dot-notation and quoting (previously only `Connection#appender` did this):
  - `'schema.table'` is interpreted as schema-qualified (deprecated; use `schema:` keyword instead).
  - `'"schema.table"'` or `"'schema.table'"` — quotes are stripped and the name is treated as a literal table name containing a dot.
- `DuckDB::Connection#appender`: table name parsing (dot-notation, quoting) is now delegated to `DuckDB::Appender.new` internally. Behavior is unchanged — `'schema.table'` has always split on dot in `Connection#appender`. No deprecation warning is emitted.
- `DuckDB::Connection#appender`: table names surrounded by double or single quotes (e.g. `'"a.b"'` or `"'a.b'"`) are treated as literal table names — the quotes are stripped and no dot-splitting is performed.
- fix: `Connection#appender('a.b')` no longer emits a misleading deprecation warning (the behavior was not deprecated — it was already the correct behavior).
- add `DuckDB::Appender.new(con, table, schema: nil, catalog: nil)` keyword argument form.
- add `DuckDB::Connection#appender(table, schema: nil, catalog: nil)` keyword argument form.
- deprecate `DuckDB::Result#_column_type(i)` private method. use `columns[i].send(:_type)` instead.
- `DuckDB::Result#enum_dictionary_values` checks invalid column index.
- deprecate `DuckDB::Result#_enum_dictionary_size` private method.
- deprecate `DuckDB::Result#_enum_dictionary_value` private method.
## Deprecations
- deprecate `DuckDB::Appender.new(con, schema, table)` 3-positional-argument form. Use `DuckDB::Appender.new(con, table, schema: schema)` instead.
- deprecate passing dot-notation string (e.g. `'schema.table'`) directly to `DuckDB::Appender.new`. Use `DuckDB::Appender.new(con, table, schema: schema)` instead.

# 1.5.2.1 - 2026-04-24

- add `DuckDB::AggregateFunction.create`.
- add `DuckDB::Appender#clear_columns`.
- add `DuckDB::Appender#add_column`.
- add `DuckDB::Appender#clear` to discard all unflushed data from the appender without writing it to the table (requires DuckDB >= 1.5.0).
- add `DuckDB::Value.create_decimal`.
- fix gemspec to use `git ls-files`, preventing precompiled x86_64 `.so` from being bundled into the gem and breaking non-x86 platforms.

# 1.5.2.0 - 2026-04-16

- add `DuckDB::DataChunk#reset` to clear a chunk's contents so it can be reused across multiple `Appender#append_data_chunk` calls without reallocation.
- add `DuckDB::Database.new(path = :memory, config: nil, &block)` to create a database instance. `path` is a positional argument (default `:memory` for in-memory database, or a String path for file database). `config:` accepts an optional `DuckDB::Config` object. When a block is given, the database is yielded and automatically closed afterwards.
- add `TIME_NS` column support to `DuckDB::Result`. `TIME_NS` values are returned as `Time` objects with nanoseconds truncated to microseconds.
- add `INTERVAL` as a supported `return_type` for `DuckDB::ScalarFunction`. The scalar function block can now return a `DuckDB::Interval` object and it will be written back to the result vector correctly.
- add `UUID` as a supported `return_type` for `DuckDB::ScalarFunction`. The scalar function block can now return a UUID string and it will be written back to the result vector correctly.
- add `DuckDB::Connection#extract` to extract multiple SQL statements as prepared statements without executing them.
- add `DuckDB::Connection#register_logical_type` to register a custom logical type with a connection.
- add `DuckDB::PreparedStatement#bind_value`.
- add `DuckDB::Value.create_bool`.
- add `DuckDB::Value.create_int8`.
- add `DuckDB::Value.create_int16`.
- add `DuckDB::Value.create_int32`.
- add `DuckDB::Value.create_int64`.
- add `DuckDB::Value.create_uint8`.
- add `DuckDB::Value.create_uint16`.
- add `DuckDB::Value.create_uint32`.
- add `DuckDB::Value.create_uint64`.
- add `DuckDB::Value.create_null`.
- add `DuckDB::Value.create_float`.
- add `DuckDB::Value.create_double`.
- add `DuckDB::Value.create_varchar`.
- add `DuckDB::Value.create_blob`.
- add `DuckDB::Value.create_hugeint`.
- add `DuckDB::Value.create_uhugeint`.
- add `DuckDB::Appender#append_value`.
- add `DuckDB::Appender#append_data_chunk` to append a `DuckDB::DataChunk` in one call.
- add `DuckDB::DataChunk.new(types)` to create an owned data chunk from Ruby logical types.
- add `DuckDB::AggregateFunction`.
- add `DuckDB::TableDescription` to retrieve metadata about a table (with DuckDB >= 1.5.0).
- add `DuckDB::ColumnDescription` to describe a column's name, logical type, and whether it has a default value (with DuckDB >= 1.5.0).

## Breaking Changes
- rename `DuckDB::ValueImpl` to `DuckDB::Value`
- remove `DuckDB::ExtractedStatementsImpl`. use `DuckDB::ExtractedStatements`
- `DuckDB::Database.open` to delegate to `DuckDB::Database.new`. The signature changes from `open(dbpath = nil, config = nil)` to `open(path = :memory, config: nil)`. `DuckDB::Database.open` now accepts `:memory` symbol and `config:` keyword argument.

# 1.5.1.1 - 2026-04-04

- fix `DuckDB::ScalarFunction` to allow `HUGEINT` and `UHUGEINT` as `return_type` and parameter type (the C extension's vector write path was missing those cases).
- add `DuckDB::ScalarFunctionSet` to register multiple overloads of a scalar function under one name (wraps `duckdb_scalar_function_set`).
- add `DuckDB::ScalarFunctionSet#add` to add a `DuckDB::ScalarFunction` overload to the set (wraps `duckdb_add_scalar_function_to_set`).
- add `DuckDB::Connection#register_scalar_function_set` to register a `DuckDB::ScalarFunctionSet` with the connection (wraps `duckdb_register_scalar_function_set`).
- `DuckDB::ScalarFunction.create` now accepts `name: nil` (optional) to allow creating nameless functions for use inside a `ScalarFunctionSet`.
- add `DuckDB::LogicalType.create_struct` to create a struct logical type.
- add `DuckDB::LogicalType.create_enum` to create an enum logical type.
- add `DuckDB::LogicalType.create_decimal` to create a decimal logical type.

# 1.5.1.0 - 2026-03-29

- add `DuckDB::ScalarFunction#varargs_type=` to register a scalar function that accepts a variable number of arguments of a given type (wraps `duckdb_scalar_function_set_varargs`).
- `DuckDB::ScalarFunction.create` accepts `varargs_type:` keyword argument (mutually exclusive with `parameter_type:`/`parameter_types:`).
- add `DuckDB::ScalarFunction#set_special_handling` to make the block receive `nil` for NULL inputs instead of DuckDB short-circuiting (wraps `duckdb_scalar_function_set_special_handling`).
- `DuckDB::ScalarFunction.create` accepts `null_handling: true` keyword to enable special NULL handling.
- add `34 => :any` to `Converter::IntToSym::HASH_TYPES` and `:any` to `ScalarFunction::SUPPORTED_TYPES` so `DuckDB::LogicalType::ANY` can be used with `varargs_type=`.
- add `DuckDB::ScalarFunction#set_bind` to register a bind callback (wraps `duckdb_scalar_function_set_bind`). The block receives a `DuckDB::ScalarFunction::BindInfo` object at query planning time (once, before per-row execution).
- add `DuckDB::ScalarFunction::BindInfo#argument_count` to return the number of arguments passed to the scalar function (wraps `duckdb_scalar_function_bind_get_argument_count`).
- add `DuckDB::ScalarFunction::BindInfo#set_error(message)` to report an error early at planning time (wraps `duckdb_scalar_function_bind_set_error`).
- add `DuckDB::ScalarFunction::BindInfo#get_argument(index)` to return the expression at the given argument index as a `DuckDB::Expression` object (wraps `duckdb_scalar_function_bind_get_argument`). Raises `ArgumentError` for out-of-range index.
- add `DuckDB::Expression#foldable?` to check whether an expression can be folded to a constant at query planning time (wraps `duckdb_expression_is_foldable`). Returns `true` for literals and constant arithmetic, `false` for column references and non-deterministic functions.
- add `DuckDB::LogicalType.create_map` to create a map logical type.
- add `DuckDB::LogicalType.create_union` to create a union logical type.
- bump duckdb to 1.5.1 on CI
- add `DuckDB::ScalarFunction::BindInfo#client_context` to return the client context of the bind phase as a `DuckDB::ClientContext` object (wraps `duckdb_scalar_function_get_client_context`).
- add `DuckDB::ClientContext#connection_id` to return the connection id of the client context (wraps `duckdb_client_context_get_connection_id`).
- add `DuckDB::Expression#fold(client_context)` to fold a constant expression to a native Ruby value at query planning time (wraps `duckdb_expression_fold`). Returns Integer, Float, String, true/false, or nil. Raises `DuckDB::Error` if the expression is not foldable.

## Breaking changes
- rename `DuckDB::BindInfo` to `DuckDB::TableFunction::BindInfo`. `DuckDB::BindInfo` still works but emits a deprecation warning.
- rename `DuckDB::InitInfo` to `DuckDB::TableFunction::InitInfo`. `DuckDB::InitInfo` still works but emits a deprecation warning.
- rename `DuckDB::FunctionInfo` to `DuckDB::TableFunction::FunctionInfo`. `DuckDB::FunctionInfo` still works but emits a deprecation warning.

# 1.5.0.2 - 2026-03-22

- add `DuckDB.vector_size` to return the DuckDB vector size (number of rows processed per vectorized operation).
- `DuckDB::ScalarFunction.create`, `DuckDB::ScalarFunction#add_parameter`, `DuckDB::ScalarFunction#return_type=` accept logical type symbol as argument.
- add `DuckDB.default_timezone` configuration (defaults to `:local`) to control how TIMESTAMP and TIME values without time zone are converted to Ruby `Time` (`:utc` or `:local`).

# 1.5.0.1 - 2026-03-17

- enable `DuckDB::ScalarFunction` work with duckdb multi threads.
- fix mysql_query fails

# 1.5.0.0 - 2026-03-15
- bump duckdb to 1.5.0 on CI.

## Breaking changes
- remove `DuckDB::PrepareadStatement#pending_prepared_stream` method. Use `DuckDB::PreparedStatement#pending_prepared` instead.
- remove `DuckDB::Connection#async_query_stream` method. Use `DuckDB::Connection#async_query` instead.
- drop duckdb v1.3.x.

# 1.4.4.0 - 2026-03-07
- `DuckDB::DataChunk#set_value` accepts date.
- add `DuckDB::LogicalType.create_array` to create an array logical type
- add `DuckDB::LogicalType.create_list` to create a list logical type.
- `DuckDB::BindInfo#add_result_column` accepts symbols as column, column type argument.
- add `DuckDB::LogicalType.resolve`.
- add `DuckDB.cast`.
- support TIMESTAMP_TZ column writing Ruby Time object in `DuckDB::DataChunk#set_value`.
- add `DuckDB::MemoryHelper.write_timestamp_tz` method to write a Ruby Time object as a DuckDB TIMESTAMP_TZ (microseconds since Unix epoch UTC) to raw memory.
- support TIMESTAMP column writing Ruby Time object in `DuckDB::DataChunk#set_value`.
- add `DuckDB::MemoryHelper.write_timestamp` method to write a Ruby Time object as a DuckDB timestamp to raw memory.
- add `DuckDB::Connection#expose_as_table` to expose a Ruby object as a queryable DuckDB table function via a registered adapter.
- add `DuckDB::TableFunction.add_table_adapter` to register a table adapter for a Ruby class.
- add `DuckDB::TableFunction.table_adapter_for` to look up a registered table adapter by class.
- add `DuckDB::TableFunction.create` class method for declarative table function creation
  - Automatically sets output.size from return value
  - Supports positional and named parameters
  - Execute block returns row count (0 when done)
  - Simplifies table function development with cleaner API
- add `DuckDB::DataChunk#set_value` method for high-level value writing with automatic type conversion.
- add `DuckDB::MemoryHelper` write methods for all numeric types (boolean, tinyint, smallint, utinyint, usmallint, uinteger, ubigint, float).
- add `DuckDB::Vector#set_validity` method to mark rows as NULL or valid.
- add `DuckDB::Vector#assign_string_element_len` method for BLOB data with null bytes.
- add `DuckDB::Vector#logical_type` method to get the column type of a vector.
- add `DuckDB::TableFunction` class (Phase 1: Core container).
- add `DuckDB::TableFunction#initialize` for standard Ruby allocation pattern.
- add `DuckDB::TableFunction#name=` for setting function name.
- add `DuckDB::TableFunction#add_parameter` for positional parameters.
- add `DuckDB::TableFunction#add_named_parameter` for named parameters.
- add `DuckDB::TableFunction#bind` for setting bind callback (Phase 2).
- add `DuckDB::BindInfo` class for table function bind phase (Phase 2).
- add `DuckDB::BindInfo#parameter_count` for getting parameter count.
- add `DuckDB::BindInfo#get_parameter` for accessing positional parameters.
- add `DuckDB::BindInfo#get_named_parameter` for accessing named parameters.
- add `DuckDB::BindInfo#add_result_column` for defining output schema.
- add `DuckDB::BindInfo#set_cardinality` for performance hints.
- add `DuckDB::BindInfo#set_error` for reporting bind errors.
- add `DuckDB::DataChunk` class for table function output data (Phase 3).
- add `DuckDB::DataChunk#column_count` for getting number of columns.
- add `DuckDB::DataChunk#size` for getting number of rows.
- add `DuckDB::DataChunk#size=` for setting number of rows.
- add `DuckDB::DataChunk#get_vector` for accessing column vectors.
- add `DuckDB::Vector` class for column data access (Phase 3).
- add `DuckDB::Vector#get_data` for raw data pointer access.
- add `DuckDB::Vector#get_validity` for validity mask access.
- add `DuckDB::Vector#assign_string_element` for writing string values.
- add `DuckDB::MemoryHelper` module for writing primitive values to vectors.
- add `DuckDB::MemoryHelper.write_bigint` for writing BIGINT values.
- add `DuckDB::MemoryHelper.write_integer` for writing INTEGER values.
- add `DuckDB::MemoryHelper.write_double` for writing DOUBLE values.
- add `DuckDB::TableFunction#execute` for setting execute callback (Phase 4).
- add `DuckDB::FunctionInfo` class for table function execution context (Phase 4).
- add `DuckDB::FunctionInfo#set_error` for reporting execution errors.
- add `DuckDB::TableFunction#init` for setting init callback (Phase 5).
- add `DuckDB::InitInfo` class for table function initialization context (Phase 5).
- add `DuckDB::InitInfo#set_error` for reporting initialization errors.
- add `DuckDB::Connection#register_table_function` for registering table functions (Phase 6).
- bump duckdb to 1.4.4 on CI.
- add inline style to `DuckDB::Connection#register_scalar_function` (accepts keyword arguments + block).
- add `DuckDB::ScalarFunction.create` class method for declarative API.
- add FLOAT support to `DuckDB::ScalarFunction` return type.
- add BOOLEAN support to `DuckDB::ScalarFunction` return type.
- add DOUBLE support to `DuckDB::ScalarFunction` return type.
- add BIGINT support to `DuckDB::ScalarFunction` return type.
- refactor `DuckDB::ScalarFunction` to use vector_set_value_at helper.
- fix `DuckDB::ScalarFunction` NULL input handling.
- fix `DuckDB::ScalarFunction` INTEGER output type (int32 vs int64).
- add `DuckDB::ScalarFunction#add_parameter`.
- add `DuckDB::ScalarFunction#set_return_type`.
- bump bundler 4.0 in duckdb.gemspec.

# 1.4.3.0 - 2026-01-10
- bump duckdb to 1.4.3 on CI.

# 1.4.2.0 - 2025-12-27
- support Ruby 4.0.0, add Ruby 4.0.0 on CI.
- drop duckdb v1.2.x.
- bump duckdb to 1.3.0.
- bump duckdb to 1.4.2 on CI.

# 1.4.1.1 - 2025-11-03
- DuckDB::Connection#appender_from_query accepts block.
# 1.4.1.0 - 2025-11-01
- add DuckDB::Connection#appender_from_query.
- add DuckDB::Appender.create_query.
- add `DuckDB::LogicalType.boolean`, `DuckDB::LogicalType.tinyint`, `DuckDB::LogicalType.smallint`,
  `DuckDB::LogicalType.integer`, `DuckDB::LogicalType.bigint`, `DuckDB::LogicalType.utinyint`,
  `DuckDB::LogicalType.usmallint`, `DuckDB::LogicalType.uinteger`, `DuckDB::LogicalType.ubigint`,
  `DuckDB::LogicalType.float`, `DuckDB::LogicalType.double`, `DuckDB::LogicalType.timestamp`,
  `DuckDB::LogicalType.date`, `DuckDB::LogicalType.time`, `DuckDB::LogicalType.interval`,
  `DuckDB::LogicalType.hugeint`, `DuckDB::LogicalType.uhugeint`, `DuckDB::LogicalType.varchar`,
  `DuckDB::LogicalType.blob`, `DuckDB::LogicalType.timestamp_s`,
  `DuckDB::LogicalType.timestamp_ms`, `DuckDB::LogicalType.timestamp_ns`,
  `DuckDB::LogicalType.bit`, `DuckDB::LogicalType.time_tz`, `DuckDB::LogicalType.timestamp_tz`.
- add `DuckDB::LogicalType::BOOLEAN`, `DuckDB::LogicalType::TINYINT`, `DuckDB::LogicalType::SMALLINT`,
  `DuckDB::LogicalType::INTEGER`, `DuckDB::LogicalType::BIGINT`, `DuckDB::LogicalType::UTINYINT`,
  `DuckDB::LogicalType::USMALLINT`, `DuckDB::LogicalType::UINTEGER`, `DuckDB::LogicalType::UBIGINT`,
  `DuckDB::LogicalType::FLOAT`, `DuckDB::LogicalType::DOUBLE`, `DuckDB::LogicalType::TIMESTAMP`,
  `DuckDB::LogicalType::DATE`, `DuckDB::LogicalType::TIME`, `DuckDB::LogicalType::INTERVAL`,
  `DuckDB::LogicalType::HUGEINT`, `DuckDB::LogicalType::UHUGEINT`, `DuckDB::LogicalType::VARCHAR`,
  `DuckDB::LogicalType::BLOB`, `DuckDB::LogicalType::TIMESTAMP_S`,
  `DuckDB::LogicalType::TIMESTAMP_MS`, `DuckDB::LogicalType::TIMESTAMP_NS`,
  `DuckDB::LogicalType::BIT`, `DuckDB::LogicalType::TIME_TZ`, `DuckDB::LogicalType::TIMESTAMP_TZ`.
- Support TIMESTAMP_NS infinity, -infinity value.
- bump duckdb to 1.3.2, 1.4.1 on CI.
- add `DuckDB::ValueImpl` class. This class is under construction. You must not use this class directly.
- add `DuckDB::ScalarFunction` class. This class is under construction.
- add `DuckDB::ScalarFunction#set_name`.
- add `DuckDB::LogicalType.new(type_id)` to create a logical type from a type ID.

# 1.3.1.0 - 2025-06-28
- Support TIMESTAMP_S, TIMESTAMP_MS infinity, -infinity value.
- bump duckdb to 1.3.1 on CI.
- drop dcukdb v1.1.x.

# 1.3.0.0 - 2025-05-31
- bump duckdb to 1.3.0 on CI.

## Breaking changes
- `DuckDB::Result#streaming?` is deprecated.
- The second argument of `DuckDB::PendingResult.new` is now meaningless. The result is the same when it is set to true.
- `DuckDB::PreparedStatement#pending_prepared` behaves the same as `DuckDB::PreparedStatement#pending_prepared_stream`.
  - `DuckDB::PreparedStatement#pending_prepared_stream` will be depreacted. Use `pending_prepared` instead.
- `DuckDB::Connection#async_query` behaves the same as `DuckDB::Connection#async_query_stream`.
  - `DuckDB::Connection#async_query_stream` will be deprecated. Use `async_query` instead.
- `DuckDB::Result#chunk_each`, `DuckDB::Result.use_chunk_each`, `DuckDB::Result.use_chunk_each?` are deprecated.

# 1.2.2.0 - 2025-05-11
- drop Ruby 3.1.
- implement `DuckDB::InstanceCache` class.
- bump duckdb to 1.2.2 on CI.
- add `DuckDB::PreparedStatement#bind_uint8`, `DuckDB::PreparedStatement#bind_uint16`,
  `DuckDB::PreparedStatement#bind_uint32`, `DuckDB::PreparedStatement#bind_uint64`.
- add `DuckDB::LogicalType` class.
  - `DuckDB::LogicalType` class is under construction. `DuckDB::LogicalType#internal_type`,
    `DuckDB::LogicalType#dictionary_size`, `DuckDB::LogicalType#dictionary_value_at`,
    `DuckDB::LogicalType#each_dictionary_value`, `DuckDB::LogicalType#alias`, and
    `DuckDB::LogicalType#alias=`are available.

# 1.2.1.0 - 2025-03-30
- bump duckdb v1.2.1 on CI.
- drop duckdb v1.0.0.
- add `DuckDB::LogicalType` class.
  - `DuckDB::LogicalType` class is under construction. `DuckDB::LogicalType#member_count`,
    `DuckDB::LogicalType#member_name_at`, `DuckDB::LogicalType#member_type_at`,
    `DuckDB::LogicalType#each_member_name`, `DuckDB::LogicalType#each_member_type`,
    `DuckDB::LogicalType#child_count`, `DuckDB::LogicalType#child_name_at`,
    `DuckDB::LogicalType#child_type_at`, `DuckDB::LogicalType#each_child_name`, and
    `DuckDB::LogicalType#each_child_type` are available.
- fix error message when `DuckDB::Appender#append_uint16`, `DuckDB::Appender#append_uint32`,
  `DuckDB::Appender#append_uint64`, `DuckDB::Appender#append_float`, `DuckDB::Appender#append_double`,
  `DuckDB::Appender#append_varchar`, `DuckDB::Appender#append_varchar_length`,
  `DuckDB::Appender#append_blob`, `DuckDB::Appender#append_null`, `DuckDB::Appender#append_default`,
  `DuckDB::Appender#append_date`, `DuckDB::Appender#append_interval`, `DuckDB::Appender#append_time`,
  `DuckDB::Appender#append_timestamp`, `DuckDB::Appender#append_hugeint` failed.
- add `DuckDB::PreparedStatement#bind_uhugeint`.

# 1.2.0.0 - 2025-02-24
- bump duckdb to 1.2.0.
- add `DuckDB::LogicalType` class(Thanks to @otegami).
  - `DuckDB::LogicalType` class is under construction. `DuckDB::LogicalType#type`, `DuckDB::LogicalType#width`,
    `DuckDB::LogicalType#scale`, `DuckDB::LogicalType#child_type`, `DuckDB::LogicalType#size`,
    `DuckDB::LogicalType#key_type`, and `DuckDB::LogicalType#value_type` are available.
- add `DuckDB::Appender#error_message`.
- fix error message when `DuckDB::Appender#flush`, `DuckDB::Appender#close`, `DuckDB::Appender#end_row`,
  `DuckDB::Appender#append_bool`, `DuckDB::Appender#append_int8`, `DuckDB::Appender#append_int16`,
  `DuckDB::Appender#append_int32`, `DuckDB::Appender#append_int64`, `DuckDB::Appender#append_uint8` failed.
- `DuckDB::Appender#begin_row` does nothing. Only returns self. `DuckDB::Appender#end_row` is only required.
- bump ruby in CI. use 3.4.2 on MacOS and Ubuntu, 3.4.1 on Windows.

## Breaking changes
- `DuckDB::Result#row_count`, `DuckDB::Result#row_size` are deprecated.
- `DuckDB::Result#use_chunk_each?`, `DuckDB::Result#use_chunk_each=` are deprecated.
- `DuckDB::Result#chunk_each` is deprecated.
-  `DuckDB::Result#each` only works at first time because duckdb_chunk_each C-API is deprecated.
   Calling `DuckDB::Result#each` twice or more does not work.
   ```ruby
   result = con.query('SELECT * FROM table')
   result.each do |record|
     p record # <= this works fine.
   end
   # calling each again does not work.
   result.each do |record|
     p record # <= this will not work
   end
   ```
   If you prefer to use `DuckDB::Result#each` multiple times, set `DuckDB::Result.use_chunk_each = true`.
   But this behavior will be removed in the future release.
   ```ruby
   DuckDB::Result.use_chunk_each = true
   result = con.query('SELECT * FROM table')
   result.each do |record|
     p record # <= this works fine.
   end
   # calling each again works.
   result.each do |record|
     p record # <= this works fine.
   end
   ```
- `DuckDB::Result#streaming?` will be deprecated.

# 1.1.3.1 - 2024-11-27
- fix to `DuckDB::Connection#query` with multiple SQL statements. Calling PreparedStatement#destroy after each statement executed.
- install valgrind in docker development environment.
- add `DuckDB::Appender#append_default`.

# 1.1.3.0 - 2024-11-10
- add `DuckDB::PreparedStatement#bind_decimal`. (Thanks to @otegami)
- bump duckdb to 1.1.3.

# 1.1.2.1 - 2024-11-04
- `DuckDB::Connection#query` accepts multiple SQL statement.
  - When multiple SQL statements are given, `DuckDB::Connection#query` returns the last statement result.
  - `DuckDB::Connection#query` does not support multiple SQL statements with bind parameters. If you pass 2 or more argument,
    `DuckDB::Connection#query` will regard first argument as only one SQL statement and the rest as bind parameters.
- add `DuckDB::ExtracteStatements#each` method.
- add `DuckDB::ExtracteStatementsImpl#destroy` method.
- add `DuckDB::PreparedStatement#prepare`.
- `DuckDB::Connection#prepared_statement` accepts block and calls `PreparedStatement#destroy` after block executed.
    ```ruby
    con.prepared_statement('SELECT * FROM table WHERE id = ?') do |stmt|
      stmt.bind(1)
      stmt.execute
    end
    ```
# 1.1.2.0 - 2024-10-20
- bump duckdb to 1.1.2.
- add `DuckDB::PreparedStatement#destroy`.
- `DuckDB::Connection#query`, `DuckDB::Connection#async_query`, `DuckDB::Connection#async_query_stream` call
  `DuckDB::PreparedStatement#destroy` to free the prepared statement immediately (#775, #781).

# 1.1.1.0 - 2024-10-06
- bump duckdb to 1.1.1.
## Breaking changes
- drop duckdb v0.10.x.

# 1.1.0.1 - 2024-09-21
- add `DuckDB::Connection#prepare`. `DuckDB::Connection#prepare` is an alias of `DuckDB::Connection#prepared_statement`.

# 1.1.0.0 - 2024-09-15
- drop ruby 3.0.x.
- bump duckdb to 1.1.0.
- Add `DuckDB::PendingResult#execute_check_state` to check the state of the pending result.
- Add `DuckDB::PreparedStatement#clear_bindings` to clear all bindings.
- Add `DuckDB::PreparedStatement#param_type` to get the type of the paramerter type.
  - The return value is one of the `:invalid`, `:boolean`, `:tinyint`, `:smallint`, `:integer`, `:bigint`, `:utinyint`,
    `:usmallint`, `:uinteger`, `:ubigint`, `:float`, `:double`, `:timestamp`, `:date`, `:time`, `:interval`, `:hugeint`,
    `:uhugeint`, `:varchar`, `:blob`, `:decimal`, `:timestamp_s`, `:timestamp_ms`, `:timestamp_ns`, `:enum`, `:list`,
    `:struct`, `:map`, `:array`, `:uuid`, `:union`, `:bit`, `:time_tz`, `:timestamp_tz`.
- Add `DuckDB::PreparedStatement#statement_type` to get the type of the statement.
  - The return value is one of the `:invalid`, `:select`, `:insert`, `:update`, `:explain`, `:delete`, `:prepare`, `:create`,
    `:execute`, `:alter`, `:transaction`, `:copy`, `:analyze`, `:variable_set`, `:create_func`,
    `:drop`, `:export`, `:pragma`, `:vacuum`, `:call`, `:set`, `:load`, `:relation`, `:extension`,
    `:logical_plan`, `:attach`, `:detach`, `:multi`.
- Add `DuckDB::Result#statement_type` to get the return type of the statement.
  - The return value is one of the `:invalid`, `:select`, `:insert`, `:update`, `:explain`, `:delete`, `:prepare`, `:create`,
    `:execute`, `:alter`, `:transaction`, `:copy`, `:analyze`, `:variable_set`, `:create_func`,
    `:drop`, `:export`, `:pragma`, `:vacuum`, `:call`, `:set`, `:load`, `:relation`, `:extension`,
    `:logical_plan`, `:attach`, `:detach`, `:multi`.
- Add `DuckDB::Result#return_type` to get the return type of the result.
  - The return value is one of the `:invalid`, `:query_result`, `:rows_changed`, `:nothing`.
- The following method will be deprecated.
  - `DuckDB::Result#use_chunk_each?`
  - `DuckDB::Result#use_chunk_each=`

## Breaking changes
- drop duckdb v0.9.x.
  - skip to check duckdb_parameter_name is available.
- The following methods are obsoleted.
  - `DuckDB::Result#_null?`
  - `DuckDB::Result#_to_boolean`
  - `DuckDB::Result#_to_smallint`
  - `DuckDB::Result#_to_utinyint`
  - `DuckDB::Result#_to_integer`
  - `DuckDB::Result#_to_bigint`
  - `DuckDB::Result#_to_hugeint`
  - `DuckDB::Result#_to_hugeint_internal`
  - `DuckDB::Result#__to_hugeint_internal`
  - `DuckDB::Result#_to_decimal`
  - `DuckDB::Result#_to_decimal_internal`
  - `DuckDB::Result#__to_decimal_internal`
  - `DuckDB::Result#_to_float`
  - `DuckDB::Result#_to_double`
  - `DuckDB::Result#_to_string`
  - `DuckDB::Result#_to_string_internal`
  - `DuckDB::Result#_to_blob`
  - `DuckDB::Result#to_value`
  - `DuckDB::Result#row`
- `DuckDB::Result#use_chunk_each?` is always true.
- `DuckDB::Result#use_chunk_each=` always ignores the argument.
- `DuckDB::Result#each` always works the same as `DuckDB::Result#chunk_each`.

# 1.0.0.2 - 2024-06-23
- DuckDB::Result supports TIMESTAMPTZ column type (only when DuckDB::Result.use_chunk_each is true).
  - Supporting TIMESTAMPTZ is experimental.
- DuckDB::Result supports TIMETZ column type (only when DuckDB::Result.use_chunk_each is true).
- DuckDB::Result supports TIMESTAMP_NS column type (only when DuckDB::Result.use_chunk_each is true).
- DuckDB::Result supports TIMESTAMP_MS column type (only when DuckDB::Result.use_chunk_each is true).
- DuckDB::Result supports TIMESTAMP_S column type (only when DuckDB::Result.use_chunk_each is true).
- DuckDB::Result supports STRUCT column type (only when DuckDB::Result.use_chunk_each is true).
- DuckDB::Result supports MAP column type (only when DuckDB::Result.use_chunk_each is true).
- DuckDB::Result supports UNION column type (only when DuckDB::Result.use_chunk_each is true).
- DuckDB::Result supports BIT column type (only when DuckDB::Result.use_chunk_each is true).

# 1.0.0.1 - 2024-06-16
- support fetch the value from UHUGEINT type column.
- add `DuckDB::Appender#append_uhugeint`.
- DuckDB::Result supports ARRAY column type (only when DuckDB::Result.use_chunk_each is true).
- DuckDB::Result supports LIST column type (only when DuckDB::Result.use_chunk_each is true).
  Thanks to stephenprater.

# 1.0.0.0 - 2024-06-08
- bump duckdb to 1.0.0.
- add `DuckDB::ExtractedStatements` class.
- add `DuckDB::ExtractedStatements#size`.
- add `DuckDB::ExtractedStatements#prepared_statement`.
- raise error when `DuckDB::ExtractedStatements#new` is called with invalid SQL.
- The following public/private methods will be deprecated.
  - `DuckDB::Result#streaming?`
  - `DuckDB::Result#_null?`
  - `DuckDB::Result#_to_boolean`
  - `DuckDB::Result#_to_smallint`
  - `DuckDB::Result#_to_utinyint`
  - `DuckDB::Result#_to_integer`
  - `DuckDB::Result#_to_bigint`
  - `DuckDB::Result#_to_hugeint`
  - `DuckDB::Result#_to_hugeint_internal`
  - `DuckDB::Result#__to_hugeint_internal`
  - `DuckDB::Result#_to_decimal`
  - `DuckDB::Result#_to_decimal_internal`
  - `DuckDB::Result#__to_decimal_internal`
  - `DuckDB::Result#_to_float`
  - `DuckDB::Result#_to_double`
  - `DuckDB::Result#_to_string`
  - `DuckDB::Result#_to_string_internal`
  - `DuckDB::Result#_to_blob`
  - `DuckDB::Result.use_chunk_each=`
  - `DuckDB::Result#use_chunk_each?`

## Breaking changes
- DuckDB::Result.use_chunk_each is true by default.
  If you want to use the old behavior, set `DuckDB::Result.use_chunk_each = false`.
  But the old behavior will be removed in the future release.

# 0.10.3.0 - 2024-05-25
- bump to duckdb v0.10.3.

# 0.10.2.0 - 2024-04-20
- remove version from docker-compose.yml.
- bump to duckdb v0.10.2.

# 0.10.1.1 - 2024-03-31
- fix error using binding with name (issue #612).
  Thanks to pere73.

# 0.10.1.0 - 2024-03-22
- drop duckdb v0.8.x.
- fix column type failures with duckdb v0.10.1.

# 0.10.0.0 - 2024-02-18
- bump to duckdb v0.10.0.
- fix building error with duckdb v0.10.0.
- bundle update to bump nokogiri from 1.16.0 to 1.16.2.
- fix Decimal type conversion.

## Breaking changes

- `DuckDB::Connection#query_progress` returns `DuckDB::QueryProgress` object only when duckdb library version is 0.10.0 or later.
  - The available methods are `DuckDB::QueryProgress#percentage`, `DuckDB::QueryProgress#rows_processed`, `DuckDB::QueryProgress#total_rows_to_process`.

# 0.9.2.3 - 2023-12-29
- fix bigdecimal warning with Ruby 3.3.0.

# 0.9.2.2 - 2023-12-26
- bump Ruby to 3.3.0 on CI.

## Breaking changes
- drop Ruby 2.7.

# 0.9.2.1 - 2023-12-24
- support Time column in `DuckDB#Result#chunk_each`.
- add `DuckDB::Interval#eql?`.

# 0.9.2 - 2023-11-26
- add `DuckDB::Connection#async_query_stream`.
- `DuckDB::PendingResult` accepts second argument. If the second argument is
  true, `PendingResult#execute_pending` returns streaming `DuckDB::Result` object.
- add `DuckDB::PreparedStatement#pending_prepared_stream`
- add `DuckDB::Result#streaming?`.

# 0.9.1.2 - 2023-11-05
- add `DuckDB::Connection#interrupt`, `DuckDB::Connection#query_progress`.
- add `DuckDB::Connection#async_query`, alias method `async_execute`.

# 0.9.1.1 - 2023-10-29
- change default branch to main from master.
- add `DuckDB::PendingResult` class.
- add `DuckDB::PendingResult#state`.
- add `DuckDB::PendingResult#execute_task`.
- add `DuckDB::PendingResult#execute_pending`.
- add `DuckDB::PreparedStatement#pending_prepared`.

## Breaking Changes
- drop duckdb v0.7.x.

# 0.9.1 - 2023-10-14
- add `DuckDB::PreparedStatement#parameter_name`.
- bump duckdb to 0.9.1.

# 0.9.0.1 - 2023-10-08
- add `DuckDB::PreparedStatement#bind_parameter_index`.
- `DuckDB::Connection#query` accepts SQL with named bind parameters.

# 0.9.0 - 2023-09-30
- bump duckdb to 0.9.0.

## Breaking Changes
- deprecation warning when `DuckDB::Result.each` calling with `DuckDB::Result.use_chunk_each` is false.
  The `each` behavior will be same as `DuckDB::Result.chunk_each` in the future.
  set `DuckDB::Result.use_chunk_each = true` to suppress the warning.
- `DuckDB::Result#chunk_each` returns `DuckDB::Interval` class when the column type is INTERVAL.

# 0.8.1.3
- Fix BigDecimal conversion.

# 0.8.1.2
- Fix BigDecimal conversion when the value is 0.
  Thanks to shreeve.

# 0.8.1.1
- DuckDB::Result#chunk_each supports:
  - UTINYINT
  - USMALLINT
  - UINTEGER
  - UBIGINT
- fix memory leak of:
  - `DuckDB::Result#_enum_dictionary_value`
  - `DuckDB::Result#_enum_dictionary_size`
  - `DuckDB::Result#_enum_internal_type`

# 0.8.1
- bump duckdb to 0.8.1.
- add `DuckDB::Result#chunk_each`, `DuckDB::Result.use_chunk_each=`, `DuckDB::Result#use_chunk_each?`
  The current behavior of `DuckDB::Result#each` is same as older version.
  But `DuckDB::Result#each` behavior will be changed like as `DuckDB::Result#chunk_each` in near future release.
  And there are some breaking changes.
  Write `DuckdDB::Result.use_chunk_each = true` if you want to try new behavior.
    ```ruby
    DuckDB::Result.use_chunk_each = true

    result = con.query('SELECT ....')
    result.each do |record| # <= each method behavior is same as DuckDB::Result#chunk_each
      ...
    end
    ```
  Thanks to @stephenprater.
- support enum type in DuckDB::Result#chunk_each.
- support uuid type in DuckDB::Result#chunk_each.

## Breaking Changes

- DuckDB::Config.set_config does not raise exception when invalid key specified.
  Instead, DuckDB::Database.open raises DuckDB::Error with invalid key configuration.

# 0.8.0
- bump duckdb to 0.8.0
- add DuckDB::Result#_to_decimal_internal
- add DuckDB::Result#_to_hugeint_internal

## Breaking Changes
- DuckDB::Result returns BigDecimal object instead of String object if the column type is DECIMAL.

# 0.7.1
- bump duckdb to 0.7.1
- fix docker build error on M1 Mac

# 0.7.0
- bump duckdb to 0.7.0
- fix have_func argument order
- remove unused variable in test
- add DuckDB::LIBRARY_VERSION
- add DuckDB::Result#_to_string_internal
- add DuckDB::Result#__to_hugeint_internal
- add DuckDB::Result#__to_decimal_internal
- add Ruby 3.2.1 on CI test
- add Ruby mswin on CI test
## Breaking Changes
- drop Ruby 2.6

# 0.6.1
- bump Ruby to 3.2.0 on CI
- fix deprected warning (double_heap is deprecated in GC.verify_compaction_references) with Ruby 3.2.0 on CI
- bump duckdb to 0.6.1 on CI
- add DuckDB::PreparedStatement#bind_hugeint_internal
- fix gem install error on M1 MacOS
- implement DuckDB.library_version
- use duckdb_value_string instead of duckdb_value_varchar if duckdb_value_string is available.
- bump Ruby to 3.2.0rc1
- bump duckdb to 0.6.0

## Breaking Changes
- drop duckdb <= 0.4.x. ruby-duckdb supports duckdb >= 0.5.0

# 0.5.1.1
- bug fix: reading the boolean column

# 0.5.1
- bump duckdb to 0.5.1

# 0.5.0
- update bundle version of Gemfile.lock
- add ruby ucrt test on Windows
- use TypedData_Wrap_Struct, TypedData_Get_Struct
- bump duckdb to 0.5.0
- fix utf-8 encoding.
- add DuckDB::Result#enum_dictionary_values
- add DuckDB::Result#row_count, DuckDB::Result#row_size(alias of row_count).
- add DuckDB::Result#column_count, DuckDB::Result#column_size(alias of column_count).

## Breaking Changes
- bind_varchar does not raised DuckDB::Error when the binding column is date or datetime.

# 0.3.4.0
- bump duckdb to 0.3.4

# 0.3.3.0
- DuckDB::Column#type supports :decimal.
- bump duckdb to 0.3.3.
- bump Ruby to 2.6.10, 2.7.6, 3.0.4, 3.1.2.

# 0.3.2.0

- bind_time, bind_timestamp, bind_date, bind_timeinterval to DuckDB::PreparedStatement
- bump duckdb 0.3.2
- bump Ruby to 3.1.1, add Ruby mingw in CI.
- bump Ruby to 2.6.9, 2.7.5, 3.0.3 in CI.

## BREAKING CHANGE
- drop duckdb <= 0.2.8

# 0.3.1.0

- bump duckdb to 0.3.1 in CI.
- bump duckdb to 0.3.0 in CI.
- append_time, append_date, append_timestamp of DuckDB::Appender accept argument
  having to_str to convert time string.

# 0.2.9.0

- add DuckDB::Appender#append
  - breaking change.
    - append_timestamp is called when the argument is Time object.
    - append_date is called when the argument is Date object.
- add DuckDB::Appender#append_timestamp.
- add DuckDB::Appender#append_interval. append_interval is expremental.
- add DuckDB::Result#rows_changed
- refactoring DuckDB::Append#append_hugeint with duckdb v0.2.9
- test 2 versions of duckdb on github actions macos CI.
- fix windows CI failes
- update github actions CI on ubuntu
- fix to build with duckdb v0.2.9
- use duckdb_prepare_error when get error message of prepared statement.
- add DuckDB::Appender#append_date
- add DuckDB::Appender#append_time

# 0.2.8.0

- DuckDB::Database.open accepts 2-nd argument as DuckDB::Config object.
- add DuckDB::Config
- bump duckdb to 0.2.8 in CI
- bump Ruby to 2.6.8, 2.7.4, 3.0.2 in CI

# 0.2.7.0

- call duckdb_free after calling duckdb_value_blob, duckdb_value_varchar.
- bump DuckDB to v0.2.7 in CI
- rake build on Windows in github actions.
  - There is a issue (LoadError) when running rake test on Windows (in GitHub actions).

# 0.2.6.1

- add DuckDB::PreparedStatement#bind_int8
- DuckDB::Connection#appender accepts block.
- add DuckDB::Appender#append_row.
- support HUGEINT type.
- add DuckDB::Appender#append.
- rename PreparedStatement#bind_boolean to PreparedStatement#bind_bool.
- add DuckDB::Connection#appender.

# 0.2.6.0

- change version policy
  - ruby-duckdb W.X.Y.Z supports duckdb W.X.Y
- add DuckDB::Appender
- bump DuckDB to v0.2.6 in CI.
- remove unnecessary duckdb header file from MacOS CI.
- add DuckDB::Connection#prepared_statement.

## 0.0.12

- bump DuckDB to v0.2.5
- support BLOB type (with DuckDB version 0.2.5 or later)

## 0.0.11

- fix failure in test_close in test/duckdb_test/database_test.rb because DuckDB error message was changed.
- bump DuckDb to v0.2.4
- add test CI with Ruby 3.0.0
- add test CI on MacOS.
- bunp DuckDB to v0.2.3

## 0.0.10

- bump DuckDB to v0.2.2
- fix to build failure on MacOS.

## 0.0.9

- bump DuckDB to v0.2.1
- bump Ruby to v2.7.2
- bunmp DuckDB to v0.2.0

## 0.0.8.1

- update Gemfile.lock
- unsupport Ruby 2.4

## 0.0.8

- remove test with Ruby 2.4.10
- bump DuckDB to v0.1.8
- bump DuckDB to v0.1.8
- bump DuckDB to v0.1.7
  - current ruby-duckdb supports DuckDB version 0.1.5 and 0.1.6
- support Ruby 2.7.1
- bump DuckDB to v0.1.6
  - current ruby-duckdb supports DuckDB version 0.1.5 and 0.1.6
- DuckDB::Connection#connect accepts block
- add DuckDB::Connection#connect
- DuckDB::Database#connect accepts block
- DuckDB::Database.open accepts block
- update duckdb.gemspec, required ruby version >= 2.4.0

## 0.0.7

- bump DuckDB to v0.1.5
  - DuckDB version must be 0.1.5 or later.
- add DuckDB::Connection#connect, alias method open
- add DuckDB::Connection#disconnect, alias method close
- add DuckDB::Database#close

## 0.0.6

- add alias `execute` of `DuckDB::Connection#query`
- support `duckdb version 0.1.3`
- add `DuckDB:PreparedStatement`
- create CI (GitHub Actions / Travis-CI)
- create database only once in result_test.rb

## 0.0.5

- add `DuckDB::Error`
- `DuckDB::Result#each` convert DuckDB number value to Ruby's number
- `DuckDB::Result#each` convert DuckDB NULL value to nil
- `DuckDB::Result#each` returns Enumerator object when block is not given
- `DuckDB::Result` include `Enumerable`
- add test for `DuckDB::Result`
- add test for `DuckDB::Connection`
- fix description in duckdb.gemspec

## 0.0.4

- add test for `DuckDB::Database`
- rename module name to `DuckDB` from `Duckdb`

## 0.0.3

- rename native extension name to duckdb_native

## 0.0.2

- fix gem install error

## 0.0.1

- first release
