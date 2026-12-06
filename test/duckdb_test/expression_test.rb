# frozen_string_literal: true

require 'test_helper'

module DuckDBTest
  class ExpressionTest < Minitest::Test
    def setup
      @db = DuckDB::Database.open
      @conn = @db.connect
    end

    def teardown
      @conn.disconnect
      @db.close
    end

    # --- foldable? ---
    # Expression#foldable? returns true when the expression can be evaluated
    # at planning time (literal constants, constant arithmetic), and false
    # when it depends on runtime data (column references, non-deterministic
    # functions).

    def test_foldable_is_true_for_literal_integer
      expr, _ctx = bind_argument_of('test_foldable_int', :integer, 'SELECT test_foldable_int(42)')

      assert_predicate expr, :foldable?
    end

    def test_foldable_is_true_for_literal_varchar
      expr, _ctx = bind_argument_of('test_foldable_str', :varchar, "SELECT test_foldable_str('hello')")

      assert_predicate expr, :foldable?
    end

    def test_foldable_is_true_for_constant_arithmetic
      expr, _ctx = bind_argument_of('test_foldable_arith', :bigint, 'SELECT test_foldable_arith((40 + 2)::BIGINT)')

      assert_predicate expr, :foldable?
    end

    def test_foldable_is_false_for_column_reference
      @conn.execute('CREATE TABLE t_foldable_col (x INTEGER)')
      @conn.execute('INSERT INTO t_foldable_col VALUES (1)')
      expr, _ctx = bind_argument_of('test_foldable_col', :integer, 'SELECT test_foldable_col(x) FROM t_foldable_col')

      refute_predicate expr, :foldable?
    end

    def test_foldable_is_false_for_non_deterministic_function
      expr, _ctx = bind_argument_of('test_foldable_rand', :double, 'SELECT test_foldable_rand(random())')

      refute_predicate expr, :foldable?
    end

    # --- fold ---
    # Expression#fold(client_context) evaluates a foldable expression at
    # planning time and returns a native Ruby object holding the constant result.
    # The client_context is obtained from bind_info.client_context inside the
    # scalar function bind callback, and can only be used there.
    # Calling fold on a non-foldable expression raises DuckDB::Error.
    #
    # Usage:
    #   sf.set_bind do |bind_info|
    #     expr           = bind_info.get_argument(0)
    #     client_context = bind_info.client_context
    #     value          = expr.fold(client_context)   # => Integer, String, Float, ...
    #   end

    def test_fold_returns_integer_for_integer_literal
      value = fold_argument_of('test_fold_int', :integer, 'SELECT test_fold_int(42)')

      assert_equal 42, value
    end

    def test_fold_returns_string_for_varchar_literal
      value = fold_argument_of('test_fold_str', :varchar, "SELECT test_fold_str('hello')")

      assert_equal 'hello', value
    end

    def test_fold_returns_integer_for_constant_arithmetic
      value = fold_argument_of('test_fold_arith', :bigint, 'SELECT test_fold_arith((40 + 2)::BIGINT)')

      assert_equal 42, value
    end

    def test_fold_raises_for_non_foldable_expression
      @conn.execute('CREATE TABLE t_fold_col (x INTEGER)')
      @conn.execute('INSERT INTO t_fold_col VALUES (1)')
      assert_raises(DuckDB::Error) do
        fold_argument_of('test_fold_col', :integer, 'SELECT test_fold_col(x) FROM t_fold_col')
      end
    end

    def test_fold_returns_time_for_timestamp_literal # rubocop:disable Minitest/MultipleAssertions
      value = fold_argument_of(
        'test_fold_ts', :timestamp,
        "SELECT test_fold_ts('2025-01-15 12:34:56.123456'::TIMESTAMP)"
      )

      assert_instance_of Time, value
      assert_equal 2025,    value.year
      assert_equal 1,       value.month
      assert_equal 15,      value.day
      assert_equal 12,      value.hour
      assert_equal 34,      value.min
      assert_equal 56,      value.sec
      assert_equal 123_456, value.usec
    end

    def test_fold_returns_date_for_date_literal # rubocop:disable Minitest/MultipleAssertions
      value = fold_argument_of(
        'test_fold_date', :date,
        "SELECT test_fold_date('2025-06-30'::DATE)"
      )

      assert_instance_of Date, value
      assert_equal 2025, value.year
      assert_equal 6,    value.month
      assert_equal 30,   value.day
    end

    def test_fold_returns_time_for_time_literal # rubocop:disable Minitest/MultipleAssertions
      value = fold_argument_of(
        'test_fold_time', :time,
        "SELECT test_fold_time('12:34:56.123456'::TIME)"
      )

      assert_instance_of Time, value
      assert_equal 12,      value.hour
      assert_equal 34,      value.min
      assert_equal 56,      value.sec
      assert_equal 123_456, value.usec
    end

    def test_fold_returns_time_for_timestamp_s_literal # rubocop:disable Minitest/MultipleAssertions
      value = fold_argument_of(
        'test_fold_ts_s', :timestamp_s,
        "SELECT test_fold_ts_s('2025-03-15 08:30:45'::TIMESTAMP_S)",
        return_type: :bigint,
        function: ->(_v) { 0 }
      )

      assert_instance_of Time, value
      assert_equal 2025, value.year
      assert_equal 3,    value.month
      assert_equal 15,   value.day
      assert_equal 8,    value.hour
      assert_equal 30,   value.min
      assert_equal 45,   value.sec
    end

    def test_fold_returns_time_for_timestamp_ms_literal # rubocop:disable Minitest/MultipleAssertions
      value = fold_argument_of(
        'test_fold_ts_ms', :timestamp_ms,
        "SELECT test_fold_ts_ms('2025-06-20 14:22:33'::TIMESTAMP_MS)",
        return_type: :bigint,
        function: ->(_v) { 0 }
      )

      assert_instance_of Time, value
      assert_equal 2025, value.year
      assert_equal 6,    value.month
      assert_equal 20,   value.day
      assert_equal 14,   value.hour
      assert_equal 22,   value.min
      assert_equal 33,   value.sec
    end

    def test_fold_returns_time_for_timestamp_ns_literal # rubocop:disable Minitest/MultipleAssertions
      value = fold_argument_of(
        'test_fold_ts_ns', :timestamp_ns,
        "SELECT test_fold_ts_ns('2025-09-10 20:11:59'::TIMESTAMP_NS)",
        return_type: :bigint,
        function: ->(_v) { 0 }
      )

      assert_instance_of Time, value
      assert_equal 2025, value.year
      assert_equal 9,    value.month
      assert_equal 10,   value.day
      assert_equal 20,   value.hour
      assert_equal 11,   value.min
      assert_equal 59,   value.sec
    end

    def test_fold_returns_time_for_time_tz_literal # rubocop:disable Minitest/MultipleAssertions
      value = fold_argument_of(
        'test_fold_time_tz', :time_tz,
        "SELECT test_fold_time_tz('08:30:45+05:30'::TIMETZ)",
        return_type: :bigint,
        function: ->(_v) { 0 }
      )

      assert_instance_of Time, value
      assert_equal 8,     value.hour
      assert_equal 30,    value.min
      assert_equal 45,    value.sec
      assert_equal 19_800, value.utc_offset
    end

    def test_fold_returns_time_for_timestamp_tz_literal # rubocop:disable Minitest/MultipleAssertions
      value = fold_argument_of(
        'test_fold_ts_tz', :timestamp_tz,
        "SELECT test_fold_ts_tz('2025-06-15 10:30:45+00'::TIMESTAMPTZ)",
        return_type: :bigint,
        function: ->(_v) { 0 }
      )

      assert_instance_of Time, value
      assert_equal 2025, value.year
      assert_equal 6,    value.month
      assert_equal 15,   value.day
      assert_equal 10,   value.hour
      assert_equal 30,   value.min
      assert_equal 45,   value.sec
      assert_equal 0,    value.utc_offset
    end

    def test_fold_returns_integer_for_hugeint_literal
      value = fold_argument_of(
        'test_fold_hugeint', :hugeint,
        'SELECT test_fold_hugeint(18446744073709551616::HUGEINT)',
        return_type: :bigint,
        function: ->(_v) { 0 }
      )

      assert_instance_of Integer, value
      assert_equal 18_446_744_073_709_551_616, value
    end

    def test_fold_returns_integer_for_uhugeint_literal
      value = fold_argument_of(
        'test_fold_uhugeint', :uhugeint,
        'SELECT test_fold_uhugeint(170141183460469231731687303715884105728::UHUGEINT)',
        return_type: :bigint,
        function: ->(_v) { 0 }
      )

      assert_instance_of Integer, value
      assert_equal 170_141_183_460_469_231_731_687_303_715_884_105_728, value
    end

    def test_fold_returns_interval_for_interval_literal # rubocop:disable Minitest/MultipleAssertions
      value = fold_argument_of(
        'test_fold_interval', :interval,
        "SELECT test_fold_interval('1 year 2 months 3 days 04:05:06'::INTERVAL)",
        return_type: :bigint,
        function: ->(_v) { 0 }
      )

      assert_instance_of DuckDB::Interval, value
      assert_equal 14,             value.interval_months
      assert_equal 3,              value.interval_days
      assert_equal 14_706_000_000, value.interval_micros
    end

    def test_fold_returns_string_for_uuid_literal
      value = fold_argument_of(
        'test_fold_uuid', :uuid,
        "SELECT test_fold_uuid('550e8400-e29b-41d4-a716-446655440000'::UUID)",
        return_type: :varchar,
        function: ->(_v) { '' }
      )

      assert_equal '550e8400-e29b-41d4-a716-446655440000', value
    end

    def test_fold_with_client_context_used_after_bind_callback_raises
      expr, client_context = bind_argument_of('test_fold_stale_ctx', :integer, 'SELECT test_fold_stale_ctx(42)')

      assert_raises(DuckDB::Error) { expr.fold(client_context) }
    end

    private

    # Like bind_argument_of, but folds the first argument inside the bind callback
    # (a client context is only valid there) and returns the folded value.
    # A DuckDB::Error raised by fold is re-raised here.
    def fold_argument_of(func_name, type, sql, return_type: type, function: ->(v) { v })
      value = error = nil
      sf = build_scalar_function(func_name, type, return_type: return_type, function: function)
      sf.set_bind do |b|
        value = b.get_argument(0).fold(b.client_context)
      rescue DuckDB::Error => e
        error = e
      end
      @conn.register_scalar_function(sf)
      @conn.execute(sql)
      raise error if error

      value
    end

    # Registers a scalar function, executes sql, and returns
    # [expression, client_context] captured from the first argument during bind.
    # The returned client_context is already invalidated (the bind callback has
    # returned); use fold_argument_of to fold.
    # +return_type+ defaults to +type+ but can be overridden when the parameter
    # type is not valid as a scalar function return type (e.g. :timestamp_s).
    # +function+ is the body passed to set_function; defaults to a pass-through.
    def bind_argument_of(func_name, type, sql, return_type: type, function: ->(v) { v })
      expr = ctx = nil
      sf = build_scalar_function(func_name, type, return_type: return_type, function: function)
      sf.set_bind do |b|
        expr = b.get_argument(0)
        ctx = b.client_context
      end
      @conn.register_scalar_function(sf)
      @conn.execute(sql)
      [expr, ctx]
    end

    def build_scalar_function(func_name, type, return_type: type, function: ->(v) { v })
      sf = DuckDB::ScalarFunction.new
      sf.name = func_name
      sf.return_type = return_type
      sf.add_parameter(type)
      sf.set_function(&function)
      sf
    end
  end
end
