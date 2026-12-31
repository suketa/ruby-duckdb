# frozen_string_literal: true

require 'test_helper'

module DuckDBTest
  class TableFunctionLocalInitTest < Minitest::Test
    def setup
      @database = DuckDB::Database.open
      @connection = @database.connect
      @connection.execute('SET threads=1')
    end

    def teardown
      @connection.disconnect
      @database.close
    end

    def test_local_init_data_round_trip
      skip 'GC.compact hangs on Windows in parallel test execution' if Gem.win_platform?

      table_function = build_table_function('local_round_trip')
      table_function.local_init do |init_info|
        init_info.init_data = { token: 'local-round-trip' }
        GC.compact
      end
      observed = nil
      table_function.execute do |func_info, output|
        observed = func_info.local_init_data
        output.size = 0
      end

      run_query(table_function, 'SELECT * FROM local_round_trip()')

      assert_equal({ token: 'local-round-trip' }, observed)
    end

    def test_local_init_gc_compaction_safety
      skip 'GC.compact not available' unless GC.respond_to?(:compact)

      table_function = build_table_function('local_gc_compact')
      table_function.local_init { |init_info| init_info.init_data = { token: 'local-compact' } }
      observed = nil
      table_function.execute do |func_info, output|
        observed = func_info.local_init_data
        output.size = 0
      end
      @connection.register_table_function(table_function)

      GC.compact
      @connection.query('SELECT * FROM local_gc_compact()').each.to_a

      assert_equal({ token: 'local-compact' }, observed)
    end

    def test_init_info_init_data_setter_returns_self_in_local_init
      table_function = build_table_function('local_init_data_setter')
      init_info_obj = nil
      returned = nil
      table_function.local_init do |init_info|
        init_info_obj = init_info
        returned = init_info.public_send(:init_data=, { token: 'local' })
      end
      table_function.execute { |_func_info, output| output.size = 0 }

      run_query(table_function, 'SELECT * FROM local_init_data_setter()')

      assert_same init_info_obj, returned
    end

    def test_local_init_without_block
      table_function = DuckDB::TableFunction.new

      error = assert_raises(ArgumentError) do
        table_function.local_init
      end

      assert_equal 'block is required for local_init', error.message
    end

    def test_local_init_data_nil_without_local_init
      table_function = build_table_function('local_without_local_init')
      observed = :unset
      table_function.execute do |func_info, output|
        observed = func_info.local_init_data
        output.size = 0
      end

      run_query(table_function, 'SELECT * FROM local_without_local_init()')

      assert_nil observed
    end

    def test_local_init_data_nil_when_unset
      table_function = build_table_function('local_sets_nothing')
      table_function.local_init { |_init_info| nil }
      observed = :unset
      table_function.execute do |func_info, output|
        observed = func_info.local_init_data
        output.size = 0
      end

      run_query(table_function, 'SELECT * FROM local_sets_nothing()')

      assert_nil observed
    end

    def test_local_init_data_last_set_wins
      table_function = build_table_function('local_last_set_wins')
      table_function.local_init do |init_info|
        init_info.init_data = { which: 'first' }
        init_info.init_data = { which: 'second' }
      end
      observed = nil
      table_function.execute do |func_info, output|
        observed = func_info.local_init_data
        output.size = 0
      end

      run_query(table_function, 'SELECT * FROM local_last_set_wins()')

      assert_equal({ which: 'second' }, observed)
    end

    def test_local_init_data_is_independent_of_init_data
      table_function = build_table_function('local_and_global')
      table_function.init { |init_info| init_info.init_data = :global }
      table_function.local_init { |init_info| init_info.init_data = :local }
      observed = nil
      table_function.execute do |func_info, output|
        observed = [func_info.init_data, func_info.local_init_data]
        output.size = 0
      end

      run_query(table_function, 'SELECT * FROM local_and_global()')

      assert_equal %i[global local], observed
    end

    def test_local_init_data_is_independent_per_scan
      table_function = build_table_function('local_per_scan')
      values = [1, 2, 3]
      table_function.local_init { |init_info| init_info.init_data = { pos: 0 } }
      table_function.execute do |func_info, output|
        state = func_info.local_init_data
        if state[:pos] < values.size
          output.set_value(0, 0, values[state[:pos]])
          state[:pos] += 1
          output.size = 1
        else
          output.size = 0
        end
      end

      rows = run_query(table_function, 'SELECT * FROM local_per_scan() a POSITIONAL JOIN local_per_scan() b')

      assert_equal [[1, 1], [2, 2], [3, 3]], rows
    end

    def test_local_init_exception_handling
      failing = build_table_function('local_init_raises')
      failing.local_init do |init_info|
        init_info.init_data = { token: 'set before raise' }
        raise 'local init boom'
      end
      failing.execute { |_func_info, output| output.size = 0 }
      @connection.register_table_function(failing)

      error = assert_raises(DuckDB::Error) { @connection.query('SELECT * FROM local_init_raises()') }
      assert_match(/local init boom/, error.message)

      assert_equal({ token: 'after error' }, round_trip_local_init_data('local_after_error', { token: 'after error' }))
    end

    def test_init_info_creation_error_fails_the_query
      table_function = build_table_function('local_init_info_raises')
      fail_next_init_info = false
      block_ran = false
      table_function.init { |_init_info| fail_next_init_info = true }
      table_function.local_init { |_init_info| block_ran = true }
      table_function.execute { |_func_info, output| output.size = 0 }
      @connection.register_table_function(table_function)

      DuckDB::TableFunction::InitInfo.define_method(:initialize) do
        next unless fail_next_init_info

        fail_next_init_info = false
        raise 'init info boom'
      end
      begin
        error = assert_raises(DuckDB::Error) { @connection.query('SELECT * FROM local_init_info_raises()') }
      ensure
        remove_init_info_initialize
      end

      assert_match(/init info boom/, error.message)
      refute block_ran
    end

    def test_init_info_used_after_local_init_callback_raises
      table_function = build_table_function('local_init_info_stale')
      saved_init_info = nil
      table_function.local_init do |init_info|
        saved_init_info = init_info
        init_info.init_data = { token: 'stale' }
      end
      table_function.execute { |_func_info, output| output.size = 0 }

      run_query(table_function, 'SELECT * FROM local_init_info_stale()')

      assert_raises(DuckDB::Error) { saved_init_info.init_data = { token: 'late' } }
    end

    def test_init_info_used_after_failed_local_init_raises
      table_function = build_table_function('local_init_info_stale_after_error')
      saved_init_info = nil
      table_function.local_init do |init_info|
        saved_init_info = init_info
        raise 'local init boom'
      end
      table_function.execute { |_func_info, output| output.size = 0 }
      @connection.register_table_function(table_function)

      assert_raises(DuckDB::Error) { @connection.query('SELECT * FROM local_init_info_stale_after_error()') }
      assert_raises(DuckDB::Error) { saved_init_info.init_data = { token: 'late' } }
    end

    def test_parallel_scan_keeps_local_init_data_per_state
      @connection.execute('SET threads=4')
      table_function = build_table_function('local_parallel_states')
      values = [1, 2, 3]
      created = 0
      mutex = Mutex.new
      table_function.init { |init_info| init_info.max_threads = 4 }
      table_function.local_init do |init_info|
        mutex.synchronize { created += 1 }
        init_info.init_data = { pos: 0 }
      end
      table_function.execute { |func_info, output| emit_next_value(func_info.local_init_data, values, output) }

      rows = run_query(table_function, 'SELECT COUNT(*) FROM local_parallel_states()')

      assert_equal 4, created
      assert_equal [[12]], rows
    end

    def test_parallel_scan_with_local_init_still_uses_per_worker_proxies
      if ::DuckDBTest.duckdb_library_version < Gem::Version.new('1.5.0')
        skip 'per-worker proxy requires DuckDB >= 1.5.0'
      end

      @connection.execute('SET threads=4')
      table_function = build_table_function('local_parallel_proxies')
      values = [1, 2, 3]
      threads = {}
      mutex = Mutex.new
      arrived = ConditionVariable.new
      deadline = monotonic_now + 5
      table_function.init { |init_info| init_info.max_threads = 4 }
      table_function.local_init { |init_info| init_info.init_data = { pos: 0 } }
      table_function.execute do |func_info, output|
        mutex.synchronize do
          threads[Thread.current] = true
          arrived.broadcast
          until threads.size > 2 || (remaining = deadline - monotonic_now) <= 0
            arrived.wait(mutex, remaining)
          end
        end
        emit_next_value(func_info.local_init_data, values, output)
      end

      rows = run_query(table_function, 'SELECT COUNT(*) FROM local_parallel_proxies()')

      assert_operator threads.size, :>, 2, 'expected execute on per-worker proxy threads'
      assert_equal [[12]], rows
    end

    private

    def emit_next_value(state, values, output)
      if state[:pos] < values.size
        output.set_value(0, 0, values[state[:pos]])
        state[:pos] += 1
        output.size = 1
      else
        output.size = 0
      end
    end

    def monotonic_now
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end

    def build_table_function(name)
      table_function = DuckDB::TableFunction.new
      table_function.name = name
      table_function.bind { |bind_info| bind_info.add_result_column('value', DuckDB::LogicalType::BIGINT) }
      table_function.init { |_init_info| nil }
      table_function
    end

    def run_query(table_function, sql)
      @connection.register_table_function(table_function)
      @connection.query(sql).each.to_a
    end

    def remove_init_info_initialize
      verbose = $VERBOSE
      $VERBOSE = nil
      DuckDB::TableFunction::InitInfo.remove_method(:initialize)
    ensure
      $VERBOSE = verbose
    end

    def round_trip_local_init_data(name, data)
      table_function = build_table_function(name)
      table_function.local_init { |init_info| init_info.init_data = data }
      observed = nil
      table_function.execute do |func_info, output|
        observed = func_info.local_init_data
        output.size = 0
      end
      run_query(table_function, "SELECT * FROM #{name}()")
      observed
    end
  end
end
