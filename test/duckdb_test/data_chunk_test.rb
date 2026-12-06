# frozen_string_literal: true

require 'test_helper'

module DuckDBTest
  class DataChunkTest < Minitest::Test
    def setup
      @db = DuckDB::Database.open
      @conn = @db.connect
    end

    def teardown
      @conn.disconnect
      @db.close
    end

    # Test 1: DataChunk API exists (actual testing deferred to Phase 4)
    def test_data_chunk_column_count
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_column_count'

      result = table_function.bind do |bind_info|
        bind_info.add_result_column('id', DuckDB::LogicalType::BIGINT)
        bind_info.add_result_column('name', DuckDB::LogicalType::VARCHAR)
      end

      # NOTE: Can't test DataChunk.column_count until execute callback is implemented (Phase 4)
      assert_equal table_function, result
    end

    # Test 2: DataChunk get and set size (API verification)
    def test_data_chunk_size
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_size'

      result = table_function.bind do |bind_info|
        bind_info.add_result_column('value', DuckDB::LogicalType::BIGINT)
      end

      # NOTE: Can't test DataChunk.size until execute callback is implemented (Phase 4)
      assert_equal table_function, result
    end

    # Test 3: DataChunk get_vector (API verification)
    def test_data_chunk_get_vector
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_vector'

      result = table_function.bind do |bind_info|
        bind_info.add_result_column('value', DuckDB::LogicalType::BIGINT)
      end

      # NOTE: Can't test DataChunk.get_vector until execute callback is implemented (Phase 4)
      assert_equal table_function, result
    end

    # Test 4: Vector#logical_type returns LogicalType
    def test_vector_logical_type # rubocop:disable Minitest/MultipleAssertions
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_vector_type'

      table_function.bind do |bind_info|
        bind_info.add_result_column('bigint_col', DuckDB::LogicalType::BIGINT)
        bind_info.add_result_column('varchar_col', DuckDB::LogicalType::VARCHAR)
        bind_info.add_result_column('double_col', DuckDB::LogicalType::DOUBLE)
      end

      table_function.init { |_init_info| } # rubocop:disable Lint/EmptyBlock

      table_function.execute do |_func_info, output|
        # Get vectors
        bigint_vector = output.get_vector(0)
        varchar_vector = output.get_vector(1)
        double_vector = output.get_vector(2)

        # Check logical_type returns LogicalType object
        bigint_type = bigint_vector.logical_type
        varchar_type = varchar_vector.logical_type
        double_type = double_vector.logical_type

        assert_instance_of DuckDB::LogicalType, bigint_type
        assert_instance_of DuckDB::LogicalType, varchar_type
        assert_instance_of DuckDB::LogicalType, double_type

        # Check types match (using Symbol comparison)
        assert_equal :bigint, bigint_type.type
        assert_equal :varchar, varchar_type.type
        assert_equal :double, double_type.type

        output.size = 0
      end

      @conn.register_table_function(table_function)
      @conn.query('SELECT * FROM test_vector_type()')
    end

    # Test 5: DataChunk#set_value with INTEGER
    def test_data_chunk_set_value_integer
      done = false
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_set_value_int'

      table_function.bind do |bind_info|
        bind_info.add_result_column('value', DuckDB::LogicalType::INTEGER)
      end

      table_function.init { |_init_info| done = false }

      table_function.execute do |_func_info, output|
        if done
          output.size = 0
        else
          # Use set_value instead of low-level API
          output.set_value(0, 0, 42)
          output.set_value(0, 1, 100)
          output.size = 2
          done = true
        end
      end

      @conn.register_table_function(table_function)
      result = @conn.query('SELECT * FROM test_set_value_int()')
      rows = result.each.to_a

      assert_equal 2, rows.length
      assert_equal 42, rows[0].first
      assert_equal 100, rows[1].first
    end

    # Test 6: DataChunk#set_value with BIGINT
    def test_data_chunk_set_value_bigint
      done = false
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_set_value_bigint'

      table_function.bind do |bind_info|
        bind_info.add_result_column('value', DuckDB::LogicalType::BIGINT)
      end

      table_function.init { |_init_info| done = false }

      table_function.execute do |_func_info, output|
        if done
          output.size = 0
        else
          output.set_value(0, 0, 9_223_372_036_854_775_807)
          output.size = 1
          done = true
        end
      end

      @conn.register_table_function(table_function)
      result = @conn.query('SELECT * FROM test_set_value_bigint()')
      rows = result.each.to_a

      assert_equal 1, rows.length
      assert_equal 9_223_372_036_854_775_807, rows[0].first
    end

    # Test 7: DataChunk#set_value with VARCHAR
    def test_data_chunk_set_value_varchar
      done = false
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_set_value_varchar'

      table_function.bind do |bind_info|
        bind_info.add_result_column('name', DuckDB::LogicalType::VARCHAR)
      end

      table_function.init { |_init_info| done = false }

      table_function.execute do |_func_info, output|
        if done
          output.size = 0
        else
          output.set_value(0, 0, 'Alice')
          output.set_value(0, 1, 'Bob')
          output.size = 2
          done = true
        end
      end

      @conn.register_table_function(table_function)
      result = @conn.query('SELECT * FROM test_set_value_varchar()')
      rows = result.each.to_a

      assert_equal 2, rows.length
      assert_equal 'Alice', rows[0].first
      assert_equal 'Bob', rows[1].first
    end

    # Test 8: DataChunk#set_value with DOUBLE
    def test_data_chunk_set_value_double
      done = false
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_set_value_double'

      table_function.bind do |bind_info|
        bind_info.add_result_column('value', DuckDB::LogicalType::DOUBLE)
      end

      table_function.init { |_init_info| done = false }

      table_function.execute do |_func_info, output|
        if done
          output.size = 0
        else
          output.set_value(0, 0, 3.14)
          output.set_value(0, 1, 2.718)
          output.size = 2
          done = true
        end
      end

      @conn.register_table_function(table_function)
      result = @conn.query('SELECT * FROM test_set_value_double()')
      rows = result.each.to_a

      assert_equal 2, rows.length
      assert_in_delta 3.14, rows[0].first, 0.001
      assert_in_delta 2.718, rows[1].first, 0.001
    end

    # Test 9: DataChunk#set_value with NULL
    def test_data_chunk_set_value_null # rubocop:disable Minitest/MultipleAssertions
      done = false
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_set_value_null'

      table_function.bind do |bind_info|
        bind_info.add_result_column('value', DuckDB::LogicalType::INTEGER)
      end

      table_function.init { |_init_info| done = false }

      table_function.execute do |_func_info, output|
        if done
          output.size = 0
        else
          output.set_value(0, 0, 42)
          output.set_value(0, 1, nil)
          output.set_value(0, 2, 100)
          output.size = 3
          done = true
        end
      end

      @conn.register_table_function(table_function)
      result = @conn.query('SELECT * FROM test_set_value_null()')
      rows = result.each.to_a

      assert_equal 3, rows.length
      assert_equal 42, rows[0].first
      assert_nil rows[1].first
      assert_equal 100, rows[2].first
    end

    # Test 10: DataChunk#set_value with BLOB
    def test_data_chunk_set_value_blob
      done = false
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_set_value_blob'

      table_function.bind do |bind_info|
        bind_info.add_result_column('data', DuckDB::LogicalType::BLOB)
      end

      table_function.init { |_init_info| done = false }

      table_function.execute do |_func_info, output|
        if done
          output.size = 0
        else
          blob1 = "\x00\x01\x02\x03".b
          blob2 = "binary\x00data".b
          output.set_value(0, 0, blob1)
          output.set_value(0, 1, blob2)
          output.size = 2
          done = true
        end
      end

      @conn.register_table_function(table_function)
      result = @conn.query('SELECT * FROM test_set_value_blob()')
      rows = result.each.to_a

      assert_equal 2, rows.length
      assert_equal "\x00\x01\x02\x03".b, rows[0].first
      assert_equal "binary\x00data".b, rows[1].first
    end

    # Test 11: DataChunk#set_value with multiple columns
    # rubocop:disable-next Minitest/MultipleAssertions
    def test_data_chunk_set_value_multiple_columns
      done = false
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_set_value_multi'

      table_function.bind do |bind_info|
        bind_info.add_result_column('id', DuckDB::LogicalType::BIGINT)
        bind_info.add_result_column('name', DuckDB::LogicalType::VARCHAR)
        bind_info.add_result_column('score', DuckDB::LogicalType::DOUBLE)
      end

      table_function.init { |_init_info| done = false }

      table_function.execute do |_func_info, output|
        if done
          output.size = 0
        else
          # Row 0
          output.set_value(0, 0, 1)
          output.set_value(1, 0, 'Alice')
          output.set_value(2, 0, 95.5)

          # Row 1
          output.set_value(0, 1, 2)
          output.set_value(1, 1, 'Bob')
          output.set_value(2, 1, 87.3)

          output.size = 2
          done = true
        end
      end

      @conn.register_table_function(table_function)
      result = @conn.query('SELECT * FROM test_set_value_multi()')
      rows = result.each.to_a

      assert_equal 2, rows.length

      row0 = rows[0]

      assert_equal 1, row0[0]
      assert_equal 'Alice', row0[1]
      assert_in_delta 95.5, row0[2], 0.001

      row1 = rows[1]

      assert_equal 2, row1[0]
      assert_equal 'Bob', row1[1]
      assert_in_delta 87.3, row1[2], 0.001
    end

    # Test 12: DataChunk#set_value with TIMESTAMP
    def test_data_chunk_set_value_timestamp
      done = false
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_set_value_timestamp'

      table_function.bind do |bind_info|
        bind_info.add_result_column('ts', DuckDB::LogicalType::TIMESTAMP)
      end

      table_function.init { |_init_info| done = false }

      time1 = Time.new(2024, 3, 15, 10, 30, 45, '+00:00')
      time2 = Time.new(2000, 1, 1, 0, 0, 0, '+00:00')

      table_function.execute do |_func_info, output|
        if done
          output.size = 0
        else
          output.set_value(0, 0, time1)
          output.set_value(0, 1, time2)
          output.size = 2
          done = true
        end
      end

      @conn.register_table_function(table_function)
      result = @conn.query('SELECT * FROM test_set_value_timestamp()')
      rows = result.each.to_a

      # TIMESTAMP keeps the wall-clock components of the Time as-is,
      # the same as ScalarFunction, bind_timestamp and append_timestamp.
      assert_equal 2, rows.length
      assert_equal [2024, 3, 15, 10, 30, 45], time_parts(rows[0].first)
      assert_equal [2000, 1, 1, 0, 0, 0], time_parts(rows[1].first)
    end

    # Test 13: DataChunk#set_value with TIMESTAMP_TZ
    def test_data_chunk_set_value_timestamp_tz # rubocop:disable Minitest/MultipleAssertions
      done = false
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_set_value_timestamp_tz'

      table_function.bind do |bind_info|
        bind_info.add_result_column('ts', DuckDB::LogicalType::TIMESTAMP_TZ)
      end

      table_function.init { |_init_info| done = false }

      time1 = Time.new(2024, 3, 15, 10, 30, 45, '+00:00')
      time2 = Time.new(2000, 1, 1, 0, 0, 0, '+00:00')
      time3 = Time.new(2024, 3, 15, 19, 30, 45, '+09:00') # JST (same instant as time1)

      table_function.execute do |_func_info, output|
        if done
          output.size = 0
        else
          output.set_value(0, 0, time1)
          output.set_value(0, 1, time2)
          output.set_value(0, 2, time3)
          output.size = 3
          done = true
        end
      end

      @conn.register_table_function(table_function)
      result = @conn.query('SELECT * FROM test_set_value_timestamp_tz()')
      rows = result.each.to_a

      assert_equal 3, rows.length
      assert_equal time1.utc, rows[0].first.utc
      assert_equal time2.utc, rows[1].first.utc
      assert_equal time1.utc, rows[2].first.utc # time3 (JST) equals time1 (UTC) as same instant
    end

    def test_s_new_constructs_owned_data_chunk
      data_chunk = DuckDB::DataChunk.new([DuckDB::LogicalType::BIGINT, DuckDB::LogicalType::VARCHAR])

      assert_equal 2, data_chunk.column_count
      assert_equal :bigint, data_chunk.get_vector(0).logical_type.type
      assert_equal :varchar, data_chunk.get_vector(1).logical_type.type
    end

    def test_reset_returns_self
      data_chunk = DuckDB::DataChunk.new([DuckDB::LogicalType::INTEGER])

      assert_same data_chunk, data_chunk.reset
    end

    def test_reset_sets_size_to_zero
      data_chunk = DuckDB::DataChunk.new([DuckDB::LogicalType::INTEGER])
      data_chunk.size = 5

      data_chunk.reset

      assert_equal 0, data_chunk.size
    end

    def test_set_value_after_reset
      @conn.execute('CREATE TABLE t_reset (i INTEGER, s VARCHAR)')
      data_chunk = DuckDB::DataChunk.new([DuckDB::LogicalType::INTEGER, DuckDB::LogicalType::VARCHAR])
      data_chunk.set_value(0, 0, 42)
      data_chunk.set_value(1, 0, 'before')
      data_chunk.size = 1

      data_chunk.reset
      data_chunk.set_value(0, 0, 7)
      data_chunk.set_value(1, 0, 'after reset')
      data_chunk.size = 1

      appender = DuckDB::Appender.new(@conn, 't_reset')
      appender.append_data_chunk(data_chunk)
      appender.close

      assert_equal [[7, 'after reset']], @conn.query('SELECT * FROM t_reset').to_a
    end

    def test_reset_is_idempotent
      data_chunk = DuckDB::DataChunk.new([DuckDB::LogicalType::INTEGER])
      data_chunk.size = 3

      data_chunk.reset.reset.reset

      assert_equal 0, data_chunk.size
    end

    def test_reset_on_fresh_chunk
      chunk = DuckDB::DataChunk.new([DuckDB::LogicalType::INTEGER])

      chunk.reset

      assert_equal 0, chunk.size
      assert_equal 1, chunk.column_count
    end

    def test_reset_c_helper_is_private
      assert DuckDB::DataChunk.private_method_defined?(:_reset)
      refute DuckDB::DataChunk.public_method_defined?(:_reset)
    end

    def test_reset_allows_reusing_chunk_across_appends
      @conn.execute('CREATE TABLE t (id INTEGER, name VARCHAR)')
      chunk = DuckDB::DataChunk.new([DuckDB::LogicalType::INTEGER, DuckDB::LogicalType::VARCHAR])
      appender = @conn.appender('t')

      # First batch: 2 rows
      chunk.set_value(0, 0, 1)
      chunk.set_value(1, 0, 'Alice')
      chunk.set_value(0, 1, 2)
      chunk.set_value(1, 1, 'Bob')
      chunk.size = 2
      appender.append_data_chunk(chunk)

      # Reuse the same chunk for the second batch
      chunk.reset

      # Second batch: 1 row
      chunk.set_value(0, 0, 3)
      chunk.set_value(1, 0, 'Carol')
      chunk.size = 1
      appender.append_data_chunk(chunk)

      appender.flush
      appender.close

      assert_equal([[1, 'Alice'], [2, 'Bob'], [3, 'Carol']],
                   @conn.query('SELECT * FROM t ORDER BY id').to_a)
    end

    def test_data_chunk_used_after_execute_callback_raises # rubocop:disable Minitest/MultipleAssertions
      saved_output = nil
      table_function = stale_output_table_function('test_data_chunk_stale') do |output|
        saved_output = output
      end

      @conn.register_table_function(table_function)
      @conn.query('SELECT * FROM test_data_chunk_stale()').each.to_a

      assert_raises(DuckDB::Error) { saved_output.column_count }
      assert_raises(DuckDB::Error) { saved_output.size }
      assert_raises(DuckDB::Error) { saved_output.size = 1 }
      assert_raises(DuckDB::Error) { saved_output.get_vector(0) }
      assert_raises(DuckDB::Error) { saved_output.set_value(0, 0, 1) }
      assert_raises(DuckDB::Error) { saved_output.reset }
    end

    def test_vector_from_execute_output_used_after_callback_raises # rubocop:disable Minitest/MultipleAssertions
      saved_vector = nil
      table_function = stale_output_table_function('test_vector_stale') do |output|
        saved_vector = output.get_vector(0)
      end

      @conn.register_table_function(table_function)
      @conn.query('SELECT * FROM test_vector_stale()').each.to_a

      assert_raises(DuckDB::Error) { saved_vector.get_data }
      assert_raises(DuckDB::Error) { saved_vector.get_validity }
      assert_raises(DuckDB::Error) { saved_vector.assign_string_element(0, 'late') }
      assert_raises(DuckDB::Error) { saved_vector.assign_string_element_len(0, 'late') }
      assert_raises(DuckDB::Error) { saved_vector.logical_type }
      assert_raises(DuckDB::Error) { saved_vector.set_validity(0, false) }
    end

    def test_vector_from_reinitialized_data_chunk_raises
      chunk = DuckDB::DataChunk.new([DuckDB::LogicalType::INTEGER])
      vector = chunk.get_vector(0)
      chunk.send(:initialize, [DuckDB::LogicalType::VARCHAR])

      assert_raises(DuckDB::Error) { vector.logical_type }
    end

    def test_vector_from_user_owned_data_chunk_keeps_chunk_alive
      vector = vector_of_unreferenced_data_chunk
      GC.start
      GC.compact if GC.respond_to?(:compact)

      assert_equal :integer, vector.logical_type.type
    end

    def test_get_vector_with_out_of_range_index_raises_index_error
      chunk = DuckDB::DataChunk.new([DuckDB::LogicalType::INTEGER])

      assert_raises(IndexError) { chunk.get_vector(1) }
      assert_raises(IndexError) { chunk.get_vector(-1) }
    end

    def test_initialize_with_invalid_type_keeps_current_chunk
      chunk = DuckDB::DataChunk.new([DuckDB::LogicalType::INTEGER])
      vector = chunk.get_vector(0)

      assert_raises(TypeError) { chunk.send(:initialize, [DuckDB::LogicalType::VARCHAR, 'oops']) }
      assert_equal 1, chunk.column_count
      assert_equal :integer, vector.logical_type.type
    end

    def test_set_value_raises_if_to_s_reinitializes_chunk
      chunk = DuckDB::DataChunk.new([DuckDB::LogicalType::VARCHAR])
      old_vector = chunk.get_vector(0)
      value = Object.new
      value.define_singleton_method(:to_s) do
        chunk.send(:initialize, [DuckDB::LogicalType::VARCHAR])
        chunk.set_value(0, 0, 'set in to_s')
        'returned by to_s'
      end

      assert_raises(DuckDB::Error) { chunk.set_value(0, 0, value) }
      assert_raises(DuckDB::Error) { old_vector.logical_type }

      chunk.size = 1
      @conn.execute('CREATE TABLE t_reinit (s VARCHAR)')
      appender = @conn.appender('t_reinit')
      appender.append_data_chunk(chunk)
      appender.close

      assert_equal [['set in to_s']], @conn.query('SELECT * FROM t_reinit').to_a
    end

    def test_set_value_raises_if_to_int_reinitializes_chunk
      chunk = DuckDB::DataChunk.new([DuckDB::LogicalType::INTEGER])
      value = Object.new
      value.define_singleton_method(:to_int) do
        chunk.send(:initialize, [DuckDB::LogicalType::VARCHAR])
        1
      end

      assert_raises(DuckDB::Error) { chunk.set_value(0, 0, value) }
      assert_equal :varchar, chunk.get_vector(0).logical_type.type
    end

    def test_conversion_error_after_reinitialize_is_passed_through
      chunk = DuckDB::DataChunk.new([DuckDB::LogicalType::INTEGER])
      value = Object.new
      value.define_singleton_method(:to_int) do
        chunk.send(:initialize, [DuckDB::LogicalType::VARCHAR])
        raise ArgumentError, 'conversion failed'
      end

      error = assert_raises(ArgumentError) { chunk.set_value(0, 0, value) }
      assert_equal 'conversion failed', error.message
    end

    def test_execute_output_runs_data_chunk_initialize
      original_initialize = DuckDB::DataChunk.instance_method(:initialize)
      redefine_data_chunk_initialize(proc do |*args|
        original_initialize.bind_call(self, *args)
        @default_value = 7
      end)
      default_value = nil
      table_function = stale_output_table_function('test_output_initialize') do |output|
        default_value = output.instance_variable_get(:@default_value)
      end
      @conn.register_table_function(table_function)

      @conn.query('SELECT * FROM test_output_initialize()').each.to_a

      assert_equal 7, default_value
    ensure
      redefine_data_chunk_initialize(original_initialize)
    end

    def test_execute_output_detaches_chunk_created_by_initialize
      original_initialize = DuckDB::DataChunk.instance_method(:initialize)
      redefine_data_chunk_initialize(proc do |*|
        original_initialize.bind_call(self, [DuckDB::LogicalType::INTEGER])
        @vector_from_initialize = get_vector(0)
      end)
      error = nil
      table_function = stale_output_table_function('test_output_detach') do |output|
        output.instance_variable_get(:@vector_from_initialize).logical_type
      rescue DuckDB::Error => e
        error = e
      end
      @conn.register_table_function(table_function)

      @conn.query('SELECT * FROM test_output_detach()').each.to_a

      assert_instance_of DuckDB::Error, error
    ensure
      redefine_data_chunk_initialize(original_initialize)
    end

    def test_reinitialize_execute_output_raises
      error = nil
      table_function = stale_output_table_function('test_reinit_output') do |output|
        output.send(:initialize, [DuckDB::LogicalType::VARCHAR])
      rescue DuckDB::Error => e
        error = e
      end

      @conn.register_table_function(table_function)
      @conn.query('SELECT * FROM test_reinit_output()').each.to_a

      assert_instance_of DuckDB::Error, error
    end

    def test_size_accepts_vector_size
      assert_nil size_error_in_execute(DuckDB.vector_size)
    end

    def test_size_raises_argument_error_beyond_vector_size
      assert_instance_of ArgumentError, size_error_in_execute(DuckDB.vector_size + 1)
    end

    private

    def size_error_in_execute(size)
      error = nil
      table_function = stale_output_table_function('size_bounds') do |output|
        output.size = size
      rescue StandardError => e
        error = e
      end
      @conn.register_table_function(table_function)
      @conn.query('SELECT * FROM size_bounds()').to_a
      error
    end

    def redefine_data_chunk_initialize(body)
      verbose = $VERBOSE
      $VERBOSE = nil
      DuckDB::DataChunk.define_method(:initialize, body)
    ensure
      $VERBOSE = verbose
    end

    def time_parts(time)
      [time.year, time.month, time.day, time.hour, time.min, time.sec]
    end

    def vector_of_unreferenced_data_chunk
      DuckDB::DataChunk.new([DuckDB::LogicalType::INTEGER]).get_vector(0)
    end

    def stale_output_table_function(name, &block)
      table_function = DuckDB::TableFunction.new
      table_function.name = name
      table_function.bind { |bind_info| bind_info.add_result_column('value', DuckDB::LogicalType::VARCHAR) }
      table_function.init { |_init_info| nil }
      table_function.execute do |_func_info, output|
        block.call(output)
        output.size = 0
      end
      table_function
    end
  end
end
