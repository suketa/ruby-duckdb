# frozen_string_literal: true

require 'test_helper'

module DuckDBTest
  class TableFunctionBindInfoTest < Minitest::Test
    def setup
      @db = DuckDB::Database.open
      @conn = @db.connect
    end

    def teardown
      @conn.disconnect
      @db.close
    end

    def test_set_bind_callback
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_bind'
      table_function.add_parameter(DuckDB::LogicalType::BIGINT)

      result = table_function.bind do |bind_info|
        bind_info.add_result_column('value', DuckDB::LogicalType::BIGINT)
      end

      assert_equal table_function, result
    end

    def test_bind_add_result_column
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_columns'

      result = table_function.bind do |bind_info|
        bind_info.add_result_column('id', DuckDB::LogicalType::BIGINT)
        bind_info.add_result_column('name', DuckDB::LogicalType::VARCHAR)
      end

      assert_equal table_function, result
    end

    def test_bind_add_result_column_with_symbol
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_bind'
      table_function.add_parameter(DuckDB::LogicalType::BIGINT)

      result = table_function.bind do |bind_info|
        bind_info.add_result_column(:id, :bigint)
        bind_info.add_result_column(:name, :varchar)
      end

      assert_equal table_function, result
    end

    def test_bind_parameter_count
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_params'
      table_function.add_parameter(DuckDB::LogicalType::BIGINT)
      table_function.add_parameter(DuckDB::LogicalType::VARCHAR)

      result = table_function.bind do |bind_info|
        bind_info.parameter_count
        bind_info.add_result_column('value', DuckDB::LogicalType::BIGINT)
      end

      assert_equal table_function, result
    end

    def test_bind_get_parameter
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_get_param'
      table_function.add_parameter(DuckDB::LogicalType::BIGINT)

      result = table_function.bind do |bind_info|
        bind_info.get_parameter(0)
        bind_info.add_result_column('value', DuckDB::LogicalType::BIGINT)
      end

      assert_equal table_function, result
    end

    def test_bind_get_parameter_returns_nil_for_null_argument
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_get_param_null'
      table_function.add_parameter(DuckDB::LogicalType::BIGINT)

      observed_parameter = :unset
      table_function.bind do |bind_info|
        observed_parameter = bind_info.get_parameter(0)
        bind_info.add_result_column('value', DuckDB::LogicalType::BIGINT)
      end

      table_function.init { |_init_info| nil }

      table_function.execute do |_func_info, output|
        output.size = 0
      end

      @conn.register_table_function(table_function)
      @conn.query('SELECT * FROM test_get_param_null(NULL)').each.to_a

      assert_nil observed_parameter
    end

    def test_bind_get_parameter_with_malformed_bit_raises_error
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_get_param_bad_bit'
      table_function.add_parameter(DuckDB::LogicalType::BIT)

      table_function.bind do |bind_info|
        bind_info.get_parameter(0)
        bind_info.add_result_column('value', DuckDB::LogicalType::BIGINT)
      end

      table_function.init { |_init_info| nil }

      table_function.execute do |_func_info, output|
        output.size = 0
      end

      @conn.register_table_function(table_function)
      stmt = @conn.prepare('SELECT * FROM test_get_param_bad_bit(?)')
      stmt.bind_value(1, DuckDB::Value.send(:_create_bit, "\x80\x01".b))

      error = assert_raises(DuckDB::Error) { stmt.execute }

      assert_match(/invalid BIT value/, error.message)
    end

    def test_bind_get_named_parameter
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_named_param'
      table_function.add_parameter(DuckDB::LogicalType::BIGINT)
      table_function.add_named_parameter('limit', DuckDB::LogicalType::BIGINT)

      result = table_function.bind do |bind_info|
        bind_info.get_named_parameter('limit')
        bind_info.add_result_column('value', DuckDB::LogicalType::BIGINT)
      end

      assert_equal table_function, result
    end

    def test_bind_set_cardinality
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_cardinality'

      result = table_function.bind do |bind_info|
        bind_info.set_cardinality(100, true)
        bind_info.add_result_column('value', DuckDB::LogicalType::BIGINT)
      end

      assert_equal table_function, result
    end

    def test_bind_set_error
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_error'

      result = table_function.bind do |bind_info|
        bind_info.set_error('Invalid parameters')
      end

      assert_equal table_function, result
    end

    def test_bind_without_block_raises_error
      table_function = DuckDB::TableFunction.new

      assert_raises(ArgumentError) do
        table_function.bind
      end
    end

    def test_bind_exception_handling
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_exception'

      # Should not crash - exception should be caught by rb_protect
      result = table_function.bind do |_bind_info|
        raise StandardError, 'Test exception in bind'
      end

      assert_equal table_function, result
    end

    def test_bind_client_context
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_bind_client_context'

      received = nil
      table_function.bind do |bind_info|
        received = bind_info.client_context
        bind_info.add_result_column('value', DuckDB::LogicalType::BIGINT)
      end
      table_function.init { |_init_info| nil }
      table_function.execute { |_func_info, output| output.size = 0 }

      @conn.register_table_function(table_function)
      @conn.query('SELECT * FROM test_bind_client_context()').each.to_a

      assert_instance_of DuckDB::ClientContext, received
    end

    def test_bind_info_used_after_bind_callback_raises # rubocop:disable Minitest/MultipleAssertions
      table_function = DuckDB::TableFunction.new
      table_function.name = 'test_bind_info_stale'
      table_function.add_parameter(DuckDB::LogicalType::BIGINT)

      saved_bind_info = nil
      table_function.bind do |bind_info|
        saved_bind_info = bind_info
        bind_info.add_result_column('value', DuckDB::LogicalType::BIGINT)
      end
      table_function.init { |_init_info| nil }
      table_function.execute { |_func_info, output| output.size = 0 }

      @conn.register_table_function(table_function)
      @conn.query('SELECT * FROM test_bind_info_stale(1)').each.to_a

      assert_raises(DuckDB::Error) { saved_bind_info.parameter_count }
      assert_raises(DuckDB::Error) { saved_bind_info.get_parameter(0) }
      assert_raises(DuckDB::Error) { saved_bind_info.get_named_parameter('limit') }
      assert_raises(DuckDB::Error) { saved_bind_info.set_cardinality(1, true) }
      assert_raises(DuckDB::Error) { saved_bind_info.bind_data = { late: true } }
      assert_raises(DuckDB::Error) { saved_bind_info.set_error('late') }
      assert_raises(DuckDB::Error) { saved_bind_info.add_result_column('late', DuckDB::LogicalType::BIGINT) }
      assert_raises(DuckDB::Error) { saved_bind_info.client_context }
    end
  end
end
