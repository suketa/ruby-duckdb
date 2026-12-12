# frozen_string_literal: true

require 'test_helper'

module DuckDBTest
  class VectorTest < Minitest::Test
    def setup
      @db = DuckDB::Database.open
      @conn = @db.connect
    end

    def teardown
      @conn.disconnect
      @db.close
    end

    def test_assign_string_element_accepts_last_index
      assert_nil(error_in_execute { |out| out.get_vector(0).assign_string_element(DuckDB.vector_size - 1, 'a') })
    end

    def test_assign_string_element_raises_index_error_at_vector_size
      error = error_in_execute { |out| out.get_vector(0).assign_string_element(DuckDB.vector_size, 'a') }

      assert_instance_of IndexError, error
    end

    def test_assign_string_element_len_accepts_last_index
      assert_nil(error_in_execute { |out| out.get_vector(0).assign_string_element_len(DuckDB.vector_size - 1, "a\0b") })
    end

    def test_assign_string_element_len_raises_index_error_at_vector_size
      error = error_in_execute { |out| out.get_vector(0).assign_string_element_len(DuckDB.vector_size, "a\0b") }

      assert_instance_of IndexError, error
    end

    def test_set_validity_accepts_last_index
      assert_nil(error_in_execute { |out| out.get_vector(0).set_validity(DuckDB.vector_size - 1, false) })
    end

    def test_set_validity_raises_index_error_at_vector_size
      error = error_in_execute { |out| out.get_vector(0).set_validity(DuckDB.vector_size, false) }

      assert_instance_of IndexError, error
    end

    private

    # Runs the block once inside a table function's execute callback against
    # the real output chunk, and returns the exception it raised (or nil).
    def error_in_execute
      error = nil
      tf = DuckDB::TableFunction.create(name: 'vector_bounds',
                                        columns: { 's' => DuckDB::LogicalType::VARCHAR }) do |_fi, out|
        begin
          yield out
        rescue StandardError => e
          error = e
        end
        0
      end
      @conn.register_table_function(tf)
      @conn.query('SELECT * FROM vector_bounds()').to_a
      error
    end
  end
end
