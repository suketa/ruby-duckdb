# frozen_string_literal: true

require 'test_helper'
require 'securerandom'

module DuckDBTest
  class ClientContextTest < Minitest::Test
    def setup
      @db = DuckDB::Database.open
      @conn = @db.connect
    end

    def teardown
      @conn.disconnect
      @db.close
    end

    def test_new_raises_type_error
      assert_raises(TypeError) { DuckDB::ClientContext.new }
    end

    # --- connection_id: wraps duckdb_client_context_get_connection_id ---

    # connection_id returns an Integer
    def test_connection_id_returns_integer
      assert_kind_of Integer, connection_id_in_bind(@conn)
    end

    # connection_id is positive
    def test_connection_id_is_positive
      assert_operator connection_id_in_bind(@conn), :>, 0
    end

    # connection_id is consistent for the same connection
    def test_connection_id_is_consistent
      assert_equal connection_id_in_bind(@conn), connection_id_in_bind(@conn)
    end

    # connection_id differs between two distinct connections
    def test_connection_id_differs_across_connections
      conn2 = @db.connect
      id1 = connection_id_in_bind(@conn)
      id2 = connection_id_in_bind(conn2)
      conn2.disconnect

      refute_equal id1, id2
    end

    # --- a ClientContext is only valid inside the bind callback ---

    def test_connection_id_after_scalar_bind_callback_raises
      client_context = escaped_scalar_client_context(@conn)

      assert_raises(DuckDB::Error) { client_context.connection_id }
    end

    def test_connection_id_after_table_bind_callback_raises
      client_context = escaped_table_client_context(@conn)

      assert_raises(DuckDB::Error) { client_context.connection_id }
    end

    private

    # Returns the connection_id read inside the scalar function bind callback.
    def connection_id_in_bind(conn)
      id = nil
      run_scalar_bind(conn) { |bind_info| id = bind_info.client_context.connection_id }
      id
    end

    # Returns the client context kept after the scalar function bind callback returned.
    def escaped_scalar_client_context(conn)
      client_context = nil
      run_scalar_bind(conn) { |bind_info| client_context = bind_info.client_context }
      client_context
    end

    # Returns the client context kept after the table function bind callback returned.
    def escaped_table_client_context(conn)
      client_context = nil
      name = "test_ctx_#{SecureRandom.hex(4)}"
      tf = DuckDB::TableFunction.new
      tf.name = name
      tf.bind do |bind_info|
        client_context = bind_info.client_context
        bind_info.add_result_column('value', DuckDB::LogicalType::BIGINT)
      end
      tf.init { |_init_info| nil }
      tf.execute { |_func_info, output| output.size = 0 }
      conn.register_table_function(tf)
      conn.query("SELECT * FROM #{name}()").each.to_a
      client_context
    end

    def run_scalar_bind(conn, &)
      name = "test_ctx_#{SecureRandom.hex(4)}"
      sf = DuckDB::ScalarFunction.new
      sf.name = name
      sf.return_type = :integer
      sf.set_bind(&)
      sf.set_function { 1 }
      conn.register_scalar_function(sf)
      conn.execute("SELECT #{name}()")
    end
  end
end
