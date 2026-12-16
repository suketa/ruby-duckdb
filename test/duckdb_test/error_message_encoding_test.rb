# frozen_string_literal: true

require 'test_helper'

module DuckDBTest
  # DuckDB's error messages are UTF-8, so DuckDB::Error#message must be UTF-8 too, like query results.
  class ErrorMessageEncodingTest < Minitest::Test
    def setup
      @db = DuckDB::Database.open
      @con = @db.connect
    end

    def teardown
      @con&.close
      @db&.close
    end

    # Raised from a query result (rbduckdb_raise_result_error). The message has "±".
    def test_query_error_message_is_utf8
      err = assert_raises(DuckDB::Error) { @con.query("SELECT CAST('x' AS TIMESTAMP)") }

      assert_utf8(err.message)
      assert_includes err.message, '±'
    end

    def test_query_error_message_with_non_ascii_identifier_is_utf8
      err = assert_raises(DuckDB::Error) { @con.query('SELECT nope_é FROM (SELECT 1)') }

      assert_utf8(err.message)
      assert_includes err.message, 'nope_é'
    end

    def test_parser_error_message_is_utf8
      err = assert_raises(DuckDB::Error) { @con.query("SELECT 'é' AND AND") }

      assert_utf8(err.message)
    end

    def test_prepare_error_message_is_utf8
      err = assert_raises(DuckDB::Error) { @con.prepared_statement('SELECT nope_é FROM (SELECT 1)') }

      assert_utf8(err.message)
      assert_includes err.message, 'nope_é'
    end

    def test_prepared_statement_execute_error_message_is_utf8
      stmt = @con.prepared_statement('SELECT CAST(? AS TIMESTAMP)')
      stmt.bind(1, 'é')

      err = assert_raises(DuckDB::Error) { stmt.execute }

      assert_utf8(err.message)
      assert_includes err.message, '±'
    end

    def test_pending_result_error_message_is_utf8
      stmt = @con.prepared_statement("SELECT CAST('é' AS TIMESTAMP)")
      pending = stmt.pending_prepared
      pending.execute_task while pending.state == :not_ready

      err = assert_raises(DuckDB::Error) { pending.execute_pending }

      assert_utf8(err.message)
    end

    def test_appender_error_message_is_utf8
      @con.query('CREATE TABLE t (i INTEGER)')
      appender = @con.appender('t')
      appender.begin_row

      err = assert_raises(DuckDB::Error) { appender.append('é') }

      assert_utf8(err.message)
      assert_includes err.message, 'é'
    end

    def test_config_error_message_is_utf8
      err = assert_raises(DuckDB::Error) { DuckDB::Config.new['threads'] = 'é' }

      assert_utf8(err.message)
      assert_includes err.message, 'é'
    end

    def test_table_description_error_message_is_utf8
      skip 'DuckDB::TableDescription requires DuckDB 1.5.0 or later' unless defined?(DuckDB::TableDescription)

      err = assert_raises(DuckDB::Error) { DuckDB::TableDescription.new(@con, 'nope_é') }

      assert_utf8(err.message)
    end

    # DuckDB repeats invalid bytes from its input; they're replaced, so the message is still a usable String.
    # (DuckDB 2.0 repeats the query in this error; earlier versions raise a different error without it.)
    def test_parser_error_message_with_invalid_bytes_is_valid_utf8
      err = assert_raises(DuckDB::Error) { @con.query("SELECT '\xFF'".b) }

      assert_utf8(err.message)
    end

    def test_binder_error_message_with_invalid_bytes_is_valid_utf8
      err = assert_raises(DuckDB::Error) { @con.query("SELECT \"col\xFF\" FROM (SELECT 1)".b) }

      assert_utf8(err.message)
      assert_includes err.message, "\uFFFD"
    end

    private

    def assert_utf8(message)
      assert_equal Encoding::UTF_8, message.encoding
      assert_predicate message, :valid_encoding?
    end
  end
end
