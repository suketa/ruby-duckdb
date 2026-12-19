# frozen_string_literal: true

require 'test_helper'

module DuckDBTest
  # Names DuckDB returns are UTF-8, so they must be UTF-8 Strings, like column names of query results.
  class NameEncodingTest < Minitest::Test
    def setup
      @db = DuckDB::Database.open
      @con = @db.connect
    end

    def teardown
      @con&.close
      @db&.close
    end

    def test_prepared_statement_column_name_is_utf8
      stmt = @con.prepared_statement('SELECT 1 AS colé')

      assert_utf8_equal 'colé', stmt.column_name(0)
    end

    def test_prepared_statement_parameter_name_is_utf8
      stmt = @con.prepared_statement('SELECT $né')

      assert_utf8_equal 'né', stmt.parameter_name(1)
    end

    def test_struct_child_name_is_utf8
      type = @con.query("SELECT {'fé': 1} AS s").columns.first.logical_type

      assert_utf8_equal 'fé', type.child_name_at(0)
    end

    def test_union_member_name_is_utf8
      type = @con.query('SELECT union_value(mé := 1) AS u').columns.first.logical_type

      assert_utf8_equal 'mé', type.member_name_at(0)
    end

    # DuckDB doesn't check names given through the C API, so a name can be invalid UTF-8. It stays
    # ASCII-8BIT with its bytes, so it is still usable and still names the same member.
    def test_struct_child_name_with_invalid_utf8_is_binary
      type = DuckDB::LogicalType.create_struct(invalid_name.to_sym => :integer)

      assert_binary_equal invalid_name, type.child_name_at(0)
    end

    def test_union_member_name_with_invalid_utf8_is_binary
      type = DuckDB::LogicalType.create_union(invalid_name.to_sym => :integer)

      assert_binary_equal invalid_name, type.member_name_at(0)
    end

    def test_prepared_statement_column_name_with_invalid_utf8_is_binary
      stmt = prepare_or_skip("SELECT 1 AS \"#{invalid_name}\"")

      assert_binary_equal invalid_name, stmt.column_name(0)
    end

    def test_result_column_name_with_invalid_utf8_is_binary
      result = query_or_skip("SELECT 1 AS \"#{invalid_name}\"")

      assert_binary_equal invalid_name, result.columns.first.name
    end

    def test_table_description_column_name_with_invalid_utf8_matches_result_column_name
      skip 'DuckDB::TableDescription requires DuckDB 1.5.0 or later' unless defined?(DuckDB::TableDescription)

      query_or_skip("CREATE TABLE t (\"#{invalid_name}\" INTEGER)")
      name = DuckDB::TableDescription.new(@con, 't').column_descriptions.first.name

      assert_binary_equal invalid_name, name
      assert_equal @con.query('SELECT * FROM t').columns.first.name, name
    end

    def test_struct_value_key_with_invalid_utf8_is_binary_symbol
      value = DuckDB::Value.create_struct({ invalid_name.to_sym => :integer }, [DuckDB::Value.create_int32(1)])

      assert_equal({ invalid_name.b.to_sym => 1 }, value.to_ruby)
    end

    def test_struct_value_key_with_truncated_utf8_is_binary_symbol
      name = "caf\xC3".b
      value = DuckDB::Value.create_struct({ name.to_sym => :integer }, [DuckDB::Value.create_int32(1)])

      assert_equal({ name.to_sym => 1 }, value.to_ruby)
    end

    def test_struct_value_key_is_utf8_symbol
      value = DuckDB::Value.create_struct({ fé: :integer }, [DuckDB::Value.create_int32(1)])

      assert_equal({ fé: 1 }, value.to_ruby)
      assert_equal Encoding::UTF_8, value.to_ruby.keys.first.encoding
    end

    def test_create_union_finds_tag_given_as_binary
      type = DuckDB::LogicalType.create_union('café'.b.to_sym => :integer)
      value = DuckDB::Value.create_union(type, 'café'.b.to_sym, DuckDB::Value.create_int32(1))

      assert_instance_of DuckDB::Value, value
    end

    def test_create_union_finds_tag_that_is_invalid_utf8
      type = DuckDB::LogicalType.create_union(invalid_name.to_sym => :integer)
      value = DuckDB::Value.create_union(type, invalid_name.to_sym, DuckDB::Value.create_int32(1))

      assert_instance_of DuckDB::Value, value
    end

    def test_prepared_statement_parameter_name_with_invalid_utf8_is_binary
      stmt = prepare_or_skip("SELECT $#{invalid_name}")

      assert_binary_equal invalid_name, stmt.parameter_name(1)
    end

    private

    # 'café' in ISO-8859-1: a valid Ruby String, but not valid UTF-8.
    def invalid_name
      'café'.encode(Encoding::ISO_8859_1)
    end

    # DuckDB 2.0 rejects queries that aren't valid UTF-8; earlier versions take them.
    def prepare_or_skip(sql)
      skip_if_invalid_utf8_rejected { @con.prepared_statement(sql.b) }
    end

    def query_or_skip(sql)
      skip_if_invalid_utf8_rejected { @con.query(sql.b) }
    end

    def skip_if_invalid_utf8_rejected
      yield
    rescue DuckDB::Error => e
      raise unless e.message.include?('Invalid UTF-8')

      skip 'this DuckDB rejects queries that are not valid UTF-8'
    end

    def assert_binary_equal(expected, actual)
      assert_equal Encoding::ASCII_8BIT, actual.encoding
      assert_equal expected.b, actual
    end

    def assert_utf8_equal(expected, actual)
      assert_equal Encoding::UTF_8, actual.encoding
      assert_equal expected, actual
    end
  end
end
