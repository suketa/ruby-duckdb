# frozen_string_literal: true

require 'test_helper'

module DuckDBTest
  class ResultTimestampDefaultTimezoneTest < Minitest::Test
    def setup
      @original_tz = ENV.fetch('TZ', nil)
      @original_default_timezone = DuckDB.default_timezone
      @db = DuckDB::Database.open
      @conn = @db.connect
      ENV['TZ'] = 'Europe/Berlin'
    end

    def teardown
      @conn&.execute('DROP TABLE IF EXISTS test;')
      @conn&.close
      @db&.close
      DuckDB.default_timezone = @original_default_timezone
      ENV['TZ'] = @original_tz
    end

    def test_timestamp_without_tz_uses_local_by_default
      @conn.execute('CREATE TABLE test (value TIMESTAMP);')
      @conn.execute("INSERT INTO test VALUES ('2019-01-02 12:34:56.123456');")
      result = @conn.execute('SELECT value FROM test;')
      time = result.each.to_a.first.first

      assert_equal(Time.local(2019, 1, 2, 12, 34, 56, 123_456), time)
      refute_predicate(time, :utc?)
    end

    def test_timestamp_without_tz_uses_utc_when_configured
      DuckDB.default_timezone = :utc

      @conn.execute('CREATE TABLE test (value TIMESTAMP);')
      @conn.execute("INSERT INTO test VALUES ('2019-01-02 12:34:56.123456');")
      result = @conn.execute('SELECT value FROM test;')
      time = result.each.to_a.first.first

      assert_equal(Time.utc(2019, 1, 2, 12, 34, 56, 123_456), time)
      assert_predicate(time, :utc?)
    end

    # Europe/Berlin is UTC+1 on 1970-01-01 but UTC+2 in summer, so these
    # catch conversions that apply the epoch's UTC offset to a DST date.
    def test_timestamp_s_in_dst_keeps_wall_clock_in_local_timezone
      @conn.execute('CREATE TABLE test (value TIMESTAMP_S);')
      @conn.execute("INSERT INTO test VALUES ('2024-06-15 12:34:56');")
      time = @conn.execute('SELECT value FROM test;').each.to_a.first.first

      assert_equal(Time.local(2024, 6, 15, 12, 34, 56), time)
    end

    def test_timestamp_ms_in_dst_keeps_wall_clock_in_local_timezone
      @conn.execute('CREATE TABLE test (value TIMESTAMP_MS);')
      @conn.execute("INSERT INTO test VALUES ('2024-06-15 12:34:56.789');")
      time = @conn.execute('SELECT value FROM test;').each.to_a.first.first

      assert_equal(Time.local(2024, 6, 15, 12, 34, 56, 789_000), time)
    end

    def test_timestamp_ns_in_dst_keeps_wall_clock_in_local_timezone
      @conn.execute('CREATE TABLE test (value TIMESTAMP_NS);')
      @conn.execute("INSERT INTO test VALUES ('2024-06-15 12:34:56.123456789');")
      time = @conn.execute('SELECT value FROM test;').each.to_a.first.first

      assert_equal(Time.local(2024, 6, 15, 12, 34, 56, Rational(123_456_789, 1000)), time)
    end

    def test_timestamp_ms_respects_default_timezone_utc
      DuckDB.default_timezone = :utc

      @conn.execute('CREATE TABLE test (value TIMESTAMP_MS);')
      @conn.execute("INSERT INTO test VALUES ('2019-01-02 12:34:56.123456789');")
      result = @conn.execute('SELECT value FROM test;')
      time = result.each.to_a.first.first

      # TIMESTAMP_MS has millisecond resolution.
      assert_equal(Time.utc(2019, 1, 2, 12, 34, 56, 123_000), time)
      assert_predicate(time, :utc?)
    end

    def test_timestamp_ns_respects_default_timezone_utc
      DuckDB.default_timezone = :utc

      @conn.execute('CREATE TABLE test (value TIMESTAMP_NS);')
      @conn.execute("INSERT INTO test VALUES ('2019-01-02 12:34:56.123456789');")
      result = @conn.execute('SELECT value FROM test;')
      time = result.each.to_a.first.first

      assert_equal(Time.utc(2019, 1, 2, 12, 34, 56, Rational(123_456_789, 1000)), time)
      assert_predicate(time, :utc?)
    end

    def test_time_without_tz_components_respect_default_timezone_utc
      DuckDB.default_timezone = :utc

      @conn.execute('CREATE TABLE test (value TIME);')
      @conn.execute("INSERT INTO test VALUES ('12:34:56.123456');")
      result = @conn.execute('SELECT value FROM test;')
      time = result.each.to_a.first.first

      assert_equal([12, 34, 56, 123_456], [time.hour, time.min, time.sec, time.usec])
    end

    def test_time_without_tz_is_utc_when_default_timezone_utc
      DuckDB.default_timezone = :utc

      @conn.execute('CREATE TABLE test (value TIME);')
      @conn.execute("INSERT INTO test VALUES ('12:34:56.123456');")
      result = @conn.execute('SELECT value FROM test;')
      time = result.each.to_a.first.first

      assert_predicate(time, :utc?)
    end

    def test_default_timezone_raises_on_invalid_value
      assert_raises(ArgumentError) { DuckDB.default_timezone = :UTC }
      assert_raises(ArgumentError) { DuckDB.default_timezone = 'utc' }
      assert_raises(ArgumentError) { DuckDB.default_timezone = :foo }
    end
  end
end
