# frozen_string_literal: true

require 'test_helper'

module DuckDBTest
  class ProfilingInfoTest < Minitest::Test
    def setup
      @db = DuckDB::Database.open
      @con = @db.connect
      @con.query('CREATE TABLE t AS SELECT range AS i FROM range(1000)')
    end

    def teardown
      @con.close
      @db.close
    end

    def test_profiling_info_is_nil_when_profiling_is_disabled
      @con.query('SELECT count(*) FROM t WHERE i > 10')

      assert_nil(@con.profiling_info)
    end

    def test_profiling_info_is_nil_after_disabling_profiling
      enable_profiling
      @con.query('SELECT count(*) FROM t WHERE i > 10')
      @con.query('PRAGMA disable_profiling')
      @con.query('SELECT count(*) FROM t WHERE i > 10')

      assert_nil(@con.profiling_info)
    end

    def test_profiling_info_returns_tree_with_table_scan
      enable_profiling
      @con.query('SELECT count(*) FROM t WHERE i > 10')

      info = @con.profiling_info

      assert_instance_of(DuckDB::ProfilingInfo, info)
      assert(nodes(info).any? { |node| node.metrics.value?('TABLE_SCAN') },
             'expected a TABLE_SCAN node in the profiling tree')
    end

    def test_profiling_info_metrics_are_string_hashes
      enable_profiling
      @con.query('SELECT count(*) FROM t WHERE i > 10')

      metrics = nodes(@con.profiling_info).flat_map { |node| node.metrics.to_a }

      refute_empty(metrics)
      assert(metrics.flatten.all?(String), 'expected String keys and values')
    end

    def test_profiling_info_survives_later_queries
      enable_profiling
      @con.query('SELECT count(*) FROM t WHERE i > 10')
      info = @con.profiling_info
      before = nodes(info).map { |node| node.metrics.dup }

      @con.query('SELECT i FROM t WHERE i < 5')
      GC.start

      assert_equal(before, nodes(info).map(&:metrics))
    end

    def test_profiling_info_is_deeply_frozen
      enable_profiling
      @con.query('SELECT count(*) FROM t WHERE i > 10')

      parts = nodes(@con.profiling_info).flat_map { |node| [node, node.metrics, node.children, *node.metrics.values] }

      assert(parts.all?(&:frozen?), 'expected nodes, metrics, children and metric values to be frozen')
    end

    def test_profiling_info_compares_by_value
      leaf = DuckDB::ProfilingInfo.new({ 'name' => +'TABLE_SCAN' }, [])
      same = DuckDB::ProfilingInfo.new({ 'name' => +'TABLE_SCAN' }, [])
      other = DuckDB::ProfilingInfo.new({ 'name' => +'FILTER' }, [])

      assert_equal(DuckDB::ProfilingInfo.new({}, [leaf]), DuckDB::ProfilingInfo.new({}, [same]))
      refute_equal(leaf, other)
    end

    def test_profiling_info_raises_on_closed_connection
      @con.close

      exception = assert_raises(DuckDB::Error) { @con.profiling_info }
      assert_match(/Database connection closed/, exception.message)
    end

    private

    def enable_profiling
      @con.query("PRAGMA enable_profiling = 'no_output'")
    end

    def nodes(info)
      [info, *info.children.flat_map { |child| nodes(child) }]
    end
  end
end
