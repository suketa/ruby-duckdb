# frozen_string_literal: true

module DuckDB
  # A snapshot of DuckDB's profiling tree for the last query run on a
  # connection. See Connection#profiling_info.
  #
  # Each node holds its metrics as a Hash of String to String, exactly as
  # DuckDB reports them, and its child nodes. The metric names and the
  # shape of the tree are defined by DuckDB and differ between DuckDB
  # versions (for example, DuckDB 1.4 uses keys like "OPERATOR_TIMING"
  # while 2.0 uses "timing").
  #
  #   con.query("PRAGMA enable_profiling = 'no_output'")
  #   con.query('SELECT 42')
  #   info = con.profiling_info
  #   info.metrics  # => { ... }
  #   info.children # => [#<DuckDB::ProfilingInfo ...>, ...]
  class ProfilingInfo
    # @return [Hash{String => String}] the metrics of this node.
    attr_reader :metrics

    # @return [Array<DuckDB::ProfilingInfo>] the child nodes.
    attr_reader :children

    def initialize(metrics, children)
      @metrics = metrics.each_value(&:freeze).freeze
      @children = children.freeze
      freeze
    end
  end
end
