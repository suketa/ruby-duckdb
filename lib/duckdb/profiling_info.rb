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
  #   info.children # => [#<data DuckDB::ProfilingInfo ...>, ...]
  #
  # It is defined using +Data.define+, so nodes compare by value with +==+.
  # The metrics Hash, its values and the children Array are frozen as well.
  ProfilingInfo = Data.define(:metrics, :children) do
    # @!attribute [r] metrics
    #   @return [Hash{String => String}] the metrics of this node.
    # @!attribute [r] children
    #   @return [Array<DuckDB::ProfilingInfo>] the child nodes.

    def initialize(metrics:, children:)
      super(metrics: metrics.each_value(&:freeze).freeze, children: children.freeze)
    end
  end
end
