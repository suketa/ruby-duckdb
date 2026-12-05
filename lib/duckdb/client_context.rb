# frozen_string_literal: true

module DuckDB
  # DuckDB::ClientContext represents a DuckDB client context object.
  #
  # Instances are returned by DuckDB::ScalarFunction::BindInfo#client_context
  # and DuckDB::TableFunction::BindInfo#client_context during the bind phase.
  class ClientContext # rubocop:disable Lint/EmptyClass
  end
end
