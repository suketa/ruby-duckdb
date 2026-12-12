# frozen_string_literal: true

module DuckDB
  # DuckDB::ClientContext represents a DuckDB client context object.
  #
  # Instances are returned by DuckDB::ScalarFunction::BindInfo#client_context
  # and DuckDB::TableFunction::BindInfo#client_context during the bind phase.
  # They can only be used inside the bind callback: after it returns, their
  # methods raise DuckDB::Error. They cannot be created with ClientContext.new.
  class ClientContext # rubocop:disable Lint/EmptyClass
  end
end
