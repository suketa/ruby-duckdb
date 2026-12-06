# frozen_string_literal: true

require 'test_helper'
require 'open3'

module DuckDBTest
  class PendingResultTest < Minitest::Test
    CHILD_SETUP = <<~RUBY
      con = DuckDB::Database.open.connect
      con.query('SET threads=8')
      con.query('CREATE TABLE t AS SELECT i FROM range(3000000) t(i)')
      con.register_scalar_function(name: 'plus1', return_type: :bigint, parameter_types: [:bigint]) { |x| x + 1 }
    RUBY

    def setup
      @db = DuckDB::Database.open
      @con = @db.connect
      # @con.query('CREATE TABLE int_vals (int_val INTEGER)')
      # @con.query('INSERT INTO int_vals VALUES (1), (2), (3), (4), (5)')
      @con.query('SET threads=1')
      @con.query('CREATE TABLE tbl as SELECT range a, mod(range, 10) b FROM range(10000)')
      @con.query('CREATE TABLE tbl2 as SELECT range a, FROM range(10000)')
      @con.query('SET ENABLE_PROGRESS_BAR=true')
      @con.query('SET ENABLE_PROGRESS_BAR_PRINT=false')
      @stmt = @con.prepared_statement('SELECT count(*) FROM tbl where a = (SELECT min(a) FROM tbl2)')
      # pending_result = @con.async_query('SELECT count(*) FROM tbl where a = (SELECT min(a) FROM tbl2)')
    end

    def teardown
      @con.close
      @db.close
    end

    def test_state_not_ready
      pending_result = @stmt.pending_prepared

      assert_equal :not_ready, pending_result.state
    end

    def test_state_ready_after_execute
      pending_result = @stmt.pending_prepared
      pending_result.execute_task while pending_result.state == :not_ready

      assert_equal(:ready, pending_result.state)

      pending_result.execute_pending

      assert_equal(:ready, pending_result.state)
    end

    def test_state_error_after_execute_task
      pending_result = @stmt.pending_prepared
      pending_result.execute_task while pending_result.state == :not_ready
      pending_result.execute_pending
      pending_result.execute_task

      assert_equal(:error, pending_result.state)
    end

    def test_execution_finished?
      pending_result = @stmt.pending_prepared

      refute_predicate pending_result, :execution_finished?

      pending_result.execute_task while pending_result.state == :not_ready

      assert_predicate pending_result, :execution_finished?

      pending_result.execute_task

      assert_predicate pending_result, :execution_finished?
    end

    def test_execute_pending
      pending_result = @stmt.pending_prepared
      pending_result.execute_task while pending_result.state == :not_ready

      assert_equal :ready, pending_result.state
      assert_equal [[1]], pending_result.execute_pending.to_a
    end

    def test_execute_check_state
      pending_result = @stmt.pending_prepared
      state = pending_result.execute_check_state

      assert_equal(:no_tasks, state)

      pending_result.execute_task while pending_result.state == :not_ready

      state = pending_result.execute_check_state

      assert_includes(%i[error ready], state)
    end

    def test_destroy_releases_connection
      @stmt.pending_prepared.destroy

      assert_equal [[1]], @con.query('SELECT 1').to_a
    end

    def test_destroy_twice
      pending_result = @stmt.pending_prepared
      pending_result.destroy

      assert_nil pending_result.destroy
    end

    def test_methods_after_destroy
      pending_result = @stmt.pending_prepared
      pending_result.destroy

      assert_raises(DuckDB::Error) { pending_result.execute_task }
      assert_equal :error, pending_result.state
      assert_predicate pending_result, :execution_finished?
    end

    def test_execute_pending_after_destroy
      pending_result = @stmt.pending_prepared
      pending_result.destroy

      assert_raises(DuckDB::Error) { pending_result.execute_pending }
      assert_raises(DuckDB::Error) { pending_result.execute_check_state }
    end

    def test_destroy_after_execute_task
      pending_result = @stmt.pending_prepared
      3.times { pending_result.execute_task }
      pending_result.destroy

      assert_equal [[1]], @con.query('SELECT 1').to_a
    end

    def test_result_readable_after_destroy
      pending_result = @stmt.pending_prepared
      pending_result.execute_task while pending_result.state == :not_ready
      result = pending_result.execute_pending
      pending_result.destroy

      assert_equal [[1]], result.to_a
    end

    # DuckDB hands UDF calls from its worker threads to a Ruby thread, which
    # needs the GVL; holding it across execute_task/execute_pending deadlocked.
    # A table (not range()) puts the UDF calls on the worker threads.
    def test_execute_with_scalar_function_on_worker_threads
      out = run_child_ruby(<<~RUBY)
        #{CHILD_SETUP}
        pending = con.async_query('SELECT sum(plus1(i)) FROM t')
        pending.execute_task while pending.state == :not_ready
        puts pending.execute_pending.first.first
      RUBY

      assert_equal '4500001500000', out.strip
    end

    # The GC freed a running pending result holding the GVL, while the
    # workers waited for it to run the UDF.
    def test_gc_of_abandoned_pending_result_with_scalar_function
      out = run_child_ruby(<<~RUBY)
        #{CHILD_SETUP}
        def abandon(con)
          pending = con.async_query('SELECT sum(plus1(i)) FROM t')
          3.times { pending.execute_task }
          nil
        end
        # In a thread so no stale stack slot keeps the pending result alive.
        Thread.new { abandon(con) }.join
        GC.start
        puts con.query('SELECT 42').first.first
      RUBY

      assert_equal '42', out.strip
    end

    private

    # Runs script in a child ruby and returns its output. Fails if the child
    # exits non-zero or outlives timeout (it is killed then).
    def run_child_ruby(script, timeout: 60)
      lib = File.expand_path('../../lib', __dir__)
      Open3.popen2e(RbConfig.ruby, '-I', lib, '-rduckdb', '-e', script) do |stdin, out, wait_thr|
        stdin.close
        Process.kill(:KILL, wait_thr.pid) unless wait_thr.join(timeout)
        output = out.read
        flunk "child ruby failed (#{wait_thr.value}):\n#{output}" unless wait_thr.value.success?
        output
      end
    end
  end
end
