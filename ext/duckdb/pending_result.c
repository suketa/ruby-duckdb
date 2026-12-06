#include "ruby-duckdb.h"

static VALUE cDuckDBPendingResult;

static void deallocate(void *ctx);
static void *destroy_pending_without_gvl(void *ctx);
static VALUE allocate(VALUE klass);
static size_t memsize(const void *p);
static VALUE pending_result_initialize(VALUE self, VALUE oDuckDBPreparedStatement);
static VALUE pending_result_execute_task(VALUE self);
static VALUE pending_result_destroy(VALUE self);
static VALUE pending_result_execute_pending(VALUE self);
static VALUE pending_result_execution_finished_p(VALUE self);
static VALUE pending_result__state(VALUE self);
static VALUE pending_result__execute_check_state(VALUE self);
static rubyDuckDBPendingResult *get_live_pending_result(VALUE self);

/*
 * No RUBY_TYPED_FREE_IMMEDIATELY: deallocate can block, and must not run
 * during GC sweep: the pending result holds a ClientContext reference; dropping the last
 * one rolls back an open transaction and may shut the database down.
 * Without the flag, dfree runs deferred and may release the GVL
 * (doc/extension.rdoc), which deallocate needs: see destroy_pending_without_gvl.
 */
static const rb_data_type_t pending_result_data_type = {
    "DuckDB/PendingResult",
    {NULL, deallocate, memsize,},
    0, 0, RUBY_TYPED_WB_PROTECTED
};

static void deallocate(void *ctx) {
    rubyDuckDBPendingResult *p = (rubyDuckDBPendingResult *)ctx;

    rb_thread_call_without_gvl(destroy_pending_without_gvl, &(p->pending_result), NULL, NULL);
    xfree(p);
}

/*
 * Returns the struct, raising DuckDB::Error if the pending result was
 * destroyed or never initialized.
 */
static rubyDuckDBPendingResult *get_live_pending_result(VALUE self) {
    rubyDuckDBPendingResult *ctx = rbduckdb_get_struct_pending_result(self);
    if (!ctx->pending_result) {
        rb_raise(eDuckDBError, "pending result is already destroyed or not initialized");
    }
    return ctx;
}

/*
 * duckdb_destroy_pending can block (cancelling the pipeline may run UDF
 * teardown callbacks that need the GVL, or shut the database down), so it
 * is called without the GVL. See database_close in database.c.
 */
static void *destroy_pending_without_gvl(void *ctx) {
    duckdb_destroy_pending((duckdb_pending_result *)ctx);
    return NULL;
}

static VALUE allocate(VALUE klass) {
    rubyDuckDBPendingResult *ctx;
    VALUE obj = TypedData_Make_Struct(klass, rubyDuckDBPendingResult, &pending_result_data_type, ctx);
    ctx->state = DUCKDB_PENDING_RESULT_NOT_READY;
    return obj;
}

static size_t memsize(const void *p) {
    return sizeof(rubyDuckDBPendingResult);
}

static VALUE pending_result_initialize(VALUE self, VALUE oDuckDBPreparedStatement) {
    duckdb_state state;

    if (rb_obj_is_kind_of(oDuckDBPreparedStatement, cDuckDBPreparedStatement) != Qtrue) {
        rb_raise(rb_eTypeError, "1st argument must be DuckDB::PreparedStatement");
    }

    rubyDuckDBPendingResult *ctx = rbduckdb_get_struct_pending_result(self);
    rubyDuckDBPreparedStatement *stmt = rbduckdb_get_struct_prepared_statement(oDuckDBPreparedStatement);

    state = duckdb_pending_prepared(stmt->prepared_statement, &(ctx->pending_result));

    if (state == DuckDBError) {
        rb_raise(eDuckDBError, "%s", duckdb_pending_error(ctx->pending_result));
    }
    return self;
}

/*
 * DuckDB's workers hand UDF callbacks to a Ruby thread that needs the GVL,
 * so running the query while holding it deadlocks. Called without the GVL.
 */
static void *execute_task_without_gvl(void *ptr) {
    rubyDuckDBPendingResult *ctx = (rubyDuckDBPendingResult *)ptr;
    ctx->state = duckdb_pending_execute_task(ctx->pending_result);
    return NULL;
}

/*
 * call-seq:
 *   pending_result.execute_task -> nil
 *
 * Executes the task in the pending result.
 *
 *  db = DuckDB::Database.open
 *  conn = db.connect
 *  pending_result = conn.async_query("slow query")
 *  pending_result.execute_task
 */
static VALUE pending_result_execute_task(VALUE self) {
    rubyDuckDBPendingResult *ctx = get_live_pending_result(self);
    rb_thread_call_without_gvl(execute_task_without_gvl, ctx, RUBY_UBF_IO, 0);
    return Qnil;
}

/*
 * call-seq:
 *   pending_result.destroy -> nil
 *
 * Releases the pending result without executing it. Required on DuckDB >= 2.0.0,
 * where an open pending result blocks the connection. Safe to call more than once.
 *
 *  db = DuckDB::Database.open
 *  conn = db.connect
 *  pending_result = conn.async_query("slow query")
 *  pending_result.destroy
 *  conn.query("SELECT 1")
 */
static VALUE pending_result_destroy(VALUE self) {
    rubyDuckDBPendingResult *ctx = rbduckdb_get_struct_pending_result(self);
    rb_thread_call_without_gvl(destroy_pending_without_gvl, &(ctx->pending_result), NULL, NULL);
    ctx->state = DUCKDB_PENDING_ERROR;
    return Qnil;
}

static VALUE pending_result_execution_finished_p(VALUE self) {
    rubyDuckDBPendingResult *ctx = rbduckdb_get_struct_pending_result(self);
    return duckdb_pending_execution_is_finished(ctx->state) ? Qtrue : Qfalse;
}

typedef struct {
    duckdb_pending_result pending_result;
    duckdb_result *out_result;
    duckdb_state retval;
} execute_pending_args;

/* Called without the GVL, like execute_task_without_gvl. */
static void *execute_pending_without_gvl(void *ptr) {
    execute_pending_args *args = (execute_pending_args *)ptr;
    args->retval = duckdb_execute_pending(args->pending_result, args->out_result);
    return NULL;
}

/*
 * call-seq:
 *   pending_result.execute_pending -> DuckDB::Result
 *
 * Get DuckDB::Result object after query execution finished.
 *
 *  db = DuckDB::Database.open
 *  conn = db.connect
 *  pending_result = conn.async_query("slow query")
 *  pending_result.execute_task while pending_result.state != :ready
 *  result = pending_result.execute_pending # => DuckDB::Result
 */
static VALUE pending_result_execute_pending(VALUE self) {
    rubyDuckDBPendingResult *ctx;
    rubyDuckDBResult *ctxr;
    VALUE result;

    ctx = get_live_pending_result(self);
    result = rbduckdb_create_result();
    ctxr = rbduckdb_get_struct_result(result);
    execute_pending_args args = {
        .pending_result = ctx->pending_result,
        .out_result = &(ctxr->result),
        .retval = DuckDBError,
    };
    rb_thread_call_without_gvl(execute_pending_without_gvl, &args, RUBY_UBF_IO, 0);
    if (args.retval == DuckDBError) {
        rb_raise(eDuckDBError, "%s", duckdb_pending_error(ctx->pending_result));
    }
    return result;
}

/* :nodoc: */
static VALUE pending_result__state(VALUE self) {
    rubyDuckDBPendingResult *ctx = rbduckdb_get_struct_pending_result(self);
    return INT2FIX(ctx->state);
}

/* :nodoc: */
static VALUE pending_result__execute_check_state(VALUE self) {
    rubyDuckDBPendingResult *ctx = get_live_pending_result(self);
    return INT2FIX(duckdb_pending_execute_check_state(ctx->pending_result));
}

rubyDuckDBPendingResult *rbduckdb_get_struct_pending_result(VALUE obj) {
    rubyDuckDBPendingResult *ctx;
    TypedData_Get_Struct(obj, rubyDuckDBPendingResult, &pending_result_data_type, ctx);
    return ctx;
}

void rbduckdb_init_pending_result(void) {
#if 0
    VALUE mDuckDB = rb_define_module("DuckDB");
#endif
    cDuckDBPendingResult = rb_define_class_under(mDuckDB, "PendingResult", rb_cObject);
    rb_define_alloc_func(cDuckDBPendingResult, allocate);

    rb_define_method(cDuckDBPendingResult, "initialize", pending_result_initialize, 1);
    rb_define_method(cDuckDBPendingResult, "execute_task", pending_result_execute_task, 0);
    rb_define_method(cDuckDBPendingResult, "destroy", pending_result_destroy, 0);
    rb_define_method(cDuckDBPendingResult, "execute_pending", pending_result_execute_pending, 0);
    rb_define_method(cDuckDBPendingResult, "execution_finished?", pending_result_execution_finished_p, 0);
    rb_define_private_method(cDuckDBPendingResult, "_state", pending_result__state, 0);
    rb_define_private_method(cDuckDBPendingResult, "_execute_check_state", pending_result__execute_check_state, 0);
}
