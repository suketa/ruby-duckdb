#include "ruby-duckdb.h"

VALUE cDuckDBConnection;

static void deallocate(void *ctx);
static void mark(void *ctx);
static void compact(void *ctx);
static VALUE allocate(VALUE klass);
static size_t memsize(const void *p);
static VALUE connection_disconnect(VALUE self);
static VALUE connection_interrupt(VALUE self);
static VALUE connection_query_progress(VALUE self);
static VALUE connection__connect(VALUE self, VALUE oDuckDBDatabase);
static VALUE connection__query_sql(VALUE self, VALUE str);
static VALUE connection__register_logical_type(VALUE self, VALUE logical_type);
static VALUE connection__register_scalar_function(VALUE self, VALUE scalar_function);
static VALUE connection__register_scalar_function_set(VALUE self, VALUE scalar_function_set);
static VALUE connection__register_aggregate_function(VALUE self, VALUE aggregate_function);
static VALUE connection__register_aggregate_function_set(VALUE self, VALUE aggregate_function_set);
static VALUE connection__register_table_function(VALUE self, VALUE table_function);
static VALUE connection__get_table_names(VALUE self, VALUE query, VALUE qualified);
static VALUE connection__profiling_info(VALUE self);

/*
 * No RUBY_TYPED_FREE_IMMEDIATELY: deallocate can block, and must not run
 * during GC sweep: duckdb_disconnect rolls back an open transaction and may drop the
 * last reference to the database (checkpoint on shutdown).
 */
static const rb_data_type_t connection_data_type = {
    "DuckDB/Connection",
    {mark, deallocate, memsize, compact},
    0, 0, RUBY_TYPED_WB_PROTECTED
};

static void deallocate(void *ctx) {
    rubyDuckDBConnection *p = (rubyDuckDBConnection *)ctx;

    duckdb_disconnect(&(p->con));
    xfree(p);
}

static void mark(void *ctx) {
    rubyDuckDBConnection *p = (rubyDuckDBConnection *)ctx;
    rb_gc_mark_movable(p->database);
}

static void compact(void *ctx) {
    rubyDuckDBConnection *p = (rubyDuckDBConnection *)ctx;
    p->database = rb_gc_location(p->database);
}

static VALUE allocate(VALUE klass) {
    rubyDuckDBConnection *ctx;
    VALUE obj = TypedData_Make_Struct(klass, rubyDuckDBConnection, &connection_data_type, ctx);
    ctx->database = Qnil;
    return obj;
}

/* Anchors obj to this connection's database so it outlives the connection. */
static void connection_retain_registered(VALUE self, VALUE obj) {
    rubyDuckDBConnection *ctx;

    TypedData_Get_Struct(self, rubyDuckDBConnection, &connection_data_type, ctx);
    if (NIL_P(ctx->database)) {
        rb_raise(eDuckDBError, "connection is not associated with a database");
    }
    rbduckdb_database_retain(ctx->database, obj);
}

static size_t memsize(const void *p) {
    return sizeof(rubyDuckDBConnection);
}

rubyDuckDBConnection *rbduckdb_get_struct_connection(VALUE obj) {
    rubyDuckDBConnection *ctx;
    TypedData_Get_Struct(obj, rubyDuckDBConnection, &connection_data_type, ctx);
    return ctx;
}

rubyDuckDBConnection *rbduckdb_get_open_struct_connection(VALUE obj) {
    rubyDuckDBConnection *ctx = rbduckdb_get_struct_connection(obj);

    if (!(ctx->con)) {
        rb_raise(eDuckDBError, "Database connection closed");
    }
    return ctx;
}

VALUE rbduckdb_create_connection(VALUE oDuckDBDatabase) {
    rubyDuckDB *ctxdb;
    rubyDuckDBConnection *ctxcon;
    VALUE obj;

    ctxdb = rbduckdb_get_struct_database(oDuckDBDatabase);

    obj = allocate(cDuckDBConnection);
    TypedData_Get_Struct(obj, rubyDuckDBConnection, &connection_data_type, ctxcon);

    if (duckdb_connect(ctxdb->db, &(ctxcon->con)) == DuckDBError) {
        rb_raise(eDuckDBError, "connection error");
    }
    RB_OBJ_WRITE(obj, &ctxcon->database, oDuckDBDatabase);

    return obj;
}

static VALUE connection_disconnect(VALUE self) {
    rubyDuckDBConnection *ctx;

    TypedData_Get_Struct(self, rubyDuckDBConnection, &connection_data_type, ctx);
    duckdb_disconnect(&(ctx->con));

    /*
     * Registered functions are not released here: the catalog entry is still
     * reachable from other connections. They are released with the database.
     * This connection no longer needs the database, so stop retaining it.
     */
    RB_OBJ_WRITE(self, &ctx->database, Qnil);

    return self;
}

/*
 * call-seq:
 *   connection.interrupt -> nil
 *
 * Interrupts the currently running query.
 *
 *  db = DuckDB::Database.open
 *  conn = db.connect
 *  con.query('SET ENABLE_PROGRESS_BAR=true')
 *  con.query('SET ENABLE_PROGRESS_BAR_PRINT=false')
 *  pending_result = con.async_query('slow query')
 *
 *  pending_result.execute_task
 *  con.interrupt # => nil
 */
static VALUE connection_interrupt(VALUE self) {
    rubyDuckDBConnection *ctx;

    TypedData_Get_Struct(self, rubyDuckDBConnection, &connection_data_type, ctx);
    duckdb_interrupt(ctx->con);

    return Qnil;
}

/*
 * Returns the progress of the currently running query.
 *
 *  require 'duckdb'
 *
 *  db = DuckDB::Database.open
 *  conn = db.connect
 *  con.query('SET ENABLE_PROGRESS_BAR=true')
 *  con.query('SET ENABLE_PROGRESS_BAR_PRINT=false')
 *  con.query_progress # => -1.0
 *  pending_result = con.async_query('slow query')
 *  con.query_progress # => 0.0
 *  pending_result.execute_task
 *  con.query_progress # => Float
 */
static VALUE connection_query_progress(VALUE self) {
    rubyDuckDBConnection *ctx;
    duckdb_query_progress_type progress;

    TypedData_Get_Struct(self, rubyDuckDBConnection, &connection_data_type, ctx);
    progress = duckdb_query_progress(ctx->con);

    return rb_funcall(mDuckDBConverter, rb_intern("_to_query_progress"), 3, DBL2NUM(progress.percentage), ULL2NUM(progress.rows_processed), ULL2NUM(progress.total_rows_to_process));
}

/* :nodoc: */
static VALUE connection__connect(VALUE self, VALUE oDuckDBDatabase) {
    rubyDuckDBConnection *ctx;
    rubyDuckDB *ctxdb;

    if (!rb_obj_is_kind_of(oDuckDBDatabase, cDuckDBDatabase)) {
        rb_raise(rb_eTypeError, "The first argument must be DuckDB::Database object.");
    }
    ctxdb = rbduckdb_get_struct_database(oDuckDBDatabase);
    TypedData_Get_Struct(self, rubyDuckDBConnection, &connection_data_type, ctx);

    /* Set only on success: a failed connect must not re-anchor registrations to the new database. */
    if (duckdb_connect(ctxdb->db, &(ctx->con)) == DuckDBError) {
        rb_raise(eDuckDBError, "connection error");
    }
    RB_OBJ_WRITE(self, &ctx->database, oDuckDBDatabase);

    return self;
}

struct query_nogvl_args {
    duckdb_connection con;
    const char *sql;
    duckdb_result *out_result;
    duckdb_state retval;
};

/*
 * Execute duckdb_query without the GVL.
 * This allows other Ruby threads (including the scalar function executor thread)
 * to acquire the GVL while the query runs.
 */
static void *duckdb_query_nogvl(void *arg) {
    struct query_nogvl_args *a = (struct query_nogvl_args *)arg;
    a->retval = duckdb_query(a->con, a->sql, a->out_result);
    return NULL;
}

/* :nodoc: */
static VALUE connection__query_sql(VALUE self, VALUE str) {
    rubyDuckDBConnection *ctx;
    rubyDuckDBResult *ctxr;

    VALUE result = rbduckdb_create_result();

    ctx = rbduckdb_get_open_struct_connection(self);
    ctxr = rbduckdb_get_struct_result(result);

    /* Extract C string before releasing GVL (StringValueCStr is a Ruby operation) */
    const char *sql = StringValueCStr(str);

    struct query_nogvl_args args = {
        .con = ctx->con,
        .sql = sql,
        .out_result = &(ctxr->result),
        .retval = DuckDBError,
    };

    rb_thread_call_without_gvl(duckdb_query_nogvl, &args, RUBY_UBF_IO, 0);

    RB_GC_GUARD(str);

    if (args.retval == DuckDBError) {
        rbduckdb_raise_result_error(&(ctxr->result));
    }
    return result;
}

/* :nodoc: */
static VALUE connection__get_table_names(VALUE self, VALUE query, VALUE qualified) {
    rubyDuckDBConnection *ctx;
    duckdb_value table_names;

    ctx = rbduckdb_get_open_struct_connection(self);

    table_names = duckdb_get_table_names(ctx->con, StringValueCStr(query), RTEST(qualified));

    if (!table_names) {
        rb_raise(eDuckDBError, "Failed to get table names from query");
    }

    return rbduckdb_value_new(table_names);
}

static VALUE connection_check_registered(VALUE self, duckdb_state state, VALUE obj, const char *kind) {
    if (state == DuckDBError) {
        rb_raise(eDuckDBError, "Failed to register %s", kind);
    }

    /* Keep reference alive as long as the database can call it */
    connection_retain_registered(self, obj);

    return self;
}

/* :nodoc: */
static VALUE connection__register_logical_type(VALUE self, VALUE logical_type) {
    rubyDuckDBConnection *ctxcon;
    rubyDuckDBLogicalType *ctxlt;
    duckdb_state state;

    ctxcon = rbduckdb_get_struct_connection(self);
    ctxlt = rbduckdb_get_struct_logical_type(logical_type);

    state = duckdb_register_logical_type(ctxcon->con, ctxlt->logical_type, NULL);
    return connection_check_registered(self, state, logical_type, "logical type");
}

/* :nodoc: */
static VALUE connection__register_scalar_function(VALUE self, VALUE scalar_function) {
    rubyDuckDBConnection *ctxcon;
    rubyDuckDBScalarFunction *ctxsf;
    duckdb_state state;

    ctxcon = rbduckdb_get_struct_connection(self);
    ctxsf = rbduckdb_get_struct_scalar_function(scalar_function);

    state = duckdb_register_scalar_function(ctxcon->con, ctxsf->scalar_function);
    return connection_check_registered(self, state, scalar_function, "scalar function");
}

/* :nodoc: */
static VALUE connection__register_scalar_function_set(VALUE self, VALUE scalar_function_set) {
    rubyDuckDBConnection *ctxcon;
    rubyDuckDBScalarFunctionSet *ctxsfs;
    duckdb_state state;

    ctxcon = rbduckdb_get_struct_connection(self);
    ctxsfs = rbduckdb_get_struct_scalar_function_set(scalar_function_set);

    state = duckdb_register_scalar_function_set(ctxcon->con, ctxsfs->scalar_function_set);
    return connection_check_registered(self, state, scalar_function_set, "scalar function set");
}

/* :nodoc: */
static VALUE connection__register_aggregate_function(VALUE self, VALUE aggregate_function) {
    rubyDuckDBConnection *ctxcon;
    rubyDuckDBAggregateFunction *ctxaf;
    duckdb_state state;

    ctxcon = rbduckdb_get_struct_connection(self);
    ctxaf = rbduckdb_get_struct_aggregate_function(aggregate_function);

    state = duckdb_register_aggregate_function(ctxcon->con, ctxaf->aggregate_function);
    return connection_check_registered(self, state, aggregate_function, "aggregate function");
}

/* :nodoc: */
static VALUE connection__register_aggregate_function_set(VALUE self, VALUE aggregate_function_set) {
    rubyDuckDBConnection *ctxcon;
    rubyDuckDBAggregateFunctionSet *ctxafs;
    duckdb_state state;

    ctxcon = rbduckdb_get_struct_connection(self);
    ctxafs = rbduckdb_get_struct_aggregate_function_set(aggregate_function_set);

    state = duckdb_register_aggregate_function_set(ctxcon->con, ctxafs->aggregate_function_set);
    return connection_check_registered(self, state, aggregate_function_set, "aggregate function set");
}

static VALUE connection__register_table_function(VALUE self, VALUE table_function) {
    rubyDuckDBConnection *ctxcon;
    rubyDuckDBTableFunction *ctxtf;
    duckdb_state state;

    ctxcon = rbduckdb_get_struct_connection(self);
    ctxtf = rbduckdb_get_struct_table_function(table_function);

    state = duckdb_register_table_function(ctxcon->con, ctxtf->table_function);
    return connection_check_registered(self, state, table_function, "table function");
}

/*
 * Copies one profiling node and its children into [metrics, [child, ...]].
 * The tree is owned by the connection and replaced by its next query, so
 * nothing keeps a pointer to it. This does not guard against a query that
 * another thread is running on the same connection at the same time.
 */
static VALUE profiling_info_to_ruby(duckdb_profiling_info info) {
    duckdb_value metrics_value = duckdb_profiling_info_get_metrics(info);
    VALUE metrics = metrics_value ? rbduckdb_duckdb_value_to_ruby_and_destroy(metrics_value) : rb_hash_new();
    idx_t count = duckdb_profiling_info_get_child_count(info);
    VALUE children = rb_ary_new_capa((long)count);
    duckdb_profiling_info child;
    idx_t i;

    for (i = 0; i < count; i++) {
        child = duckdb_profiling_info_get_child(info, i);
        if (child) {
            rb_ary_push(children, profiling_info_to_ruby(child));
        }
    }
    return rb_ary_new_from_args(2, metrics, children);
}

/* :nodoc: */
static VALUE connection__profiling_info(VALUE self) {
    rubyDuckDBConnection *ctx = rbduckdb_get_open_struct_connection(self);
    duckdb_profiling_info info = duckdb_get_profiling_info(ctx->con);

    if (info == NULL) {
        return Qnil;
    }
    return profiling_info_to_ruby(info);
}

void rbduckdb_init_connection(void) {
#if 0
    VALUE mDuckDB = rb_define_module("DuckDB");
#endif
    cDuckDBConnection = rb_define_class_under(mDuckDB, "Connection", rb_cObject);
    rb_define_alloc_func(cDuckDBConnection, allocate);

    rb_define_method(cDuckDBConnection, "disconnect", connection_disconnect, 0);
    rb_define_method(cDuckDBConnection, "interrupt", connection_interrupt, 0);
    rb_define_method(cDuckDBConnection, "query_progress", connection_query_progress, 0);
    rb_define_private_method(cDuckDBConnection, "_register_logical_type", connection__register_logical_type, 1);
    rb_define_private_method(cDuckDBConnection, "_register_scalar_function", connection__register_scalar_function, 1);
    rb_define_private_method(cDuckDBConnection, "_register_scalar_function_set", connection__register_scalar_function_set, 1);
    rb_define_private_method(cDuckDBConnection, "_register_aggregate_function", connection__register_aggregate_function, 1);
    rb_define_private_method(cDuckDBConnection, "_register_aggregate_function_set", connection__register_aggregate_function_set, 1);
    rb_define_private_method(cDuckDBConnection, "_register_table_function", connection__register_table_function, 1);
    rb_define_private_method(cDuckDBConnection, "_connect", connection__connect, 1);
    rb_define_private_method(cDuckDBConnection, "_query_sql", connection__query_sql, 1);
    rb_define_private_method(cDuckDBConnection, "_get_table_names", connection__get_table_names, 2);
    rb_define_private_method(cDuckDBConnection, "_profiling_info", connection__profiling_info, 0);
}
