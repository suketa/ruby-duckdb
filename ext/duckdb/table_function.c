#include "ruby-duckdb.h"

VALUE cDuckDBTableFunction;
extern VALUE cDuckDBTableFunctionBindInfo;
extern VALUE cDuckDBTableFunctionInitInfo;
extern VALUE cDuckDBTableFunctionFunctionInfo;
extern VALUE cDuckDBDataChunk;

static void mark(void *ctx);
static void deallocate(void *ctx);
static VALUE allocate(VALUE klass);
static size_t memsize(const void *p);
static void compact(void *ctx);
static VALUE table_function_initialize(VALUE self);
static VALUE table_function_set_name(VALUE self, VALUE name);
static VALUE table_function_add_parameter(VALUE self, VALUE logical_type);
static VALUE table_function_add_named_parameter(VALUE self, VALUE name, VALUE logical_type);
static VALUE table_function_set_supports_projection_pushdown(VALUE self, VALUE pushdown);
static VALUE table_function_bind(VALUE self);
static void table_function_bind_callback(duckdb_bind_info info);
static VALUE table_function_init(VALUE self);
static void table_function_init_callback(duckdb_init_info info);
static VALUE table_function_local_init(VALUE self);
static void table_function_local_init_callback(duckdb_init_info info);
static VALUE table_function_execute(VALUE self);
static void table_function_execute_callback(duckdb_function_info info, duckdb_data_chunk output);

static const rb_data_type_t table_function_data_type = {
    "DuckDB/TableFunction",
    {mark, deallocate, memsize, compact},
    0, 0, RUBY_TYPED_FREE_IMMEDIATELY | RUBY_TYPED_WB_PROTECTED
};

static void mark(void *ctx) {
    rubyDuckDBTableFunction *p = (rubyDuckDBTableFunction *)ctx;
    rb_gc_mark_movable(p->bind_proc);
    rb_gc_mark_movable(p->init_proc);
    rb_gc_mark_movable(p->local_init_proc);
    rb_gc_mark_movable(p->execute_proc);
}

static void deallocate(void *ctx) {
    rubyDuckDBTableFunction *p = (rubyDuckDBTableFunction *)ctx;

    if (p->table_function) {
        duckdb_destroy_table_function(&(p->table_function));
        p->table_function = NULL;
    }
    xfree(p);
}

/*
 * GC compaction callback - updates VALUE references that may have moved during compaction.
 * This is critical for Ruby 2.7+ where GC can move objects in memory.
 * TableFunction has four callback procs (bind, init, local_init, execute) that all need updating.
 * Without this, these VALUE pointers could become stale after compaction,
 * leading to crashes when DuckDB invokes the callbacks.
 */
static void compact(void *ctx) {
    rubyDuckDBTableFunction *p = (rubyDuckDBTableFunction *)ctx;
    if (p->bind_proc != Qnil) {
        p->bind_proc = rb_gc_location(p->bind_proc);
    }
    if (p->init_proc != Qnil) {
        p->init_proc = rb_gc_location(p->init_proc);
    }
    if (p->local_init_proc != Qnil) {
        p->local_init_proc = rb_gc_location(p->local_init_proc);
    }
    if (p->execute_proc != Qnil) {
        p->execute_proc = rb_gc_location(p->execute_proc);
    }
}

static VALUE allocate(VALUE klass) {
    rubyDuckDBTableFunction *ctx;
    return TypedData_Make_Struct(klass, rubyDuckDBTableFunction, &table_function_data_type, ctx);
}

static size_t memsize(const void *p) {
    return sizeof(rubyDuckDBTableFunction);
}

/*
 * call-seq:
 *   DuckDB::TableFunction.new -> DuckDB::TableFunction
 *
 * Creates a new table function.
 *
 *   tf = DuckDB::TableFunction.new
 *   tf.name = "my_function"
 *   # ... configure tf ...
 */
static VALUE table_function_initialize(VALUE self) {
    rubyDuckDBTableFunction *ctx;

    TypedData_Get_Struct(self, rubyDuckDBTableFunction, &table_function_data_type, ctx);

    ctx->table_function = duckdb_create_table_function();
    if (!ctx->table_function) {
        rb_raise(eDuckDBError, "Failed to create table function");
    }

    ctx->bind_proc = Qnil;
    ctx->init_proc = Qnil;
    ctx->local_init_proc = Qnil;
    ctx->execute_proc = Qnil;

    // Set extra_info to the C struct pointer (safe with GC compaction)
    // Store ctx instead of self - ctx is xmalloc'd and won't move during GC
    duckdb_table_function_set_extra_info(ctx->table_function, ctx, NULL);

    return self;
}

/*
 * call-seq:
 *   table_function.name = name -> name
 *
 * Sets the name of the table function.
 *
 *   tf.name = "my_function"
 */
static VALUE table_function_set_name(VALUE self, VALUE name) {
    rubyDuckDBTableFunction *ctx;
    const char *func_name;

    TypedData_Get_Struct(self, rubyDuckDBTableFunction, &table_function_data_type, ctx);

    if (!ctx->table_function) {
        rb_raise(eDuckDBError, "Table function is destroyed");
    }

    func_name = StringValueCStr(name);
    duckdb_table_function_set_name(ctx->table_function, func_name);

    return name;
}

/*
 * call-seq:
 *   table_function.add_parameter(logical_type) -> self
 *
 * Adds a positional parameter to the table function.
 *
 *   tf.add_parameter(DuckDB::LogicalType::BIGINT)
 *   tf.add_parameter(DuckDB::LogicalType::VARCHAR)
 */
static VALUE table_function_add_parameter(VALUE self, VALUE logical_type) {
    rubyDuckDBTableFunction *ctx;
    rubyDuckDBLogicalType *ctx_logical_type;

    TypedData_Get_Struct(self, rubyDuckDBTableFunction, &table_function_data_type, ctx);

    if (!ctx->table_function) {
        rb_raise(eDuckDBError, "Table function is destroyed");
    }

    ctx_logical_type = rbduckdb_get_struct_logical_type(logical_type);
    duckdb_table_function_add_parameter(ctx->table_function, ctx_logical_type->logical_type);

    return self;
}

/*
 * call-seq:
 *   table_function.add_named_parameter(name, logical_type) -> self
 *
 * Adds a named parameter to the table function.
 *
 *   tf.add_named_parameter("limit", DuckDB::LogicalType::BIGINT)
 */
static VALUE table_function_add_named_parameter(VALUE self, VALUE name, VALUE logical_type) {
    rubyDuckDBTableFunction *ctx;
    rubyDuckDBLogicalType *ctx_logical_type;
    const char *param_name;

    TypedData_Get_Struct(self, rubyDuckDBTableFunction, &table_function_data_type, ctx);

    if (!ctx->table_function) {
        rb_raise(eDuckDBError, "Table function is destroyed");
    }

    param_name = StringValueCStr(name);
    ctx_logical_type = rbduckdb_get_struct_logical_type(logical_type);
    duckdb_table_function_add_named_parameter(ctx->table_function, param_name, ctx_logical_type->logical_type);

    return self;
}

/*
 * call-seq:
 *   table_function.supports_projection_pushdown = bool -> bool
 *
 * Sets whether the table function supports projection pushdown.
 *
 * When +true+, DuckDB passes only the columns referenced by the query to the
 * table function. The output chunk given to the execute callback then holds
 * just those columns, in the order reported by
 * DuckDB::TableFunction::InitInfo#column_count and
 * DuckDB::TableFunction::InitInfo#column_index.
 * When +false+ (the default), the output chunk holds every result column.
 *
 *   tf.supports_projection_pushdown = true
 */
static VALUE table_function_set_supports_projection_pushdown(VALUE self, VALUE pushdown) {
    rubyDuckDBTableFunction *ctx;

    TypedData_Get_Struct(self, rubyDuckDBTableFunction, &table_function_data_type, ctx);

    if (!ctx->table_function) {
        rb_raise(eDuckDBError, "Table function is destroyed");
    }

    duckdb_table_function_supports_projection_pushdown(ctx->table_function, RTEST(pushdown));

    return pushdown;
}

static rubyDuckDBTableFunction *table_function_get_settable_ctx(VALUE self, const char *block_msg) {
    rubyDuckDBTableFunction *ctx;

    if (!rb_block_given_p()) {
        rb_raise(rb_eArgError, "%s", block_msg);
    }

    TypedData_Get_Struct(self, rubyDuckDBTableFunction, &table_function_data_type, ctx);

    if (!ctx->table_function) {
        rb_raise(eDuckDBError, "Table function is destroyed");
    }

    return ctx;
}

static VALUE call_proc_with_one_arg(VALUE arg) {
    VALUE *args = (VALUE *)arg;
    return rb_funcall(args[0], rb_intern("call"), 1, args[1]);
}

/*
 * call-seq:
 *   table_function.bind { |bind_info| ... } -> self
 *
 * Sets the bind callback for the table function.
 * The callback is called when the function is used in a query.
 *
 *   table_function.bind do |bind_info|
 *     bind_info.add_result_column('id', DuckDB::LogicalType::BIGINT)
 *     bind_info.add_result_column('name', DuckDB::LogicalType::VARCHAR)
 *   end
 */
static VALUE table_function_bind(VALUE self) {
    rubyDuckDBTableFunction *ctx = table_function_get_settable_ctx(self, "block is required");

    RB_OBJ_WRITE(self, &ctx->bind_proc, rb_block_proc());

    duckdb_table_function_set_bind(ctx->table_function, table_function_bind_callback);

    rbduckdb_function_executor_ensure_started();

    return self;
}

struct bind_dispatch_arg {
    rubyDuckDBTableFunction *ctx;
    duckdb_bind_info info;
};

static void execute_bind_callback_protected(void *user_data) {
    struct bind_dispatch_arg *darg = (struct bind_dispatch_arg *)user_data;
    rubyDuckDBBindInfo *bind_info_ctx;
    VALUE bind_info_obj;
    int state = 0;

    bind_info_obj = rb_class_new_instance(0, NULL, cDuckDBTableFunctionBindInfo);
    bind_info_ctx = rbduckdb_get_struct_bind_info(bind_info_obj);
    bind_info_ctx->bind_info = darg->info;

    VALUE call_args[2] = { darg->ctx->bind_proc, bind_info_obj };
    rb_protect(call_proc_with_one_arg, (VALUE)call_args, &state);
    /* duckdb_bind_info is only valid during the callback. */
    rbduckdb_table_function_bind_info_invalidate(bind_info_obj);

    if (state) {
        VALUE msg = rbduckdb_pending_error_message();
        duckdb_bind_set_error(darg->info, StringValueCStr(msg));
        RB_GC_GUARD(msg);
    }
}

static void table_function_bind_callback(duckdb_bind_info info) {
    rubyDuckDBTableFunction *ctx;
    struct bind_dispatch_arg darg;

    ctx = (rubyDuckDBTableFunction *)duckdb_bind_get_extra_info(info);
    if (!ctx || ctx->bind_proc == Qnil) return;

    darg.ctx = ctx;
    darg.info = info;

    rbduckdb_function_executor_dispatch(execute_bind_callback_protected, &darg);
}

/*
 * call-seq:
 *   table_function.init { |init_info| ... } -> table_function
 *
 * Sets the init callback for the table function.
 * The callback is invoked once during query initialization to set up execution state.
 *
 *   table_function.init do |init_info|
 *     # Initialize execution state
 *   end
 */
static VALUE table_function_init(VALUE self) {
    rubyDuckDBTableFunction *ctx = table_function_get_settable_ctx(self, "block is required for init");

    RB_OBJ_WRITE(self, &ctx->init_proc, rb_block_proc());
    duckdb_table_function_set_init(ctx->table_function, table_function_init_callback);

    rbduckdb_function_executor_ensure_started();

    return self;
}

struct init_dispatch_arg {
    rubyDuckDBTableFunction *ctx;
    duckdb_init_info info;
};

static void execute_init_callback_protected(void *user_data) {
    struct init_dispatch_arg *darg = (struct init_dispatch_arg *)user_data;
    VALUE init_info_obj;
    rubyDuckDBInitInfo *init_info_ctx;
    int state = 0;

    init_info_obj = rb_class_new_instance(0, NULL, cDuckDBTableFunctionInitInfo);
    init_info_ctx = rbduckdb_get_struct_init_info(init_info_obj);
    init_info_ctx->info = darg->info;

    VALUE call_args[2] = { darg->ctx->init_proc, init_info_obj };
    rb_protect(call_proc_with_one_arg, (VALUE)call_args, &state);
    /* duckdb_init_info is only valid during the callback. */
    init_info_ctx->info = NULL;

    if (state) {
        VALUE msg = rbduckdb_pending_error_message();
        duckdb_init_set_error(darg->info, StringValueCStr(msg));
        RB_GC_GUARD(msg);
    }
}

static void table_function_init_callback(duckdb_init_info info) {
    rubyDuckDBTableFunction *ctx;
    struct init_dispatch_arg darg;

    ctx = (rubyDuckDBTableFunction *)duckdb_init_get_extra_info(info);
    if (!ctx || ctx->init_proc == Qnil) return;

    darg.ctx = ctx;
    darg.info = info;

    rbduckdb_function_executor_dispatch(execute_init_callback_protected, &darg);
}

/*
 * call-seq:
 *   table_function.execute { |function_info, output| ... } -> table_function
 *
 * Sets the execute callback for the table function.
 * The callback is invoked during query execution to generate output rows.
 *
 *   table_function.execute do |func_info, output|
 *     output.size = 10
 *     vec = output.get_vector(0)
 *     # Write data...
 *   end
 */
static VALUE table_function_execute(VALUE self) {
    rubyDuckDBTableFunction *ctx = table_function_get_settable_ctx(self, "block is required for execute");

    RB_OBJ_WRITE(self, &ctx->execute_proc, rb_block_proc());
    duckdb_table_function_set_function(ctx->table_function, table_function_execute_callback);
#ifdef HAVE_DUCKDB_H_GE_V1_5_0
    /* Per-worker proxy threads for the execute path (DuckDB >= 1.5.0). */
    duckdb_table_function_set_local_init(ctx->table_function, table_function_local_init_callback);
#endif

    rbduckdb_function_executor_ensure_started();

    return self;
}

static VALUE call_execute_proc(VALUE args_val) {
    VALUE *args = (VALUE *)args_val;
    return rb_funcall(args[0], rb_intern("call"), 2, args[1], args[2]);
}

struct execute_dispatch_arg {
    rubyDuckDBTableFunction *ctx;
    duckdb_function_info info;
    duckdb_data_chunk output;
};

static void execute_execute_callback_protected(void *user_data) {
    struct execute_dispatch_arg *darg = (struct execute_dispatch_arg *)user_data;
    VALUE func_info_obj;
    VALUE data_chunk_obj;
    rubyDuckDBFunctionInfo *func_info_ctx;
    rubyDuckDBDataChunk *data_chunk_ctx;
    int state = 0;

    func_info_obj = rb_class_new_instance(0, NULL, cDuckDBTableFunctionFunctionInfo);
    func_info_ctx = rbduckdb_get_struct_function_info(func_info_obj);
    func_info_ctx->info = darg->info;

    data_chunk_obj = rb_class_new_instance(0, NULL, cDuckDBDataChunk);
    rbduckdb_data_chunk_invalidate(data_chunk_obj);
    data_chunk_ctx = rbduckdb_get_struct_data_chunk(data_chunk_obj);
    data_chunk_ctx->data_chunk = darg->output;

    VALUE call_args[3] = { darg->ctx->execute_proc, func_info_obj, data_chunk_obj };
    rb_protect(call_execute_proc, (VALUE)call_args, &state);
    /* duckdb_function_info is only valid during the callback. */
    func_info_ctx->info = NULL;
    /* The output chunk is borrowed from DuckDB and only valid during the callback. */
    rbduckdb_data_chunk_invalidate(data_chunk_obj);

    if (state) {
        VALUE msg = rbduckdb_pending_error_message();
        duckdb_function_set_error(darg->info, StringValueCStr(msg));
        RB_GC_GUARD(msg);
    }
}

static void table_function_execute_callback(duckdb_function_info info, duckdb_data_chunk output) {
    rubyDuckDBTableFunction *ctx;
    struct execute_dispatch_arg darg;
    struct table_function_local_state *local_state;
    struct worker_proxy *proxy = NULL;

    ctx = (rubyDuckDBTableFunction *)duckdb_function_get_extra_info(info);
    if (!ctx || ctx->execute_proc == Qnil) return;

    darg.ctx = ctx;
    darg.info = info;
    darg.output = output;

    local_state = (struct table_function_local_state *)duckdb_function_get_local_init_data(info);
    if (local_state != NULL) {
        proxy = local_state->proxy;
    }
    rbduckdb_function_executor_dispatch_via_proxy(execute_execute_callback_protected, &darg, proxy);
}

/*
 * call-seq:
 *   table_function.local_init { |init_info| ... } -> table_function
 *
 * Sets the local init callback for the table function.
 * The callback is invoked once for each thread that runs the scan.
 *
 *   table_function.local_init do |init_info|
 *     init_info.init_data = { buffer: [] }
 *   end
 */
static VALUE table_function_local_init(VALUE self) {
    rubyDuckDBTableFunction *ctx = table_function_get_settable_ctx(self, "block is required for local_init");

    RB_OBJ_WRITE(self, &ctx->local_init_proc, rb_block_proc());
    duckdb_table_function_set_local_init(ctx->table_function, table_function_local_init_callback);

    rbduckdb_function_executor_ensure_started();

    return self;
}

struct local_init_dispatch_arg {
    rubyDuckDBTableFunction *ctx;
    duckdb_init_info info;
    struct table_function_local_state *local_state;
    VALUE init_info_obj;
};

static VALUE call_local_init_proc(VALUE varg) {
    struct local_init_dispatch_arg *arg = (struct local_init_dispatch_arg *)varg;
    rubyDuckDBInitInfo *init_info_ctx;

    arg->init_info_obj = rb_class_new_instance(0, NULL, cDuckDBTableFunctionInitInfo);
    init_info_ctx = rbduckdb_get_struct_init_info(arg->init_info_obj);
    init_info_ctx->info = arg->info;
    init_info_ctx->local_state = arg->local_state;

    return rb_funcall(arg->ctx->local_init_proc, rb_intern("call"), 1, arg->init_info_obj);
}

static void execute_local_init_callback_protected(void *user_data) {
    struct local_init_dispatch_arg darg = *(struct local_init_dispatch_arg *)user_data;
    int state = 0;

    darg.init_info_obj = Qnil;
    rb_protect(call_local_init_proc, (VALUE)&darg, &state);

    if (darg.init_info_obj != Qnil) {
        rubyDuckDBInitInfo *init_info_ctx = rbduckdb_get_struct_init_info(darg.init_info_obj);
        init_info_ctx->info = NULL;
        init_info_ctx->local_state = NULL;
    }

    if (state) {
        VALUE msg = rbduckdb_pending_error_message();
        duckdb_init_set_error(darg.info, StringValueCStr(msg));
        RB_GC_GUARD(msg);
    }
    RB_GC_GUARD(darg.init_info_obj);
}

static void table_function_local_state_destroy(void *data) {
    struct table_function_local_state *state = (struct table_function_local_state *)data;

    rbduckdb_function_data_destroy(state->init_data_handle);
    rbduckdb_worker_proxy_destroy(state->proxy);
    free(state);
}

static void table_function_local_init_callback(duckdb_init_info info) {
    rubyDuckDBTableFunction *ctx;
    struct table_function_local_state *state;
    struct local_init_dispatch_arg darg;

    ctx = (rubyDuckDBTableFunction *)duckdb_init_get_extra_info(info);
    if (!ctx) return;

    /*
     * Use calloc (not xcalloc): this callback and
     * table_function_local_state_destroy can run on a non-Ruby thread,
     * where xcalloc and xfree are unsafe.
     */
    state = calloc(1, sizeof(*state));
    if (state == NULL) {
        if (ctx->local_init_proc != Qnil) {
            duckdb_init_set_error(info, "failed to allocate the table function local state");
        }
        return;
    }
    duckdb_init_set_init_data(info, state, table_function_local_state_destroy);

#ifdef HAVE_DUCKDB_H_GE_V1_5_0
    state->proxy = rbduckdb_worker_proxy_create_for_current_thread();
#endif

    if (ctx->local_init_proc == Qnil) return;

    darg.ctx = ctx;
    darg.info = info;
    darg.local_state = state;
    darg.init_info_obj = Qnil;

    rbduckdb_function_executor_dispatch_via_proxy(execute_local_init_callback_protected, &darg, state->proxy);
}

rubyDuckDBTableFunction *rbduckdb_get_struct_table_function(VALUE self) {
    rubyDuckDBTableFunction *ctx;
    TypedData_Get_Struct(self, rubyDuckDBTableFunction, &table_function_data_type, ctx);
    return ctx;
}

void rbduckdb_init_table_function(void) {
#if 0
    VALUE mDuckDB = rb_define_module("DuckDB");
#endif
    cDuckDBTableFunction = rb_define_class_under(mDuckDB, "TableFunction", rb_cObject);
    rb_define_alloc_func(cDuckDBTableFunction, allocate);

    rb_define_method(cDuckDBTableFunction, "initialize", table_function_initialize, 0);
    rb_define_method(cDuckDBTableFunction, "set_name", table_function_set_name, 1);
    rb_define_method(cDuckDBTableFunction, "name=", table_function_set_name, 1);
    rb_define_method(cDuckDBTableFunction, "add_parameter", table_function_add_parameter, 1);
    rb_define_method(cDuckDBTableFunction, "add_named_parameter", table_function_add_named_parameter, 2);
    rb_define_method(cDuckDBTableFunction, "supports_projection_pushdown=", table_function_set_supports_projection_pushdown, 1);
    rb_define_method(cDuckDBTableFunction, "bind", table_function_bind, 0);
    rb_define_method(cDuckDBTableFunction, "init", table_function_init, 0);
    rb_define_method(cDuckDBTableFunction, "local_init", table_function_local_init, 0);
    rb_define_method(cDuckDBTableFunction, "execute", table_function_execute, 0);
}
