#include "ruby-duckdb.h"

VALUE cDuckDBTableFunctionBindInfo;

static void mark(void *ctx);
static void compact(void *ctx);
static void deallocate(void *ctx);
static VALUE allocate(VALUE klass);
static size_t memsize(const void *p);
static VALUE table_function_bind_info_parameter_count(VALUE self);
static VALUE table_function_bind_info_get_parameter(VALUE self, VALUE index);
static VALUE table_function_bind_info_get_named_parameter(VALUE self, VALUE name);
static VALUE table_function_bind_info__add_result_column(VALUE self, VALUE column_name, VALUE logical_type);
static VALUE table_function_bind_info_set_cardinality(VALUE self, VALUE cardinality, VALUE is_exact);
static VALUE table_function_bind_info_set_bind_data(VALUE self, VALUE data);
static VALUE table_function_bind_info_set_error(VALUE self, VALUE error);
static VALUE table_function_bind_info_client_context(VALUE self);

static const rb_data_type_t bind_info_data_type = {
    "DuckDB/TableFunctionBindInfo",
    {mark, deallocate, memsize, compact},
    0, 0, RUBY_TYPED_FREE_IMMEDIATELY | RUBY_TYPED_WB_PROTECTED
};

static void mark(void *ctx) {
    rubyDuckDBBindInfo *p = (rubyDuckDBBindInfo *)ctx;
    rb_gc_mark_movable(p->client_context);
}

static void compact(void *ctx) {
    rubyDuckDBBindInfo *p = (rubyDuckDBBindInfo *)ctx;
    p->client_context = rb_gc_location(p->client_context);
}

static void deallocate(void *ctx) {
    rubyDuckDBBindInfo *p = (rubyDuckDBBindInfo *)ctx;
    xfree(p);
}

static VALUE allocate(VALUE klass) {
    rubyDuckDBBindInfo *ctx;
    VALUE obj = TypedData_Make_Struct(klass, rubyDuckDBBindInfo, &bind_info_data_type, ctx);
    ctx->client_context = Qnil;
    return obj;
}

static size_t memsize(const void *p) {
    return sizeof(rubyDuckDBBindInfo);
}

rubyDuckDBBindInfo *rbduckdb_get_struct_bind_info(VALUE obj) {
    rubyDuckDBBindInfo *ctx;
    TypedData_Get_Struct(obj, rubyDuckDBBindInfo, &bind_info_data_type, ctx);
    return ctx;
}

/*
 * Marks +obj+ as no longer usable. Called after the bind callback returns,
 * because the duckdb_bind_info is only valid while the callback runs.
 */
void rbduckdb_table_function_bind_info_invalidate(VALUE obj) {
    rubyDuckDBBindInfo *ctx;
    TypedData_Get_Struct(obj, rubyDuckDBBindInfo, &bind_info_data_type, ctx);
    ctx->bind_info = NULL;
    rbduckdb_client_context_invalidate(ctx->client_context);
}

/*
 * Returns the struct for +self+, raising DuckDB::Error if the underlying
 * DuckDB info is no longer valid (i.e. the object is used after the bind
 * callback has returned).
 */
static rubyDuckDBBindInfo *get_valid_bind_info(VALUE self) {
    rubyDuckDBBindInfo *ctx;

    TypedData_Get_Struct(self, rubyDuckDBBindInfo, &bind_info_data_type, ctx);
    if (ctx->bind_info == NULL) {
        rb_raise(eDuckDBError, "DuckDB::TableFunction::BindInfo can only be used inside the bind callback");
    }
    return ctx;
}

/*
 * Converts a duckdb_value to a Ruby VALUE.
 * Handles basic types: BIGINT, INTEGER, VARCHAR, DOUBLE, BOOLEAN.
 * Returns Qnil for unsupported types.
 * Note: Caller must destroy duckdb_value and duckdb_logical_type.
 */
/*
 * call-seq:
 *   bind_info.parameter_count -> Integer
 *
 * Returns the number of parameters passed to the table function.
 *
 *   bind_info.parameter_count  # => 2
 */
static VALUE table_function_bind_info_parameter_count(VALUE self) {
    rubyDuckDBBindInfo *ctx;
    idx_t count;

    ctx = get_valid_bind_info(self);

    count = duckdb_bind_get_parameter_count(ctx->bind_info);

    return ULL2NUM(count);
}

/*
 * call-seq:
 *   bind_info.get_parameter(index) -> value
 *
 * Gets the parameter value at the given index.
 *
 *   param = bind_info.get_parameter(0)
 */
static VALUE table_function_bind_info_get_parameter(VALUE self, VALUE index) {
    rubyDuckDBBindInfo *ctx;
    idx_t idx;
    duckdb_value param_value;

    /* Convert arguments first: to_int/to_str may run Ruby code. */
    idx = NUM2ULL(index);
    ctx = get_valid_bind_info(self);
    param_value = duckdb_bind_get_parameter(ctx->bind_info, idx);

    return rbduckdb_duckdb_value_to_ruby_and_destroy(param_value);
}

/*
 * call-seq:
 *   bind_info.get_named_parameter(name) -> value or nil
 *
 * Gets the named parameter value, or nil if not provided.
 *
 *   param = bind_info.get_named_parameter('limit')
 */
static VALUE table_function_bind_info_get_named_parameter(VALUE self, VALUE name) {
    rubyDuckDBBindInfo *ctx;
    const char *param_name;
    duckdb_value param_value;

    /* Convert arguments first: to_int/to_str may run Ruby code. */
    param_name = StringValueCStr(name);
    ctx = get_valid_bind_info(self);
    param_value = duckdb_bind_get_named_parameter(ctx->bind_info, param_name);

    // If parameter not found, return nil
    if (!param_value) {
        return Qnil;
    }

    return rbduckdb_duckdb_value_to_ruby_and_destroy(param_value);
}

/*
 * call-seq:
 *   bind_info.add_result_column(name, logical_type) -> self
 *
 * Adds a column to the output schema.
 *
 *   bind_info.add_result_column('id', DuckDB::LogicalType::BIGINT)
 *   bind_info.add_result_column('name', DuckDB::LogicalType::VARCHAR)
 */
static VALUE table_function_bind_info__add_result_column(VALUE self, VALUE column_name, VALUE logical_type) {
    rubyDuckDBBindInfo *ctx;
    rubyDuckDBLogicalType *ctx_logical_type;
    const char *col_name;

    /* Convert arguments first: to_int/to_str may run Ruby code. */
    col_name = StringValueCStr(column_name);
    ctx_logical_type = rbduckdb_get_struct_logical_type(logical_type);
    ctx = get_valid_bind_info(self);
    duckdb_bind_add_result_column(ctx->bind_info, col_name, ctx_logical_type->logical_type);

    return self;
}

/*
 * call-seq:
 *   bind_info.set_cardinality(cardinality, is_exact) -> self
 *
 * Sets the estimated number of rows this function will return.
 *
 *   bind_info.set_cardinality(100, true)  # Exactly 100 rows
 *   bind_info.set_cardinality(1000, false)  # Approximately 1000 rows
 */
static VALUE table_function_bind_info_set_cardinality(VALUE self, VALUE cardinality, VALUE is_exact) {
    rubyDuckDBBindInfo *ctx;
    idx_t card;
    bool exact;

    /* Convert arguments first: to_int/to_str may run Ruby code. */
    card = NUM2ULL(cardinality);
    exact = RTEST(is_exact);
    ctx = get_valid_bind_info(self);

    duckdb_bind_set_cardinality(ctx->bind_info, card, exact);

    return self;
}

/*
 * call-seq:
 *   bind_info.bind_data = data
 *
 * Stores an arbitrary Ruby object as the table function's bind data. The same
 * object can be retrieved during init and execution, and is kept alive until
 * DuckDB frees the bind data.
 *
 *   bind_info.bind_data = { rows: 100 }
 */
static VALUE table_function_bind_info_set_bind_data(VALUE self, VALUE data) {
    rubyDuckDBBindInfo *ctx;
    void *handle;

    ctx = get_valid_bind_info(self);

    if (ctx->bind_data_handle != NULL) {
        rbduckdb_function_data_release(ctx->bind_data_handle);
    }
    handle = rbduckdb_function_data_register(data);
    ctx->bind_data_handle = handle;
    duckdb_bind_set_bind_data(ctx->bind_info, handle, rbduckdb_function_data_destroy);

    return self;
}

/*
 * call-seq:
 *   bind_info.set_error(error_message) -> self
 *
 * Reports an error during bind phase.
 *
 *   bind_info.set_error('Invalid parameter value')
 */
static VALUE table_function_bind_info_set_error(VALUE self, VALUE error) {
    rubyDuckDBBindInfo *ctx;
    const char *error_msg;

    /* Convert arguments first: to_int/to_str may run Ruby code. */
    error_msg = StringValueCStr(error);
    ctx = get_valid_bind_info(self);
    duckdb_bind_set_error(ctx->bind_info, error_msg);

    return self;
}

/*
 * call-seq:
 *   bind_info.client_context -> DuckDB::ClientContext
 *
 * Returns the client context associated with the bind phase of the table function.
 * The client context can only be used inside the bind callback.
 */
static VALUE table_function_bind_info_client_context(VALUE self) {
    rubyDuckDBBindInfo *ctx;
    duckdb_client_context client_context;

    ctx = get_valid_bind_info(self);
    if (NIL_P(ctx->client_context)) {
        duckdb_table_function_get_client_context(ctx->bind_info, &client_context);
        /* Kept so that it is invalidated together with this BindInfo. */
        RB_OBJ_WRITE(self, &ctx->client_context, rbduckdb_client_context_new(client_context));
    }

    return ctx->client_context;
}

void rbduckdb_init_table_function_bind_info(void) {
#if 0
    VALUE mDuckDB = rb_define_module("DuckDB");
#endif
    cDuckDBTableFunctionBindInfo = rb_define_class_under(cDuckDBTableFunction, "BindInfo", rb_cObject);
    rb_define_alloc_func(cDuckDBTableFunctionBindInfo, allocate);

    rb_define_method(cDuckDBTableFunctionBindInfo, "parameter_count", table_function_bind_info_parameter_count, 0);
    rb_define_method(cDuckDBTableFunctionBindInfo, "get_parameter", table_function_bind_info_get_parameter, 1);
    rb_define_method(cDuckDBTableFunctionBindInfo, "get_named_parameter", table_function_bind_info_get_named_parameter, 1);
    rb_define_method(cDuckDBTableFunctionBindInfo, "set_cardinality", table_function_bind_info_set_cardinality, 2);
    rb_define_method(cDuckDBTableFunctionBindInfo, "bind_data=", table_function_bind_info_set_bind_data, 1);
    rb_define_method(cDuckDBTableFunctionBindInfo, "set_error", table_function_bind_info_set_error, 1);
    rb_define_method(cDuckDBTableFunctionBindInfo, "client_context", table_function_bind_info_client_context, 0);

    rb_define_private_method(cDuckDBTableFunctionBindInfo, "_add_result_column", table_function_bind_info__add_result_column, 2);
}
