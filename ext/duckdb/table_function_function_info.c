#include "ruby-duckdb.h"

VALUE cDuckDBTableFunctionFunctionInfo;

static void deallocate(void *ctx);
static VALUE allocate(VALUE klass);
static size_t memsize(const void *p);
static VALUE table_function_function_info_bind_data(VALUE self);
static VALUE table_function_function_info_init_data(VALUE self);
static VALUE table_function_function_info_local_init_data(VALUE self);
static VALUE table_function_function_info_set_error(VALUE self, VALUE error);

static const rb_data_type_t function_info_data_type = {
    "DuckDB/TableFunctionFunctionInfo",
    {NULL, deallocate, memsize,},
    0, 0, RUBY_TYPED_FREE_IMMEDIATELY | RUBY_TYPED_WB_PROTECTED
};

static void deallocate(void *ctx) {
    rubyDuckDBFunctionInfo *p = (rubyDuckDBFunctionInfo *)ctx;
    xfree(p);
}

static VALUE allocate(VALUE klass) {
    rubyDuckDBFunctionInfo *ctx;
    return TypedData_Make_Struct(klass, rubyDuckDBFunctionInfo, &function_info_data_type, ctx);
}

static size_t memsize(const void *p) {
    return sizeof(rubyDuckDBFunctionInfo);
}

rubyDuckDBFunctionInfo *rbduckdb_get_struct_function_info(VALUE obj) {
    rubyDuckDBFunctionInfo *ctx;
    TypedData_Get_Struct(obj, rubyDuckDBFunctionInfo, &function_info_data_type, ctx);
    return ctx;
}

/*
 * Returns the struct for +self+, raising DuckDB::Error if the underlying
 * DuckDB info is no longer valid (i.e. the object is used after the execute
 * callback has returned).
 */
static rubyDuckDBFunctionInfo *get_valid_function_info(VALUE self) {
    rubyDuckDBFunctionInfo *ctx;

    TypedData_Get_Struct(self, rubyDuckDBFunctionInfo, &function_info_data_type, ctx);
    if (ctx->info == NULL) {
        rb_raise(eDuckDBError, "DuckDB::TableFunction::FunctionInfo can only be used inside the execute callback");
    }
    return ctx;
}

/*
 * call-seq:
 *   function_info.bind_data -> object or nil
 *
 * Returns the object stored during the bind phase with
 * DuckDB::TableFunction::BindInfo#bind_data=, or nil if none was set.
 *
 *   data = function_info.bind_data
 */
static VALUE table_function_function_info_bind_data(VALUE self) {
    rubyDuckDBFunctionInfo *ctx;
    void *bind_data;

    ctx = get_valid_function_info(self);

    bind_data = duckdb_function_get_bind_data(ctx->info);

    return rbduckdb_function_data_lookup(bind_data);
}

/*
 * call-seq:
 *   function_info.init_data -> object or nil
 *
 * Returns the object stored during the init phase with
 * DuckDB::TableFunction::InitInfo#init_data=, or nil if none was set.
 *
 *   state = function_info.init_data
 */
static VALUE table_function_function_info_init_data(VALUE self) {
    rubyDuckDBFunctionInfo *ctx;

    ctx = get_valid_function_info(self);

    return rbduckdb_function_data_lookup(duckdb_function_get_init_data(ctx->info));
}

/*
 * call-seq:
 *   function_info.local_init_data -> object or nil
 *
 * Returns the object stored during the local init phase with
 * DuckDB::TableFunction::InitInfo#init_data=, or nil if none was set.
 *
 *   local = function_info.local_init_data
 */
static VALUE table_function_function_info_local_init_data(VALUE self) {
    rubyDuckDBFunctionInfo *ctx;
    struct table_function_local_state *local_state;

    ctx = get_valid_function_info(self);

    local_state = (struct table_function_local_state *)duckdb_function_get_local_init_data(ctx->info);
    if (local_state == NULL) {
        return Qnil;
    }
    return rbduckdb_function_data_lookup(local_state->init_data_handle);
}

/*
 * call-seq:
 *   function_info.set_error(error_message) -> self
 *
 * Sets an error message for the function execution.
 * This will cause the query to fail with the specified error.
 *
 *   function_info.set_error('Invalid parameter value')
 */
static VALUE table_function_function_info_set_error(VALUE self, VALUE error) {
    rubyDuckDBFunctionInfo *ctx;
    const char *error_msg;

    ctx = get_valid_function_info(self);

    error_msg = StringValueCStr(error);
    duckdb_function_set_error(ctx->info, error_msg);

    return self;
}

void rbduckdb_init_table_function_function_info(void) {
#if 0
    VALUE mDuckDB = rb_define_module("DuckDB");
#endif
    cDuckDBTableFunctionFunctionInfo = rb_define_class_under(cDuckDBTableFunction, "FunctionInfo", rb_cObject);
    rb_define_alloc_func(cDuckDBTableFunctionFunctionInfo, allocate);

    rb_define_method(cDuckDBTableFunctionFunctionInfo, "bind_data", table_function_function_info_bind_data, 0);
    rb_define_method(cDuckDBTableFunctionFunctionInfo, "init_data", table_function_function_info_init_data, 0);
    rb_define_method(cDuckDBTableFunctionFunctionInfo, "local_init_data", table_function_function_info_local_init_data, 0);
    rb_define_method(cDuckDBTableFunctionFunctionInfo, "set_error", table_function_function_info_set_error, 1);
}
