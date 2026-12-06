#include "ruby-duckdb.h"

VALUE cDuckDBScalarFunctionBindInfo;

static void mark(void *ctx);
static void compact(void *ctx);
static void deallocate(void *ctx);
static VALUE allocate(VALUE klass);
static size_t memsize(const void *p);
static VALUE scalar_function_bind_info_argument_count(VALUE self);
static VALUE scalar_function_bind_info_set_error(VALUE self, VALUE error);
static VALUE scalar_function_bind_info__get_argument(VALUE self, VALUE index);
static VALUE scalar_function_bind_info_client_context(VALUE self);

static const rb_data_type_t scalar_function_bind_info_data_type = {
    "DuckDB/ScalarFunction/BindInfo",
    {mark, deallocate, memsize, compact},
    0, 0, RUBY_TYPED_FREE_IMMEDIATELY | RUBY_TYPED_WB_PROTECTED
};

static void mark(void *ctx) {
    rubyDuckDBScalarFunctionBindInfo *p = (rubyDuckDBScalarFunctionBindInfo *)ctx;
    rb_gc_mark_movable(p->client_context);
}

static void compact(void *ctx) {
    rubyDuckDBScalarFunctionBindInfo *p = (rubyDuckDBScalarFunctionBindInfo *)ctx;
    p->client_context = rb_gc_location(p->client_context);
}

static void deallocate(void *ctx) {
    rubyDuckDBScalarFunctionBindInfo *p = (rubyDuckDBScalarFunctionBindInfo *)ctx;
    xfree(p);
}

static VALUE allocate(VALUE klass) {
    rubyDuckDBScalarFunctionBindInfo *ctx;
    VALUE obj = TypedData_Make_Struct(klass, rubyDuckDBScalarFunctionBindInfo, &scalar_function_bind_info_data_type, ctx);
    ctx->client_context = Qnil;
    return obj;
}

static size_t memsize(const void *p) {
    return sizeof(rubyDuckDBScalarFunctionBindInfo);
}

VALUE rbduckdb_scalar_function_bind_info_new(duckdb_bind_info bind_info) {
    rubyDuckDBScalarFunctionBindInfo *ctx;
    VALUE obj = allocate(cDuckDBScalarFunctionBindInfo);
    TypedData_Get_Struct(obj, rubyDuckDBScalarFunctionBindInfo, &scalar_function_bind_info_data_type, ctx);
    ctx->bind_info = bind_info;
    return obj;
}

/*
 * Marks +obj+ as no longer usable. Called after the bind callback returns,
 * because the duckdb_bind_info is only valid while the callback runs.
 */
void rbduckdb_scalar_function_bind_info_invalidate(VALUE obj) {
    rubyDuckDBScalarFunctionBindInfo *ctx;
    TypedData_Get_Struct(obj, rubyDuckDBScalarFunctionBindInfo, &scalar_function_bind_info_data_type, ctx);
    ctx->bind_info = NULL;
    rbduckdb_client_context_invalidate(ctx->client_context);
}

/*
 * Returns the struct for +self+, raising DuckDB::Error if the underlying
 * DuckDB info is no longer valid (i.e. the object is used after the bind
 * callback has returned).
 */
static rubyDuckDBScalarFunctionBindInfo *get_valid_bind_info(VALUE self) {
    rubyDuckDBScalarFunctionBindInfo *ctx;
    TypedData_Get_Struct(self, rubyDuckDBScalarFunctionBindInfo, &scalar_function_bind_info_data_type, ctx);
    if (ctx->bind_info == NULL) {
        rb_raise(eDuckDBError, "DuckDB::ScalarFunction::BindInfo can only be used inside the bind callback");
    }
    return ctx;
}

/*
 * call-seq:
 *   bind_info.argument_count -> Integer
 *
 * Returns the number of arguments declared for the scalar function.
 *
 *   bind_info.argument_count  # => 2
 */
static VALUE scalar_function_bind_info_argument_count(VALUE self) {
    rubyDuckDBScalarFunctionBindInfo *ctx;
    ctx = get_valid_bind_info(self);
    return ULL2NUM(duckdb_scalar_function_bind_get_argument_count(ctx->bind_info));
}

/*
 * call-seq:
 *   bind_info.set_error(message) -> self
 *
 * Reports an error during the bind phase. The error message will be
 * propagated as a DuckDB::Error when the query is executed.
 *
 *   bind_info.set_error('invalid argument')
 */
static VALUE scalar_function_bind_info_set_error(VALUE self, VALUE error) {
    rubyDuckDBScalarFunctionBindInfo *ctx;
    /* Convert arguments first: to_str may run Ruby code. */
    const char *message = StringValueCStr(error);
    ctx = get_valid_bind_info(self);
    duckdb_scalar_function_bind_set_error(ctx->bind_info, message);
    return self;
}

/*
 * call-seq:
 *   bind_info._get_argument(index) -> DuckDB::Expression
 *
 * Returns the expression at the given argument index.
 * Called internally by +get_argument+ after index validation.
 */
static VALUE scalar_function_bind_info__get_argument(VALUE self, VALUE index) {
    rubyDuckDBScalarFunctionBindInfo *ctx;
    /* Convert arguments first: to_int may run Ruby code. */
    idx_t idx = (idx_t)NUM2ULL(index);
    duckdb_expression expr;
    ctx = get_valid_bind_info(self);
    expr = duckdb_scalar_function_bind_get_argument(ctx->bind_info, idx);
    return rbduckdb_expression_new(expr);
}

/*
 * call-seq:
 *   bind_info.client_context -> DuckDB::ClientContext
 *
 * Returns the client context associated with the bind phase of the scalar function.
 * The client context can only be used inside the bind callback.
 */
static VALUE scalar_function_bind_info_client_context(VALUE self) {
    rubyDuckDBScalarFunctionBindInfo *ctx;
    duckdb_client_context client_context;
    ctx = get_valid_bind_info(self);
    if (NIL_P(ctx->client_context)) {
        duckdb_scalar_function_get_client_context(ctx->bind_info, &client_context);
        /* Kept so that it is invalidated together with this BindInfo. */
        RB_OBJ_WRITE(self, &ctx->client_context, rbduckdb_client_context_new(client_context));
    }
    return ctx->client_context;
}

void rbduckdb_init_scalar_function_bind_info(void) {
#if 0
    VALUE mDuckDB = rb_define_module("DuckDB");
#endif
    cDuckDBScalarFunctionBindInfo = rb_define_class_under(cDuckDBScalarFunction, "BindInfo", rb_cObject);
    rb_define_alloc_func(cDuckDBScalarFunctionBindInfo, allocate);
    rb_define_method(cDuckDBScalarFunctionBindInfo, "argument_count", scalar_function_bind_info_argument_count, 0);
    rb_define_method(cDuckDBScalarFunctionBindInfo, "set_error", scalar_function_bind_info_set_error, 1);
    rb_define_private_method(cDuckDBScalarFunctionBindInfo, "_get_argument", scalar_function_bind_info__get_argument, 1);
    rb_define_method(cDuckDBScalarFunctionBindInfo, "client_context", scalar_function_bind_info_client_context, 0);
}
