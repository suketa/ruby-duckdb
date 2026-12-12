#include "ruby-duckdb.h"

VALUE cDuckDBClientContext;

static void deallocate(void *ctx);
static size_t memsize(const void *p);
static VALUE client_context_connection_id(VALUE self);

static const rb_data_type_t client_context_data_type = {
    "DuckDB/ClientContext",
    {NULL, deallocate, memsize,},
    0, 0, RUBY_TYPED_FREE_IMMEDIATELY | RUBY_TYPED_WB_PROTECTED
};

static void deallocate(void *ctx) {
    rubyDuckDBClientContext *p = (rubyDuckDBClientContext *)ctx;

    if (p->client_context) {
        duckdb_destroy_client_context(&(p->client_context));
    }

    xfree(p);
}

static size_t memsize(const void *p) {
    return sizeof(rubyDuckDBClientContext);
}

VALUE rbduckdb_client_context_new(duckdb_client_context client_context) {
    rubyDuckDBClientContext *ctx;
    /* ClientContext has no allocator (ClientContext.new is undefined), so create the object directly. */
    VALUE obj = TypedData_Make_Struct(cDuckDBClientContext, rubyDuckDBClientContext, &client_context_data_type, ctx);

    ctx->client_context = client_context;

    return obj;
}

/*
 * Destroys the duckdb_client_context held by +obj+ and marks +obj+ as no
 * longer usable. Called when the bind callback that created it returns,
 * because the underlying context may be freed after that.
 * Does nothing if +obj+ is nil (no client context was created).
 */
void rbduckdb_client_context_invalidate(VALUE obj) {
    rubyDuckDBClientContext *ctx;
    if (NIL_P(obj)) {
        return;
    }
    TypedData_Get_Struct(obj, rubyDuckDBClientContext, &client_context_data_type, ctx);
    if (ctx->client_context) {
        duckdb_destroy_client_context(&(ctx->client_context));
    }
    ctx->client_context = NULL;
}

/*
 * Returns the duckdb_client_context held by +obj+, raising DuckDB::Error if
 * it has been invalidated (i.e. used after the bind callback has returned).
 */
duckdb_client_context rbduckdb_get_valid_client_context(VALUE obj) {
    rubyDuckDBClientContext *ctx;
    TypedData_Get_Struct(obj, rubyDuckDBClientContext, &client_context_data_type, ctx);
    if (ctx->client_context == NULL) {
        rb_raise(eDuckDBError, "DuckDB::ClientContext can only be used inside the bind callback");
    }
    return ctx->client_context;
}

/*
 * call-seq:
 *   client_context.connection_id -> Integer
 *
 * Returns the connection id of the client context.
 */
static VALUE client_context_connection_id(VALUE self) {
    return ULL2NUM(duckdb_client_context_get_connection_id(rbduckdb_get_valid_client_context(self)));
}

void rbduckdb_init_client_context(void) {
#if 0
    VALUE mDuckDB = rb_define_module("DuckDB");
#endif
    cDuckDBClientContext = rb_define_class_under(mDuckDB, "ClientContext", rb_cObject);
    rb_undef_alloc_func(cDuckDBClientContext);
    rb_define_method(cDuckDBClientContext, "connection_id", client_context_connection_id, 0);
}
