#include "ruby-duckdb.h"

static VALUE cDuckDBColumn;

static void deallocate(void *ctx);
static VALUE allocate(VALUE klass);
static size_t memsize(const void *p);
static VALUE column__type(VALUE oDuckDBColumn);
static VALUE column_logical_type(VALUE oDuckDBColumn);
static VALUE column_name(VALUE oDuckDBColumn);

static const rb_data_type_t column_data_type = {
    "DuckDB/Column",
    {NULL, deallocate, memsize,},
    0, 0, RUBY_TYPED_FREE_IMMEDIATELY | RUBY_TYPED_WB_PROTECTED
};

static void deallocate(void *ctx) {
    rubyDuckDBColumn *p = (rubyDuckDBColumn *)ctx;

    xfree(p);
}

static VALUE allocate(VALUE klass) {
    rubyDuckDBColumn *ctx;
    return TypedData_Make_Struct(klass, rubyDuckDBColumn, &column_data_type, ctx);
}

static size_t memsize(const void *p) {
    return sizeof(rubyDuckDBColumn);
}

/* :nodoc: */
VALUE column__type(VALUE oDuckDBColumn) {
    rubyDuckDBColumn *ctx;
    rubyDuckDBResult *ctxresult;
    VALUE result;
    duckdb_type type;

    TypedData_Get_Struct(oDuckDBColumn, rubyDuckDBColumn, &column_data_type, ctx);

    result = rb_ivar_get(oDuckDBColumn, rb_intern("result"));
    ctxresult = rbduckdb_get_struct_result(result);
    type = duckdb_column_type(&(ctxresult->result), ctx->col);

    return INT2FIX(type);
}

/*
 *  call-seq:
 *    column.logical_type -> DuckDB::LogicalType
 *
 *  Returns the logical type class.
 *
 */
VALUE column_logical_type(VALUE oDuckDBColumn) {
    rubyDuckDBColumn *ctx;
    rubyDuckDBResult *ctxresult;
    VALUE result;
    duckdb_logical_type _logical_type;
    VALUE logical_type = Qnil;

    TypedData_Get_Struct(oDuckDBColumn, rubyDuckDBColumn, &column_data_type, ctx);

    result = rb_ivar_get(oDuckDBColumn, rb_intern("result"));
    ctxresult = rbduckdb_get_struct_result(result);
    _logical_type = duckdb_column_logical_type(&(ctxresult->result), ctx->col);

    if (_logical_type) {
        logical_type = rbduckdb_create_logical_type(_logical_type);
    }

    return logical_type;
}

/*
 *  call-seq:
 *    column.name -> string.
 *
 *  Returns the column name.
 *
 */
VALUE column_name(VALUE oDuckDBColumn) {
    rubyDuckDBColumn *ctx;
    VALUE result;
    VALUE name;
    rubyDuckDBResult *ctxresult;

    TypedData_Get_Struct(oDuckDBColumn, rubyDuckDBColumn, &column_data_type, ctx);

    result = rb_ivar_get(oDuckDBColumn, rb_intern("result"));

    ctxresult = rbduckdb_get_struct_result(result);

    name = rb_utf8_str_new_cstr(duckdb_column_name(&(ctxresult->result), ctx->col));
    return rbduckdb_utf8_or_binary(name);
}

VALUE rbduckdb_create_column(VALUE oDuckDBResult, idx_t col) {
    VALUE obj;
    rubyDuckDBColumn *ctx;

    obj = allocate(cDuckDBColumn);
    TypedData_Get_Struct(obj, rubyDuckDBColumn, &column_data_type, ctx);

    rb_ivar_set(obj, rb_intern("result"), oDuckDBResult);
    ctx->col = col;

    return obj;
}

void rbduckdb_init_column(void) {
#if 0
    VALUE mDuckDB = rb_define_module("DuckDB");
#endif
    cDuckDBColumn = rb_define_class_under(mDuckDB, "Column", rb_cObject);
    rb_define_alloc_func(cDuckDBColumn, allocate);

    rb_define_private_method(cDuckDBColumn, "_type", column__type, 0);
    rb_define_method(cDuckDBColumn, "logical_type", column_logical_type, 0);
    rb_define_method(cDuckDBColumn, "name", column_name, 0);
}
