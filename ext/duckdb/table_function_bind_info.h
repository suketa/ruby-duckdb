#ifndef RUBY_DUCKDB_TABLE_FUNCTION_BIND_INFO_H
#define RUBY_DUCKDB_TABLE_FUNCTION_BIND_INFO_H

struct _rubyDuckDBBindInfo {
    duckdb_bind_info bind_info;
    void *bind_data_handle;
    VALUE client_context;
};

typedef struct _rubyDuckDBBindInfo rubyDuckDBBindInfo;

extern VALUE cDuckDBTableFunctionBindInfo;
rubyDuckDBBindInfo *rbduckdb_get_struct_bind_info(VALUE obj);
void rbduckdb_table_function_bind_info_invalidate(VALUE obj);
void rbduckdb_init_table_function_bind_info(void);

#endif
