#ifndef RUBY_DUCKDB_TABLE_FUNCTION_INIT_INFO_H
#define RUBY_DUCKDB_TABLE_FUNCTION_INIT_INFO_H

struct _rubyDuckDBInitInfo {
    duckdb_init_info info;
    void *init_data_handle;
    struct table_function_local_state *local_state;
};

typedef struct _rubyDuckDBInitInfo rubyDuckDBInitInfo;

extern VALUE cDuckDBTableFunctionInitInfo;
rubyDuckDBInitInfo *rbduckdb_get_struct_init_info(VALUE obj);
void rbduckdb_init_table_function_init_info(void);

#endif
