#ifndef RUBY_DUCKDB_TABLE_FUNCTION_H
#define RUBY_DUCKDB_TABLE_FUNCTION_H

struct _rubyDuckDBTableFunction {
    duckdb_table_function table_function;
    VALUE bind_proc;
    VALUE init_proc;
    VALUE local_init_proc;
    VALUE execute_proc;
};

typedef struct _rubyDuckDBTableFunction rubyDuckDBTableFunction;

struct table_function_local_state {
    struct worker_proxy *proxy;
    void *init_data_handle;
};

extern VALUE cDuckDBTableFunction;
rubyDuckDBTableFunction *rbduckdb_get_struct_table_function(VALUE self);
void rbduckdb_init_table_function(void);

#endif
