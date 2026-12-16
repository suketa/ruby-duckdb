#ifndef RUBY_DUCKDB_H
#define RUBY_DUCKDB_H

#define DUCKDB_API_NO_DEPRECATED // ruby-duckdb uses no-deprecated DuckDB C-API only.
#define DUCKDB_NO_EXTENSION_FUNCTIONS // disable extension C-functions

#include "ruby.h"
#include "ruby/thread.h"
#include "ruby/atomic.h"
#include <duckdb.h>

#ifdef HAVE_DUCKDB_UNSAFE_VECTOR_ASSIGN_STRING_ELEMENT_LEN
#define HAVE_DUCKDB_H_GE_V1_5_0 1
#endif

#ifdef HAVE_DUCKDB_GEOMETRY_TYPE_GET_CRS
#define HAVE_DUCKDB_H_GE_V1_5_2 1
#endif

#include "./error.h"

/*
 * A name from DuckDB (column, parameter, STRUCT or UNION member) as a UTF-8 String, or
 * as ASCII-8BIT if it isn't valid UTF-8, keeping its bytes. DuckDB doesn't check names
 * given through the C API, or in queries before 2.0. They aren't scrubbed, which would
 * change the name. str is a UTF-8 String; it's evaluated more than once, so pass a variable.
 */
#define rbduckdb_utf8_or_binary(str) \
    (rb_enc_str_coderange(str) == ENC_CODERANGE_BROKEN ? rb_enc_associate((str), rb_ascii8bit_encoding()) : (str))
#include "./database.h"
#include "./connection.h"
#include "./result.h"
#include "./vector_reader.h"
#include "./column.h"
#include "./logical_type.h"
#include "./prepared_statement.h"
#include "./extracted_statements.h"
#include "./pending_result.h"
#include "./util.h"
#include "./converter.h"

#include "./blob.h"
#include "./appender.h"
#include "./config.h"
#include "./instance_cache.h"
#include "./value.h"
#include "./function_executor.h"
#include "./vector_writer.h"
#include "./scalar_function.h"
#include "./scalar_function_set.h"
#include "./aggregate_function.h"
#include "./aggregate_function_set.h"
#include "./expression.h"
#include "./client_context.h"
#include "./scalar_function_bind_info.h"
#include "./table_function_bind_info.h"
#include "./table_function_init_info.h"
#include "./table_function_function_info.h"
#include "./vector.h"
#include "./data_chunk.h"
#include "./memory_helper.h"
#include "./table_function.h"
#include "./table_description.h"
#include "./arrow_array_stream.h"
#include "./arrow_import.h"

extern VALUE mDuckDB;
extern VALUE cDuckDBDatabase;
extern VALUE cDuckDBConnection;
extern VALUE cDuckDBBlob;
extern VALUE cDuckDBConfig;
extern VALUE eDuckDBError;
extern VALUE mDuckDBConverter;
extern VALUE cDuckDBPreparedStatement;
extern VALUE PositiveInfinity;
extern VALUE NegativeInfinity;
extern VALUE cDuckDBInstanceCache;
extern VALUE cDuckDBValue;
extern VALUE cDuckDBScalarFunction;
extern VALUE cDuckDBAggregateFunction;

#endif
