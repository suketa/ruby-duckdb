#ifndef RUBY_DUCKDB_ERROR_H
#define RUBY_DUCKDB_ERROR_H

#include "ruby/encoding.h"

/*
 * Raise DuckDB::Error, and make a DuckDB::Error message, as valid UTF-8. Use them
 * when the message carries text from DuckDB, which is UTF-8; rb_raise and
 * rb_str_new_cstr would make it ASCII-8BIT. DuckDB repeats invalid bytes from its
 * input (e.g. a query with "\xFF" in it), so they are scrubbed to U+FFFD.
 * rbduckdb_scrub takes a UTF-8 String (rb_utf8_str_new_cstr). Scrub once, after
 * freeing DuckDB's resources: to raise a message after freeing them, copy it with
 * rb_str_new_cstr and pass it to rbduckdb_raise, which scrubs it.
 * Macros, not functions, so each rbduckdb_raise keeps rb_enc_sprintf's printf
 * format checks and rb_exc_raise's noreturn.
 */
#define rbduckdb_scrub(str) rb_funcall((str), rb_intern("scrub"), 0)
#define rbduckdb_raise(...) \
    rb_exc_raise(rb_exc_new_str(eDuckDBError, rbduckdb_scrub(rb_enc_sprintf(rb_utf8_encoding(), __VA_ARGS__))))

void rbduckdb_init_error(void);
NORETURN(void rbduckdb_raise_result_error(duckdb_result *result));

#endif
