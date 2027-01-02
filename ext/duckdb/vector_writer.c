#include "ruby-duckdb.h"

struct vector_writer_type {
    duckdb_type type_id;
    struct {
        uint8_t width;
        uint8_t scale;
        duckdb_type internal_type;
    } decimal;
};

enum vector_writer_value_kind {
    RBDUCKDB_VECTOR_WRITER_NULL,
    RBDUCKDB_VECTOR_WRITER_STRING,
    RBDUCKDB_VECTOR_WRITER_FIXED
};

struct vector_writer_value {
    enum vector_writer_value_kind kind;
    VALUE string;
    size_t size;
    union {
        bool boolean;
        int8_t int8;
        uint8_t uint8;
        int16_t int16;
        uint16_t uint16;
        int32_t int32;
        uint32_t uint32;
        int64_t int64;
        uint64_t uint64;
        float float32;
        double float64;
        duckdb_hugeint hugeint;
        duckdb_uhugeint uhugeint;
        duckdb_timestamp timestamp;
        duckdb_timestamp_s timestamp_s;
        duckdb_timestamp_ms timestamp_ms;
        duckdb_timestamp_ns timestamp_ns;
        duckdb_date date;
        duckdb_time time;
        duckdb_time_ns time_ns;
        duckdb_time_tz time_tz;
        duckdb_interval interval;
    } fixed;
};

#define VECTOR_WRITER_SET_FIXED(out, member, expr) do { \
    (out)->fixed.member = (expr); \
    (out)->size = sizeof((out)->fixed.member); \
    (out)->kind = RBDUCKDB_VECTOR_WRITER_FIXED; \
} while (0)

static void set_row_valid(duckdb_vector vector, idx_t index) {
    uint64_t *validity = duckdb_vector_get_validity(vector);
    if (validity != NULL) {
        duckdb_validity_set_row_valid(validity, index);
    }
}

/*
 * *out = value * factor + sub (0 <= sub < factor), or 0 when the result does
 * not fit in int64_t. Near INT64_MIN the product alone can overflow while the
 * sum still fits, so that case is computed from value + 1.
 */
static int scale_add(int64_t value, int64_t factor, int64_t sub, int64_t *out) {
    int64_t high;

    if (value > (INT64_MAX - sub) / factor) {
        return 0;
    }
    if (value >= INT64_MIN / factor) {
        *out = value * factor + sub;
        return 1;
    }
    if (value < INT64_MIN / factor - 1) {
        return 0;
    }
    high = (value + 1) * factor;
    if (high - INT64_MIN < factor - sub) {
        return 0;
    }
    *out = high - (factor - sub);
    return 1;
}

static void vector_writer_type_load(duckdb_logical_type logical_type, struct vector_writer_type *type) {
    type->type_id = duckdb_get_type_id(logical_type);
    if (type->type_id == DUCKDB_TYPE_DECIMAL) {
        type->decimal.width = duckdb_decimal_width(logical_type);
        type->decimal.scale = duckdb_decimal_scale(logical_type);
        type->decimal.internal_type = duckdb_decimal_internal_type(logical_type);
    } else {
        type->decimal.width = 0;
        type->decimal.scale = 0;
        type->decimal.internal_type = DUCKDB_TYPE_INVALID;
    }
}

static void vector_writer_convert(const struct vector_writer_type *type, VALUE value, struct vector_writer_value *out) {
    out->string = Qnil;

    /* Handle NULL values */
    if (value == Qnil) {
        out->kind = RBDUCKDB_VECTOR_WRITER_NULL;
        return;
    }

    switch(type->type_id) {
        case DUCKDB_TYPE_BOOLEAN:
            VECTOR_WRITER_SET_FIXED(out, boolean, RTEST(value));
            break;
        case DUCKDB_TYPE_TINYINT:
            VECTOR_WRITER_SET_FIXED(out, int8, (int8_t)NUM2INT(value));
            break;
        case DUCKDB_TYPE_UTINYINT:
            VECTOR_WRITER_SET_FIXED(out, uint8, (uint8_t)NUM2UINT(value));
            break;
        case DUCKDB_TYPE_SMALLINT:
            VECTOR_WRITER_SET_FIXED(out, int16, (int16_t)NUM2INT(value));
            break;
        case DUCKDB_TYPE_USMALLINT:
            VECTOR_WRITER_SET_FIXED(out, uint16, (uint16_t)NUM2UINT(value));
            break;
        case DUCKDB_TYPE_INTEGER:
            VECTOR_WRITER_SET_FIXED(out, int32, NUM2INT(value));
            break;
        case DUCKDB_TYPE_UINTEGER:
            VECTOR_WRITER_SET_FIXED(out, uint32, (uint32_t)NUM2ULL(value));
            break;
        case DUCKDB_TYPE_BIGINT:
            VECTOR_WRITER_SET_FIXED(out, int64, NUM2LL(value));
            break;
        case DUCKDB_TYPE_UBIGINT:
            VECTOR_WRITER_SET_FIXED(out, uint64, NUM2ULL(value));
            break;
        case DUCKDB_TYPE_HUGEINT: {
            duckdb_hugeint hugeint;
            hugeint.lower = NUM2ULL(rb_funcall(mDuckDBConverter, rb_intern("_hugeint_lower"), 1, value));
            hugeint.upper = NUM2LL(rb_funcall(mDuckDBConverter, rb_intern("_hugeint_upper"), 1, value));
            VECTOR_WRITER_SET_FIXED(out, hugeint, hugeint);
            break;
        }
        case DUCKDB_TYPE_UHUGEINT: {
            duckdb_uhugeint uhugeint;
            uhugeint.lower = NUM2ULL(rb_funcall(mDuckDBConverter, rb_intern("_hugeint_lower"), 1, value));
            uhugeint.upper = NUM2ULL(rb_funcall(mDuckDBConverter, rb_intern("_hugeint_upper"), 1, value));
            VECTOR_WRITER_SET_FIXED(out, uhugeint, uhugeint);
            break;
        }
        case DUCKDB_TYPE_FLOAT:
            VECTOR_WRITER_SET_FIXED(out, float32, (float)NUM2DBL(value));
            break;
        case DUCKDB_TYPE_DOUBLE:
            VECTOR_WRITER_SET_FIXED(out, float64, NUM2DBL(value));
            break;
        case DUCKDB_TYPE_VARCHAR:
        case DUCKDB_TYPE_BLOB:
            out->string = rb_obj_as_string(value);
            out->kind = RBDUCKDB_VECTOR_WRITER_STRING;
            break;
        case DUCKDB_TYPE_TIMESTAMP: {
            duckdb_timestamp ts = rbduckdb_to_duckdb_timestamp_from_time_value(value);
            VECTOR_WRITER_SET_FIXED(out, timestamp, ts);
            break;
        }
        case DUCKDB_TYPE_TIMESTAMP_S: {
            duckdb_timestamp ts = rbduckdb_to_duckdb_timestamp_from_time_value(value);
            duckdb_timestamp_s ts_s;
            ts_s.seconds = ts.micros / 1000000;
            VECTOR_WRITER_SET_FIXED(out, timestamp_s, ts_s);
            break;
        }
        case DUCKDB_TYPE_TIMESTAMP_MS: {
            duckdb_timestamp ts = rbduckdb_to_duckdb_timestamp_from_time_value(value);
            duckdb_timestamp_ms ts_ms;
            ts_ms.millis = ts.micros / 1000;
            VECTOR_WRITER_SET_FIXED(out, timestamp_ms, ts_ms);
            break;
        }
        case DUCKDB_TYPE_TIMESTAMP_NS: {
            duckdb_timestamp ts = rbduckdb_to_duckdb_timestamp_from_time_value(value);
            duckdb_timestamp_ns ts_ns;
            int64_t sub_micro = NUM2LL(rb_funcall(value, rb_intern("nsec"), 0)) % 1000;
            if (!scale_add(ts.micros, 1000, sub_micro, &ts_ns.nanos)) {
                rb_raise(rb_eRangeError, "timestamp out of range for TIMESTAMP_NS");
            }
            VECTOR_WRITER_SET_FIXED(out, timestamp_ns, ts_ns);
            break;
        }
        case DUCKDB_TYPE_TIMESTAMP_TZ: {
            duckdb_timestamp ts;
            int64_t secs;
            if (!rb_obj_is_kind_of(value, rb_cTime)) {
                rb_raise(rb_eTypeError, "Expected Time object for TIMESTAMP_TZ");
            }
            /* An instant: microseconds since the Unix epoch, honoring utc_offset. */
            secs = NUM2LL(rb_funcall(value, rb_intern("to_i"), 0));
            /* INT64_MAX and -INT64_MAX are DuckDB's infinity and -infinity sentinels. */
            if (!scale_add(secs, 1000000, NUM2LL(rb_funcall(value, rb_intern("usec"), 0)), &ts.micros) ||
                ts.micros == INT64_MAX || ts.micros == -INT64_MAX) {
                rb_raise(rb_eRangeError, "timestamp out of range for TIMESTAMP_TZ");
            }
            VECTOR_WRITER_SET_FIXED(out, timestamp, ts);
            break;
        }
        case DUCKDB_TYPE_DATE: {
            if (!rb_respond_to(value, rb_intern("year")) ||
                !rb_respond_to(value, rb_intern("month")) ||
                !rb_respond_to(value, rb_intern("day"))) {
                rb_raise(rb_eTypeError, "Expected Date object for DATE");
            }

            VALUE year = rb_funcall(value, rb_intern("year"), 0);
            VALUE month = rb_funcall(value, rb_intern("month"), 0);
            VALUE day = rb_funcall(value, rb_intern("day"), 0);

            duckdb_date date = rbduckdb_to_duckdb_date_from_value(year, month, day);
            VECTOR_WRITER_SET_FIXED(out, date, date);
            break;
        }
        case DUCKDB_TYPE_TIME: {
            if (!rb_obj_is_kind_of(value, rb_cTime)) {
                rb_raise(rb_eTypeError, "Expected Time object for TIME");
            }

            VALUE hour = rb_funcall(value, rb_intern("hour"), 0);
            VALUE min = rb_funcall(value, rb_intern("min"), 0);
            VALUE sec = rb_funcall(value, rb_intern("sec"), 0);
            VALUE usec = rb_funcall(value, rb_intern("usec"), 0);

            duckdb_time time = rbduckdb_to_duckdb_time_from_value(hour, min, sec, usec);
            VECTOR_WRITER_SET_FIXED(out, time, time);
            break;
        }
        case DUCKDB_TYPE_TIME_NS: {
            if (!rb_obj_is_kind_of(value, rb_cTime)) {
                rb_raise(rb_eTypeError, "Expected Time object for TIME_NS");
            }

            VALUE hour = rb_funcall(value, rb_intern("hour"), 0);
            VALUE min = rb_funcall(value, rb_intern("min"), 0);
            VALUE sec = rb_funcall(value, rb_intern("sec"), 0);
            VALUE nsec = rb_funcall(value, rb_intern("nsec"), 0);

            duckdb_time_ns time_ns = rbduckdb_to_duckdb_time_ns_from_value(hour, min, sec, nsec);
            VECTOR_WRITER_SET_FIXED(out, time_ns, time_ns);
            break;
        }
        case DUCKDB_TYPE_TIME_TZ: {
            if (!rb_obj_is_kind_of(value, rb_cTime)) {
                rb_raise(rb_eTypeError, "Expected Time object for TIME_TZ");
            }

            VALUE hour = rb_funcall(value, rb_intern("hour"), 0);
            VALUE min = rb_funcall(value, rb_intern("min"), 0);
            VALUE sec = rb_funcall(value, rb_intern("sec"), 0);
            VALUE usec = rb_funcall(value, rb_intern("usec"), 0);
            VALUE utc_offset = rb_funcall(value, rb_intern("utc_offset"), 0);

            duckdb_time t = rbduckdb_to_duckdb_time_from_value(hour, min, sec, usec);
            int64_t micros = t.micros;
            int32_t offset = NUM2INT(utc_offset);

            duckdb_time_tz time_tz = duckdb_create_time_tz(micros, offset);
            VECTOR_WRITER_SET_FIXED(out, time_tz, time_tz);
            break;
        }
        case DUCKDB_TYPE_INTERVAL: {
            VALUE months = rb_funcall(value, rb_intern("interval_months"), 0);
            VALUE days   = rb_funcall(value, rb_intern("interval_days"), 0);
            VALUE micros = rb_funcall(value, rb_intern("interval_micros"), 0);

            duckdb_interval interval;
            rbduckdb_to_duckdb_interval_from_value(&interval, months, days, micros);
            VECTOR_WRITER_SET_FIXED(out, interval, interval);
            break;
        }
        case DUCKDB_TYPE_UUID: {
            duckdb_hugeint hugeint;
            rbduckdb_uuid_str_to_hugeint(value, &hugeint);
            VECTOR_WRITER_SET_FIXED(out, hugeint, hugeint);
            break;
        }
        case DUCKDB_TYPE_DECIMAL: {
            VALUE int_val = rb_funcall(mDuckDBConverter, id__decimal_to_unscaled, 3, value, INT2NUM(type->decimal.width), INT2NUM(type->decimal.scale));

            switch (type->decimal.internal_type) {
                case DUCKDB_TYPE_SMALLINT:
                    VECTOR_WRITER_SET_FIXED(out, int16, (int16_t)NUM2INT(int_val));
                    break;
                case DUCKDB_TYPE_INTEGER:
                    VECTOR_WRITER_SET_FIXED(out, int32, NUM2INT(int_val));
                    break;
                case DUCKDB_TYPE_BIGINT:
                    VECTOR_WRITER_SET_FIXED(out, int64, NUM2LL(int_val));
                    break;
                case DUCKDB_TYPE_HUGEINT: {
                    duckdb_hugeint hugeint;
                    hugeint.lower = NUM2ULL(rb_funcall(mDuckDBConverter, rb_intern("_hugeint_lower"), 1, int_val));
                    hugeint.upper = NUM2LL(rb_funcall(mDuckDBConverter, rb_intern("_hugeint_upper"), 1, int_val));
                    VECTOR_WRITER_SET_FIXED(out, hugeint, hugeint);
                    break;
                }
                default:
                    rb_raise(rb_eArgError, "Unsupported internal type for DECIMAL");
                    break;
            }
            break;
        }
        default:
            rb_raise(rb_eArgError, "Unsupported type for writing a value: DuckDB type id %d", (int)type->type_id);
            break;
    }
}

#undef VECTOR_WRITER_SET_FIXED

static void vector_writer_write(duckdb_vector vector, idx_t index, const struct vector_writer_value *value) {
    uint64_t *validity;

    switch (value->kind) {
        case RBDUCKDB_VECTOR_WRITER_NULL:
            duckdb_vector_ensure_validity_writable(vector);
            validity = duckdb_vector_get_validity(vector);
            duckdb_validity_set_row_invalid(validity, index);
            break;
        case RBDUCKDB_VECTOR_WRITER_STRING:
            /*
             * Mark the row valid first: DuckDB sets it to NULL itself when
             * the string is not valid UTF-8, and that must not be undone.
             */
            set_row_valid(vector, index);
            duckdb_vector_assign_string_element_len(vector, index, RSTRING_PTR(value->string), RSTRING_LEN(value->string));
            break;
        case RBDUCKDB_VECTOR_WRITER_FIXED:
            memcpy((char *)duckdb_vector_get_data(vector) + index * value->size, &value->fixed, value->size);
            /*
             * A cell may have been set to NULL earlier (e.g. a reused DataChunk), so
             * mark it valid again once the value has been written successfully.
             */
            set_row_valid(vector, index);
            break;
    }
}

static duckdb_vector fixed_vector(void *user_data) {
    return (duckdb_vector)user_data;
}

void rbduckdb_vector_set_value_at(duckdb_vector vector, duckdb_logical_type element_type, idx_t index, VALUE value) {
    rbduckdb_vector_set_value_later(element_type, index, value, fixed_vector, vector);
}

void rbduckdb_vector_set_value_later(duckdb_logical_type element_type, idx_t index, VALUE value, rbduckdb_vector_getter_t get_vector, void *user_data) {
    struct vector_writer_type type = {0};
    struct vector_writer_value converted;

    if (value != Qnil) {
        vector_writer_type_load(element_type, &type);
    }
    vector_writer_convert(&type, value, &converted);
    vector_writer_write(get_vector(user_data), index, &converted);
    RB_GC_GUARD(converted.string);
}

void rbduckdb_input_columns_load(duckdb_data_chunk input, idx_t n, duckdb_vector **vectors, duckdb_logical_type **types) {
    idx_t j;

    *vectors = ALLOC_N(duckdb_vector, n);
    *types = ALLOC_N(duckdb_logical_type, n);

    for (j = 0; j < n; j++) {
        (*vectors)[j] = duckdb_data_chunk_get_vector(input, j);
        (*types)[j] = duckdb_vector_get_column_type((*vectors)[j]);
    }
}

void rbduckdb_input_columns_free(duckdb_vector *vectors, duckdb_logical_type *types, idx_t n) {
    idx_t j;

    if (types != NULL) {
        for (j = 0; j < n; j++) {
            duckdb_destroy_logical_type(&types[j]);
        }
        xfree(types);
    }
    if (vectors != NULL) {
        xfree(vectors);
    }
}
