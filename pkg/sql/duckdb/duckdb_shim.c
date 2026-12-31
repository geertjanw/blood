/* Connection pool, transaction registry and value conversion between DuckDB's C API and
 * `sql.duckdb` (see sys.blood). Handles cross as uint64_t. Every function that can fail returns or
 * writes one of the CODE_* values below, which convert.blood maps onto `sql.Error`.
 *
 * Threads: `pool->lock` guards the idle stack, the transaction list and the last error. SQL never
 * runs while it is held. One `op` belongs to one caller from `prepare` until `finish`, and a
 * transaction accepts one op at a time (`busy`).
 */
#include <inttypes.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "duckdb.h"

#ifdef _WIN32
#include <windows.h>
typedef SRWLOCK lock_t;
static void lock_init(lock_t *l) { InitializeSRWLock(l); }
static void lock_free(lock_t *l) { (void)l; }
static void lock_take(lock_t *l) { AcquireSRWLockExclusive(l); }
static void lock_drop(lock_t *l) { ReleaseSRWLockExclusive(l); }
#else
#include <pthread.h>
typedef pthread_mutex_t lock_t;
static void lock_init(lock_t *l) { pthread_mutex_init(l, NULL); }
static void lock_free(lock_t *l) { pthread_mutex_destroy(l); }
static void lock_take(lock_t *l) { pthread_mutex_lock(l); }
static void lock_drop(lock_t *l) { pthread_mutex_unlock(l); }
#endif

/* Keep in step with `error_from_code` in convert.blood. */
enum {
    CODE_OK = 0,
    CODE_CONNECTION = 1,
    CODE_BUSY = 2,
    CODE_TIMEOUT = 3,
    CODE_UNIQUE = 4,
    CODE_FOREIGN_KEY = 5,
    CODE_CONSTRAINT = 6,
    CODE_SYNTAX = 7,
    CODE_DECODE = 8,
    CODE_TRANSACTION = 9,
    CODE_USAGE = 10,
    CODE_INTERNAL = 11,
};

/* Keep in step with `read_cell` in convert.blood. A cell failure is -CODE_*. */
enum { CELL_NULL = 0, CELL_BOOL = 1, CELL_INT = 2, CELL_REAL = 3, CELL_TEXT = 4, CELL_BYTES = 5 };

enum { OPEN_READ_ONLY = 1, OPEN_NO_EXTERNAL_ACCESS = 2, OPEN_AUTOINSTALL = 4 };

enum { MAX_IDLE = 16 };

typedef struct tx {
    struct tx *next;
    uint64_t id;
    duckdb_connection con;
    bool busy;
    bool saw_error;
} tx_t;

typedef struct {
    duckdb_database db;
    lock_t lock;
    duckdb_connection idle[MAX_IDLE];
    int idle_len;
    tx_t *txs;
    char *last_error;
} pool_t;

typedef struct {
    pool_t *pool;
    tx_t *tx; /* NULL outside a transaction */
    duckdb_connection con;
    duckdb_prepared_statement stmt;
    duckdb_result result;
    bool has_result;
    duckdb_data_chunk chunk;
    idx_t rows;
    idx_t row;
    const char *data; /* bytes of the current text or blob cell */
    uint64_t data_len;
    char *owned; /* heap storage behind `data`, when DuckDB allocated it */
    char text[96];
} op_t;

static pool_t *pool_of(uint64_t h) { return (pool_t *)(uintptr_t)h; }
static op_t *op_of(uint64_t h) { return (op_t *)(uintptr_t)h; }

static char *copy_str(const char *s, size_t n) {
    char *out = malloc(n + 1);
    if (!out) return NULL;
    if (n) memcpy(out, s, n);
    out[n] = 0;
    return out;
}

static bool starts(const char *s, const char *prefix) { return strncmp(s, prefix, strlen(prefix)) == 0; }

/* DuckDB messages begin with "<Kind> Error: ". Prepare failures carry no typed code, so the text is
 * the one source that covers prepare, execute, commit and open alike. */
static int32_t classify(const char *msg) {
    if (!msg) return CODE_INTERNAL;
    if (starts(msg, "Constraint Error: ")) {
        const char *m = msg + 18;
        if (starts(m, "Duplicate key") || starts(m, "PRIMARY KEY or UNIQUE")) return CODE_UNIQUE;
        if (starts(m, "Violates foreign key")) return CODE_FOREIGN_KEY;
        return CODE_CONSTRAINT;
    }
    if (starts(msg, "TransactionContext Error: ")) {
        const char *m = msg + 26;
        if (starts(m, "Failed to commit: ")) {
            m += 18;
            if (starts(m, "PRIMARY KEY or UNIQUE")) return CODE_UNIQUE;
            if (starts(m, "Violates foreign key")) return CODE_FOREIGN_KEY;
        }
        if (starts(m, "Conflict") || strstr(m, "write-write conflict")) return CODE_BUSY;
        return CODE_TRANSACTION;
    }
    if (starts(msg, "Parser Error") || starts(msg, "Syntax Error")) return CODE_SYNTAX;
    if (starts(msg, "INTERRUPT Error")) return CODE_TIMEOUT;
    if (starts(msg, "Conversion Error") || starts(msg, "Out of Range Error")) return CODE_DECODE;
    if (starts(msg, "Connection Error") || starts(msg, "Network Error") || starts(msg, "HTTP Error")) return CODE_CONNECTION;
    if (starts(msg, "Binder Error") || starts(msg, "Catalog Error") || starts(msg, "Invalid Input Error") ||
        starts(msg, "Not implemented Error") || starts(msg, "Permission Error") || starts(msg, "Dependency Error") ||
        starts(msg, "Parameter Not") || starts(msg, "Mismatch Type Error") || starts(msg, "Invalid type Error") ||
        starts(msg, "Missing Extension Error"))
        return CODE_USAGE;
    return CODE_INTERNAL;
}

static void remember(pool_t *p, const char *msg) {
    char *copy = msg ? copy_str(msg, strlen(msg)) : NULL;
    lock_take(&p->lock);
    char *old = p->last_error;
    p->last_error = copy;
    lock_drop(&p->lock);
    free(old);
}

static int32_t reject(pool_t *p, int32_t code, const char *msg) {
    remember(p, msg);
    return code;
}

static int32_t report(pool_t *p, const char *msg) { return reject(p, classify(msg), msg); }

/* Byte offset in `sql` of the "LINE n: ...\n   ^" caret, or 0 when DuckDB shortened the line or
 * the text before the caret is not ASCII (the caret counts columns, not bytes). */
static uint64_t syntax_at(const char *msg, const char *sql) {
    const char *mark = msg ? strstr(msg, "\nLINE ") : NULL;
    if (!mark) return 0;
    char *end = NULL;
    unsigned long line = strtoul(mark + 6, &end, 10);
    if (!end || end[0] != ':' || end[1] != ' ' || line == 0) return 0;
    const char *shown = end + 2;
    const char *nl = strchr(shown, '\n');
    if (!nl) return 0;
    size_t indent = strspn(nl + 1, " ");
    size_t label = (size_t)(shown - (mark + 1));
    if (nl[1 + indent] != '^' || indent < label) return 0;
    size_t col = indent - label;
    const char *start = sql;
    while (--line) {
        start = strchr(start, '\n');
        if (!start) return 0;
        start++;
    }
    if (col > (size_t)(nl - shown) || strncmp(start, shown, col) != 0) return 0;
    for (size_t i = 0; i < col; i++)
        if ((unsigned char)shown[i] >= 0x80) return 0;
    return (uint64_t)(start - sql) + col;
}

static bool run_plain(duckdb_connection con, const char *sql) {
    duckdb_result r;
    bool ok = duckdb_query(con, sql, &r) == DuckDBSuccess;
    duckdb_destroy_result(&r);
    return ok;
}

/* ---- pool ---- */

static duckdb_connection checkout(pool_t *p) {
    duckdb_connection con = NULL;
    lock_take(&p->lock);
    if (p->idle_len > 0) con = p->idle[--p->idle_len];
    lock_drop(&p->lock);
    if (!con && duckdb_connect(p->db, &con) != DuckDBSuccess) {
        remember(p, "Connection Error: duckdb_connect failed");
        return NULL;
    }
    return con;
}

static void checkin(pool_t *p, duckdb_connection con) {
    lock_take(&p->lock);
    bool kept = p->idle_len < MAX_IDLE;
    if (kept) p->idle[p->idle_len++] = con;
    lock_drop(&p->lock);
    if (!kept) duckdb_disconnect(&con);
}

uint64_t blood_duckdb_open(const char *path, size_t path_len, uint32_t flags, uint64_t threads, const char *memory,
                           size_t memory_len, int32_t *code) {
    *code = CODE_INTERNAL;
    if ((path_len && memchr(path, 0, path_len)) || (memory_len && memchr(memory, 0, memory_len))) {
        *code = CODE_USAGE;
        return 0;
    }
    pool_t *p = calloc(1, sizeof *p);
    char *cpath = copy_str(path, path_len);
    char *cmemory = copy_str(memory, memory_len);
    duckdb_config config = NULL;
    char *err = NULL;
    if (!p || !cpath || !cmemory || duckdb_create_config(&config) != DuckDBSuccess) goto done;
    bool ok = true;
    if (flags & OPEN_READ_ONLY) ok = ok && duckdb_set_config(config, "access_mode", "READ_ONLY") == DuckDBSuccess;
    if (flags & OPEN_NO_EXTERNAL_ACCESS) ok = ok && duckdb_set_config(config, "enable_external_access", "false") == DuckDBSuccess;
    if (!(flags & OPEN_AUTOINSTALL)) ok = ok && duckdb_set_config(config, "autoinstall_known_extensions", "false") == DuckDBSuccess;
    if (threads) {
        char n[24];
        snprintf(n, sizeof n, "%" PRIu64, threads);
        ok = ok && duckdb_set_config(config, "threads", n) == DuckDBSuccess;
    }
    if (memory_len) ok = ok && duckdb_set_config(config, "memory_limit", cmemory) == DuckDBSuccess;
    if (!ok) {
        *code = CODE_USAGE;
        goto done;
    }
    if (duckdb_open_ext(path_len ? cpath : NULL, &p->db, config, &err) != DuckDBSuccess) {
        int32_t c = classify(err);
        if (err && strstr(err, "Could not set lock")) c = CODE_BUSY;
        else if (c == CODE_INTERNAL) c = CODE_CONNECTION;
        *code = c;
        goto done;
    }
    lock_init(&p->lock);
    *code = CODE_OK;
done:
    if (err) duckdb_free(err);
    if (config) duckdb_destroy_config(&config);
    free(cpath);
    free(cmemory);
    if (*code != CODE_OK) {
        free(p);
        return 0;
    }
    return (uint64_t)(uintptr_t)p;
}

/* Rolls back open transactions. No op may be live. */
void blood_duckdb_close(uint64_t h) {
    pool_t *p = pool_of(h);
    while (p->txs) {
        tx_t *t = p->txs;
        p->txs = t->next;
        run_plain(t->con, "ROLLBACK");
        duckdb_disconnect(&t->con);
        free(t);
    }
    while (p->idle_len > 0) duckdb_disconnect(&p->idle[--p->idle_len]);
    duckdb_close(&p->db);
    lock_free(&p->lock);
    free(p->last_error);
    free(p);
}

/* Copies what fits and returns the full length, 0 when nothing has failed yet. */
uint64_t blood_duckdb_last_error(uint64_t h, char *out, size_t out_len) {
    pool_t *p = pool_of(h);
    lock_take(&p->lock);
    size_t n = p->last_error ? strlen(p->last_error) : 0;
    if (n && out_len) memcpy(out, p->last_error, n < out_len ? n : out_len);
    lock_drop(&p->lock);
    return n;
}

/* ---- transactions ---- */

/* Marks transaction `id` busy for the caller. */
static int32_t tx_claim(pool_t *p, uint64_t id, tx_t **out) {
    int32_t code = CODE_TRANSACTION;
    lock_take(&p->lock);
    for (tx_t *t = p->txs; t; t = t->next) {
        if (t->id != id) continue;
        if (t->busy) {
            code = CODE_BUSY;
        } else {
            t->busy = true;
            *out = t;
            code = CODE_OK;
        }
        break;
    }
    lock_drop(&p->lock);
    /* Records no message: `sql.tx` rolls back after a failed commit, which would replace the reason. */
    return code;
}

static void tx_unclaim(pool_t *p, tx_t *t) {
    lock_take(&p->lock);
    t->busy = false;
    lock_drop(&p->lock);
}

static void tx_retire(pool_t *p, tx_t *t) {
    lock_take(&p->lock);
    tx_t **at = &p->txs;
    while (*at != t) at = &(*at)->next;
    *at = t->next;
    lock_drop(&p->lock);
    checkin(p, t->con);
    free(t);
}

int32_t blood_duckdb_begin(uint64_t h, uint64_t id, int32_t read_only) {
    pool_t *p = pool_of(h);
    tx_t *t = calloc(1, sizeof *t);
    if (!t) return CODE_INTERNAL;
    t->id = id;
    t->con = checkout(p);
    if (!t->con) {
        free(t);
        return CODE_CONNECTION;
    }
    duckdb_result r;
    if (duckdb_query(t->con, read_only ? "BEGIN TRANSACTION READ ONLY" : "BEGIN TRANSACTION", &r) != DuckDBSuccess) {
        int32_t code = report(p, duckdb_result_error(&r));
        duckdb_destroy_result(&r);
        duckdb_disconnect(&t->con);
        free(t);
        return code;
    }
    duckdb_destroy_result(&r);
    lock_take(&p->lock);
    t->next = p->txs;
    p->txs = t;
    lock_drop(&p->lock);
    return CODE_OK;
}

/* Always ends the transaction, whether or not it commits. */
int32_t blood_duckdb_commit(uint64_t h, uint64_t id) {
    pool_t *p = pool_of(h);
    tx_t *t = NULL;
    int32_t code = tx_claim(p, id, &t);
    if (code != CODE_OK) return code;
    /* DuckDB answers COMMIT with success when an earlier error has aborted the transaction, though
     * it saves nothing. A probe statement tells an aborted transaction from a live one. */
    if (t->saw_error && !run_plain(t->con, "SELECT 1")) {
        run_plain(t->con, "ROLLBACK");
        tx_retire(p, t);
        return CODE_TRANSACTION; /* keep the message of the statement that aborted it */
    }
    duckdb_result r;
    if (duckdb_query(t->con, "COMMIT", &r) != DuckDBSuccess) {
        code = report(p, duckdb_result_error(&r));
        run_plain(t->con, "ROLLBACK"); /* usually ended already */
    }
    duckdb_destroy_result(&r);
    tx_retire(p, t);
    return code;
}

int32_t blood_duckdb_rollback(uint64_t h, uint64_t id) {
    pool_t *p = pool_of(h);
    tx_t *t = NULL;
    int32_t code = tx_claim(p, id, &t);
    if (code != CODE_OK) return code;
    duckdb_result r;
    if (duckdb_query(t->con, "ROLLBACK", &r) != DuckDBSuccess) code = report(p, duckdb_result_error(&r));
    duckdb_destroy_result(&r);
    tx_retire(p, t);
    return code;
}

/* Runs every statement of `sql` on one connection. A script may use BEGIN and COMMIT, but one that
 * leaves a transaction open is rolled back and fails. */
int32_t blood_duckdb_script(uint64_t h, const char *sql, size_t sql_len, uint64_t *at) {
    pool_t *p = pool_of(h);
    *at = 0;
    if (sql_len && memchr(sql, 0, sql_len)) return reject(p, CODE_USAGE, "sql.duckdb: SQL text contains a NUL byte");
    char *csql = copy_str(sql, sql_len);
    if (!csql) return CODE_INTERNAL;
    duckdb_connection con = checkout(p);
    if (!con) {
        free(csql);
        return CODE_CONNECTION;
    }
    int32_t code = CODE_OK;
    duckdb_result r;
    if (duckdb_query(con, csql, &r) != DuckDBSuccess) {
        const char *msg = duckdb_result_error(&r);
        code = report(p, msg);
        if (code == CODE_SYNTAX) *at = syntax_at(msg, csql);
    }
    duckdb_destroy_result(&r);
    bool left_open = run_plain(con, "ROLLBACK"); /* fails when no transaction is active */
    if (left_open && code == CODE_OK) code = reject(p, CODE_TRANSACTION, "sql.duckdb: the script left a transaction open");
    checkin(p, con);
    free(csql);
    return code;
}

/* ---- statements ---- */

static bool type_supported(duckdb_type t) {
    switch (t) {
    case DUCKDB_TYPE_LIST:
    case DUCKDB_TYPE_STRUCT:
    case DUCKDB_TYPE_MAP:
    case DUCKDB_TYPE_UNION:
    case DUCKDB_TYPE_ARRAY:
    case DUCKDB_TYPE_BIT:
    case DUCKDB_TYPE_BIGNUM:
    case DUCKDB_TYPE_GEOMETRY:
    case DUCKDB_TYPE_VARIANT:
        return false;
    default:
        return true;
    }
}

void blood_duckdb_finish(uint64_t h) {
    op_t *o = op_of(h);
    if (o->owned) duckdb_free(o->owned);
    if (o->chunk) duckdb_destroy_data_chunk(&o->chunk);
    if (o->has_result) duckdb_destroy_result(&o->result);
    if (o->stmt) duckdb_destroy_prepare(&o->stmt);
    if (o->tx) tx_unclaim(o->pool, o->tx);
    else if (o->con) checkin(o->pool, o->con);
    free(o);
}

/* `tx_id` 0 runs outside a transaction. `want_rows` rejects unsupported column types before the
 * statement runs, so a RETURNING clause cannot write and then fail to decode. */
uint64_t blood_duckdb_prepare(uint64_t h, uint64_t tx_id, const char *sql, size_t sql_len, uint64_t params,
                              int32_t want_rows, int32_t *code, uint64_t *at) {
    pool_t *p = pool_of(h);
    *at = 0;
    if (sql_len && memchr(sql, 0, sql_len)) {
        *code = reject(p, CODE_USAGE, "sql.duckdb: SQL text contains a NUL byte");
        return 0;
    }
    op_t *o = calloc(1, sizeof *o);
    char *csql = copy_str(sql, sql_len);
    if (!o || !csql) {
        free(o);
        free(csql);
        *code = CODE_INTERNAL;
        return 0;
    }
    o->pool = p;
    *code = CODE_OK;
    if (tx_id) {
        *code = tx_claim(p, tx_id, &o->tx);
        if (o->tx) o->con = o->tx->con;
    } else {
        o->con = checkout(p);
        if (!o->con) *code = CODE_CONNECTION;
    }
    if (*code == CODE_OK && duckdb_prepare(o->con, csql, &o->stmt) != DuckDBSuccess) {
        const char *msg = duckdb_prepare_error(o->stmt);
        *code = report(p, msg);
        if (*code == CODE_SYNTAX) *at = syntax_at(msg, csql);
        if (o->tx) o->tx->saw_error = true;
    }
    if (*code == CODE_OK && duckdb_prepared_statement_type(o->stmt) == DUCKDB_STATEMENT_TYPE_TRANSACTION)
        *code = reject(p, CODE_TRANSACTION, "sql.duckdb: use sql.tx instead of BEGIN, COMMIT or ROLLBACK");
    if (*code == CODE_OK && duckdb_nparams(o->stmt) != params)
        *code = reject(p, CODE_USAGE, "sql.duckdb: the number of values does not match the number of placeholders");
    if (*code == CODE_OK && want_rows) {
        idx_t n = duckdb_prepared_statement_column_count(o->stmt);
        for (idx_t c = 0; c < n; c++) {
            if (type_supported(duckdb_prepared_statement_column_type(o->stmt, c))) continue;
            *code = reject(p, CODE_USAGE, "sql.duckdb: cast nested, BIT, BIGNUM, GEOMETRY and VARIANT columns to VARCHAR or JSON");
            break;
        }
    }
    free(csql);
    if (*code != CODE_OK) {
        blood_duckdb_finish((uint64_t)(uintptr_t)o);
        return 0;
    }
    return (uint64_t)(uintptr_t)o;
}

static int32_t bound(op_t *o, duckdb_state st) {
    if (st == DuckDBSuccess) return CODE_OK;
    return reject(o->pool, CODE_USAGE, "sql.duckdb: DuckDB refused a bound value");
}

/* `i` is 1-based. */
int32_t blood_duckdb_bind_null(uint64_t h, uint64_t i) { return bound(op_of(h), duckdb_bind_null(op_of(h)->stmt, i)); }
int32_t blood_duckdb_bind_bool(uint64_t h, uint64_t i, bool v) { return bound(op_of(h), duckdb_bind_boolean(op_of(h)->stmt, i, v)); }
int32_t blood_duckdb_bind_i64(uint64_t h, uint64_t i, int64_t v) { return bound(op_of(h), duckdb_bind_int64(op_of(h)->stmt, i, v)); }
int32_t blood_duckdb_bind_f64(uint64_t h, uint64_t i, double v) { return bound(op_of(h), duckdb_bind_double(op_of(h)->stmt, i, v)); }
int32_t blood_duckdb_bind_text(uint64_t h, uint64_t i, const char *v, size_t n) {
    return bound(op_of(h), duckdb_bind_varchar_length(op_of(h)->stmt, i, n ? v : "", n));
}
int32_t blood_duckdb_bind_blob(uint64_t h, uint64_t i, const uint8_t *v, size_t n) {
    return bound(op_of(h), duckdb_bind_blob(op_of(h)->stmt, i, n ? (const void *)v : "", n));
}

int32_t blood_duckdb_execute(uint64_t h, int64_t *changes, uint64_t *columns) {
    op_t *o = op_of(h);
    duckdb_state st = duckdb_execute_prepared(o->stmt, &o->result);
    o->has_result = true;
    if (st != DuckDBSuccess) {
        if (o->tx) o->tx->saw_error = true;
        return report(o->pool, duckdb_result_error(&o->result));
    }
    *changes = (int64_t)duckdb_rows_changed(&o->result);
    *columns = duckdb_column_count(&o->result);
    return CODE_OK;
}

/* Points `take` at the column's name and returns its length. */
uint64_t blood_duckdb_column_name(uint64_t h, uint64_t col) {
    op_t *o = op_of(h);
    o->data = duckdb_column_name(&o->result, col);
    o->data_len = o->data ? strlen(o->data) : 0;
    return o->data_len;
}

/* 1 = on a row, 0 = no more rows, negative = -CODE_*. */
int32_t blood_duckdb_step(uint64_t h) {
    op_t *o = op_of(h);
    if (o->chunk && ++o->row < o->rows) return 1;
    for (;;) {
        if (o->chunk) duckdb_destroy_data_chunk(&o->chunk);
        o->chunk = duckdb_fetch_chunk(o->result);
        if (!o->chunk) {
            const char *msg = duckdb_result_error(&o->result);
            if (!msg || !*msg) return 0;
            if (o->tx) o->tx->saw_error = true;
            return -report(o->pool, msg);
        }
        o->rows = duckdb_data_chunk_get_size(o->chunk);
        o->row = 0;
        if (o->rows) return 1;
    }
}

/* ---- cells ---- */

/* 128-bit magnitude to decimal digits, most significant first. `buf` holds 40 bytes. */
static char *u128_digits(uint64_t hi, uint64_t lo, char *buf) {
    char *at = buf + 39;
    *at = 0;
    do {
        uint64_t w[4] = {hi >> 32, hi & 0xffffffffu, lo >> 32, lo & 0xffffffffu};
        uint64_t rem = 0;
        for (int i = 0; i < 4; i++) {
            uint64_t cur = (rem << 32) | w[i];
            w[i] = cur / 10;
            rem = cur % 10;
        }
        hi = (w[0] << 32) | w[1];
        lo = (w[2] << 32) | w[3];
        *--at = (char)('0' + rem);
    } while (hi | lo);
    return at;
}

static void i128_abs(int64_t upper, uint64_t lower, uint64_t *hi, uint64_t *lo, bool *neg) {
    *neg = upper < 0;
    *hi = (uint64_t)upper;
    *lo = lower;
    if (*neg) {
        *lo = ~*lo + 1;
        *hi = ~*hi + (*lo == 0);
    }
}

static int put_date(char *out, size_t cap, duckdb_date d) {
    if (!duckdb_is_finite_date(d)) return snprintf(out, cap, "%s", d.days > 0 ? "infinity" : "-infinity");
    duckdb_date_struct s = duckdb_from_date(d);
    int year = s.year <= 0 ? 1 - s.year : s.year;
    return snprintf(out, cap, "%04d-%02d-%02d%s", year, s.month, s.day, s.year <= 0 ? " (BC)" : "");
}

/* HH:MM:SS with the fraction trimmed to its last non-zero digit. `sub` counts 1/10^digits s. */
static int put_clock(char *out, size_t cap, int64_t secs, int64_t sub, int digits) {
    int n = snprintf(out, cap, "%02" PRId64 ":%02d:%02d", secs / 3600, (int)(secs / 60 % 60), (int)(secs % 60));
    if (sub) {
        n += snprintf(out + n, cap - (size_t)n, ".%0*" PRId64, digits, sub);
        while (out[n - 1] == '0') out[--n] = 0;
    }
    return n;
}

/* Ticks since 1970-01-01, `per_sec` a second. */
static int put_stamp(char *out, size_t cap, int64_t v, int64_t per_sec, int digits, const char *zone) {
    if (v == INT64_MAX) return snprintf(out, cap, "infinity");
    if (v == -INT64_MAX) return snprintf(out, cap, "-infinity");
    int64_t secs = v / per_sec, sub = v % per_sec;
    if (sub < 0) {
        sub += per_sec;
        secs--;
    }
    int64_t days = secs / 86400, clock = secs % 86400;
    if (clock < 0) {
        clock += 86400;
        days--;
    }
    duckdb_date d = {(int32_t)days};
    int n = put_date(out, cap, d);
    out[n++] = ' ';
    n += put_clock(out + n, cap - (size_t)n, clock, sub, digits);
    return n + snprintf(out + n, cap - (size_t)n, "%s", zone);
}

static int put_part(char *out, size_t cap, int n, int64_t v, const char *unit) {
    if (!v) return n;
    return n + snprintf(out + n, cap - (size_t)n, "%s%" PRId64 " %s%s", n ? " " : "", v, unit, v == 1 || v == -1 ? "" : "s");
}

static int put_interval(char *out, size_t cap, duckdb_interval v) {
    int n = put_part(out, cap, 0, v.months / 12, "year");
    n = put_part(out, cap, n, v.months % 12, "month");
    n = put_part(out, cap, n, v.days, "day");
    if (v.micros || !n) {
        if (n) out[n++] = ' ';
        uint64_t us = v.micros < 0 ? 0 - (uint64_t)v.micros : (uint64_t)v.micros;
        if (v.micros < 0) out[n++] = '-';
        n += put_clock(out + n, cap - (size_t)n, (int64_t)(us / 1000000), (int64_t)(us % 1000000), 6);
    }
    return n;
}

/* Like DuckDB, writes no zero before the point when the type has no integer digits. */
static int put_decimal(char *out, size_t cap, int64_t upper, uint64_t lower, int width, int scale) {
    uint64_t hi, lo;
    bool neg;
    char buf[40];
    i128_abs(upper, lower, &hi, &lo, &neg);
    const char *digits = u128_digits(hi, lo, buf);
    int len = (int)strlen(digits);
    if (!scale) return snprintf(out, cap, "%s%s", neg ? "-" : "", digits);
    int whole = len > scale ? len - scale : 0;
    int pad = len < scale ? scale - len : 0;
    return snprintf(out, cap, "%s%.*s%s.%.*s%s", neg ? "-" : "", whole, digits, whole || width == scale ? "" : "0", pad,
                    "00000000000000000000000000000000000000", digits + whole);
}

static int32_t text_cell(op_t *o, int n) {
    if (n < 0 || (size_t)n >= sizeof o->text) return -reject(o->pool, CODE_INTERNAL, "sql.duckdb: value text too long");
    o->data = o->text;
    o->data_len = (uint64_t)n;
    return CELL_TEXT;
}

/* A 128-bit integer is an integer when it fits (`sum(BIGINT)` is a HUGEINT), or exact text. */
static int32_t wide_cell(op_t *o, uint64_t hi, uint64_t lo, bool neg, int64_t *i) {
    if (!hi && lo <= (uint64_t)INT64_MAX + neg) {
        *i = neg ? (int64_t)(0 - lo) : (int64_t)lo;
        return CELL_INT;
    }
    char buf[40];
    return text_cell(o, snprintf(o->text, sizeof o->text, "%s%s", neg ? "-" : "", u128_digits(hi, lo, buf)));
}

static int32_t enum_cell(op_t *o, duckdb_vector vec, const void *data) {
    duckdb_logical_type lt = duckdb_vector_get_column_type(vec);
    idx_t k = 0;
    switch (duckdb_enum_internal_type(lt)) {
    case DUCKDB_TYPE_UTINYINT: k = ((const uint8_t *)data)[o->row]; break;
    case DUCKDB_TYPE_USMALLINT: k = ((const uint16_t *)data)[o->row]; break;
    default: k = ((const uint32_t *)data)[o->row]; break;
    }
    if (o->owned) duckdb_free(o->owned);
    o->owned = duckdb_enum_dictionary_value(lt, k);
    duckdb_destroy_logical_type(&lt);
    if (!o->owned) return -reject(o->pool, CODE_INTERNAL, "sql.duckdb: unknown ENUM value");
    o->data = o->owned;
    o->data_len = strlen(o->owned);
    return CELL_TEXT;
}

static int32_t decimal_cell(op_t *o, duckdb_vector vec, const void *data) {
    duckdb_logical_type lt = duckdb_vector_get_column_type(vec);
    int width = duckdb_decimal_width(lt);
    int scale = duckdb_decimal_scale(lt);
    duckdb_type store = duckdb_decimal_internal_type(lt);
    duckdb_destroy_logical_type(&lt);
    int64_t v = 0;
    switch (store) {
    case DUCKDB_TYPE_SMALLINT: v = ((const int16_t *)data)[o->row]; break;
    case DUCKDB_TYPE_INTEGER: v = ((const int32_t *)data)[o->row]; break;
    case DUCKDB_TYPE_BIGINT: v = ((const int64_t *)data)[o->row]; break;
    default: {
        duckdb_hugeint w = ((const duckdb_hugeint *)data)[o->row];
        return text_cell(o, put_decimal(o->text, sizeof o->text, w.upper, w.lower, width, scale));
    }
    }
    return text_cell(o, put_decimal(o->text, sizeof o->text, v < 0 ? -1 : 0, (uint64_t)v, width, scale));
}

/* Reads one cell of the current row into `i` or `f`, or points `take` at its bytes. */
int32_t blood_duckdb_cell(uint64_t h, uint64_t col, int64_t *i, double *f, uint64_t *len) {
    op_t *o = op_of(h);
    duckdb_vector vec = duckdb_data_chunk_get_vector(o->chunk, col);
    uint64_t *valid = duckdb_vector_get_validity(vec);
    if (valid && !duckdb_validity_row_is_valid(valid, o->row)) return CELL_NULL;
    const void *data = duckdb_vector_get_data(vec);
    idx_t r = o->row;
    char *t = o->text;
    size_t cap = sizeof o->text;
    int32_t kind;
    *len = 0;
    switch (duckdb_column_type(&o->result, col)) {
    case DUCKDB_TYPE_BOOLEAN: *i = ((const bool *)data)[r]; return CELL_BOOL;
    case DUCKDB_TYPE_TINYINT: *i = ((const int8_t *)data)[r]; return CELL_INT;
    case DUCKDB_TYPE_SMALLINT: *i = ((const int16_t *)data)[r]; return CELL_INT;
    case DUCKDB_TYPE_INTEGER: *i = ((const int32_t *)data)[r]; return CELL_INT;
    case DUCKDB_TYPE_BIGINT: *i = ((const int64_t *)data)[r]; return CELL_INT;
    case DUCKDB_TYPE_UTINYINT: *i = ((const uint8_t *)data)[r]; return CELL_INT;
    case DUCKDB_TYPE_USMALLINT: *i = ((const uint16_t *)data)[r]; return CELL_INT;
    case DUCKDB_TYPE_UINTEGER: *i = ((const uint32_t *)data)[r]; return CELL_INT;
    case DUCKDB_TYPE_FLOAT: *f = ((const float *)data)[r]; return CELL_REAL;
    case DUCKDB_TYPE_DOUBLE: *f = ((const double *)data)[r]; return CELL_REAL;
    case DUCKDB_TYPE_UBIGINT: kind = wide_cell(o, 0, ((const uint64_t *)data)[r], false, i); break;
    case DUCKDB_TYPE_UHUGEINT: {
        duckdb_uhugeint v = ((const duckdb_uhugeint *)data)[r];
        kind = wide_cell(o, v.upper, v.lower, false, i);
        break;
    }
    case DUCKDB_TYPE_HUGEINT: {
        duckdb_hugeint v = ((const duckdb_hugeint *)data)[r];
        uint64_t hi, lo;
        bool neg;
        i128_abs(v.upper, v.lower, &hi, &lo, &neg);
        kind = wide_cell(o, hi, lo, neg, i);
        break;
    }
    case DUCKDB_TYPE_VARCHAR:
    case DUCKDB_TYPE_BLOB: {
        duckdb_string_t *s = &((duckdb_string_t *)data)[r];
        o->data = duckdb_string_t_data(s);
        o->data_len = duckdb_string_t_length(*s);
        kind = duckdb_column_type(&o->result, col) == DUCKDB_TYPE_BLOB ? CELL_BYTES : CELL_TEXT;
        break;
    }
    case DUCKDB_TYPE_DECIMAL: kind = decimal_cell(o, vec, data); break;
    case DUCKDB_TYPE_ENUM: kind = enum_cell(o, vec, data); break;
    case DUCKDB_TYPE_DATE:
        kind = text_cell(o, put_date(t, cap, ((const duckdb_date *)data)[r]));
        break;
    case DUCKDB_TYPE_TIME: {
        int64_t v = ((const duckdb_time *)data)[r].micros;
        kind = text_cell(o, put_clock(t, cap, v / 1000000, v % 1000000, 6));
        break;
    }
    case DUCKDB_TYPE_TIME_NS: {
        int64_t v = ((const int64_t *)data)[r];
        kind = text_cell(o, put_clock(t, cap, v / 1000000000, v % 1000000000, 9));
        break;
    }
    case DUCKDB_TYPE_TIME_TZ: {
        duckdb_time_tz_struct v = duckdb_from_time_tz(((const duckdb_time_tz *)data)[r]);
        int64_t secs = v.time.hour * 3600 + v.time.min * 60 + v.time.sec;
        int n = put_clock(t, cap, secs, v.time.micros, 6);
        int off = v.offset < 0 ? -v.offset : v.offset;
        n += snprintf(t + n, cap - (size_t)n, "%c%02d", v.offset < 0 ? '-' : '+', off / 3600);
        if (off % 3600) n += snprintf(t + n, cap - (size_t)n, ":%02d", off / 60 % 60);
        if (off % 60) n += snprintf(t + n, cap - (size_t)n, ":%02d", off % 60);
        kind = text_cell(o, n);
        break;
    }
    case DUCKDB_TYPE_TIMESTAMP_S: kind = text_cell(o, put_stamp(t, cap, ((const int64_t *)data)[r], 1, 0, "")); break;
    case DUCKDB_TYPE_TIMESTAMP_MS: kind = text_cell(o, put_stamp(t, cap, ((const int64_t *)data)[r], 1000, 3, "")); break;
    case DUCKDB_TYPE_TIMESTAMP: kind = text_cell(o, put_stamp(t, cap, ((const int64_t *)data)[r], 1000000, 6, "")); break;
    case DUCKDB_TYPE_TIMESTAMP_NS: kind = text_cell(o, put_stamp(t, cap, ((const int64_t *)data)[r], 1000000000, 9, "")); break;
    case DUCKDB_TYPE_TIMESTAMP_TZ: kind = text_cell(o, put_stamp(t, cap, ((const int64_t *)data)[r], 1000000, 6, "+00")); break;
    case DUCKDB_TYPE_INTERVAL: kind = text_cell(o, put_interval(t, cap, ((const duckdb_interval *)data)[r])); break;
    case DUCKDB_TYPE_UUID: {
        duckdb_hugeint v = ((const duckdb_hugeint *)data)[r];
        uint64_t hi = (uint64_t)v.upper ^ (UINT64_C(1) << 63), lo = v.lower;
        kind = text_cell(o, snprintf(t, cap, "%08" PRIx64 "-%04" PRIx64 "-%04" PRIx64 "-%04" PRIx64 "-%012" PRIx64, hi >> 32,
                                     hi >> 16 & 0xffff, hi & 0xffff, lo >> 48, lo & UINT64_C(0xffffffffffff)));
        break;
    }
    default: return -reject(o->pool, CODE_USAGE, "sql.duckdb: cast this column to VARCHAR");
    }
    if (kind == CELL_TEXT || kind == CELL_BYTES) *len = o->data_len;
    return kind;
}

/* Copies the bytes the last `cell` or `column_name` call pointed at. */
void blood_duckdb_take(uint64_t h, char *out, size_t out_len) {
    op_t *o = op_of(h);
    size_t n = o->data_len < out_len ? (size_t)o->data_len : out_len;
    if (n) memcpy(out, o->data, n);
}
