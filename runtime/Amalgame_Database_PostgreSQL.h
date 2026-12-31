/*
 * Amalgame Standard Library — Amalgame.Database.PostgreSQL
 * Copyright (c) 2026 Bastien MOUGET
 * https://github.com/amalgame-lang/Amalgame
 *
 * PostgreSQL binding — dynamic-linked to the system libpq (the
 * official C client library that ships with PostgreSQL). No
 * vendored implementation; the user binary links against the OS-
 * provided libpq.so / libpq.dylib / libpq.dll.
 *
 * Surface (v1):
 *   Open(connStr) / Close / IsOpen / LastError    lifecycle + diag
 *   Exec(sql)                                      DDL / INSERT / UPDATE / DELETE
 *   QueryAll(sql) -> List<List<string>>            SELECT all rows × cols
 *   Changes()                                      rows affected by last Exec
 *   ServerVersion()                                postgres major.minor as string
 *
 * Surface (v0.3): ExecBind / QueryBindAll ($1, $2 placeholders),
 *   Begin / Commit / Rollback.
 * Surface (v0.4): Query(sql, params) -> PgRows with RowCount,
 *   ColumnCount, ColumnName, ColumnIndex, IsNull, GetString, GetInt,
 *   GetFloat, GetBool, RowsError.
 *
 * Connection string follows libpq's keyword=value syntax (also
 * accepts a postgresql:// URI):
 *
 *   "host=localhost port=5432 dbname=mydb user=app password=s3cret"
 *   "postgresql://app:s3cret@localhost:5432/mydb"
 *   "postgresql:///mydb"  (Unix socket, peer auth)
 *
 * Threading: AmalgamePostgreSQL* is single-owner. Concurrent
 * Exec / QueryAll calls against the same handle from different
 * threads will interleave wire bytes — libpq is *not* internally
 * thread-safe for shared connections. Distinct handles per thread
 * are fine. Async / pipelined query support lives in v2.
 *
 * Memory: PGresult* values returned by libpq are PQclear()'d as
 * soon as we've copied the data we need into AmalgameList* /
 * code_string. PGconn* lives for the lifetime of the
 * AmalgamePostgreSQL* handle and is PQfinish()'d in Close().
 * GC finalizer registered so a leaked handle still releases the
 * connection eventually.
 *
 * Out of scope (later):
 *   - PQprepare / PQexecPrepared statement reuse
 *   - Binary-format results (bytea, timestamps as native types)
 *   - COPY-protocol bulk insert
 *   - Async query (PQsendQuery + PQisBusy + PQconsumeInput)
 *   - LISTEN / NOTIFY pub-sub
 *   - Cursor-based streaming for huge result sets
 */

#ifndef AMALGAME_DATABASE_POSTGRESQL_H
#define AMALGAME_DATABASE_POSTGRESQL_H

#include "_runtime.h"
#include "Amalgame_Collections.h"

/* Resolve libpq-fe.h across the two common system layouts.
 * Debian / Ubuntu / Arch ship it under /usr/include/postgresql/.
 * Fedora / RHEL ship it under /usr/include/ directly.
 * Homebrew / MSYS2 may use either depending on the install. */
#if defined(__has_include)
#  if __has_include(<libpq-fe.h>)
#    include <libpq-fe.h>
#  elif __has_include(<postgresql/libpq-fe.h>)
#    include <postgresql/libpq-fe.h>
#  else
#    error "libpq-fe.h not found. Install libpq-dev / libpq-devel / postgresql-libs."
#  endif
#else
#  /* Old compiler without __has_include — assume Debian layout. */
#  include <postgresql/libpq-fe.h>
#endif

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ── Non-blocking queries (v0.5) ──────────────────────────────────
 * Every query goes through _ampg_run: PQsendQuery[Params], then wait
 * for the answer on the connection socket. Inside an amalgame-async
 * fiber (ServeAsync / ServeAsyncWorkers) the fiber parks on the socket
 * and the scheduler runs other connections meanwhile; anywhere else the
 * thread waits in poll(), exactly like the blocking calls before. The
 * async header is optional: without it, or off Linux, the poll() path
 * is used. One connection still serves one query at a time — use a
 * pool (OpenPool / Acquire / Release) to run several in parallel. */
#if defined(__has_include)
#  if defined(__linux__) && __has_include("Amalgame_Async.h")   /* epoll only: no async warning elsewhere */
#    include "Amalgame_Async.h"
#    define AMPG_HAS_ASYNC 1
#  endif
#endif
#ifndef AMPG_HAS_ASYNC
#  define AMPG_HAS_ASYNC 0
#endif
#ifdef _WIN32
#  include <windows.h>
#else
#  include <poll.h>
#  include <time.h>
#endif
#include <pthread.h>
/* AMM phase 2 prototype (branch feature/amm-proto, not released): a pool
 * connection opened during a request outlives it, so it is allocated
 * outside the request region (persist). The hooks are defined by an AMM
 * build (tools/amm-proto/amm_proto.h in the amc repository); elsewhere
 * they compile to nothing. */
#ifndef AMM_PERSIST_BEGIN
#  define AMM_PERSIST_BEGIN() ((void*) 0)
#  define AMM_PERSIST_END(s)  ((void) (s))
#endif

static inline int _ampg_in_fiber(void) {
#if AMPG_HAS_ASYNC && AMASYNC_HAS_EPOLL
    return Amalgame_Async_FiberCurrentId() != 0;
#else
    return 0;
#endif
}

/* Wait until the connection socket is readable. 1 = ready (or unknown:
 * the caller re-checks with PQconsumeInput), 0 = no socket. */
static inline int _ampg_wait_readable(PGconn* c) {
    int fd = PQsocket(c);
    if (fd < 0) return 0;
#if AMPG_HAS_ASYNC && AMASYNC_HAS_EPOLL
    if (_ampg_in_fiber() && Amalgame_Async_WaitFdReadable((i64) fd, -1)) return 1;
#endif
#ifdef _WIN32
    Sleep(1);   /* no new link dependency (ws2_32) for a poll; libpq re-checks */
#else
    struct pollfd p; p.fd = fd; p.events = POLLIN; p.revents = 0;
    while (poll(&p, 1, -1) < 0 && errno == EINTR) { }
#endif
    return 1;
}

/* Run one statement; n < 0 means no parameters (PQsendQuery, which also
 * accepts several statements). Returns the last result like PQexec, or
 * NULL when the query could not be sent or the connection broke. */
static inline PGresult* _ampg_run(PGconn* c, const char* sql, int n, const char* const* values) {
    int sent = (n < 0) ? PQsendQuery(c, sql)
                       : PQsendQueryParams(c, sql, n, NULL, values, NULL, NULL, 0);
    if (!sent) return NULL;
    PGresult* last = NULL;
    for (;;) {
        while (PQisBusy(c)) {
            if (!_ampg_wait_readable(c) || !PQconsumeInput(c)) {
                if (last) PQclear(last);
                while (PQgetResult(c) != NULL) { }   /* drain what libpq still holds */
                return NULL;
            }
        }
        PGresult* r = PQgetResult(c);
        if (!r) break;
        if (last) PQclear(last);
        last = r;
    }
    return last;
}

typedef struct AmalgamePostgreSQL {
    PGconn*  conn;         /* the libpq connection; NULL when closed */
    char*    last_error;   /* GC-strdup'd, or NULL */
    i64      last_changes; /* rows affected by the last Exec */
} AmalgamePostgreSQL;

/* ── Helpers ────────────────────────────────────────── */

static inline code_string _ampg_err_dup(const char* msg) {
    if (!msg) return NULL;
    size_t n = strlen(msg);
    char* p = (char*) code_alloc(n + 1);
    memcpy(p, msg, n + 1);
    return p;
}

/* Strip a trailing newline from a libpq error message — PQerrorMessage
 * always ends with '\n', which looks weird when surfaced to user
 * code that builds messages with " + " concatenation. */
static inline code_string _ampg_err_from_conn(PGconn* c) {
    if (!c) return _ampg_err_dup("null connection");
    const char* raw = PQerrorMessage(c);
    if (!raw || !*raw) return (code_string) "";
    size_t n = strlen(raw);
    while (n > 0 && (raw[n - 1] == '\n' || raw[n - 1] == '\r')) n--;
    char* p = (char*) code_alloc(n + 1);
    memcpy(p, raw, n);
    p[n] = '\0';
    return p;
}

/* Same for a result's error. */
static inline code_string _ampg_err_from_result(PGresult* r) {
    if (!r) return _ampg_err_dup("null result");
    const char* raw = PQresultErrorMessage(r);
    if (!raw || !*raw) return (code_string) "";
    size_t n = strlen(raw);
    while (n > 0 && (raw[n - 1] == '\n' || raw[n - 1] == '\r')) n--;
    char* p = (char*) code_alloc(n + 1);
    memcpy(p, raw, n);
    p[n] = '\0';
    return p;
}

/* GC finalizer — runs PQfinish if the user dropped the handle
 * without calling Close. */
static void _ampg_finalize(void* obj, void* cd) {
    (void) cd;
    AmalgamePostgreSQL* db = (AmalgamePostgreSQL*) obj;
    if (db && db->conn) {
        PQfinish(db->conn);
        db->conn = NULL;
    }
}

static inline AmalgamePostgreSQL* _ampg_alloc(void) {
    AmalgamePostgreSQL* db =
        (AmalgamePostgreSQL*) GC_MALLOC(sizeof(AmalgamePostgreSQL));
    db->conn         = NULL;
    db->last_error   = NULL;
    db->last_changes = 0;
    GC_register_finalizer(db, _ampg_finalize, NULL, NULL, NULL);
    return db;
}

/* ── Lifecycle ──────────────────────────────────────── */

static inline AmalgamePostgreSQL* Amalgame_Database_PostgreSQL_Open(code_string connStr) {
    AmalgamePostgreSQL* db = _ampg_alloc();
    if (!connStr) {
        db->last_error = _ampg_err_dup("null connection string");
        return db;
    }
    PGconn* c = PQconnectdb(connStr);
    if (!c) {
        db->last_error = _ampg_err_dup("PQconnectdb returned NULL");
        return db;
    }
    if (PQstatus(c) != CONNECTION_OK) {
        db->last_error = _ampg_err_from_conn(c);
        PQfinish(c);
        return db;
    }
    db->conn = c;
    return db;
}

static inline void Amalgame_Database_PostgreSQL_Close(AmalgamePostgreSQL* db) {
    if (!db || !db->conn) return;
    PQfinish(db->conn);
    db->conn = NULL;
}

static inline code_bool Amalgame_Database_PostgreSQL_IsOpen(AmalgamePostgreSQL* db) {
    return (db && db->conn && PQstatus(db->conn) == CONNECTION_OK) ? 1 : 0;
}

static inline code_string Amalgame_Database_PostgreSQL_LastError(AmalgamePostgreSQL* db) {
    if (!db || !db->last_error) return (code_string) "";
    return db->last_error;
}

/* ── Exec ───────────────────────────────────────────── */

/* Run a no-result SQL statement (DDL / INSERT / UPDATE / DELETE).
 * Returns true on PGRES_COMMAND_OK or PGRES_TUPLES_OK (the latter
 * lets `RETURNING id`-style statements succeed even though we
 * discard the returned rows here). On failure, LastError carries
 * the postgres error message. Updates Changes() with the number
 * of affected rows. */
static inline code_bool Amalgame_Database_PostgreSQL_Exec(
        AmalgamePostgreSQL* db, code_string sql) {
    if (!db || !db->conn) {
        if (db) db->last_error = _ampg_err_dup("connection not open");
        return 0;
    }
    if (!sql) {
        db->last_error = _ampg_err_dup("null sql");
        return 0;
    }
    PGresult* r = _ampg_run(db->conn, sql, -1, NULL);
    if (!r) {
        db->last_error = _ampg_err_from_conn(db->conn);
        return 0;
    }
    ExecStatusType st = PQresultStatus(r);
    if (st != PGRES_COMMAND_OK && st != PGRES_TUPLES_OK) {
        db->last_error = _ampg_err_from_result(r);
        PQclear(r);
        return 0;
    }
    const char* tuples = PQcmdTuples(r);
    db->last_changes = (tuples && *tuples) ? (i64) strtoll(tuples, NULL, 10) : 0;
    PQclear(r);
    db->last_error = (char*) ""; /* v0.5.2: no allocation on success */
    return 1;
}

/* ── QueryAll ───────────────────────────────────────── */

/* SELECT and return every row as a List<List<string>>. Each inner
 * list holds the row's columns stringified (libpq's text mode).
 * NULL cells materialise as the empty string — callers that need
 * to distinguish NULL from "" should use Query() + IsNull() (v0.4).
 *
 * On error the outer list is empty and LastError is set. */
static inline AmalgameList* Amalgame_Database_PostgreSQL_QueryAll(
        AmalgamePostgreSQL* db, code_string sql) {
    AmalgameList* rows = AmalgameList_new();
    if (!db || !db->conn) {
        if (db) db->last_error = _ampg_err_dup("connection not open");
        return rows;
    }
    if (!sql) {
        db->last_error = _ampg_err_dup("null sql");
        return rows;
    }
    PGresult* r = _ampg_run(db->conn, sql, -1, NULL);
    if (!r) {
        db->last_error = _ampg_err_from_conn(db->conn);
        return rows;
    }
    ExecStatusType st = PQresultStatus(r);
    if (st != PGRES_TUPLES_OK) {
        db->last_error = _ampg_err_from_result(r);
        PQclear(r);
        return rows;
    }

    int nrows = PQntuples(r);
    int ncols = PQnfields(r);
    for (int i = 0; i < nrows; i++) {
        AmalgameList* row = AmalgameList_new();
        for (int j = 0; j < ncols; j++) {
            const char* v = PQgetvalue(r, i, j);
            size_t n = v ? strlen(v) : 0;
            char* dup = (char*) code_alloc(n + 1);
            if (n > 0) memcpy(dup, v, n);
            dup[n] = '\0';
            AmalgameList_add(row, (void*) dup);
        }
        AmalgameList_add(rows, (void*) row);
    }
    db->last_changes = (i64) nrows;
    PQclear(r);
    db->last_error = (char*) ""; /* v0.5.2: no allocation on success */
    return rows;
}

/* Rows affected by the last Exec, or row count of the last QueryAll. */
static inline i64 Amalgame_Database_PostgreSQL_Changes(AmalgamePostgreSQL* db) {
    return db ? db->last_changes : 0;
}

/* ────────────────────────────────────────────────────────────────
 * v0.3 surface — parameter binding + transactions.
 *
 * **Placeholders differ from SQLite/DuckDB**: PostgreSQL uses
 * `$1, $2, ...` (1-indexed), not `?`. Pass them verbatim in the SQL
 * string. The Amalgame `List<string>` binding side stays identical
 * across backends — element 0 maps to `$1`, element 1 to `$2`, etc.
 *
 * Every value goes through `PQexecParams` in text mode, so libpq
 * does the same client-side escape work PostgreSQL would do for
 * a server-side prepared statement. NULL list entries become
 * SQL NULL.
 *
 * Arity mismatches surface as libpq's native error ("bind message
 * supplies N parameters, but prepared statement requires M") via
 * the standard LastError path — we don't pre-check param count
 * (would require PQprepare + PQdescribePrepared round-trips per
 * call; the SQL-level error is good enough).
 * ──────────────────────────────────────────────────────────────── */

/* Build the const char* paramValues array on the C stack for small
 * param sets, falling back to heap alloc for larger ones. Returns a
 * caller-owned heap buffer when n > stackCap; caller free()s. The
 * stack buffer is used for n <= stackCap (no free needed). */
static inline const char** _ampg_build_param_values(
    AmalgameList* params, int n, const char** stackBuf, int stackCap)
{
    const char** out = (n <= stackCap) ? stackBuf
                                       : (const char**) malloc((size_t)n * sizeof(char*));
    for (int i = 0; i < n; i++) {
        out[i] = (const char*) AmalgameList_get(params, i);   /* NULL → SQL NULL */
    }
    return out;
}

static inline code_bool Amalgame_Database_PostgreSQL_ExecBind(
        AmalgamePostgreSQL* db, code_string sql, AmalgameList* params)
{
    if (!db || !db->conn) {
        if (db) db->last_error = _ampg_err_dup("connection not open");
        return 0;
    }
    if (!sql) {
        db->last_error = _ampg_err_dup("null sql");
        return 0;
    }
    int n = params ? (int) AmalgameList_size(params) : 0;
    const char* stack[16];
    const char** values = _ampg_build_param_values(params, n, stack, 16);
    PGresult* r = _ampg_run(db->conn, sql, n, values);
    if (values != stack) free((void*) values);
    if (!r) {
        db->last_error = _ampg_err_from_conn(db->conn);
        return 0;
    }
    ExecStatusType st = PQresultStatus(r);
    if (st != PGRES_COMMAND_OK && st != PGRES_TUPLES_OK) {
        db->last_error = _ampg_err_from_result(r);
        PQclear(r);
        return 0;
    }
    const char* tuples = PQcmdTuples(r);
    db->last_changes = (tuples && *tuples) ? (i64) strtoll(tuples, NULL, 10) : 0;
    PQclear(r);
    db->last_error = (char*) ""; /* v0.5.2: no allocation on success */
    return 1;
}

static inline AmalgameList* Amalgame_Database_PostgreSQL_QueryBindAll(
        AmalgamePostgreSQL* db, code_string sql, AmalgameList* params)
{
    AmalgameList* rows = AmalgameList_new();
    if (!db || !db->conn) {
        if (db) db->last_error = _ampg_err_dup("connection not open");
        return rows;
    }
    if (!sql) {
        db->last_error = _ampg_err_dup("null sql");
        return rows;
    }
    int n = params ? (int) AmalgameList_size(params) : 0;
    const char* stack[16];
    const char** values = _ampg_build_param_values(params, n, stack, 16);
    PGresult* r = _ampg_run(db->conn, sql, n, values);
    if (values != stack) free((void*) values);
    if (!r) {
        db->last_error = _ampg_err_from_conn(db->conn);
        return rows;
    }
    ExecStatusType st = PQresultStatus(r);
    if (st != PGRES_TUPLES_OK) {
        db->last_error = _ampg_err_from_result(r);
        PQclear(r);
        return rows;
    }
    int nrows = PQntuples(r);
    int ncols = PQnfields(r);
    for (int i = 0; i < nrows; i++) {
        AmalgameList* row = AmalgameList_new();
        for (int j = 0; j < ncols; j++) {
            const char* v = PQgetvalue(r, i, j);
            size_t nn = v ? strlen(v) : 0;
            char* dup = (char*) code_alloc(nn + 1);
            if (nn > 0) memcpy(dup, v, nn);
            dup[nn] = '\0';
            AmalgameList_add(row, (void*) dup);
        }
        AmalgameList_add(rows, (void*) row);
    }
    db->last_changes = (i64) nrows;
    PQclear(r);
    db->last_error = (char*) ""; /* v0.5.2: no allocation on success */
    return rows;
}

static inline code_bool Amalgame_Database_PostgreSQL_Begin(AmalgamePostgreSQL* db) {
    return Amalgame_Database_PostgreSQL_Exec(db, "BEGIN");
}

static inline code_bool Amalgame_Database_PostgreSQL_Commit(AmalgamePostgreSQL* db) {
    return Amalgame_Database_PostgreSQL_Exec(db, "COMMIT");
}

static inline code_bool Amalgame_Database_PostgreSQL_Rollback(AmalgamePostgreSQL* db) {
    return Amalgame_Database_PostgreSQL_Exec(db, "ROLLBACK");
}

/* PostgreSQL server version as a "MAJOR.MINOR" string ("16.2",
 * "14.10", …). Empty when the connection is closed. */
static inline code_string Amalgame_Database_PostgreSQL_ServerVersion(AmalgamePostgreSQL* db) {
    if (!db || !db->conn) return (code_string) "";
    int v = PQserverVersion(db->conn);   /* 16 0002 = 16.2 → 160002 */
    if (v <= 0) return (code_string) "";
    /* libpq packs as MAJOR * 10000 + MINOR (since pg 10);
     * prior to pg 10 it was MAJOR * 10000 + MINOR * 100 + PATCH. */
    int major = v / 10000;
    int minor = v % 10000;
    if (major < 10) {
        /* Old-style packing: MAJOR.MINOR.PATCH. */
        minor = (v / 100) % 100;
    }
    char buf[32];
    snprintf(buf, sizeof(buf), "%d.%d", major, minor);
    size_t n = strlen(buf);
    char* p = (char*) code_alloc(n + 1);
    memcpy(p, buf, n + 1);
    return p;
}

/* ────────────────────────────────────────────────────────────────
 * v0.4 surface — typed result sets.
 *
 *   let rows = PostgreSQL.Query(db, "SELECT id, name, score, active FROM t WHERE id > $1", params)
 *   for i in 0..PostgreSQL.RowCount(rows) {
 *       let id: int     = PostgreSQL.GetInt(rows, i, 0)
 *       let name        = PostgreSQL.GetString(rows, i, 1)
 *       let missing     = PostgreSQL.IsNull(rows, i, 2)
 *   }
 *
 * Query() copies the whole PGresult into a GC-owned PgRows and clears
 * it straight away, like QueryAll. Unlike QueryAll it keeps SQL NULL
 * apart from '' (IsNull), keeps column names (ColumnName /
 * ColumnIndex), and parses cells into int / float / bool on demand.
 * `params` may be an empty list (no placeholders) — same $1/$2
 * convention as ExecBind. Statements with RETURNING work too.
 *
 * Accessors never crash on bad input: an out-of-range row/column, a
 * NULL cell or a cell that does not parse gives the zero value (0,
 * 0.0, false, "") and sets the PgRows' LastError, readable with
 * RowsError(rows). IsNull() tells NULL apart from a real 0 / ''.
 * On a failed query RowCount is 0 and the error is in both
 * LastError(db) and RowsError(rows).
 * ──────────────────────────────────────────────────────────────── */

typedef struct AmalgamePgRows {
    int    nrows;
    int    ncols;
    char** values;     /* nrows * ncols, row-major; NULL = SQL NULL */
    char** names;      /* ncols column names */
    char*  last_error; /* error of the query or of the last accessor */
} AmalgamePgRows;

static inline AmalgamePgRows* _ampg_rows_alloc(void) {
    AmalgamePgRows* rs = (AmalgamePgRows*) GC_MALLOC(sizeof(AmalgamePgRows));
    rs->nrows = 0;
    rs->ncols = 0;
    rs->values = NULL;
    rs->names = NULL;
    rs->last_error = (char*) ""; /* v0.5.2: no allocation on success */
    return rs;
}

static inline AmalgamePgRows* Amalgame_Database_PostgreSQL_Query(
        AmalgamePostgreSQL* db, code_string sql, AmalgameList* params)
{
    AmalgamePgRows* rs = _ampg_rows_alloc();
    if (!db || !db->conn) {
        if (db) db->last_error = _ampg_err_dup("connection not open");
        rs->last_error = _ampg_err_dup("connection not open");
        return rs;
    }
    if (!sql) {
        db->last_error = _ampg_err_dup("null sql");
        rs->last_error = db->last_error;
        return rs;
    }
    int n = params ? (int) AmalgameList_size(params) : 0;
    const char* stack[16];
    const char** values = _ampg_build_param_values(params, n, stack, 16);
    PGresult* r = _ampg_run(db->conn, sql, n, values);
    if (values != stack) free((void*) values);
    if (!r) {
        db->last_error = _ampg_err_from_conn(db->conn);
        rs->last_error = db->last_error;
        return rs;
    }
    ExecStatusType st = PQresultStatus(r);
    if (st != PGRES_TUPLES_OK && st != PGRES_COMMAND_OK) {
        db->last_error = _ampg_err_from_result(r);
        rs->last_error = db->last_error;
        PQclear(r);
        return rs;
    }
    int nrows = PQntuples(r);
    int ncols = PQnfields(r);
    rs->nrows = nrows;
    rs->ncols = ncols;
    rs->names = (char**) GC_MALLOC((size_t)(ncols > 0 ? ncols : 1) * sizeof(char*));
    for (int j = 0; j < ncols; j++) {
        rs->names[j] = _ampg_err_dup(PQfname(r, j));
    }
    size_t cells = (size_t) nrows * (size_t) ncols;
    rs->values = (char**) GC_MALLOC((cells > 0 ? cells : 1) * sizeof(char*));
    for (int i = 0; i < nrows; i++) {
        for (int j = 0; j < ncols; j++) {
            char* cell = NULL;
            if (!PQgetisnull(r, i, j)) {
                int len = PQgetlength(r, i, j);
                cell = (char*) code_alloc((size_t) len + 1);
                if (len > 0) memcpy(cell, PQgetvalue(r, i, j), (size_t) len);
                cell[len] = '\0';
            }
            rs->values[(size_t) i * (size_t) ncols + (size_t) j] = cell;
        }
    }
    const char* tuples = PQcmdTuples(r);
    db->last_changes = (st == PGRES_TUPLES_OK) ? (i64) nrows
                     : ((tuples && *tuples) ? (i64) strtoll(tuples, NULL, 10) : 0);
    PQclear(r);
    db->last_error = (char*) ""; /* v0.5.2: no allocation on success */
    return rs;
}

static inline i64 Amalgame_Database_PostgreSQL_RowCount(AmalgamePgRows* rs) {
    return rs ? (i64) rs->nrows : 0;
}

static inline i64 Amalgame_Database_PostgreSQL_ColumnCount(AmalgamePgRows* rs) {
    return rs ? (i64) rs->ncols : 0;
}

static inline code_string Amalgame_Database_PostgreSQL_RowsError(AmalgamePgRows* rs) {
    if (!rs || !rs->last_error) return (code_string) "";
    return rs->last_error;
}

static inline code_string Amalgame_Database_PostgreSQL_ColumnName(AmalgamePgRows* rs, i64 col) {
    if (!rs || col < 0 || col >= rs->ncols) {
        if (rs) rs->last_error = _ampg_err_dup("column index out of range");
        return (code_string) "";
    }
    return rs->names[col];
}

/* Index of the column called `name`, or -1 when there is none. */
static inline i64 Amalgame_Database_PostgreSQL_ColumnIndex(AmalgamePgRows* rs, code_string name) {
    if (!rs || !name) return -1;
    for (int j = 0; j < rs->ncols; j++) {
        if (strcmp(rs->names[j], name) == 0) return (i64) j;
    }
    rs->last_error = _ampg_err_dup("no such column");
    return -1;
}

/* Pointer to the cell, or NULL for SQL NULL / out of range (the
 * latter also sets last_error). `*inRange` tells the two apart. */
static inline const char* _ampg_cell(AmalgamePgRows* rs, i64 row, i64 col, int* inRange) {
    *inRange = 0;
    if (!rs || row < 0 || row >= rs->nrows || col < 0 || col >= rs->ncols) {
        if (rs) rs->last_error = _ampg_err_dup("row or column index out of range");
        return NULL;
    }
    *inRange = 1;
    return rs->values[(size_t) row * (size_t) rs->ncols + (size_t) col];
}

static inline code_bool Amalgame_Database_PostgreSQL_IsNull(AmalgamePgRows* rs, i64 row, i64 col) {
    int ok;
    const char* v = _ampg_cell(rs, row, col, &ok);
    return (ok && v == NULL) ? 1 : 0;
}

/* Text of the cell; "" for NULL (check IsNull to tell them apart). */
static inline code_string Amalgame_Database_PostgreSQL_GetString(AmalgamePgRows* rs, i64 row, i64 col) {
    int ok;
    const char* v = _ampg_cell(rs, row, col, &ok);
    return v ? (code_string) v : (code_string) "";
}

static inline i64 Amalgame_Database_PostgreSQL_GetInt(AmalgamePgRows* rs, i64 row, i64 col) {
    int ok;
    const char* v = _ampg_cell(rs, row, col, &ok);
    if (!v) return 0;
    char* end = NULL;
    errno = 0;
    long long x = strtoll(v, &end, 10);
    if (end == v || *end != '\0' || errno == ERANGE) {
        rs->last_error = _ampg_err_dup("cell is not a 64-bit integer");
        return 0;
    }
    return (i64) x;
}

static inline double Amalgame_Database_PostgreSQL_GetFloat(AmalgamePgRows* rs, i64 row, i64 col) {
    int ok;
    const char* v = _ampg_cell(rs, row, col, &ok);
    if (!v) return 0.0;
    char* end = NULL;
    double x = strtod(v, &end);   /* accepts NaN, Infinity, -Infinity as sent by postgres */
    if (end == v || *end != '\0') {
        rs->last_error = _ampg_err_dup("cell is not a number");
        return 0.0;
    }
    return x;
}

/* PostgreSQL's text form of a boolean is "t" / "f"; "true" / "false"
 * and "1" / "0" are accepted too, for text columns holding flags. */
static inline code_bool Amalgame_Database_PostgreSQL_GetBool(AmalgamePgRows* rs, i64 row, i64 col) {
    int ok;
    const char* v = _ampg_cell(rs, row, col, &ok);
    if (!v) return 0;
    if (strcmp(v, "t") == 0 || strcmp(v, "true") == 0 || strcmp(v, "1") == 0) return 1;
    if (strcmp(v, "f") == 0 || strcmp(v, "false") == 0 || strcmp(v, "0") == 0) return 0;
    rs->last_error = _ampg_err_dup("cell is not a boolean");
    return 0;
}

/* ─────────────────────────────────────────────────────────────────
 * Connection pool (v0.5)
 *
 *   let pool = PostgreSQL.OpenPool(connStr, 10)
 *   let db = PostgreSQL.Acquire(pool)      // waits when all are busy
 *   ... Query / ExecBind / Begin / Commit on db ...
 *   PostgreSQL.Release(pool, db)           // always, e.g. with defer
 *
 * Connections open lazily, up to `size`, so a pool created before
 * ServeAsyncWorkers forks holds no connection yet: each worker process
 * opens its own. Acquire never hands one connection to two callers.
 * When all are busy, a fiber parks in a FIFO queue and Release hands the
 * connection straight to the longest waiter (no polling, no barging);
 * a thread outside any fiber retries every 1 ms. Release rolls back a transaction left open
 * and drops a broken connection, so the next Acquire gets a clean one.
 * Thread-safe; with fibers everything stays on one thread.
 * ───────────────────────────────────────────────────────────────── */

typedef struct AmalgamePgPool {
    char*                 conninfo;
    int                   size;
    int                   opened;    /* connections alive, idle or in use */
    int                   nidle;
    AmalgamePostgreSQL**  idle;      /* stack of idle connections */
    pthread_mutex_t       mu;
    char*                 last_error;
    struct _AmpgWaiter*   wait_head;  /* v0.5.1: fibers parked in Acquire, FIFO */
    struct _AmpgWaiter*   wait_tail;
} AmalgamePgPool;

/* v0.5.1: one parked fiber. Lives on the waiting fiber's own stack
 * (scanned by the GC) for as long as it is queued. */
typedef struct _AmpgWaiter {
    void*                 fiber;      /* AmalgameFiber* */
    AmalgamePostgreSQL*   db;         /* handed over by Release, or NULL */
    struct _AmpgWaiter*   next;
} _AmpgWaiter;

static inline AmalgamePgPool* Amalgame_Database_PostgreSQL_OpenPool(code_string connStr, i64 size) {
    AmalgamePgPool* p = (AmalgamePgPool*) GC_MALLOC(sizeof(AmalgamePgPool));
    p->conninfo = _ampg_err_dup(connStr ? connStr : "");
    p->size = size > 0 ? (int) size : 10;
    p->opened = 0;
    p->nidle = 0;
    p->idle = (AmalgamePostgreSQL**) GC_MALLOC((size_t) p->size * sizeof(AmalgamePostgreSQL*));
    pthread_mutex_init(&p->mu, NULL);
    p->last_error = (char*) ""; /* v0.5.2: no allocation on success */
    p->wait_head = NULL;
    p->wait_tail = NULL;
    return p;
}

static inline void _ampg_pause_1ms(void) {
#if AMPG_HAS_ASYNC && AMASYNC_HAS_EPOLL
    if (_ampg_in_fiber()) { Amalgame_Async_FiberSleep(1); return; }
#endif
#ifdef _WIN32
    Sleep(1);
#else
    struct timespec ts; ts.tv_sec = 0; ts.tv_nsec = 1000000;
    nanosleep(&ts, NULL);
#endif
}

/* Called with p->mu held. Wakes the longest-waiting fiber, handing it
 * `db` (NULL means "a slot freed up: open a new connection").
 * Returns 1 if a waiter took it. */
static inline int _ampg_wake_waiter(AmalgamePgPool* p, AmalgamePostgreSQL* db) {
#if AMPG_HAS_ASYNC && AMASYNC_HAS_EPOLL
    _AmpgWaiter* w = p->wait_head;
    if (!w) return 0;
    p->wait_head = w->next;
    if (!p->wait_head) p->wait_tail = NULL;
    w->next = NULL;
    w->db = db;
    AmalgameFiber* f = (AmalgameFiber*) w->fiber;
    f->state = AMASYNC_READY;
    _amasync_ready_push(f);
    if (_amasync_sched.waiting_count > 0) _amasync_sched.waiting_count--;
    return 1;
#else
    (void) p; (void) db;
    return 0;
#endif
}

/* A connection from the pool, or a closed handle (IsOpen false,
 * LastError set) when the database cannot be reached. */
static inline AmalgamePostgreSQL* Amalgame_Database_PostgreSQL_Acquire(AmalgamePgPool* p) {
    if (!p) return Amalgame_Database_PostgreSQL_Open(NULL);
    for (;;) {
        pthread_mutex_lock(&p->mu);
        if (p->nidle > 0) {
            AmalgamePostgreSQL* db = p->idle[--p->nidle];
            pthread_mutex_unlock(&p->mu);
            return db;
        }
        if (p->opened < p->size) {
            p->opened++;
            pthread_mutex_unlock(&p->mu);
            void* amm_saved = AMM_PERSIST_BEGIN();
            AmalgamePostgreSQL* db = Amalgame_Database_PostgreSQL_Open(p->conninfo);
            AMM_PERSIST_END(amm_saved);
            if (!db->conn) {
                pthread_mutex_lock(&p->mu);
                p->opened--;
                p->last_error = db->last_error;
                pthread_mutex_unlock(&p->mu);
            }
            return db;
        }
#if AMPG_HAS_ASYNC && AMASYNC_HAS_EPOLL
        if (_ampg_in_fiber()) {
            /* Park until Release hands us a connection (or frees a slot).
             * Unlock before yielding: other fibers run in between. */
            AmalgameFiber* f = _amasync_sched.current;
            _AmpgWaiter w;
            w.fiber = f;
            w.db = NULL;
            w.next = NULL;
            if (p->wait_tail) p->wait_tail->next = &w; else p->wait_head = &w;
            p->wait_tail = &w;
            f->state = AMASYNC_WAITING;
            _amasync_sched.waiting_count++;
            pthread_mutex_unlock(&p->mu);
            _amasync_yield_to_main(f);
            if (w.db) return w.db;
            continue;              /* a slot was freed: try again */
        }
#endif
        pthread_mutex_unlock(&p->mu);
        _ampg_pause_1ms();
    }
}

static inline void Amalgame_Database_PostgreSQL_Release(AmalgamePgPool* p, AmalgamePostgreSQL* db) {
    if (!p || !db) return;
    if (!db->conn) return;                 /* failed Acquire: nothing counted */
    if (PQstatus(db->conn) != CONNECTION_OK) {
        Amalgame_Database_PostgreSQL_Close(db);
        pthread_mutex_lock(&p->mu);
        p->opened--;
        _ampg_wake_waiter(p, NULL);        /* it may open a fresh one */
        pthread_mutex_unlock(&p->mu);
        return;
    }
    if (PQtransactionStatus(db->conn) != PQTRANS_IDLE) {
        PGresult* r = _ampg_run(db->conn, "ROLLBACK", -1, NULL);
        if (r) PQclear(r);
    }
    pthread_mutex_lock(&p->mu);
    if (_ampg_wake_waiter(p, db)) {        /* straight to the longest waiter */
        pthread_mutex_unlock(&p->mu);
    } else if (p->nidle < p->size) {
        p->idle[p->nidle++] = db;
        pthread_mutex_unlock(&p->mu);
    } else {
        p->opened--;
        pthread_mutex_unlock(&p->mu);
        Amalgame_Database_PostgreSQL_Close(db);
    }
}

/* Error of the last connection the pool failed to open, or "". */
static inline code_string Amalgame_Database_PostgreSQL_PoolError(AmalgamePgPool* p) {
    if (!p || !p->last_error) return (code_string) "";
    return p->last_error;
}

/* Connections currently open (idle + in use). */
static inline i64 Amalgame_Database_PostgreSQL_PoolOpened(AmalgamePgPool* p) {
    return p ? (i64) p->opened : 0;
}

/* One statement on a pooled connection: Acquire, Query, Release. */
static inline AmalgamePgRows* Amalgame_Database_PostgreSQL_PoolQuery(
        AmalgamePgPool* p, code_string sql, AmalgameList* params) {
    AmalgamePostgreSQL* db = Amalgame_Database_PostgreSQL_Acquire(p);
    AmalgamePgRows* rs = Amalgame_Database_PostgreSQL_Query(db, sql, params);
    Amalgame_Database_PostgreSQL_Release(p, db);
    return rs;
}

/* ═════════════════════════════════════════════════════════════════
 * v0.6 — LISTEN / NOTIFY, COPY FROM STDIN, prepared statements (#3)
 *
 * Additive only: new functions and private structs; the existing
 * structs (AmalgamePostgreSQL, AmalgamePgRows, AmalgamePgPool) and
 * functions are unchanged.
 * ═════════════════════════════════════════════════════════════════ */

/* Wait until the connection socket is readable or `timeout_ms` passes
 * (< 0 = no limit). 1 = readable, 0 = timeout, -1 = no socket. Parks
 * the fiber inside amalgame-async, poll()s elsewhere. */
static inline int _ampg_wait_readable_ms(PGconn* c, i64 timeout_ms) {
    int fd = PQsocket(c);
    if (fd < 0) return -1;
#if AMPG_HAS_ASYNC && AMASYNC_HAS_EPOLL
    if (_ampg_in_fiber()) return Amalgame_Async_WaitFdReadable((i64) fd, timeout_ms) ? 1 : 0;
#endif
#ifdef _WIN32
    (void) timeout_ms;
    Sleep(1);
    return 1;
#else
    struct pollfd p; p.fd = fd; p.events = POLLIN; p.revents = 0;
    int t = timeout_ms < 0 ? -1 : (timeout_ms > 2147483647 ? 2147483647 : (int) timeout_ms);
    int rc;
    while ((rc = poll(&p, 1, t)) < 0 && errno == EINTR) { }
    return rc > 0 ? 1 : 0;
#endif
}

static inline i64 _ampg_now_ms(void) {
#ifdef _WIN32
    return (i64) GetTickCount64();
#else
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (i64) ts.tv_sec * 1000 + (i64) (ts.tv_nsec / 1000000);
#endif
}

/* Collect the results of a statement already sent; like _ampg_run's
 * loop. NULL when the connection broke. */
static inline PGresult* _ampg_collect(PGconn* c) {
    PGresult* last = NULL;
    for (;;) {
        while (PQisBusy(c)) {
            if (!_ampg_wait_readable(c) || !PQconsumeInput(c)) {
                if (last) PQclear(last);
                while (PQgetResult(c) != NULL) { }
                return NULL;
            }
        }
        PGresult* r = PQgetResult(c);
        if (!r) break;
        if (last) PQclear(last);
        last = r;
        /* COPY IN / OUT: the caller takes over (PQgetResult would keep
         * returning the same state). */
        ExecStatusType st = PQresultStatus(r);
        if (st == PGRES_COPY_IN || st == PGRES_COPY_OUT || st == PGRES_COPY_BOTH) break;
    }
    return last;
}

/* `name` quoted as an SQL identifier (NULL on failure, error in db).
 * With `dotted`, a name such as schema.table is quoted part by part;
 * without, the dots belong to the name (channel names). */
static inline char* _ampg_ident(AmalgamePostgreSQL* db, const char* name, int dotted) {
    if (!name || !*name) { db->last_error = _ampg_err_dup("empty identifier"); return NULL; }
    size_t cap = strlen(name) * 2 + 16, len = 0;
    char* out = (char*) code_alloc(cap);
    out[0] = '\0';
    const char* s = name;
    for (;;) {
        const char* dot = dotted ? strchr(s, '.') : NULL;
        size_t n = dot ? (size_t) (dot - s) : strlen(s);
        char* q = PQescapeIdentifier(db->conn, s, n);
        if (!q) { db->last_error = _ampg_err_from_conn(db->conn); return NULL; }
        size_t qn = strlen(q);
        while (len + qn + 2 > cap) {
            char* bigger = (char*) code_alloc(cap * 2);
            memcpy(bigger, out, len + 1);
            out = bigger; cap *= 2;
        }
        memcpy(out + len, q, qn + 1);
        len += qn;
        PQfreemem(q);
        if (!dot) break;
        out[len++] = '.'; out[len] = '\0';
        s = dot + 1;
    }
    return out;
}

/* ── LISTEN / NOTIFY ───────────────────────────────────────────────
 *
 *   PostgreSQL.Listen(db, "note_events")
 *   while (true) {
 *       let n = PostgreSQL.WaitNotification(db, 1000)   // ms, -1 = forever
 *       if (PostgreSQL.NotificationReceived(n)) {
 *           ... PostgreSQL.NotificationChannel(n), NotificationPayload(n)
 *       }
 *   }
 *
 * Use a dedicated connection (not a pooled one: Release would hand it
 * to another caller). Inside a fiber, WaitNotification parks it on the
 * connection socket; elsewhere the thread waits in poll(). Notifications
 * that arrived while a query ran on the same connection are returned
 * first, without waiting. NOTIFY is transactional: a notification sent
 * inside a transaction arrives at COMMIT.
 * ───────────────────────────────────────────────────────────────── */

typedef struct AmalgamePgNotification {
    code_bool  received;   /* false: timeout or error (LastError(db)) */
    char*      channel;
    char*      payload;
    i64        pid;        /* backend process that sent it */
} AmalgamePgNotification;

static inline code_bool _ampg_simple(AmalgamePostgreSQL* db, const char* sql) {
    PGresult* r = _ampg_run(db->conn, sql, -1, NULL);
    if (!r) { db->last_error = _ampg_err_from_conn(db->conn); return 0; }
    ExecStatusType st = PQresultStatus(r);
    if (st != PGRES_COMMAND_OK && st != PGRES_TUPLES_OK) {
        db->last_error = _ampg_err_from_result(r);
        PQclear(r);
        return 0;
    }
    PQclear(r);
    db->last_error = (char*) "";
    return 1;
}

static inline code_bool Amalgame_Database_PostgreSQL_Listen(AmalgamePostgreSQL* db, code_string channel) {
    if (!db || !db->conn) { if (db) db->last_error = _ampg_err_dup("connection not open"); return 0; }
    char* id = _ampg_ident(db, channel, 0);
    if (!id) return 0;
    size_t n = strlen(id) + 8;
    char* sql = (char*) code_alloc(n);
    snprintf(sql, n, "LISTEN %s", id);
    return _ampg_simple(db, sql);
}

/* Stop listening on `channel`; "*" stops every channel. */
static inline code_bool Amalgame_Database_PostgreSQL_Unlisten(AmalgamePostgreSQL* db, code_string channel) {
    if (!db || !db->conn) { if (db) db->last_error = _ampg_err_dup("connection not open"); return 0; }
    if (channel && strcmp(channel, "*") == 0) return _ampg_simple(db, "UNLISTEN *");
    char* id = _ampg_ident(db, channel, 0);
    if (!id) return 0;
    size_t n = strlen(id) + 10;
    char* sql = (char*) code_alloc(n);
    snprintf(sql, n, "UNLISTEN %s", id);
    return _ampg_simple(db, sql);
}

/* pg_notify(channel, payload): any connection, pooled ones included. */
static inline code_bool Amalgame_Database_PostgreSQL_Notify(AmalgamePostgreSQL* db, code_string channel, code_string payload) {
    if (!db || !db->conn) { if (db) db->last_error = _ampg_err_dup("connection not open"); return 0; }
    const char* values[2];
    values[0] = channel ? channel : "";
    values[1] = payload ? payload : "";
    PGresult* r = _ampg_run(db->conn, "SELECT pg_notify($1, $2)", 2, values);
    if (!r) { db->last_error = _ampg_err_from_conn(db->conn); return 0; }
    if (PQresultStatus(r) != PGRES_TUPLES_OK) {
        db->last_error = _ampg_err_from_result(r);
        PQclear(r);
        return 0;
    }
    PQclear(r);
    db->last_error = (char*) "";
    return 1;
}

static inline AmalgamePgNotification* _ampg_take_notify(PGconn* c) {
    PGnotify* n = PQnotifies(c);
    if (!n) return NULL;
    AmalgamePgNotification* out = (AmalgamePgNotification*) GC_MALLOC(sizeof(AmalgamePgNotification));
    out->received = 1;
    out->channel  = _ampg_err_dup(n->relname ? n->relname : "");
    out->payload  = _ampg_err_dup(n->extra ? n->extra : "");
    out->pid      = (i64) n->be_pid;
    PQfreemem(n);
    return out;
}

/* The next notification on a connection that LISTENs, waiting at most
 * `timeout_ms` (-1 = no limit, 0 = only what has already arrived).
 * Never NULL: NotificationReceived is false on timeout or error. */
static inline AmalgamePgNotification* Amalgame_Database_PostgreSQL_WaitNotification(AmalgamePostgreSQL* db, i64 timeout_ms) {
    AmalgamePgNotification* none = (AmalgamePgNotification*) GC_MALLOC(sizeof(AmalgamePgNotification));
    none->received = 0;
    none->channel  = (char*) "";
    none->payload  = (char*) "";
    none->pid      = 0;
    if (!db || !db->conn) { if (db) db->last_error = _ampg_err_dup("connection not open"); return none; }
    i64 deadline = timeout_ms < 0 ? -1 : _ampg_now_ms() + timeout_ms;
    AmalgamePgNotification* got = NULL;
    for (;;) {
        if (!PQconsumeInput(db->conn)) { db->last_error = _ampg_err_from_conn(db->conn); return none; }
        got = _ampg_take_notify(db->conn);
        if (got) { db->last_error = (char*) ""; return got; }
        i64 left = -1;
        if (deadline >= 0) {
            left = deadline - _ampg_now_ms();
            if (left <= 0) { db->last_error = (char*) ""; return none; }
        }
        int w = _ampg_wait_readable_ms(db->conn, left);
        if (w < 0) { db->last_error = _ampg_err_dup("connection has no socket"); return none; }
        if (w == 0) {
            /* Timed out, or the fiber was cancelled: one last look, then
             * give up (looping would spin on a cancelled fiber). */
            if (!PQconsumeInput(db->conn)) { db->last_error = _ampg_err_from_conn(db->conn); return none; }
            got = _ampg_take_notify(db->conn);
            db->last_error = (char*) "";
            return got ? got : none;
        }
    }
}

static inline code_bool Amalgame_Database_PostgreSQL_NotificationReceived(AmalgamePgNotification* n) {
    return n ? n->received : 0;
}
static inline code_string Amalgame_Database_PostgreSQL_NotificationChannel(AmalgamePgNotification* n) {
    return (n && n->channel) ? n->channel : (code_string) "";
}
static inline code_string Amalgame_Database_PostgreSQL_NotificationPayload(AmalgamePgNotification* n) {
    return (n && n->payload) ? n->payload : (code_string) "";
}
static inline i64 Amalgame_Database_PostgreSQL_NotificationPid(AmalgamePgNotification* n) {
    return n ? n->pid : 0;
}

/* ── COPY FROM STDIN ───────────────────────────────────────────────
 *
 *   let n: int = PostgreSQL.CopyFrom(db, "notes", ["user_id", "title"], rows)
 *
 * `rows` is a List<List<string>> (one inner list per row, one string
 * per column, null for SQL NULL). Sent with the COPY protocol in text
 * format, in 64 KB chunks: one round trip for the whole set instead of
 * one INSERT per row. Returns the number of rows copied, or -1 with
 * LastError(db) set (the COPY is then rolled back by the server: no row
 * of the set is kept). Table and column names are quoted as
 * identifiers ("schema.table" is quoted part by part).
 * ───────────────────────────────────────────────────────────────── */

typedef struct { char* buf; size_t len, cap; } _AmpgBuf;

static inline void _ampg_buf_put(_AmpgBuf* b, const char* s, size_t n) {
    if (b->len + n + 1 > b->cap) {
        size_t cap = b->cap ? b->cap : 65536;
        while (b->len + n + 1 > cap) cap *= 2;
        char* nb = (char*) realloc(b->buf, cap);
        if (!nb) return;
        b->buf = nb; b->cap = cap;
    }
    memcpy(b->buf + b->len, s, n);
    b->len += n;
}

/* One field in COPY text format: \N for NULL, backslash escapes. */
static inline void _ampg_copy_field(_AmpgBuf* b, const char* v) {
    if (!v) { _ampg_buf_put(b, "\\N", 2); return; }
    for (const char* p = v; *p; p++) {
        switch (*p) {
            case '\\': _ampg_buf_put(b, "\\\\", 2); break;
            case '\t': _ampg_buf_put(b, "\\t", 2); break;
            case '\n': _ampg_buf_put(b, "\\n", 2); break;
            case '\r': _ampg_buf_put(b, "\\r", 2); break;
            default:   _ampg_buf_put(b, p, 1); break;
        }
    }
}

static inline int _ampg_copy_flush(PGconn* c, _AmpgBuf* b) {
    if (b->len == 0) return 1;
    int rc = PQputCopyData(c, b->buf, (int) b->len);
    b->len = 0;
    return rc == 1;
}

static inline i64 Amalgame_Database_PostgreSQL_CopyFrom(AmalgamePostgreSQL* db, code_string table,
                                                        AmalgameList* columns, AmalgameList* rows) {
    if (!db || !db->conn) { if (db) db->last_error = _ampg_err_dup("connection not open"); return -1; }
    char* tid = _ampg_ident(db, table, 1);
    if (!tid) return -1;
    /* COPY <table> (<cols>) FROM STDIN */
    _AmpgBuf sql = { NULL, 0, 0 };
    _ampg_buf_put(&sql, "COPY ", 5);
    _ampg_buf_put(&sql, tid, strlen(tid));
    int ncols = columns ? (int) AmalgameList_size(columns) : 0;
    if (ncols > 0) {
        _ampg_buf_put(&sql, " (", 2);
        for (int j = 0; j < ncols; j++) {
            char* cid = _ampg_ident(db, (const char*) AmalgameList_get(columns, j), 0);
            if (!cid) { free(sql.buf); return -1; }
            if (j > 0) _ampg_buf_put(&sql, ", ", 2);
            _ampg_buf_put(&sql, cid, strlen(cid));
        }
        _ampg_buf_put(&sql, ")", 1);
    }
    _ampg_buf_put(&sql, " FROM STDIN", 11);
    if (!sql.buf) { db->last_error = _ampg_err_dup("out of memory"); return -1; }
    sql.buf[sql.len] = '\0';
    int sent = PQsendQuery(db->conn, sql.buf);
    free(sql.buf);
    if (!sent) { db->last_error = _ampg_err_from_conn(db->conn); return -1; }
    PGresult* r = _ampg_collect(db->conn);
    if (!r) { db->last_error = _ampg_err_from_conn(db->conn); return -1; }
    if (PQresultStatus(r) != PGRES_COPY_IN) {
        db->last_error = _ampg_err_from_result(r);
        PQclear(r);
        while ((r = PQgetResult(db->conn)) != NULL) PQclear(r);
        return -1;
    }
    PQclear(r);
    _AmpgBuf data = { NULL, 0, 0 };
    int ok = 1;
    int nrows = rows ? (int) AmalgameList_size(rows) : 0;
    for (int i = 0; i < nrows && ok; i++) {
        AmalgameList* row = (AmalgameList*) AmalgameList_get(rows, i);
        int nf = row ? (int) AmalgameList_size(row) : 0;
        for (int j = 0; j < nf; j++) {
            if (j > 0) _ampg_buf_put(&data, "\t", 1);
            _ampg_copy_field(&data, (const char*) AmalgameList_get(row, j));
        }
        _ampg_buf_put(&data, "\n", 1);
        if (data.len >= 65536) ok = _ampg_copy_flush(db->conn, &data);
    }
    if (ok) ok = _ampg_copy_flush(db->conn, &data);
    free(data.buf);
    if (PQputCopyEnd(db->conn, ok ? NULL : "client error while sending COPY data") != 1) {
        db->last_error = _ampg_err_from_conn(db->conn);
        while ((r = PQgetResult(db->conn)) != NULL) PQclear(r);
        return -1;
    }
    r = _ampg_collect(db->conn);
    if (!r) { db->last_error = _ampg_err_from_conn(db->conn); return -1; }
    if (PQresultStatus(r) != PGRES_COMMAND_OK) {
        db->last_error = _ampg_err_from_result(r);
        PQclear(r);
        return -1;
    }
    const char* tuples = PQcmdTuples(r);
    i64 copied = (tuples && *tuples) ? (i64) strtoll(tuples, NULL, 10) : 0;
    PQclear(r);
    db->last_changes = copied;
    db->last_error = (char*) "";
    return copied;
}

/* ── Prepared statements ───────────────────────────────────────────
 *
 *   PostgreSQL.Prepare(db, "note_by_id", "SELECT ... WHERE id = $1")
 *   let rows = PostgreSQL.QueryPrepared(db, "note_by_id", params)
 *
 * or let the binding name and cache them per connection:
 *
 *   let rows = PostgreSQL.QueryCached(db, "SELECT ... WHERE id = $1", params)
 *   let rows = PostgreSQL.PoolQueryCached(pool, "SELECT ...", params)
 *
 * QueryCached prepares a statement the first time a connection runs
 * that SQL text and reuses it afterwards: the server parses and plans
 * it once per connection. The cache lives beside the connection (keyed
 * by its libpq handle); if the server no longer knows the statement
 * (DISCARD ALL / DEALLOCATE, a reconnect reusing the handle address)
 * it is prepared again, once, transparently.
 * ───────────────────────────────────────────────────────────────── */

static inline AmalgamePgRows* _ampg_rows_from(AmalgamePostgreSQL* db, AmalgamePgRows* rs, PGresult* r) {
    ExecStatusType st = PQresultStatus(r);
    if (st != PGRES_TUPLES_OK && st != PGRES_COMMAND_OK) {
        db->last_error = _ampg_err_from_result(r);
        rs->last_error = db->last_error;
        PQclear(r);
        return rs;
    }
    int nrows = PQntuples(r);
    int ncols = PQnfields(r);
    rs->nrows = nrows;
    rs->ncols = ncols;
    rs->names = (char**) GC_MALLOC((size_t)(ncols > 0 ? ncols : 1) * sizeof(char*));
    for (int j = 0; j < ncols; j++) rs->names[j] = _ampg_err_dup(PQfname(r, j));
    size_t cells = (size_t) nrows * (size_t) ncols;
    rs->values = (char**) GC_MALLOC((cells > 0 ? cells : 1) * sizeof(char*));
    for (int i = 0; i < nrows; i++) {
        for (int j = 0; j < ncols; j++) {
            char* cell = NULL;
            if (!PQgetisnull(r, i, j)) {
                int len = PQgetlength(r, i, j);
                cell = (char*) code_alloc((size_t) len + 1);
                if (len > 0) memcpy(cell, PQgetvalue(r, i, j), (size_t) len);
                cell[len] = '\0';
            }
            rs->values[(size_t) i * (size_t) ncols + (size_t) j] = cell;
        }
    }
    const char* tuples = PQcmdTuples(r);
    db->last_changes = (st == PGRES_TUPLES_OK) ? (i64) nrows
                     : ((tuples && *tuples) ? (i64) strtoll(tuples, NULL, 10) : 0);
    PQclear(r);
    db->last_error = (char*) "";
    return rs;
}

static inline code_bool Amalgame_Database_PostgreSQL_Prepare(AmalgamePostgreSQL* db, code_string name, code_string sql) {
    if (!db || !db->conn) { if (db) db->last_error = _ampg_err_dup("connection not open"); return 0; }
    if (!name || !sql) { db->last_error = _ampg_err_dup("null name or sql"); return 0; }
    if (!PQsendPrepare(db->conn, name, sql, 0, NULL)) { db->last_error = _ampg_err_from_conn(db->conn); return 0; }
    PGresult* r = _ampg_collect(db->conn);
    if (!r) { db->last_error = _ampg_err_from_conn(db->conn); return 0; }
    if (PQresultStatus(r) != PGRES_COMMAND_OK) {
        db->last_error = _ampg_err_from_result(r);
        PQclear(r);
        return 0;
    }
    PQclear(r);
    db->last_error = (char*) "";
    return 1;
}

/* Run prepared statement `name`; NULL when it could not be sent. */
static inline PGresult* _ampg_run_prepared(PGconn* c, const char* name, AmalgameList* params) {
    int n = params ? (int) AmalgameList_size(params) : 0;
    const char* stack[16];
    const char** values = _ampg_build_param_values(params, n, stack, 16);
    int sent = PQsendQueryPrepared(c, name, n, values, NULL, NULL, 0);
    if (values != stack) free((void*) values);
    if (!sent) return NULL;
    return _ampg_collect(c);
}

static inline AmalgamePgRows* Amalgame_Database_PostgreSQL_QueryPrepared(AmalgamePostgreSQL* db, code_string name, AmalgameList* params) {
    AmalgamePgRows* rs = _ampg_rows_alloc();
    if (!db || !db->conn) {
        if (db) db->last_error = _ampg_err_dup("connection not open");
        rs->last_error = _ampg_err_dup("connection not open");
        return rs;
    }
    if (!name) { db->last_error = _ampg_err_dup("null name"); rs->last_error = db->last_error; return rs; }
    PGresult* r = _ampg_run_prepared(db->conn, name, params);
    if (!r) { db->last_error = _ampg_err_from_conn(db->conn); rs->last_error = db->last_error; return rs; }
    return _ampg_rows_from(db, rs, r);
}

static inline code_bool Amalgame_Database_PostgreSQL_ExecPrepared(AmalgamePostgreSQL* db, code_string name, AmalgameList* params) {
    AmalgamePgRows* rs = Amalgame_Database_PostgreSQL_QueryPrepared(db, name, params);
    return (rs && rs->last_error && rs->last_error[0] == '\0') ? 1 : 0;
}

/* Statement cache: (libpq handle, SQL text) -> statement name. A small
 * chained hash table shared by every connection of the process; entries
 * are GC-allocated and the table is a GC root (static). */
typedef struct _AmpgStmt {
    PGconn*            conn;
    char*              sql;
    char*              name;
    struct _AmpgStmt*  next;
} _AmpgStmt;

#define AMPG_STMT_BUCKETS 1024
static _AmpgStmt*       _ampg_stmts[AMPG_STMT_BUCKETS];
static long             _ampg_stmt_seq = 0;
static pthread_mutex_t  _ampg_stmt_mu = PTHREAD_MUTEX_INITIALIZER;

static inline size_t _ampg_stmt_hash(PGconn* c, const char* sql) {
    size_t h = (size_t) c * 2654435761u;
    for (const char* p = sql; *p; p++) h = h * 31 + (unsigned char) *p;
    return h % AMPG_STMT_BUCKETS;
}

static inline _AmpgStmt* _ampg_stmt_find(PGconn* c, const char* sql) {
    _AmpgStmt* s = _ampg_stmts[_ampg_stmt_hash(c, sql)];
    for (; s; s = s->next) if (s->conn == c && strcmp(s->sql, sql) == 0) return s;
    return NULL;
}

static inline int _ampg_is_missing_stmt(PGresult* r) {
    const char* code = r ? PQresultErrorField(r, PG_DIAG_SQLSTATE) : NULL;
    return code && strcmp(code, "26000") == 0;   /* invalid_sql_statement_name */
}

static inline AmalgamePgRows* Amalgame_Database_PostgreSQL_QueryCached(AmalgamePostgreSQL* db, code_string sql, AmalgameList* params) {
    AmalgamePgRows* rs = _ampg_rows_alloc();
    if (!db || !db->conn) {
        if (db) db->last_error = _ampg_err_dup("connection not open");
        rs->last_error = _ampg_err_dup("connection not open");
        return rs;
    }
    if (!sql) { db->last_error = _ampg_err_dup("null sql"); rs->last_error = db->last_error; return rs; }
    for (int attempt = 0; attempt < 2; attempt++) {
        pthread_mutex_lock(&_ampg_stmt_mu);
        _AmpgStmt* s = _ampg_stmt_find(db->conn, sql);
        pthread_mutex_unlock(&_ampg_stmt_mu);
        if (!s) {
            char name[32];
            pthread_mutex_lock(&_ampg_stmt_mu);
            long seq = ++_ampg_stmt_seq;
            pthread_mutex_unlock(&_ampg_stmt_mu);
            snprintf(name, sizeof name, "_ampg_s%ld", seq);
            if (!Amalgame_Database_PostgreSQL_Prepare(db, name, sql)) { rs->last_error = db->last_error; return rs; }
            s = (_AmpgStmt*) GC_MALLOC(sizeof(_AmpgStmt));
            s->conn = db->conn;
            s->sql  = _ampg_err_dup(sql);
            s->name = _ampg_err_dup(name);
            pthread_mutex_lock(&_ampg_stmt_mu);
            size_t h = _ampg_stmt_hash(db->conn, sql);
            s->next = _ampg_stmts[h];
            _ampg_stmts[h] = s;
            pthread_mutex_unlock(&_ampg_stmt_mu);
        }
        PGresult* r = _ampg_run_prepared(db->conn, s->name, params);
        if (!r) { db->last_error = _ampg_err_from_conn(db->conn); rs->last_error = db->last_error; return rs; }
        if (attempt == 0 && PQresultStatus(r) == PGRES_FATAL_ERROR && _ampg_is_missing_stmt(r)) {
            /* The server forgot it: drop the entry and prepare again. */
            PQclear(r);
            pthread_mutex_lock(&_ampg_stmt_mu);
            size_t h = _ampg_stmt_hash(db->conn, sql);
            _AmpgStmt** pp = &_ampg_stmts[h];
            while (*pp) { if (*pp == s) { *pp = s->next; break; } pp = &(*pp)->next; }
            pthread_mutex_unlock(&_ampg_stmt_mu);
            continue;
        }
        return _ampg_rows_from(db, rs, r);
    }
    rs->last_error = db->last_error;
    return rs;
}

/* QueryCached on a pooled connection: Acquire, QueryCached, Release. */
static inline AmalgamePgRows* Amalgame_Database_PostgreSQL_PoolQueryCached(
        AmalgamePgPool* p, code_string sql, AmalgameList* params) {
    AmalgamePostgreSQL* db = Amalgame_Database_PostgreSQL_Acquire(p);
    AmalgamePgRows* rs = Amalgame_Database_PostgreSQL_QueryCached(db, sql, params);
    Amalgame_Database_PostgreSQL_Release(p, db);
    return rs;
}

/* ═════════════════════════════════════════════════════════════════
 * AMM phase 9 prototype (branch feature/amm-proto, not released):
 * region variants of Query / PoolQuery for `@amm` code (amc
 * docs/memory-management/amm-phase9.md).
 *
 * Query__amm(r, ...) is Query with the result set (struct, column
 * names, cells) allocated in region r instead of the GC; with r == NULL
 * it allocates on the GC like Query. What it promises, checked by hand
 * against the code below (the summary amc would read from an annotation):
 *   - params and sql are borrowed: read during the call (libpq copies
 *     them into its output buffer), never kept;
 *   - the result is fresh: nothing else points to it, it may live in r;
 *   - nothing of r is stored elsewhere: the error strings kept in the
 *     connection (db->last_error, which outlives the request) stay on
 *     the GC; the result set points to them (region -> GC is allowed).
 * The accessors (RowCount, GetString, GetInt, RowsError, ...) work on a
 * region result unchanged; GetString returns a cell of the result (it
 * lives as long as the result). Additive: nothing above changes.
 * Opt out: -DAMALGAME_PG_NO_AMM.
 * ═════════════════════════════════════════════════════════════════ */
#if !defined(AMALGAME_PG_NO_AMM) && !defined(AMALGAME_PG_AMM) && defined(__has_include)
#  if __has_include("amc_region.h")
#    include "amc_region.h"
#    define AMALGAME_PG_AMM 1
#  endif
#endif

#ifdef AMALGAME_PG_AMM
static inline AmalgamePgRows* Amalgame_Database_PostgreSQL_Query__amm(
        AmcRegion* reg, AmalgamePostgreSQL* db, code_string sql, AmalgameList* params)
{
    AmalgamePgRows* rs = (AmalgamePgRows*) amc_region_alloc_opt(reg, sizeof(AmalgamePgRows));
    rs->nrows = 0;
    rs->ncols = 0;
    rs->values = NULL;
    rs->names = NULL;
    rs->last_error = (char*) "";
    if (!db || !db->conn) {
        if (db) db->last_error = _ampg_err_dup("connection not open");
        rs->last_error = _ampg_err_dup("connection not open");
        return rs;
    }
    if (!sql) {
        db->last_error = _ampg_err_dup("null sql");
        rs->last_error = db->last_error;
        return rs;
    }
    int n = params ? (int) AmalgameList_size(params) : 0;
    const char* stack[16];
    const char** values = _ampg_build_param_values(params, n, stack, 16);
    PGresult* r = _ampg_run(db->conn, sql, n, values);
    if (values != stack) free((void*) values);
    if (!r) {
        db->last_error = _ampg_err_from_conn(db->conn);
        rs->last_error = db->last_error;
        return rs;
    }
    ExecStatusType st = PQresultStatus(r);
    if (st != PGRES_TUPLES_OK && st != PGRES_COMMAND_OK) {
        db->last_error = _ampg_err_from_result(r);
        rs->last_error = db->last_error;
        PQclear(r);
        return rs;
    }
    int nrows = PQntuples(r);
    int ncols = PQnfields(r);
    rs->nrows = nrows;
    rs->ncols = ncols;
    rs->names = (char**) amc_region_alloc_opt(reg, (size_t)(ncols > 0 ? ncols : 1) * sizeof(char*));
    for (int j = 0; j < ncols; j++) {
        const char* nm = PQfname(r, j);
        size_t ln = nm ? strlen(nm) : 0;
        char* d = (char*) amc_region_alloc_opt(reg, ln + 1);
        if (ln > 0) memcpy(d, nm, ln);
        d[ln] = '\0';
        rs->names[j] = d;
    }
    size_t cells = (size_t) nrows * (size_t) ncols;
    rs->values = (char**) amc_region_alloc_opt(reg, (cells > 0 ? cells : 1) * sizeof(char*));
    for (int i = 0; i < nrows; i++) {
        for (int j = 0; j < ncols; j++) {
            char* cell = NULL;
            if (!PQgetisnull(r, i, j)) {
                int len = PQgetlength(r, i, j);
                cell = (char*) amc_region_alloc_opt(reg, (size_t) len + 1);
                if (len > 0) memcpy(cell, PQgetvalue(r, i, j), (size_t) len);
                cell[len] = '\0';
            }
            rs->values[(size_t) i * (size_t) ncols + (size_t) j] = cell;
        }
    }
    const char* tuples = PQcmdTuples(r);
    db->last_changes = (st == PGRES_TUPLES_OK) ? (i64) nrows
                     : ((tuples && *tuples) ? (i64) strtoll(tuples, NULL, 10) : 0);
    PQclear(r);
    db->last_error = (char*) "";
    return rs;
}

/* PoolQuery with the result set in region r (see Query__amm). */
static inline AmalgamePgRows* Amalgame_Database_PostgreSQL_PoolQuery__amm(
        AmcRegion* reg, AmalgamePgPool* p, code_string sql, AmalgameList* params) {
    AmalgamePostgreSQL* db = Amalgame_Database_PostgreSQL_Acquire(p);
    AmalgamePgRows* rs = Amalgame_Database_PostgreSQL_Query__amm(reg, db, sql, params);
    Amalgame_Database_PostgreSQL_Release(p, db);
    return rs;
}
#endif /* AMALGAME_PG_AMM */

#endif /* AMALGAME_DATABASE_POSTGRESQL_H */
