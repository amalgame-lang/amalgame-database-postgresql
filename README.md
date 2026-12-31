# amalgame-database-postgresql

PostgreSQL binding for [Amalgame](https://github.com/amalgame-lang/Amalgame).
Dynamic-linked to the system libpq — **first amalgame-lang
package to exercise the dynamic-link pattern**. Nothing is
vendored; the user binary links against the OS-provided
`libpq.so` / `libpq.dylib` / `libpq.dll`.

## Why dynamic-link instead of vendor (like SQLite / DuckDB)

| Trade-off | Vendor | Dynamic-link |
|---|---|---|
| Install steps for end user | None | 1 system command |
| Binary size | +600 KB (libpq is heavy) | minimal |
| Tracks server protocol version | No (snapshot drifts) | Yes (matches OS libpq) |
| Bootstrap from a clean OS | Yes | Needs libpq-dev |
| Single binary deploy | Yes | Needs libpq runtime on target |

libpq is universally packaged so the install cost is one command;
deploying a Postgres-using app already assumes the server is
reachable, so libpq presence on the deploy host is also a given.

## Prerequisites

Install the libpq development package on your build machine:

| OS / distro | Command |
|---|---|
| Debian / Ubuntu | `sudo apt install libpq-dev` |
| Fedora / RHEL / Rocky | `sudo dnf install libpq-devel` |
| Arch / Manjaro | `sudo pacman -S postgresql-libs` |
| Alpine | `apk add libpq-dev` |
| macOS (Homebrew) | `brew install libpq` (may need `brew link --force libpq`) |
| Windows (MSYS2) | `pacman -S mingw-w64-x86_64-postgresql` |
| Windows (vanilla) | install PostgreSQL from postgresql.org |

On the **deploy** machine you need the runtime variant: `libpq5`
on Debian/Ubuntu, `libpq` on Fedora, etc. Usually pulled in as a
dependency of the Postgres server itself, or you can install just
the client.

## Install

```bash
amc package add postgresql                                                # via index
amc package add github.com/amalgame-lang/amalgame-database-postgresql@v0.2.0
```

Requires **amc 0.8.40+** (for `returns_generic` on `QueryAll`).

## Surface

```amalgame
import Amalgame.Database.PostgreSQL

let db = PostgreSQL.Open("host=localhost dbname=mydb user=app password=s3cret")
if (!PostgreSQL.IsOpen(db)) {
    Console.WriteLine("connect failed: " + PostgreSQL.LastError(db))
    return
}

PostgreSQL.Exec(db, "CREATE TABLE IF NOT EXISTS notes (id SERIAL, body TEXT)")
PostgreSQL.Exec(db, "INSERT INTO notes (body) VALUES ('hello postgres')")
Console.WriteLine("inserted " + String_FromInt(PostgreSQL.Changes(db)) + " row")

// Since v0.2.0 the manifest declares `returns_generic =
// "List<List<string>>"` on QueryAll, so amc infers every cell as
// `string` without any explicit annotations on `row` / `Get(j)`.
let rows = PostgreSQL.QueryAll(db, "SELECT id, body FROM notes ORDER BY id")
for row in rows {
    Console.WriteLine(row.Get(0) + ": " + row.Get(1))
}

PostgreSQL.Close(db)
```

### Method surface

| Method | Returns | Notes |
|---|---|---|
| `PostgreSQL.Open(connStr)` | `AmalgamePostgreSQL*` | libpq keyword=value or `postgresql://` URI |
| `PostgreSQL.Close(db)` | `void` | Idempotent; GC also frees the conn |
| `PostgreSQL.IsOpen(db)` | `bool` | Live connection check |
| `PostgreSQL.LastError(db)` | `string` | Empty on success; libpq's trailing `\n` stripped |
| `PostgreSQL.Exec(db, sql)` | `bool` | DDL / INSERT / UPDATE / DELETE; updates Changes() |
| `PostgreSQL.QueryAll(db, sql)` | `List<List<string>>` | SELECT all rows × cols (text mode) |
| `PostgreSQL.Changes(db)` | `int` | Rows affected by last Exec / row count of last QueryAll |
| `PostgreSQL.ServerVersion(db)` | `string` | "16.2", "14.10", … |
| `PostgreSQL.ExecBind(db, sql, params)` | `bool` | `$1`/`$2`/… placeholders via PQexecParams (v0.3+) |
| `PostgreSQL.QueryBindAll(db, sql, params)` | `List<List<string>>` | Parameterised SELECT (v0.3+) |
| `PostgreSQL.Begin(db)` | `bool` | Start transaction (v0.3+) |
| `PostgreSQL.Commit(db)` | `bool` | Commit transaction (v0.3+) |
| `PostgreSQL.Rollback(db)` | `bool` | Roll back transaction (v0.3+) |
| `PostgreSQL.Query(db, sql, params)` | `PgRows` | Parameterised statement, typed result set (v0.4+) |
| `PostgreSQL.RowCount(rows)` / `ColumnCount(rows)` | `int` | Result shape (v0.4+) |
| `PostgreSQL.ColumnName(rows, col)` / `ColumnIndex(rows, name)` | `string` / `int` | Column names; `ColumnIndex` gives -1 for an unknown name (v0.4+) |
| `PostgreSQL.IsNull(rows, row, col)` | `bool` | SQL NULL, distinct from `''` (v0.4+) |
| `PostgreSQL.GetString(rows, row, col)` | `string` | Cell text; `""` for NULL (v0.4+) |
| `PostgreSQL.GetInt(rows, row, col)` | `int` | 64-bit integer (v0.4+) |
| `PostgreSQL.GetFloat(rows, row, col)` | `float` | Double precision (v0.4+) |
| `PostgreSQL.GetBool(rows, row, col)` | `bool` | `t`/`f`, `true`/`false`, `1`/`0` (v0.4+) |
| `PostgreSQL.RowsError(rows)` | `string` | Query error, or the last accessor error (v0.4+) |

### Parameter binding (v0.3+)

```amalgame
let params: List<string> = new List<string>()
params.Add("Alice")
params.Add("30")
PostgreSQL.ExecBind(db, "INSERT INTO users (name, age) VALUES ($1, $2)", params)
```

**Important — placeholders are `$1`, `$2`, … (NOT `?`)**. This
matches libpq's native convention. The Amalgame binding side stays
identical to the SQLite/DuckDB siblings — element 0 of the list
maps to `$1`, element 1 to `$2`, etc. Every value goes through
`PQexecParams` in text mode; PostgreSQL converts to the destination
column type per its standard coercion rules.

### Connection string

libpq accepts two equivalent forms:

```
"host=localhost port=5432 dbname=mydb user=app password=s3cret"
"postgresql://app:s3cret@localhost:5432/mydb"
"postgresql:///mydb"                            # Unix socket, peer auth
"host=/var/run/postgresql dbname=mydb"          # explicit Unix socket
```

Sensitive credentials should come from env vars (`PGHOST`,
`PGUSER`, `PGPASSWORD`, …) — libpq reads them automatically when
the conn string omits the matching keyword. See
[libpq's environment variables](https://www.postgresql.org/docs/current/libpq-envars.html).

### Typed result sets (v0.4+)

```amalgame
let params: List<string> = new List<string>()
params.Add("18")
let rows = PostgreSQL.Query(db,
    "SELECT id, name, score, active FROM users WHERE age >= $1 ORDER BY id", params)
if (String_Length(PostgreSQL.RowsError(rows)) > 0) {
    Console.WriteLine("query failed: " + PostgreSQL.RowsError(rows))
    return
}
let nameCol: int = PostgreSQL.ColumnIndex(rows, "name")
for i in 0..PostgreSQL.RowCount(rows) {
    let id: int       = PostgreSQL.GetInt(rows, i, 0)
    let name: string  = if (PostgreSQL.IsNull(rows, i, nameCol)) { "(none)" } else { PostgreSQL.GetString(rows, i, nameCol) }
    let score: float  = PostgreSQL.GetFloat(rows, i, 2)
    let active: bool  = PostgreSQL.GetBool(rows, i, 3)
}
```

`Query` takes the same `$1`, `$2` parameters as `ExecBind` (pass an
empty list when there are none) and also works for
`INSERT … RETURNING`. It copies the result once; the accessors then
parse cells on demand.

Accessors never crash. A NULL cell, an out-of-range index or a
cell that does not parse returns the zero value (`0`, `0.0`,
`false`, `""`); the last two also set `RowsError(rows)`. Use
`IsNull` to tell a SQL NULL from a real `0` or `''`.

## Data model

`QueryAll` and `QueryBindAll` stringify every cell via `PQgetvalue`
(libpq's text mode), and NULL cells materialise as the empty
string. Use `Query` (v0.4+) when NULL must stay distinct from `''`
or when you want numbers and booleans.

## Non-blocking queries and connection pool (v0.5+)

Every query is sent with `PQsendQuery` / `PQsendQueryParams` and the
answer is awaited on the connection socket. Inside an
[amalgame-async](https://github.com/amalgame-lang/amalgame-async) fiber,
which is where Mosaic's `ServeAsync` / `ServeAsyncWorkers` run handlers,
the fiber parks and the process keeps serving other requests. Anywhere
else the thread waits, as before. Nothing changes in the API.

One connection still runs one query at a time. To run several at once,
use a pool:

```amalgame
let pool = PostgreSQL.OpenPool("", 10)       // PG* env vars, up to 10 connections

// One statement: acquire, query, release.
let rows = PostgreSQL.PoolQuery(pool, "SELECT body FROM notes WHERE id = $1", params)

// Several statements on the same connection (a transaction):
let db = PostgreSQL.Acquire(pool)
defer PostgreSQL.Release(pool, db)
PostgreSQL.Begin(db)
// ... Query / ExecBind ...
PostgreSQL.Commit(db)
```

| Method | Returns | Notes |
|---|---|---|
| `PostgreSQL.OpenPool(connStr, size)` | `AmalgamePgPool*` | Opens nothing yet; connections open on demand, up to `size` |
| `PostgreSQL.Acquire(pool)` | `AmalgamePostgreSQL*` | A free connection; waits while all are busy. Closed handle + `PoolError` if the server is unreachable |
| `PostgreSQL.Release(pool, db)` | `void` | Always call it (`defer`). Rolls back a transaction left open; drops a broken connection |
| `PostgreSQL.PoolQuery(pool, sql, params)` | `AmalgamePgRows*` | Acquire + `Query` + Release |
| `PostgreSQL.PoolError(pool)` | `string` | Last connection error, or `""` |
| `PostgreSQL.PoolOpened(pool)` | `int` | Connections open (idle + in use) |

When all connections are busy, a fiber waiting in `Acquire` parks in a
FIFO queue and `Release` hands its connection straight to the longest
waiter (v0.5.1; v0.5.0 polled every millisecond, which cost latency:
p99 115 ms → 16 ms on the reference app). Outside a fiber, a thread
retries every millisecond.

Connections open lazily, so a pool created before
`ServeAsyncWorkers` forks holds none: each worker process opens its own.
Never fork with an open connection; two processes must not share one.

On the Mosaic reference app (one indexed read or one INSERT per request,
`wrk -c128`), moving from one blocking connection to a 10-connection pool
took one process from 6 600 to 12 400 reads/s and from 890 to 4 300
writes/s.

Fibers park only on Linux (epoll). On macOS and Windows queries block
the calling thread, as before.

## LISTEN / NOTIFY, COPY and prepared statements (v0.6+)

### LISTEN / NOTIFY

```amalgame
let events = PostgreSQL.Open("")            // a dedicated connection, not a pooled one
PostgreSQL.Listen(events, "note_events")
while (true) {
    let n = PostgreSQL.WaitNotification(events, 1000)   // ms; -1 = no limit
    if (PostgreSQL.NotificationReceived(n)) {
        Console.WriteLine(PostgreSQL.NotificationChannel(n) + ": " + PostgreSQL.NotificationPayload(n))
    }
}

// From any connection, pooled ones included:
PostgreSQL.Notify(db, "note_events", "note 42 changed")
```

| Method | Returns | Notes |
|---|---|---|
| `PostgreSQL.Listen(db, channel)` | `bool` | The channel name is quoted: any text is allowed, dots and case included |
| `PostgreSQL.Unlisten(db, channel)` | `bool` | `"*"` stops every channel |
| `PostgreSQL.Notify(db, channel, payload)` | `bool` | `pg_notify(channel, payload)`, sent with bound parameters |
| `PostgreSQL.WaitNotification(db, timeoutMs)` | `AmalgamePgNotification*` | Never null. `0` only returns what has already arrived |
| `PostgreSQL.NotificationReceived(n)` | `bool` | `false` on timeout or error (see `LastError(db)`) |
| `PostgreSQL.NotificationChannel(n)` / `NotificationPayload(n)` | `string` | |
| `PostgreSQL.NotificationPid(n)` | `int` | Backend process that sent it |

Inside an amalgame-async fiber, `WaitNotification` parks the fiber on the
connection socket, so one fiber can wait for events while the others
serve requests. Elsewhere the thread waits. Notifications that arrive
while the listening connection runs a query are kept and returned
first. NOTIFY is transactional: a notification sent inside a
transaction is delivered at `COMMIT`. Keep the listening connection out
of a pool: `Release` would hand it to another caller.

### COPY FROM STDIN (bulk load)

```amalgame
let cols: List<string> = new List<string>()
cols.Add("user_id")
cols.Add("title")
let rows: List<List<string>> = new List<List<string>>()
// ... one List<string> per row, one string per column ...
let n: int = PostgreSQL.CopyFrom(db, "notes", cols, rows)   // rows copied, or -1
```

`CopyFrom` sends the rows with the COPY protocol in text format, in
64 KB chunks: one round trip for the whole set instead of one `INSERT`
per row. Values are escaped (tabs, newlines, backslashes), so any
string arrives as written; a null element is SQL `NULL`. The table
name may be `schema.table`. Table and column names are quoted as
identifiers, so they are case-sensitive. On error the result is `-1`,
`LastError(db)` says why, and the server keeps none of the rows.

### Prepared statements

```amalgame
// By name:
PostgreSQL.Prepare(db, "note_by_id", "SELECT title FROM notes WHERE id = $1")
let rows = PostgreSQL.QueryPrepared(db, "note_by_id", params)

// Or let the binding prepare once per connection and reuse:
let rows = PostgreSQL.QueryCached(db, "SELECT title FROM notes WHERE id = $1", params)
let rows = PostgreSQL.PoolQueryCached(pool, "SELECT title FROM notes WHERE id = $1", params)
```

| Method | Returns | Notes |
|---|---|---|
| `PostgreSQL.Prepare(db, name, sql)` | `bool` | `PQprepare`: parsed and planned once on that connection |
| `PostgreSQL.QueryPrepared(db, name, params)` | `AmalgamePgRows*` | Same result and error model as `Query` |
| `PostgreSQL.ExecPrepared(db, name, params)` | `bool` | For statements without rows; `Changes(db)` is set |
| `PostgreSQL.QueryCached(db, sql, params)` | `AmalgamePgRows*` | Prepares the SQL text the first time this connection runs it, then reuses it |
| `PostgreSQL.PoolQueryCached(pool, sql, params)` | `AmalgamePgRows*` | Acquire + `QueryCached` + Release |

A prepared statement belongs to one connection. `QueryCached` keeps
track of which connection has prepared which SQL text. If the server
no longer knows a statement (`DISCARD ALL`, `DEALLOCATE`), it prepares
it again once, without the caller noticing. Use it for statements that
run often with different parameters. SQL built by string concatenation
would fill the cache with one entry per variant.

## Not yet supported

- Binary-format results (`bytea`, timestamps as native types)
- COPY-protocol bulk export (`COPY ... TO STDOUT`)
- Cursor-based streaming for large result sets
- SSL/TLS-specific controls (libpq already handles TLS via the
  conn string automatically — `sslmode=require` etc.)

## Threading

`AmalgamePostgreSQL*` is single-owner. Concurrent `Exec` /
`QueryAll` calls against the same handle from different threads
or fibers will interleave wire bytes — libpq is **not** internally
thread-safe for shared connections. Use a pool (`Acquire` never hands
one connection to two callers) or distinct handles per thread. The
pool itself is thread-safe.

## Tests

```bash
./tests/run_tests.sh /path/to/amc
```

The runner gates on **two** things:
1. libpq-dev is installed (header probe via `__has_include`)
2. A PostgreSQL server is reachable on `127.0.0.1:5432`

If either is missing, every case SKIPs cleanly. Start a server
locally with:

```bash
docker run --rm -p 5432:5432 \
  -e POSTGRES_PASSWORD=test -e POSTGRES_DB=amctest \
  postgres:16-alpine
```

then export `PGHOST=127.0.0.1 PGUSER=postgres PGPASSWORD=test PGDATABASE=amctest`
before running the suite.

## Licence

Apache-2.0 — see [`LICENSE`](LICENSE) and [`NOTICE.md`](NOTICE.md).
PostgreSQL itself is under the PostgreSQL Licence (BSD-style),
compatible with Apache-2.0 redistribution.
