# sql.duckdb

Run analytics inside a Blood program with [DuckDB](https://duckdb.org). This package is a DuckDB adapter for [`sql`](../README.md), so `sql"..."` queries, `@derive(sql.Row)` structs, transactions and migrations work on DuckDB files, in-memory databases and Parquet files.

> [!WARNING]
> Blood is early pre-alpha and this adapter is new. It is tested with DuckDB v2.0.1 and Blood v0.0.28 on Linux x86-64 only. Pin your versions.

[Advantages](#advantages) · [Quick start](#quick-start) · [Usage](#usage) · [Options](#layers-and-options) · [Values](#values) · [Differences](#differences-from-the-other-adapters) · [How it works](#how-it-works) · [Troubleshooting](#troubleshooting) · [Test](#test)

## Advantages

### Over the SQLite and PostgreSQL adapters

- **Built for analytics.** DuckDB stores data by column and spreads a query over your cores, which suits totals, joins and reports over many rows.
- **No server.** The database runs inside your program and lives in one file, or in memory.
- **Reads files directly.** Query Parquet, CSV and JSON files without importing them first.

| | `sql.duckdb` | `sql.sqlite` | `sql.pg` |
|---|---|---|---|
| Best at | Reports over many rows | Many small reads and writes | Many users writing at once |
| Runs as | Part of your program | Part of your program | A separate server |
| Queries Parquet directly | Yes | No | Not without extensions |
| Native library | `libduckdb` | None, it's written in Blood | None |
| Nested transactions | No | Yes | Yes |

### Over DuckDB from another language

- **Values stay out of the SQL text.** `$name` inside `sql"..."` is sent as a bound parameter, and rows decode into your structs.
- **Database access is visible.** A function that uses the database says `needs { sql.Db }`, so a test can give it an in-memory one.
- **Your own code is compiled**, with no garbage collector.
- **Failed transactions can't pass as saved.** DuckDB answers `COMMIT` with success after an ignored error, although it saves nothing. This adapter returns an error.

The queries run in the same DuckDB engine, so don't expect them to be faster than from Python or Rust. No benchmarks have been run.

### When to choose something else

- **An app that mostly reads and writes single rows:** `sql.sqlite` or `sql.pg`.
- **Exploring data, or a production pipeline today:** DuckDB from Python or Rust, whose libraries are mature.

You can also combine them: keep app data in SQLite and run reports in DuckDB, with the same `sql` functions.

## Quick start

1. **Get the library.** Download `libduckdb` for your platform from [DuckDB's releases](https://github.com/duckdb/duckdb/releases), or use a package manager. `duckdb.h` is already bundled.
2. **Tell the build where it is:**

   ```sh
   export LIBRARY_PATH=/path/to/libduckdb
   export LD_LIBRARY_PATH=/path/to/libduckdb   # DYLD_LIBRARY_PATH on macOS
   ```

3. **Add the packages** to `package.blood`. `allow_ffi` permits the native code. Inside this repository, leave out `source`. From another project, use a fork that has this package, with the same full commit SHA in both lines:

   ```blood
   deps: [
       Dep { name: "sql", source: .Git { url: "https://github.com/geertjanw/blood.git", rev: "FULL_COMMIT_SHA", path: "pkg/sql" }, caps: [.Clock] },
       Dep { name: "sql.duckdb", source: .Git { url: "https://github.com/geertjanw/blood.git", rev: "FULL_COMMIT_SHA", path: "pkg/sql/duckdb" }, allow_ffi: true, caps: [.Clock, .Fs, .Net] },
   ]
   ```

   Then run `blood pkg lock`.
4. **Write a program.** `main` provides `sql.duckdb.Sys` and one layer; everything else only needs `sql.Db`:

   ```blood
   namespace app

   @derive(sql.Row)
   pub struct Sale {
       pub area: str,
       pub total: f64,
   }

   pub fn top_areas(min: f64) -> Vec<Sale> needs { sql.Db } fails { sql.Error } {
       sql"SELECT area, sum(amount) AS total FROM sales GROUP BY area HAVING sum(amount) >= $min ORDER BY total DESC".query_as<Sale>()?
   }

   pub fn main() needs { std.sys.Stdio } fails { sql.Error, std.sys.IoError } {
       provide { sql.duckdb.Sys, sql.duckdb.Memory } {
           sql.exec_script("CREATE TABLE sales(area TEXT, amount DOUBLE); INSERT INTO sales VALUES ('north', 120), ('south', 80), ('north', 45.5), ('east', 10)")?
           for s in top_areas(50.0)? {
               std.sys.Stdio.write_out("${s.area}: ${s.total}\n")?
           }
       }
   }
   ```

   `blood run app.main` prints `north: 165.5` and `south: 80.0`.

## Usage

These examples run inside `provide { sql.duckdb.Sys, sql.duckdb.Memory } { ... }`, with the `sales` table and `Sale` struct from above.

### Read and write rows

```blood
let area = "west"
let added = sql"INSERT INTO sales VALUES ($area, ${30.0f64})".exec()?
let total = sql"SELECT sum(amount) FROM sales WHERE area = $area".scalar<f64>()?
```

### Query and write Parquet

```blood
sql.exec_script("COPY sales TO 'sales.parquet' (FORMAT parquet)")?
let path = "sales.parquet"
let rows = sql"SELECT area, sum(amount) AS total FROM read_parquet($path) GROUP BY area".query_as<Sale>()?
```

`COPY` takes a fixed file name, so never build that text from user input.

### Use a database file

```blood
provide { sql.duckdb.Sys, sql.duckdb.Open("shop.duckdb", threads: 4, memory_limit: "2GB") } {
    sql.exec_script("CREATE TABLE IF NOT EXISTS sales(area TEXT, amount DOUBLE)")?
}
```

### Use a transaction

It commits when the block returns and rolls back when it fails. `tx_retry` runs it again if another writer got there first:

```blood
sql.tx_retry(3, |mut t: sql.Tx| -> Result<i64, sql.Error> {
    try t.exec(sql"UPDATE sales SET amount = amount * 2 WHERE area = ${"north"}")
})?
```

### Migrate the schema

```blood
let steps: Vec<sql.Migration> = [
    sql.Migration { version: 1, name: "create_notes", up: "CREATE TABLE notes(id BIGINT PRIMARY KEY, body TEXT NOT NULL)" },
]
let applied = sql.migrate(steps.view_of())?
```

### Test without a file

Functions that only need `sql.Db` don't change. Give them a fresh database in the test:

```blood
test "small areas are left out" {
    provide { sql.duckdb.Sys, sql.duckdb.Memory } {
        sql.exec_script("CREATE TABLE sales(area TEXT, amount DOUBLE); INSERT INTO sales VALUES ('a', 5), ('b', 50)")?
        assert top_areas(10.0)?.len() == 1
    }
}
```

### See why a query failed

`sql.Error` says what kind of failure it was, but has no text. Ask for DuckDB's own message:

```blood
sql"SELECT nope FROM sales".exec() catch { e => {
    std.sys.Stdio.eprintln(sql.duckdb.Duckdb.last_error_message() ?? "no message")
    fail e
} }
```

Tasks share the message, and it can quote values from your data.

| `sql.Error` | Typical cause |
|---|---|
| `Usage` | Unknown table or column, wrong number of values, unsupported column type |
| `Syntax { at }` | Invalid SQL. `at` is the byte offset, or `0` if unknown |
| `UniqueViolation`, `ForeignKeyViolation`, `Constraint` | The data breaks a rule on the table |
| `Busy` | Another transaction changed the same rows, or another process has the file open |
| `Transaction` | The transaction has ended, or an earlier error aborted it |
| `Decode` | A value doesn't fit the type you asked for |
| `Connection` | The file can't be opened |

## Layers and options

| Layer | Database |
|---|---|
| `Open(path, options)` | A file, created if it's missing |
| `Memory` | A fresh in-memory database |
| `MemoryWith(options)` | In-memory, with options |

| Option | Default | Effect |
|---|---|---|
| `read_only` | `false` | Opens an existing file for reading, so several processes can share it |
| `threads` | `0` | Worker threads; `0` is one for each core |
| `memory_limit` | `""` | Such as `"4GB"`; empty is 80% of RAM |
| `external_access` | `true` | Lets SQL reach other files and URLs, such as `read_parquet` and `COPY`. Turn it off before running SQL you don't trust |
| `autoinstall_extensions` | `false` | Lets DuckDB download extensions that a query needs. `INSTALL` works either way |

## Values

| DuckDB | `sql.Val` |
|---|---|
| `BOOLEAN` | `Bool` |
| Integers up to 64 bits, and wider ones that fit in `i64` (such as `sum` of a `BIGINT`) | `Int` |
| Wider integers that don't fit in `i64` | `Text`, exact |
| `FLOAT`, `DOUBLE` | `Real` |
| `VARCHAR`, `JSON`, `ENUM` | `Text` |
| `BLOB` | `Bytes` |
| `DECIMAL`, `UUID`, `INTERVAL`, dates and times | `Text`, as DuckDB prints them. `TIMESTAMPTZ` is always in UTC |
| Lists, structs, maps, unions, `BIT`, `BIGNUM`, `GEOMETRY`, `VARIANT` | Fails with `Usage` before the statement runs. Cast to `VARCHAR` or `JSON` |

`avg` returns `DOUBLE`, but `sum` of a `DECIMAL` is a `DECIMAL`, so read it as `str` or cast it to `DOUBLE`.

## Differences from the other adapters

- **No nested transactions.** DuckDB has no savepoints, so a nested `sql.tx` inside `sql.InTx` fails with `Usage`. The outer transaction carries on.
- **Writers don't wait.** Two transactions that change the same row don't queue: one fails with `Busy`. Use `sql.tx_retry`. `sql.tx_write` starts an ordinary transaction, and `TxMode.Exclusive` fails with `Usage`.
- **An error ends the transaction.** After most failed statements, nothing else in that transaction works. If your code ignores the error, the commit fails with `Transaction`. DuckDB itself reports success there and saves nothing.
- **One writing process.** While one process has a file open for writing, others fail with `Busy`, even to read.
- **No auto-increment.** `INTEGER PRIMARY KEY` doesn't fill itself in. Use `CREATE SEQUENCE` with `DEFAULT nextval('...')`.
- **Calls block their thread** until DuckDB answers, and a running query can't be cancelled.
- **Statements aren't cached.** Each run prepares the SQL again. For large loads, use `COPY` or `INSERT ... SELECT FROM read_parquet(...)` rather than many single inserts.
- **Results are read whole** into memory before you get them.
- **Session state isn't pinned.** Outside a transaction, statements may use different connections, so don't count on `SET` or `CREATE TEMP TABLE` when several tasks share the layer.

DuckDB reads files and the network itself. A mocked or denied `std.sys.Fs` or `std.sys.Net` doesn't restrict it.

## How it works

| File | Role |
|---|---|
| `layer.blood` | The public layers and options |
| `convert.blood` | Turns values, rows and errors into their `sql` types |
| `sys.blood` | Declares the C functions that Blood may call |
| `duckdb_shim.c` | Pools connections, tracks transactions and calls DuckDB's C API |
| `vendor/` | DuckDB's unmodified `duckdb.h` and its MIT license |

Tasks can share a layer. Each running statement gets its own connection, and each transaction keeps one until it ends.

## Troubleshooting

| Message | Fix |
|---|---|
| `unable to find library -lduckdb` | Set `LIBRARY_PATH` to the folder that holds the library, not to the file |
| `cannot open shared object file` when the program starts | Set `LD_LIBRARY_PATH` as well (`DYLD_LIBRARY_PATH` on macOS) |
| `Busy` when opening a file | Another process has it open for writing. Close it there first |
| `Usage` when opening `":memory:"` or `""` | Use `sql.duckdb.Memory` |

## Test

```sh
LIBRARY_PATH=/path/to/libduckdb LD_LIBRARY_PATH=/path/to/libduckdb blood test pkg/sql/duckdb/
```
