# Changelog

This file lists notable changes to upper/db, starting with v4.19.0. For older
releases, see the [GitHub releases](https://github.com/upper/db/releases).

## v4.20.0 - 2026-12-30

This release fixes ten reported defects and adds one MySQL option. It is a
minor release because it adds public API to the MySQL adapter. No existing
API changes.

One fix can stop a program at startup: the CockroachDB and PostgreSQL
adapters now return an error for a connection URL with an unknown scheme.
See "Changed".

### Added

- MySQL: the `mysql.RawBytes(true)` session option, passed to the new
  `mysql.OpenWith`, `mysql.NewWith` and `mysql.NewTxWith`, reads and writes
  `[]byte` values as raw bytes, so `[]byte` fields work with `BINARY(n)`,
  `VARBINARY` and `BLOB` columns. Without it, `[]byte` values are still
  encoded as quoted base64 JSON strings, so existing applications need no
  change. Existing rows are not converted. After you opt in, a row written
  the old way reads back as the stored bytes: the base64 text with its JSON
  quotes, zero-padded to the column width in a `BINARY(n)` column, and
  `null` for a nil slice. Read the MySQL adapter README before you opt in
  with existing data.

### Changed

- CockroachDB and PostgreSQL: `ParseURL` returns an error for a URL whose
  scheme the adapter does not know. The CockroachDB adapter accepts
  `postgres://`, `postgresql://` and `cockroachdb://`; the PostgreSQL adapter
  accepts `postgres://` and `postgresql://`. Before, the CockroachDB adapter
  parsed other URLs into wrong settings without an error. Check the scheme of your
  connection URLs before you upgrade.

### Fixed

- A transaction session that is used after `Tx` has committed or rolled back
  returns `db.ErrNotConnected`. It no longer panics with a nil pointer
  dereference.
- `Compile` on a selector that cannot be built returns the build error, for
  example `unexpected argument type`. It no longer panics with a nil pointer
  dereference. `String` panics with that error message, as the other
  builders do.
- An `Update` built without `Set` returns the error
  `cannot compile UPDATE without a SET clause` from `Compile`, `Exec` and
  `Prepare`. It no longer panics.
- `Collection.Insert` and `InsertReturning` work for a record whose only
  written column is a struct field that implements `driver.Valuer`. The
  field is passed to the driver as one value, and `Value` is called.
- A `?` inside a quoted string is no longer treated as a placeholder:
  `name LIKE '%?%' AND id = ?` binds one argument, to `id`. This applies to
  `$1` numbering on PostgreSQL and CockroachDB, to argument expansion on all
  adapters, and to the query shown by `String` and in logs. A statement is
  handled as before if it contains a backslash, a backtick, `#`, `[`, `]`,
  a `$` not followed by a digit, a comment marker (`--`, `/*`, `//`), a
  carriage return, a non-ASCII byte or an unclosed quote. A `?` inside a
  comment still counts as a placeholder.
- SQL Server: `Collection.Exists` finds a table in the default schema. The
  adapter now looks up the table by database and default schema.
- ql: a Windows path such as `C:\Users\me\data.db`, or a UNC path, gives a
  connection URL that parses. It no longer fails with
  `invalid URL escape "%5C"`. This was tested on Linux with Windows-style
  paths, not on Windows.
- `Tx` and `TxContext` no longer hang when the `Value` method of a
  `driver.Valuer` argument panics during a query inside the transaction.
  When the callback panics, the rollback now waits at most three seconds,
  and then the original panic continues. Go's `database/sql` blocks that
  rollback forever. Success and error paths are unchanged.

### Known limitations

- After such a panic the rollback never reaches the driver, and the
  transaction's connection is not returned to the pool. Closing the
  `*sql.DB` does not close that connection. The transaction and its locks
  can stay open on the server until the underlying connection ends or the
  server terminates the transaction.
- Transactions the caller manages directly, with its own `*sql.Tx` or an
  adapter's `NewTx` function, are not covered: their `Rollback` still
  blocks.
- Outside a transaction the panic propagates, but each such panic loses one
  pooled connection.
- A `Value` method must not panic: return an error instead, or recover
  inside `Value`.
- Struct mapping does not report column name clashes. When an outer field
  and a field inside an exported named struct field without a `db` tag use
  the same column, as in
  `Book{ID: 1, Author: Author{ID: 99}}` with both `ID` fields tagged
  `db:"id"`, the nested field wins: 99 is written to `id`, and reading the
  row fills `Author.ID` while `Book.ID` stays zero. No error is returned.
- Writing a record panics when the write reaches a mapped field behind a
  nil pointer. A nil pointer field excluded with `db:"-"` does not panic.

### Documentation

- MySQL: documented the Go types of values read into
  `map[string]interface{}`. VARCHAR, TEXT, DECIMAL and BLOB columns arrive
  as `[]byte`, because the driver returns that and upper/db does not convert
  it. Scan into a struct, or into a `map[string]string` for text values, to
  get typed values.
- Documented struct mapping in the package documentation. An exported
  named field without a `db` tag whose type is a struct or a pointer to a
  struct is flattened: its tagged fields are columns of the outer table on
  inserts, updates and reads. This is existing
  behaviour, now covered by tests. Tag the field with `db:"-"` to exclude
  it and its fields.

## v4.19.8 - 2026-12-13

### Documentation

- Corrected the descriptions of empty conditions, SQL query parameters,
  and pagination. Updated examples and clarified how to replace deprecated
  JSON helpers in MySQL and CockroachDB.
- This release changes documentation only. No application changes are required.

## v4.19.7 - 2026-12-12

### Changed

- Clarified when batch inserts execute, how to check for iteration errors,
  and when callers must close a cursor.
- Documented how `Where` handles existing conditions on SQL selectors,
  updaters, and deleters. Clarified that `MaxTransactionRetries` counts
  the initial SQL transaction attempt.
- Simplified SQL row scanning, cache hashing, and MongoDB query logging.
  This release requires no application changes.

## v4.19.6 - 2026-12-10

### Fixed

- MongoDB filters preserve every comparison when a field has multiple bounds
  or a query combines multiple conditions. This prevents panics and keeps
  reads, updates, and deletes within the requested filter.
- MongoDB returns an error before execution when it cannot compile an
  argument passed directly to `Result.And`. Iteration callers can retrieve
  the error through `Result.Err`.

## v4.19.5 - 2026-12-10

### Fixed

- Synchronize SQL template caching during concurrent compilation.
- Preserve JSON map arguments and replace stale keys when scanning a new JSON map in MySQL and CockroachDB.
- Require complete mapped keys for SQL record updates and deletes that match rows by primary key.
- Synchronize logger configuration and settings reads. The built-in query status formatter omits bound argument and context fields. Query text and driver errors remain visible and can contain values.
- Keep `And` conditions independent of changes to the caller's argument slice. Handle nil membership lists the same way as typed empty slices.

## v4.19.4 - 2026-12-09

### Changed

- SQL batch inserts report the first terminal error through `Wait` and
  `Err`. After that error, `Wait` returns even if the producer has yet to
  call `Done`, `NextResult` returns false, and `Values` discards further
  input. Check `Wait` to detect an incomplete batch.
- SQL statement builders now replay long chains iteratively. Each replay
  builds fresh statement state from the shared prefix.

### Fixed

- SQL inserts validate each row before execution. Supply the same number
  of values in each positional row. For maps and structs, use the same
  column names in every row. If you call `Columns`, its names must match
  the mapped names even for a single row. Values follow the order in
  `Columns`. For positional binding, pass the values individually.
- Replacing an `OrderBy` expression now drops its old bound arguments.
- For grouped queries, `TotalEntries` counts groups before pagination
  and `TotalPages` uses that count. If a paginator cannot build its query,
  its iterator exposes the error through `Err`.

## v4.19.3 - 2026-12-09

### Changed

- Calling `Tx` or `TxContext` on an active SQL transaction now returns
  `ErrAlreadyWithinTransaction` before the inner callback runs. Previously,
  the inner transaction could commit even if the outer transaction rolled back.
  To share the transaction, pass its session to the helper that does the work.

### Fixed

- Chained `Or` calls now group fields the same way as `db.Or`: all fields in
  one `db.Cond` must match. To match any one of several fields, pass a
  separate condition for each alternative.
- With the prepared-statement cache enabled, queries changed with `Amend`
  now run the amended SQL. Previously, they could reuse a statement prepared
  for different SQL. Raw SQL queries with an `IN ?` list now use the correct
  number of placeholders when the list length changes.

## v4.19.2 - 2026-12-08

The public Go interfaces, method signatures, and module dependencies are
unchanged from v4.19.1.

### Changed

- `TxContext` uses the context you pass. `Tx`, and collection helpers that
  start a transaction, use the session context set by `WithContext`. The
  context applies while waiting for a connection, during retries, and
  throughout the transaction. If the context ends before
  a successful callback can commit, the transaction rolls back and `Tx` or
  `TxContext` returns the context error. Choose a deadline that covers the
  entire transaction. Return from the callback to let the library commit or
  roll back. An error returned by the callback is preserved.

### Fixed

- An independent SQL pool can start a transaction while another pool waits
  for a connection. Sessions that share a pool still take turns.
- Library-owned transactions roll back when a callback panics or a QL
  statement fails. Collection helpers also clean up transactions they start.
  The caller retains control of transactions it supplies.
- SQL `One` and `All` return an error for invalid scan destinations such as
  untyped `nil` or a struct passed by value. Pass a pointer to the result
  for `One` and a pointer to a slice for `All`.

## v4.19.1 - 2026-12-06

### Added

- This changelog, with detailed upgrade notes for v4.19.0.

No code changes.

## v4.19.0 - 2026-12-05

This release requires Go 1.25 or newer and moves three adapters to new
drivers. Read the breaking changes below before you upgrade.

### Breaking changes

#### Go 1.25 or newer

`go.mod` declares `go 1.25.0`. Builds with Go 1.24 or older fail. CI tests
Go 1.25 and 1.26.

#### MongoDB: driver v2

The MongoDB adapter uses `go.mongodb.org/mongo-driver/v2` v2.10.1 and needs
MongoDB Server 4.4 or newer.

| Where you use the driver | What to change |
| --- | --- |
| `session.Driver()` | Assert `*mongo.Client` from `go.mongodb.org/mongo-driver/v2/mongo`. |
| Inserts, updates, decoded results and `db.Cond` values | Import BSON types from `go.mongodb.org/mongo-driver/v2/bson`. |
| `InsertResult.ID()` and `primitive.ObjectID` fields | Use `bson.ObjectID`, `bson.NewObjectID` and `bson.ObjectIDFromHex`. |
| Driver error types and sentinels | Use the v2 equivalents. For unacknowledged writes, use `mongo.ErrUnacknowledgedWrite` from `github.com/upper/db/v4/adapter/mongo`. |

- A nested document decoded into an `any` value inside `bson.M` or
  `map[string]any` arrives as `bson.D`. Update type assertions on nested
  maps, or decode into structs with typed fields. ObjectIDs still decode to
  hexadecimal strings for `string` fields.
- The adapter rejects connection URLs that contain `wTimeoutMS` or its alias
  `wTimeout`, because driver v2 removed both options. Remove them. If you need
  an operation-wide deadline, review `timeoutMS` separately: it also covers
  other phases of an operation.

See the [MongoDB driver v2 migration guide](adapter/mongo/driver-v2.md).

#### SQL Server: Microsoft go-mssqldb

The SQL Server adapter uses `github.com/microsoft/go-mssqldb` v1.12.0 instead
of `github.com/denisenkom/go-mssqldb`.

- Replace direct imports of `github.com/denisenkom/go-mssqldb` with
  `github.com/microsoft/go-mssqldb`. Check your transitive imports too. Both
  drivers register `mssql` and `sqlserver` with `database/sql`, so a program
  that loads both panics during package initialization.
- Point type assertions and `errors.As` targets at the Microsoft package, for
  example `mssql.Error`. Use the SQL Server error number for checks in code,
  because formatted messages can include several server messages.
- Queries keep their `?` placeholders. Connection URLs do not change.
- Connections that the adapter opens keep the previous encoding for built-in
  numeric types. A `*sql.DB` or `*sql.Tx` that you pass to `mssql.New` or
  `mssql.NewTx` follows its own driver's behavior. The Microsoft driver binds
  `int8` as unsigned `tinyint`, so use `int16` for parameters that can be
  negative.
- Inside `(*sql.Conn).Raw` on an adapter-opened connection, the callback
  receives a wrapper. Assert `interface{ Unwrap() *mssqldb.Conn }` on it and
  call `Unwrap` to reach the native connection.

See the [SQL Server driver migration guide](adapter/mssql/driver-migration.md).

#### PostgreSQL and CockroachDB: pgx v5 types

The custom types in both adapters, such as `JSONB`, `JSONBMap`, `JSONBArray`,
`Bytea` and the array types, are implemented with
`github.com/jackc/pgx/v5/pgtype`. Their exported names and methods do not
change.

`github.com/jackc/pgtype` and `github.com/jackc/pgx/v4` are no longer
dependencies of upper/db. If your code imports either package, require it in
your own `go.mod`, for example with `go get`.

### Fixed

- Raw JSONB scanning works when you build with the `pq` tag to use `lib/pq`.

### Dependencies

- `github.com/jackc/pgx/v5` v5.13.0
- `github.com/lib/pq` v1.12.3
- `github.com/go-sql-driver/mysql` v1.10.2
- `github.com/mattn/go-sqlite3` v1.14.53
- `modernc.org/ql` v1.8.0
