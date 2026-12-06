# SQL Server driver migration

Update any direct imports of `github.com/denisenkom/go-mssqldb` to
`github.com/microsoft/go-mssqldb` when upgrading this adapter. Check your
transitive imports too. Both drivers register `mssql` and `sqlserver` with
`database/sql`. Loading both drivers in one program causes a panic during
package initialization.

Update type assertions and `errors.As` targets for driver errors to use the
Microsoft package, for example `mssql.Error` from
`github.com/microsoft/go-mssqldb`. Use the SQL Server error number for
programmatic checks. Formatted error messages can include server error numbers
and multiple messages.

The adapter uses the same placeholder rewriting as the `mssql` registration,
so generated queries and raw queries can keep their `?` placeholders. Continue
passing your SQL Server connection URL to the adapter as before.

Connections opened by the adapter retain the prior encoding for built-in numeric
inputs and output destinations. This applies to direct calls, prepared statements
and transactions. A `*sql.DB` or `*sql.Tx` you pass to `mssql.New` or
`mssql.NewTx` follows its configured driver's behavior. With the Microsoft
driver directly, use a wider signed type such as `int16` for parameters that
need negative `int8` values. The driver binds `int8` as unsigned SQL Server
`tinyint`.

For an adapter-opened connection, `(*sql.Conn).Raw` passes a wrapper to the
callback. To access the native Microsoft connection within the callback, assert
the interface below on the supplied value and call `Unwrap`. Here `mssqldb`
refers to `github.com/microsoft/go-mssqldb`.

```go
interface{ Unwrap() *mssqldb.Conn }
```
