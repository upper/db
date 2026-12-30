# MySQL adapter for upper/db

Please read the full docs, acknowledgements and examples at
[https://upper.io/v4/adapter/mysql/](https://upper.io/v4/adapter/mysql/).


## Opting in to raw []byte storage

By default, the adapter encodes a `[]byte` value as a quoted base64 JSON
string, as earlier v4 releases did. For example, the bytes `00 01 fe ff` are
stored as the 10 characters `"AAH+/w=="`, and a nil slice as `null`. A
`BINARY(n)` column cannot be read back into `[]byte` in this mode, because
MySQL pads the stored text with zero bytes.

Pass the `mysql.RawBytes(true)` option when you create a session to read
and write `[]byte` values as raw bytes, which suits `BINARY`, `VARBINARY` and
`BLOB` columns. New applications should enable it.

```go
sess, err := mysql.OpenWith(settings, mysql.RawBytes(true))

// For an existing *sql.DB or *sql.Tx:
sess, err = mysql.NewWith(sqlDB, mysql.RawBytes(true))
tx, err := mysql.NewTxWith(sqlTx, mysql.RawBytes(true))
```

The setting is fixed when the session is created. Transactions and
`WithContext` keep it, and nothing in the connection settings changes it. To
reopen a session in the same mode, pass the option again.
`mysql.Open`, `mysql.New`, `mysql.NewTx` and `db.Open("mysql", ...)` use the
default encoding. In raw mode, a field with a defined byte-slice type, such
as `type LegacyBytes []byte`, still uses the JSON encoding.

Existing data written in the default mode is not converted. After you opt
in, such a row reads back as the stored base64 text, quotes included. If a
column holds such data, keep the default for that application. Converting
existing data is the application's responsibility.
