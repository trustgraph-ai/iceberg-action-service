
# Ingest Interface

The IngestProcessor listens on topic `iceberg-ingest` and accepts an
`IngestSpecArtifact` with a `type` field selecting the operation.

All operations default to the configured namespace (`ICEBERG_NAMESPACE`
env var or `--namespace`, default `default`).  Each spec can override
this with an explicit `namespace` field.

## create-namespace

Create a namespace in the catalog.

```json
{
    "type": "create-namespace",
    "namespace": "erp"
}
```

Idempotent — succeeds if the namespace already exists.

## create-table

Create a table with an explicit schema.  The namespace must already exist.

```json
{
    "type": "create-table",
    "table": "invoices",
    "namespace": "erp",
    "columns": [
        {"name": "id", "type": "long"},
        {"name": "vendor", "type": "string"},
        {"name": "amount", "type": "double"},
        {"name": "invoice_date", "type": "date"},
        {"name": "paid", "type": "boolean"}
    ]
}
```

Idempotent — succeeds if the table already exists (schema is not updated).

### Supported column types

| Type        | Arrow type         |
|-------------|--------------------|
| `boolean`   | `bool`             |
| `integer`   | `int32`            |
| `long`      | `int64`            |
| `float`     | `float32`          |
| `double`    | `float64`          |
| `string`    | `string`           |
| `date`      | `date32`           |
| `timestamp` | `timestamp[us]`    |
| `binary`    | `binary`           |

## insert

Write rows to an existing table.  Requires a `TabularArtifact` on the
`data` input alongside the spec.

```json
{
    "type": "insert",
    "table": "invoices",
    "namespace": "erp",
    "mode": "append"
}
```

`mode` is `append` (default) or `overwrite`.  Overwrite replaces all
existing data in the table.

The data input is the same `TabularArtifact` format used by query results:

```json
{
    "columns": [
        {"name": "id", "type": "number"},
        {"name": "vendor", "type": "string"},
        {"name": "amount", "type": "number"},
        {"name": "invoice_date", "type": "string"},
        {"name": "paid", "type": "string"}
    ],
    "rows": [
        {"id": 1, "vendor": "Acme", "amount": 500.00, "invoice_date": "2026-03-15", "paid": true},
        {"id": 2, "vendor": "Globex", "amount": 1200.50, "invoice_date": "2026-04-01", "paid": false}
    ]
}
```

Multiple data batches can be sent — all rows are collected and written
in a single operation.

## Response

All operations return a `TabularArtifact` on the `result` output:

```json
{"columns": [{"name": "table", "type": "string"}, {"name": "rows_written", "type": "number"}, {"name": "mode", "type": "string"}],
 "rows": [{"table": "erp.invoices", "rows_written": 2, "mode": "append"}]}
```

For `create-namespace` and `create-table` the response has `status: "created"`
instead of row counts.
