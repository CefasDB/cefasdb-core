# Authorization scopes

With identity configured, every request carries a token whose scopes the
server checks. Without identity (single-node development) every request is
allowed.

## Item operations

| Scope | Grants |
|---|---|
| `cefas:item:read:<table>` | GetItem, BatchGetItem, TransactGetItems on `<table>` |
| `cefas:item:write:<table>` | PutItem, UpdateItem, TransactWriteItems, SQL INSERT/UPDATE on `<table>` |
| `cefas:item:delete:<table>` | DeleteItem, SQL DELETE on `<table>` |
| `cefas:query:<table>` | Query on `<table>` |
| `cefas:scan:<table>` | Scan on `<table>` |
| `cefas:spatial:<table>` | Spatial queries on `<table>` |

`<table>` can be `*` for every table.

## Table administration

| Scope | Grants |
|---|---|
| `cefas:table:create` | Create and administer tables |
| `cefas:table:drop` | Drop tables |
| `cefas:table:describe` | Describe tables and list them |

Each table administration scope comes in three forms:

- `cefas:table:create:<table>`: only the table named `<table>`;
- `cefas:table:create:*`: every table;
- `cefas:table:create` (bare): every table, plus the operations that do
  not name a table.

The same holds for `cefas:table:drop` and `cefas:table:describe`.

These operations accept the per-table form:

| Operation | Scope | Table checked |
|---|---|---|
| CreateTable, SQL CREATE TABLE, `POST /v1/tables` | `cefas:table:create` | the new table |
| UpdateTimeToLive, UpdateStreamSpecification | `cefas:table:create` | the table |
| CreateIndex, RebuildIndex (plugin indexes) | `cefas:table:create` | the indexed table |
| CreateGlobalIndex | `cefas:table:create` | the base table **and** the index name |
| CreateMaterializedView | `cefas:table:create` | the base table **and** the view name |
| DropTable, SQL DROP TABLE | `cefas:table:drop` | the table |
| DescribeTable, DescribeTimeToLive, DescribeIndex, `GET /v1/tables/<name>` | `cefas:table:describe` | the table |

Every other administration operation still requires the bare scope. That
includes ListTables, the service-level operations, and the operations
that take only a global index or materialized view name (drop, pause,
resume, refresh, rebuild).

For example, a service that owns the table `orders` and nothing else can
receive `cefas:table:create:orders`, `cefas:table:describe:orders`,
`cefas:item:read:orders` and `cefas:item:write:orders`.

## Cluster

| Scope | Grants |
|---|---|
| `cefas:cluster:admin` | Membership and shard management |
