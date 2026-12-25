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

## Calls between the nodes

The nodes of a cluster with several shards call each other over gRPC, on the
same port that clients use: to read a shard that a node does not have, to build
a view or a global index, and to clear the rows of a table that was dropped.
Those methods are in the service `cefas.v1.Replica`. They check no scopes.

With identity configured, a node refuses calls without a token. Give all nodes
the same secret, a long random value:

- in the configuration file: `identity.peerToken`
- in the environment: `CEFAS_IDENTITY_PEER_TOKEN`
- in the Helm chart: the name of a Kubernetes Secret in
  `identity.peerTokenSecretName`, and its key in `identity.peerTokenSecretKey`

```sh
kubectl create secret generic cefas-peers --from-literal=token="$(openssl rand -hex 32)"
```

A node then sends the secret with each call to another one, and only such calls
can use `cefas.v1.Replica`. It opens nothing else. Without the secret, any valid
token of a client opens `cefas.v1.Replica`, whatever its scopes. The nodes have
none, so they refuse each other, and a server that starts says so in its log.

To set the secret on a running cluster, or to change it, restart the nodes one
after another. Until all have the same one, reads and rebuilds that need another
node can fail with `Unauthenticated` or `Unavailable`. Reads and writes that one
node can answer alone go on.

If the gRPC port has TLS (`grpc.tlsCertPath`), the nodes use TLS for these calls
too. The certificate of each node must be valid for the name or address that
`cluster.grpcPeers` has for it. With `grpc.mtlsCaPath`, the CA in that file must
have issued all of them, also for use as a client. Without it, the CA must be one
that the system knows. Without TLS, the secret and the tokens of clients cross
the network in the clear.

## Cluster

| Scope | Grants |
|---|---|
| `cefas:cluster:admin` | Membership and shard management |
