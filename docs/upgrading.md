# Upgrading from 0.9.4 or earlier

This version changes where some rows are stored, in what order they are read,
and which errors a client gets. Nodes can be upgraded one after another while
clients read and write. Read the first two sections before you begin.

## Before you begin

**1. Did SQL write to a server with several shards?** (`-shards` greater than
1.) Up to 0.9.4, SQL wrote every row to shard 0, whatever its key. `GetItem`
did not find such rows, but SQL did. Now SQL uses the right shard too, so it no
longer finds them. With 4 shards that was 306 of 400 rows. Ask for the rows
that are on the wrong shard:

```sh
curl "http://HOST:8080/v1/cluster/placement/audit?maxPrimaryKeysPerShard=1000000&maxIssues=1000000"
```

If there are any, export these tables with SQL while 0.9.4 still runs, and
write the rows again after the upgrade. No tool does that. If another API wrote
the same keys, there are two versions of the row, and you have to decide which
one is right.

**2. Does every node have an address in `cluster.grpcPeers`?** (Or
`-raft-grpc-peers`.) With several shards the nodes ask each other for the rows
that they do not have. A server that starts warns about nodes without an
address. Take nodes that no longer exist off this list, `cluster.peers` and
`cluster.httpPeers`: the cluster waits for them (see below).

**3. Do you use bearer tokens (`identity.jwksUrl`) or TLS on the gRPC port?**
Then the nodes need a secret of their own to call each other:
`identity.peerToken`. See "Calls between the nodes" in
[`auth-scopes.md`](auth-scopes.md).

**4. Make a backup.** You can go back to 0.9.4, but not with all tables. See
the last section.

## During the upgrade

- Restart the nodes one after another, as usual. The first start of each node
  applies its Raft log once more, as every start did until now. Meanwhile the
  node no longer answers with old rows: requests wait, and fail with
  `Unavailable` (503) after 10 seconds. Later starts go on where the node was.
  Give each node time before you stop the next one: see "Rolling restarts"
  below.
- Soon after its first start, a node writes a snapshot of each shard that has none
  yet. That happens once, and takes as much disk as the rows of the shard.
- Do not split a shard or move a range while nodes of both versions run.
- Materialized views and global indexes are built once more. That begins by
  itself within a second or two after the last node was upgraded, whatever
  their refresh mode. Until it has ended, an upgraded node answers a query of
  them with `Unavailable`. One that is paused is built when you resume or
  refresh it.
- A node counts as upgraded once it has said so. While one of
  `cluster.grpcPeers` does not answer, views and global indexes stay
  unavailable, and new tables get the old key order (see below). If the node is
  gone for good, take it off the lists and restart the others.
- With one Raft group and no shards (`-raft-bind`), the leader asks the nodes in
  `-raft-http-peers`. There, one that does not answer counts as upgraded.

## Tables that existed before keep their key order

Numbers as sort keys were stored in the order of their text: 10 before 9. In a
table that this version creates after every node was upgraded, they are in
numeric order, and `DescribeTable` shows `ordered`. An existing table stays as it
is. In such a table:

- a range of numbers (`sk >= 5`) is a range of texts: it misses 23, and `ORDER BY`
  puts 10 before 9;
- a local index can lack rows: it takes `l = 1, sk = 23` and `l = 12, sk = 3` for the same
  entry;
- a range of a GSI with an upper bound lacks the rows whose sort key is the
  beginning of that bound: `sk <= 'abc'` does not return `ab`.

To get the right order, create an EAGER materialized view with the same keys
and query that, or copy the rows into a new table. A table that is restored
from a backup keeps the order that it had there.

In a table with ordered keys, `1`, `1.0` and `1e0` are the same sort key, the text
`"5"` and the number `5` are different ones, and a sort key of type number has to be
one. Partition keys have not changed: `1` and `1.0` are two partitions.

## What clients will notice

### Errors

| What happened | gRPC | HTTP |
|---|---|---|
| The node does not lead the shard, or its lead ended meanwhile | `FailedPrecondition`, "not leader" | 307, 503 |
| Rows are moving, a replica is loading, or a view is not built yet: try again | `Unavailable` | 503 |
| A shard that the answer needs cannot be reached | `Unavailable` | 503 |
| A write to a table that was just dropped | `NotFound` | 404 |
| A write to a view, or an operand that is not a number | `InvalidArgument` | 400 |

Until now many of these returned an answer with rows missing. `CREATE TABLE`,
`DROP TABLE`, changes of a TTL, a stream, a view or an index on a node that does
not lead always answer "not leader". An HTTP query that fails returns an error,
not an empty list.

### SQL

- `LIMIT` counts the rows that the `WHERE` lets through. `ORDER BY` works on the sort
  key only, and is an error for other columns.
- Numbers compare by their value, in SQL and in conditions of all APIs, and
  exactly: `100 >= 20` and `1.0 = 1` are true. `begins_with` is true for texts only.
- A query of a GSI with `INCLUDE` that needs other attributes for its `WHERE` or its
  columns reads the whole rows. `SELECT *` still returns the projected ones.

### Views and global indexes

- They change together with the row, whatever API writes it: SQL, HTTP,
  transactions, `AtomicUpdate`, and the deletion of expired items too.
- They can be read on every node. They follow the base table on that node, so a
  follower can be a moment behind.
- An expired item stays in them until the sweeper deletes it.
- A view with a sum refuses a write whose value is not a number. Sums are exact.
- A view keeps one row for each row of the table. If several rows of the table
  give the same key of the view, the one that changed last counts.
- With several shards, a refresh of a `FAST` view reads the whole table. With one
  store it follows the change log if that has every change since the last time.
- `DROP` deletes their rows. `DROP TABLE` drops the views and global indexes of the
  table. A name with `/`, or that something else has, is refused.
- After `DROP TABLE`, `CREATE TABLE` with the same name fails with `Unavailable` while a
  shard that still has old rows cannot be reached.
- Queries of a GSI, view or index over several shards return the rows in the
  order of the keys. They ask every shard, so the highest rate of GSI queries with a
  small `LIMIT` is about 30% lower than before. Until now they returned the rows of
  one shard, or the wrong ones.

### Vector, geo and text search

- A search looks at all shards. Until now it returned what the node had: 12 of
  40 rows with three nodes and one replica.
- A write no longer fails because an index cannot take its value, such as a
  vector of another dimension. The index leaves the row out. Declare the
  attribute as `V<dim>` to have the value checked.
- `RebuildIndex` with a plugin that is not registered returns `FailedPrecondition`
  (it was `NotFound`). `GeoAudience` with a radius of 0 or less, and a text query with an
  empty range of sort keys, return `InvalidArgument`.

### Scan

- A client that reads a scan slowly no longer holds up other reads. It gets its
  rows in small groups.

## What operators will notice

- **What a crash can lose.** `storage.fsyncOnCommit` (`-fsync`) protects confirmed
  writes on a server without Raft. With Raft only `-raft-quorum-sync` does. Without it,
  a replica that crashes forgets its last writes. Confirmed ones can be lost if
  - most replicas of a shard crash at the same time, or a second one before the shard
    has a leader again and the first one has caught up. That usually takes some seconds,
    but with the default timeouts it can take more than 20;
  - one crashes while another one is behind, and is back before the shard has a new
    leader. Something that starts the process again at once makes that more likely.

  `kill -9` is such a crash, too, because the last writes are still in the memory of the
  process. A normal stop loses nothing. All that is as before. New: votes, changes of the
  members of a shard, of tables, views, indexes and the placement, and each step of a split
  always wait for the disk. After a crash that took the end of the log, all replicas of a
  shard get the same rows again, and a shard with one replica keeps what its store has. A node
  that has to load rows again does not answer without them: its requests wait, as at the
  first start. If it cannot get them back from its own disk, the leader of the shard sends
  them. The log of the server says so. Three messages there can need your help:
  - `this node cannot go on from what the leader sends`: the node asks the leader for a
    snapshot. In most cases `this node goes on` follows soon. If it does not come within
    some minutes, restart the node. If the message comes again and stays the last one, stop
    the node, delete the directory `shards/<shard>` in its data directory, and start it
    again. It gets the shard from the others. (With `-raft-bind` and no shards, delete all
    that is in `-data`, `-raft-path` and `-raft-store-path`.) Do that with one node at a
    time, and only while the others have a leader.
  - `this node leads, but its rows are not right`: the shard waits for the nodes that the
    message names, because they can have the right rows. Start them. If they are gone
    for good, use `cefasctl cluster remove-server --id <node> --shard <shard>`. The shard
    then goes on with the best rows that are left. If the log also says `no voter has
    better rows than this node`, some can be from lost writes. Refresh the views and rebuild
    the global indexes then, because old entries can be left in them.
  - `a crash took the last change of the members of the group from the others`: the others
    forgot that a node had come or gone, because they crashed with an earlier version, or have
    new disks. But this one still counts on it. It gets a snapshot of the leader, and then goes
    by the same members as the others. If the shard has no leader, restart this node. Repeat the
    change, for instance with `cefasctl cluster add-voter`.
- **A node with an empty disk** can vote at once, also for a node that lacks confirmed
  writes. `-raft-quorum-sync` does not help against that. So start such a node only while
  every shard has a leader: see `cefasctl cluster status`. Before that, stop the nodes that
  have left the cluster. They do not always know that they have, and could get its vote. This
  is as before.
- **Rolling restarts.** Give each node time before you stop the next one. `/readyz` says ok as
  soon as a node knows the leaders, but the node confirms no write before it has read its Raft
  log since the last snapshot. If the next node stops before that, writes wait until the first
  one is through, and the leader can lose its lead meanwhile. That is as before, but shorter:
  with 250,000 entries in the log a restarted node needed 2 seconds, and 6 to 7 with 0.9.4. The
  first start after the upgrade takes about as long as a start of 0.9.4, and several times as
  long on a busy disk. Nothing shows how far a node is. Only at its first start, it answers no
  request before it is through.
- **Splits and range moves** no longer need the writes to stop, and can be tried
  again on any node after an error. Clients that write faster than the rows are
  copied are slowed down. `--writes-quiesced` has no effect any more. For the end of
  a split one node has to lead three shards. The leads come together by
  themselves, and go back afterwards.
- **Moves of a replica and drains** are refused before anything changes if they
  could leave a shard without a leader: with one or two replicas, with three of
  which one is down, or if this node does not lead all the shards of the plan.
  Until now they stopped half-way.
- **When a machine is gone** without a word, such as after a power failure, the
  other nodes ask the next replica for its rows: after 2 seconds at first, and at
  once after about 20 seconds. If it had the only replica, these reads fail with
  `Unavailable`, the first ones after 15 seconds. The nodes find that out with a
  ping every 10 seconds on the gRPC port. Until now, each scan that wanted rows of
  such a node took 20 seconds.
- **After a change of the leader**, writes to a shard wait until the new leader
  knows all tables and views that the last one knew. That takes milliseconds,
  at most 5 seconds; then they fail with `Unavailable`.
- **Creating or changing** a table, view or index waits until the other nodes know
  of it. That takes a few milliseconds. While a shard has no leader, or a node
  does not answer, it can take 7 seconds, or less if the client has a shorter
  deadline.
- **Cost.** With an EAGER view or a global index a write takes less CPU than before,
  but more disk: every replica has the rows now, not one node. The numbers are
  in [ADR 0005](adr/0005-global-secondary-indexes.md).
- **Metrics.** The series with `op` = `mv_*` or `gi_*` are gone, since these writes no longer
  exist.

## Going back to 0.9.4

Stop all nodes, then start them with 0.9.4.

- Tables that existed before the upgrade work as before.
- Do not use tables that this version created with a number as the sort key, or
  with a GSI or a local index. Their keys are stored in a way that 0.9.4 does
  not know. Export their rows before you go back.
- Views and global indexes are empty. Refresh or rebuild each of them.

To upgrade again later, stop all nodes too, and then start them with this
version. Refresh or rebuild each view and global index after that: they lack
what 0.9.4 wrote in between.
