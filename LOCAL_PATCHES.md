# Local Patch Context

This repository is a fork of `Altinity/clickhouse-sink-connector`.
The `patched/2.11.0` branch tracks the 2.11 patch series. Its current
upstream base is `2.11.1`. Use the base tag for comparisons.

## Current Patches

### SharedReplacingMergeTree

This compatibility patch teaches `DBMetadata` to recognize
`SharedReplacingMergeTree`, which ClickHouse Cloud can return for replacing
table engines.

Touched file:

- `sink-connector/src/main/java/com/altinity/clickhouse/sink/connector/db/DBMetadata.java`

Patch shape:

- Add `TABLE_ENGINE.SHARED_REPLACING_MERGE_TREE`.
- Add the `SharedReplacingMergeTree(` version-column prefix.
- Parse `SharedReplacingMergeTree` parameters the same way the existing
  replicated replacing engine parser handles path, replica, version, and
  optional delete-marker parameters.
- Detect `SharedReplacingMergeTree` before the broader
  `ReplacingMergeTree` match.
- Treat `SharedReplacingMergeTree` as a replacing engine in the writer path so
  generated `_version` and `is_deleted` values are bound during inserts.
- Re-run replacing-engine column configuration after metadata refreshes, and
  create prepared statement executors only after table metadata is available.
- Keep binding the replacing delete column to the not-deleted value for
  non-delete rows, even when `ignore_delete=true`.

### Ignore delete payloads before JDBC binding

With `ignore_delete=true`, skip DELETE payload binding and all delete writes
in `PreparedStatementExecutor`. PostgreSQL `REPLICA IDENTITY DEFAULT` supplies
only key values on deletes, so binding an absent non-key UUID can fail even
when the delete marker would be set to the not-deleted value. Keep these events
in the original batch and update block metadata so the normal ordered offset
commit path still acknowledges them after the batch succeeds. INSERT, UPDATE,
TRUNCATE, and `ignore_delete=false` keep their existing behavior.

### ClickHouse Cloud JDBC Settings

This compatibility patch prevents startup failures on ClickHouse Cloud where
the server rejects client attempts to change `allow_experimental_object_type`.

Touched files:

- `sink-connector/src/main/java/com/altinity/clickhouse/sink/connector/db/BaseDbWriter.java`
- `sink-connector/src/main/java/com/altinity/clickhouse/sink/connector/db/HikariDbSource.java`
- `sink-connector/src/test/java/com/altinity/clickhouse/sink/connector/db/BaseDbWriterTest.java`
- `doc/configuration.md`
- `sink-connector-lightweight/docker/config.yml`
- `sink-connector-lightweight/docker/config_local.yml`
- `sink-connector-lightweight/helm/sink-connector-lightweight/templates/configmap.yaml`

Patch shape:

- Remove `allow_experimental_object_type=1` from default custom settings.
- Strip `allow_experimental_object_type` from configured
  `clickhouse.jdbc.settings` so existing copied configs remain Cloud-safe.
- Keep `insert_allow_materialized_columns=1` in default custom settings.
- Throw a clear connection initialization error instead of returning `null`
  and failing later with a misleading `NullPointerException`.

### Debezium JDBC Storage Config Keys

Debezium 3.x renamed JDBC storage table properties. Config files should use
the new names directly:

- `offset.storage.jdbc.offset.table.*` -> `offset.storage.jdbc.table.*`
- `schema.history.internal.jdbc.schema.history.table.*` ->
  `schema.history.internal.jdbc.table.*`
- `schema.history.internal.table.*` ->
  `schema.history.internal.jdbc.table.*`

For deployed configs, update `/config/config.yml` before starting the
connector. The patched branch only updates bundled examples/templates and does
not add runtime alias translation.

## Refresh Workflow

For a patch release, keep the existing branch. Review and save pending
work, record the old tip, and inspect the entire fork delta. For the next
2.11 patch, set `next_tag` to the verified upstream tag before running
the following commands.

```sh
git switch patched/2.11.0
git fetch upstream "refs/tags/${next_tag}:refs/tags/${next_tag}"
git rev-parse HEAD
git log --reverse --oneline 2.11.1..HEAD
git diff --stat 2.11.1..HEAD
git rebase -i --onto "$next_tag" 2.11.1
```

Apply the specifications first. Reconcile upstream changes in the
implementation and tests, then verify both writer paths and the source
values. Coordinate any publication of rewritten history with other users
of the branch.

### Port to 2.11.1

`patched/2.11.0` was rebased onto Altinity `2.11.1` (`eb8554ebf`).
The rebase grouped overlapping changes from all 21 original commits in
`2.11.0..d9d9231cf` and added the date and timestamp key correction
separately. The original tip remains tagged `2_11_0_1`.

| Source commits on patched/2.11.0 | Behavior on 2.11.1 |
| --- | --- |
| `e95fa9cdd`, `f18dbd493`, `e9692da53` | SharedReplacingMergeTree parsing, writes and sorting-key tombstones use the shared engine predicate. |
| `cbd97e557`, `aec4ac0f0`, `bfc4fd992` | Patch inventory, history specs, and writer regression tests follow the new release APIs. |
| `94aa22837`, `862a7d3d0`, `c4f3636b5` | Remove the Cloud-blocked setting before upstream merges defaults. Preserve explicit NULL handling, Debezium 3 storage keys and Hikari minimum idle. |
| `17c2c7a23`, `6ae6b0477`, `a34ebc017` | Both upstream writers already resolve the engine before constructing the executor. Reuse 2.11.1 schema checks for INSERT and UPDATE. Each template keeps its verified map. Skip redundant catalog reads and close JDBC resources. |
| `699cadc8c`, `a35765adf` | Bind live markers and skip ignored deletes before binding payloads. |
| `e40bd41fd`, `e2729980b` | Bound deduplication memory and accept non-ArrayList collections and object arrays. |
| `48e7989aa`, `4f45440f0` | Match complete keys, preserve exact decimals, use the resolved delete marker and retain source flags. Use upstream escaping and epoch-second history boundaries. |
| `c30cda38b` | Bind zero for absent PostgreSQL audit server IDs. |
| `31bdbf7f3`, `d9d9231cf` | Make generated engine metadata writable, guard existing closes on replay, and distinguish PostgreSQL events at the same timestamp using WAL identity. |

**Upgrade checks**

- 2.11.1 requires both `database.connectionTimeZone` and
  `clickhouse.datetime.timezone`. Verify each zone against the actual database.
- A one-argument ReplacingMergeTree has no engine delete marker. The fork
  preserves the generated version and zero-flag layout in Spec 08.01 §3.2.1.
  Its readers must still filter the flag after FINAL. Other bare tables
  follow the upstream refusal for deletes and sorting-key moves.
- Existing history tables keep their sorting key. New PostgreSQL pgoutput
  history tables include `_close_id` as described in Spec 12.02. Reconcile
  previously excluded rows against the source separately.

### Port to 2.11.0

The original `patched/2.11.0` started at upstream `2.11.0` (`f6474042d`),
which includes the SCD2 changes from #1511. The port started from the 18
commits in `3c0759b1f..patched/2.10.3`. The cherry-picked commits record
their original hashes. Two offset patches are covered by the release:

- `834efae80`: upstream #1471 releases written batches to its offset FIFO
  without executing the writes again while their offsets wait.
- `6eb8873e7`: upstream #1467 marks the final handed-off data record as
  terminal even when the source batch ends with a tombstone or control record.

The history port keeps the upstream history version domain and key-change
protocol. It carries forward the fork's configured delete markers, PostgreSQL
timestamp fallback, and exact decimal key predicates and bindings.

### Port to 2.10.3

`patched/2.10.3` retained its existing base `3c0759b1f`, including the
post-2.10.3 upstream snapshot-heartbeat fix. All 12 commits in
`2.9.1..patched/2.9.1` were ported in order, with their source hashes recorded
in the cherry-pick commit messages:

| Source | Patch | Adaptation |
| --- | --- | --- |
| `ac9fb8814` | SharedReplacingMergeTree metadata | Applied |
| `f5a457986` | Local patch documentation | Updated for this port |
| `c79c8cac6` | Cloud-safe JDBC settings | Retained upstream V2 property filtering, connection recovery, and pool isolation |
| `d9a2e1031` | Debezium 3 storage keys | Retained upstream offset-table ordering |
| `866d3463c` | Shared replacing writes | Applied common engine predicate |
| `c6921717d` | Metadata refresh before writes | Retained sorting-key refresh and supplier when moving executor creation |
| `5b7755bff` | Delete-marker binding with ignored deletes | Applied |
| `709858d13` | Bounded deduplicator memory | Applied |
| `7dec1ffb4` | Release written batches awaiting commit | Retained upstream handoff accounting and commit serialization |
| `556213aee` | Avoid per-row schema reload; close JDBC resources | Retained exact system.columns queries and SQL retry classification |
| `ac4bacc62` | Non-ArrayList array values | Collection support was upstream; retained Object[] support and tests |
| `5e9121a4d` | Honor Hikari minimum idle | Applied |

The new upstream sorting-key UPDATE path also uses the shared replacing-engine
predicate, so SharedReplacingMergeTree emits the old-key tombstone when an
UPDATE moves a row. Regression coverage verifies both changed and unchanged
sorting keys.

The ClickHouse 26.4 harness additionally reproduced missing schema evolution
on PostgreSQL UPDATE after ADD COLUMN. The existing fix `a3c397bea` from
`codex/postgres-update-schema-evolution` was ported, retaining the missing-column
guard from `556213aee` and updating the writer's cached column map in place.

Both module POMs already select ClickHouse JDBC **0.9.8** in the target base.
The default is the V2 implementation; `clickhouse.jdbc.v1=true` explicitly opts
into the legacy implementation bundled inside 0.9.8. No 0.6.5 dependency is
required by the port.

To inspect the current fork delta, compare the branch with its upstream base.

```sh
git diff 2.11.1..patched/2.11.0
```

## Build Verification

The project needs JDK 17 for compilation. If Maven picks up an older
`JAVA_HOME`, run verification with the local Homebrew JDK 17 path:

```sh
JAVA_HOME=/opt/homebrew/Cellar/openjdk@17/17.0.16/libexec/openjdk.jdk/Contents/Home ./mvnw -pl sink-connector -DskipTests compile
```

If Homebrew has since upgraded JDK 17, the `openjdk@17` symlink can be used
instead:

```sh
JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home ./mvnw -pl sink-connector -DskipTests compile
```
