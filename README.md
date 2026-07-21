# ClickHouse S3 Guard

A watchdog that prevents ClickHouse data corruption caused by a **full Ceph
(S3) cold-tier**. It watches the Ceph account's used-quota ratio through a
Thanos/Prometheus API and, when usage crosses a configurable threshold
(default **90%**), puts the ClickHouse cluster into a **safe read-only state**:

- `SYSTEM STOP MERGES`, `SYSTEM STOP TTL MERGES`, `SYSTEM STOP MOVES`
  (the last also stops TTL moves) — nothing new gets written to S3.
- The application user(s) (e.g. `default`) are made **read-only** so no new
  inserts land, while an **admin** user can still `SELECT` and, crucially,
  **delete data** (`ALTER TABLE ... DROP PARTITION`) to free space.

When usage drops back below the (configurable) unlock threshold, the guard
**automatically restores** normal operation.

Everything runs **100% air-gapped**. All Python dependencies are baked into the
image; the image is shipped as a `.tar` for `docker load`.

---

## How the lock works (and why it's safe with GitOps)

The clusters here are managed by the ClickHouse operator under ArgoCD, and the
`default` user is defined in XML — so `ALTER USER` cannot change it, and the guard
must **not** touch the `ClickHouseInstallation` CR (ArgoCD would revert it).

Instead the guard creates a **SQL settings profile** and assigns it to the
locked users:

```sql
CREATE SETTINGS PROFILE IF NOT EXISTS s3guard_readonly SETTINGS readonly = 1 TO default;
```

The assignment lives on the *profile* object (SQL-managed access storage), not
on the XML-defined user, so it works without editing operator config and
survives independently of the CR. Unlock simply drops the profile:

```sql
DROP SETTINGS PROFILE IF EXISTS s3guard_readonly;
```

`readonly = 1` blocks INSERT/DDL for the locked user but still allows SELECT.
The guard's own admin user has its own profile and is unaffected.
**This was verified end-to-end against a real ClickHouse** (see `tests/e2e/`).

The guard **re-asserts the full lock every cycle** while locked. `SYSTEM STOP …`
state is in-memory and per-node, so re-asserting heals any node that restarted;
all statements are idempotent.

State is **derived, not stored**: on startup the guard checks whether the
settings profile exists to learn whether the cluster is already locked, then
converges to the metric-driven desired state. No PVC, no leader election.

---

## Repository layout

```
app/                     Python application (stdlib + requests + PyYAML)
  config.py              YAML + env-var config loading & validation
  thanos.py              Thanos instant-query client
  clickhouse.py          lock/unlock over the HTTP interface, node targeting
  guard.py               state machine + orchestration
  metrics.py             Prometheus text-format registry (hand-rolled)
  server.py              /healthz /readyz /metrics
  main.py                entrypoint & control loop
tests/                   pytest unit tests (mocked HTTP)
tests/e2e/               live ClickHouse + mock-Thanos end-to-end check
Dockerfile               python:3.12-slim, non-root, OpenShift arbitrary-UID
build.sh                 buildx (linux/amd64) -> docker save -> image .tar
clickhouse-s3-guard-1.0.0.tar          prebuilt image (deliverable)
helm/clickhouse-s3-guard/              Helm chart
helm/clickhouse-s3-guard-1.0.0.tgz     packaged chart (deliverable)
```

---

## Air-gapped install

### 1. Load & push the image

The prebuilt image is `clickhouse-s3-guard-1.0.0.tar` (linux/amd64). On a host
with access to your Artifactory:

```bash
docker load -i clickhouse-s3-guard-1.0.0.tar
docker tag clickhouse-s3-guard:1.0.0 <artifactory>/<repo>/clickhouse-s3-guard:1.0.0
docker push <artifactory>/<repo>/clickhouse-s3-guard:1.0.0
```

To rebuild from source on an internet-connected host: `./build.sh 1.0.0`.

### 2. Prepare the ClickHouse admin user

The guard connects as an admin user that can manage access and run SYSTEM
commands. Grant (once, via your normal GitOps user management):

```sql
-- minimum privileges the guard needs
GRANT CREATE SETTINGS PROFILE, DROP SETTINGS PROFILE ON *.* TO admin;
GRANT SYSTEM MERGES, SYSTEM TTL MERGES, SYSTEM MOVES ON *.* TO admin;
-- if kill_insert_queries is enabled:
GRANT KILL QUERY ON *.* TO admin;
```

(An admin user with `access_management=1` already covers all of these.)

### 3. Configure & install with Helm

Edit `helm/clickhouse-s3-guard/values.yaml` (or supply your own overrides). The
important fields:

| Value | Meaning |
|---|---|
| `image.repository` / `image.tag` | your Artifactory image |
| `config.thanos.url` | Thanos query endpoint |
| `config.thanos.account` | Ceph account watched (used in the default PromQL) |
| `config.clickhouse.host` | ClickHouse cluster service DNS |
| `config.clickhouse.username` | admin user (must NOT be in `locked_users`) |
| `config.clickhouse.cluster_name` | name in `system.clusters` / `ON CLUSTER` |
| `config.clickhouse.locked_users` | users made read-only (e.g. `[default]`) |
| `config.guard.threshold_pct` | lock threshold (default 90) |
| `config.guard.unlock_threshold_pct` | unlock threshold (default = lock) |
| `secret.*` | Thanos API key + ClickHouse password |

Secrets — two options:

- **Chart-managed** (simplest): set `secret.thanosApiKey` and
  `secret.clickhousePassword`.
- **GitOps-friendly**: create a Secret out-of-band with keys `THANOS_API_KEY`
  and `CLICKHOUSE_PASSWORD`, then set `secret.existingSecret: <name>`.

Install (one release per cluster):

```bash
helm install ch-guard-mycluster helm/clickhouse-s3-guard-1.0.0.tgz \
  -n <namespace> \
  -f my-values.yaml
```

### 4. Verify

```bash
kubectl -n <ns> logs deploy/ch-guard-mycluster-clickhouse-s3-guard -f
kubectl -n <ns> port-forward svc/ch-guard-mycluster-clickhouse-s3-guard 8080:8080
curl -s localhost:8080/metrics | grep s3guard_
```

**Tip:** set `config.guard.dry_run: true` for the first rollout — the guard
logs exactly what it *would* do without changing anything. Flip to `false` once
you've confirmed the metric reads and thresholds look right.

---

## Configuration reference

See `helm/clickhouse-s3-guard/values.yaml` for the full annotated config. Notes:

- **Ceph metrics.** Defaults query
  `ceph_accounts_actual_used_quota{account="<account>"}` and
  `ceph_account_max_quota{account="<account>"}`, ratio = used/max*100. If your
  exporter uses different labels, set `config.thanos.query_used` /
  `query_max` to full PromQL expressions (they must each resolve to a **single**
  series).
- **Execution strategy.**
  - `on_cluster` (default) — runs statements with `ON CLUSTER '<name>'`
    (needs Keeper/ZooKeeper distributed DDL; standard for replicated clusters).
  - `per_node` — discovers replicas from `system.clusters` and hits each node's
    HTTP port directly (use if you don't want distributed DDL).
  - `single_node` — only the configured endpoint (tests / single-node).
- **Failure handling.** If Thanos is unreachable or the metric is missing, the
  guard **holds its current state** and, after
  `failure_checks_before_alert` consecutive failures, sets `s3guard_alert=1`.
  It never locks the cluster because of a monitoring blip.
- **Hysteresis.** Set `unlock_threshold_pct` below `threshold_pct` to avoid
  flapping around the boundary.

---

## Exposed metrics (`/metrics`)

| Metric | Meaning |
|---|---|
| `s3guard_state` | 0 = normal, 1 = locked |
| `s3guard_storage_used_pct` | current Ceph usage percent |
| `s3guard_storage_used_bytes` / `_max_bytes` | raw quota values |
| `s3guard_threshold_pct` / `_unlock_threshold_pct` | configured thresholds |
| `s3guard_thanos_up` / `s3guard_clickhouse_up` | last-interaction health |
| `s3guard_consecutive_failures` | consecutive failed checks |
| `s3guard_alert` | 1 when failures reached the alert limit |
| `s3guard_last_check_timestamp_seconds` / `_last_success_…` | freshness |
| `s3guard_lock_transitions_total` / `_unlock_transitions_total` | counters |
| `s3guard_check_errors_total` | total failed checks |

Suggested alerts: `s3guard_state == 1` (cluster locked, needs attention);
`s3guard_alert == 1` (guard blind); `time() - s3guard_last_success_timestamp_seconds > 5m`
(guard stuck).

---

## Runbook — cluster is LOCKED (`s3guard_state = 1`)

1. **Confirm** it's a real space issue: `curl …/metrics | grep s3guard_storage_used_pct`.
2. **Free space using the ClickHouse admin user** — the safe path:
   ```sql
   -- inspect what's on the cold (s3) volume
   SELECT database, table, partition, disk_name, sum(bytes_on_disk) AS b
   FROM system.parts WHERE active AND disk_name LIKE '%s3%'
   GROUP BY 1,2,3,4 ORDER BY b DESC LIMIT 20;

   -- drop old partitions to reclaim S3 space
   ALTER TABLE db.table DROP PARTITION 'YYYYMM';
   ```
   > **NEVER delete objects directly from the Ceph bucket.** ClickHouse tracks
   > every S3 object in its metadata; deleting objects out from under it is
   > exactly what causes the corruption this guard exists to prevent. Always
   > delete through ClickHouse.
3. **Wait.** Once usage drops below the unlock threshold for
   `checks_to_unlock` consecutive checks (default 3 × 60s), the guard unlocks
   automatically. No manual action needed.
4. **Manual override**, if ever required:
   ```sql
   DROP SETTINGS PROFILE IF EXISTS s3guard_readonly;   -- re-enable inserts
   SYSTEM START MERGES; SYSTEM START TTL MERGES; SYSTEM START MOVES;
   ```
   (The guard will re-lock on the next cycle if usage is still high.)

### Caveats

- Settings profiles apply to **new sessions**. Clients holding long-lived
  native-protocol connections may keep inserting until they reconnect. Enable
  `config.clickhouse.actions.kill_insert_queries` to `KILL` their running
  inserts at lock time.
- The guard is single-replica by design (in-memory state). If its pod is down,
  the cluster is simply unguarded — it does not fail the cluster.

---

## Development / testing

```bash
python -m venv .venv && ./.venv/bin/pip install -r requirements.txt pytest
PYTHONPATH=. ./.venv/bin/python -m pytest tests/ -q          # unit tests

# end-to-end against a throwaway ClickHouse:
docker run -d --name ch -p 18123:8123 \
  -v "$PWD/tests/e2e/config/users-test.xml:/etc/clickhouse-server/users.d/zz.xml:ro" \
  clickhouse/clickhouse-server:24.8
PYTHONPATH=. ./.venv/bin/python tests/e2e/run_e2e.py
```
