# midpoint-exporter

A [Prometheus](https://prometheus.io/) exporter for [midPoint](https://evolveum.com/midpoint/), the
open source identity governance and administration platform by Evolveum.

It reads midPoint from the outside, over the REST API and the actuator, and needs no change to
midPoint: no agent, no extra library, no restart. It delivers the metrics both ways:

- **pull**: Prometheus scrapes `/metrics`, as with any exporter;
- **push**: the exporter sends the metrics itself by Prometheus remote write. This is for a
  midPoint that Prometheus cannot reach, typically one in a DMZ, where connections are allowed
  out but not in.

Both can be on at once. Dashboards and alert rules for these metrics are in
[midpoint-grafana-dashboards](https://github.com/lukas-pastva/midpoint-grafana-dashboards).

```
        pull                                      push (remote write)

  Prometheus ──scrape──▶ exporter           DMZ │ monitoring network
                            │                   │
                            ▼          midPoint ◀── exporter ──HTTPS──▶ Prometheus / Mimir /
                         midPoint               │                       VictoriaMetrics / Thanos
```

## Why an exporter at all

midPoint ships Spring Boot Actuator with the `metrics` endpoint, but without a Prometheus registry:
there is no `/actuator/prometheus` to scrape, and according to the lab notes linked
[below](#others-who-did-this-before), adding the registry jar does not create one. What the
actuator has, it gives out one meter per request, as JSON. And the things an identity team asks about are not JVM meters at all:
is the HR feed reachable, did last night's reconciliation finish, how many accounts have no owner,
how long has an approval been waiting. Those are objects in the repository, and the REST API is
the supported way to read them.

## What it exports

Every name starts with `midpoint_`. `GET /metrics` of a running exporter has the help text of
each one.

| Collector | Metrics | Source |
|---|---|---|
| `probe` | `midpoint_up`, `midpoint_probe_success{probe}`, `midpoint_probe_duration_seconds{probe}`, `midpoint_build_info{version,build,branch}` | `/actuator/health` (no credentials), `/ws/rest/self`, `/actuator/info` |
| `actuator` | JVM, Tomcat, process and system meters, named as Micrometer's Prometheus registry would name them plus the prefix: `midpoint_jvm_memory_used_bytes{area}`, `midpoint_jvm_gc_pause_seconds_count`/`_sum`/`_max`, `midpoint_tomcat_global_request_seconds_count`/`_sum`, `midpoint_tomcat_global_error_total`, `midpoint_tomcat_threads_busy_threads`, `midpoint_tomcat_sessions_active_current_sessions`, `midpoint_process_cpu_usage`, `midpoint_disk_free_bytes`, ... | `/actuator/metrics/<meter>`, 40 meters by default |
| `nodes` | `midpoint_node_info`, `midpoint_node_up`, `midpoint_node_scheduler_running`, `midpoint_node_error`, `midpoint_node_last_check_in_timestamp_seconds` (all by `node`) | `/ws/rest/nodes` |
| `resources` | `midpoint_resource_up`, `midpoint_resource_availability{status}`, `midpoint_resource_maintenance`, `midpoint_resource_availability_change_timestamp_seconds` (all by `resource`) | `/ws/rest/resources?options=noFetch` |
| `tasks` | `midpoint_tasks{execution_state}`; for every open root task (by `task`): `midpoint_task_execution_state{state}`, `midpoint_task_last_run_result{result}`, `midpoint_task_last_run_start_timestamp_seconds`, `..._finish_timestamp_seconds`, `..._duration_seconds`, `midpoint_task_progress`, `midpoint_task_items{outcome}`, `midpoint_task_recurring`, `midpoint_task_schedule_interval_seconds` | `/ws/rest/tasks/search` |
| `inventory` | `midpoint_objects{type}`, `midpoint_users{status}`, `midpoint_shadows{resource,kind,intent}`, `midpoint_shadows_dead{...}`, `midpoint_shadows_by_situation{...,situation}`, `midpoint_cases_open`, `midpoint_work_items_open`, `midpoint_work_item_oldest_open_timestamp_seconds`, `midpoint_certification_campaigns{state}` | searches that return a count (`X-Total-Count`), every 5 minutes |
| (the exporter itself) | `midpoint_exporter_collector_success{collector}`, `..._duration_seconds`, `..._last_success_timestamp_seconds`, `midpoint_exporter_http_requests_total{collector,code}`, `midpoint_exporter_authentication_paused`, `..._authentication_failures_total`, `midpoint_exporter_remote_write_*` | |

A few things to know when reading them:

- **The collectors run on a timer, not on scrape.** A round costs midPoint about 60 requests, and
  in push mode there is no scrape. Scraping more often than `interval` returns the same values.
- **A failed collector exports nothing.** Its series disappear (in push mode they end with a
  staleness marker) and `midpoint_exporter_collector_success` is 0. You see a gap, never the
  last value that happened to be read.
- **Request metrics come from Tomcat**, as a count and a total time: there is an average latency
  (`rate(sum) / rate(count)`) but no percentiles, and the exporter's own requests are in it.
- **Resource status is what midPoint last saw.** midPoint updates it when it uses or tests a
  resource, not on a schedule; the exporter never makes midPoint contact a resource.
- **Task item counters are per run**, so they are gauges. `rate()` on them is meaningless.
- **Shadows are counted per object type of a resource**: kind and intent, such as
  `account/default` or `entitlement/group`. Shadows midPoint could not classify are not in the
  numbers. Counting never contacts the resource (`noFetch`); it costs one search per object type
  plus six for every one that is not empty, each `inventory.interval`.

## Running it

The exporter needs the address of midPoint and a user:

```bash
export MIDPOINT_URL=https://midpoint.example.com/midpoint
export MIDPOINT_USERNAME=exporter
export MIDPOINT_PASSWORD=...            # or MIDPOINT_PASSWORD_FILE=/run/secrets/midpoint
midpoint-exporter                       # pull: http://localhost:9740/metrics
```

Push, alone or together with pull:

```bash
export REMOTE_WRITE_URL=https://prometheus.example.com/api/v1/write
export REMOTE_WRITE_USERNAME=dmz REMOTE_WRITE_PASSWORD=...     # or REMOTE_WRITE_BEARER_TOKEN
export REMOTE_WRITE_LABELS=instance=midpoint-prod,environment=dmz
midpoint-exporter -web.listen-address=""                       # push only
```

A container image for amd64 and arm64 is at `ghcr.io/lukas-pastva/midpoint-exporter`:

```bash
docker run -p 9740:9740 -e MIDPOINT_URL -e MIDPOINT_USERNAME -e MIDPOINT_PASSWORD \
    ghcr.io/lukas-pastva/midpoint-exporter:0.2.1
```

On a plain server, without containers: every
[release](https://github.com/lukas-pastva/midpoint-exporter/releases) carries the binary for
Linux (amd64 and arm64) with its checksums. The archive also holds the role for midPoint and a
systemd unit, `midpoint-exporter.service`, whose first lines say which files it expects:

```bash
v=0.2.1
curl -fsSLO https://github.com/lukas-pastva/midpoint-exporter/releases/download/v$v/midpoint-exporter-$v.linux-amd64.tar.gz
curl -fsSL https://github.com/lukas-pastva/midpoint-exporter/releases/download/v$v/sha256sums.txt | sha256sum -c --ignore-missing
tar xzf midpoint-exporter-$v.linux-amd64.tar.gz
install -m 0755 midpoint-exporter-$v.linux-amd64/midpoint-exporter /usr/local/bin/
```

A playbook that does this, next to midPoint itself, is in
[midpoint-ansible](https://github.com/lukas-pastva/midpoint-ansible).

In Kubernetes, with the chart in this repository:

```bash
kubectl -n midpoint create secret generic midpoint-exporter --from-literal=password=...
helm install midpoint-exporter ./charts/midpoint-exporter -n midpoint \
    --set midpoint.url=http://midpoint:8080/midpoint \
    --set midpoint.existingSecret=midpoint-exporter \
    --set serviceMonitor.enabled=true            # with the Prometheus Operator
```

Point `midpoint.url` at the Service, not at the ingress: a single sign-on proxy in front of
midPoint answers with a redirect to a login page, which the exporter reports as a failure.

### Several midPoints

One exporter reads one midPoint. For a fleet, run one exporter per midPoint and tell them apart
by labels: `instance` names the midPoint, free labels such as `env` and `country` group them.
The chart does it from one list. It puts the same labels on scraped and on pushed series, so a
dashboard does not have to know which way a given midPoint delivers:

```yaml
serviceMonitor:
  enabled: true                       # what the midPoints have in common goes to the top level
instances:
  - name: prod-sk
    instance: midpoint.example.sk
    labels: {env: prod, country: sk}
    midpoint:
      url: http://midpoint.midpoint.svc:8080/midpoint
      existingSecret: midpoint-exporter-prod-sk
  - name: test-cz                     # Prometheus cannot reach this one: it pushes
    instance: midpoint-test.example.cz
    labels: {env: test, country: cz}
    midpoint:
      url: https://midpoint-test.example.cz/midpoint
      existingSecret: midpoint-exporter-test-cz
    serviceMonitor:
      enabled: false
    remoteWrite:
      url: https://prometheus.example.com/api/v1/write
```

Every entry becomes its own Deployment, so a slow or locked midPoint does not hold the others
back, and each has its own Secret. An exporter that runs next to a midPoint in a DMZ, outside
this cluster, gets the same labels through `REMOTE_WRITE_LABELS=instance=...,env=...,country=...`.

The dashboards in [midpoint-grafana-dashboards](https://github.com/lukas-pastva/midpoint-grafana-dashboards)
have a fleet view of all midPoints and filter by `env` and `country`.

### Push mode

The receiver is anything that accepts Prometheus remote write 1.0: Prometheus started with
`--web.enable-remote-write-receiver` (in kube-prometheus-stack:
`prometheus.prometheusSpec.enableRemoteWriteReceiver: true`), Grafana Mimir, VictoriaMetrics,
Thanos Receive, Cortex.

- A pushed series has nobody to label it, so the exporter adds `job` (default `midpoint`) and
  `instance` (default: the host of `MIDPOINT_URL`); set your own, and labels such as `env`, with
  `REMOTE_WRITE_LABELS`. The chart sets them from `job`, `instance` and `labels`.
- While the receiver is unreachable, rounds wait in memory (`remote-write.queue-size`, 120 by
  default, two hours at the default interval) and are sent oldest first. Beyond that the oldest
  are dropped and counted in `midpoint_exporter_remote_write_dropped_samples_total`. The queue
  does not survive a restart of the exporter.
- A request the receiver refuses (4xx other than 429) is dropped, not retried. Prometheus
  refuses samples that are more than about an hour older than its newest ones, so after a long
  outage the oldest rounds of the queue are lost unless the receiver accepts late samples
  (`storage.tsdb.out_of_order_time_window: 2h`; in kube-prometheus-stack
  `prometheus.prometheusSpec.tsdb.outOfOrderTimeWindow`).
- An outgoing proxy is taken from `HTTPS_PROXY` / `NO_PROXY`.
- If you push and scrape the same exporter into one Prometheus, give the pushed series their
  own `job`, or every series exists twice.

### Settings

Every flag has an environment variable. Secrets come from the environment or a file, never
from a flag.

| Flag | Environment | Default | |
|---|---|---|---|
| `-midpoint.url` | `MIDPOINT_URL` | `http://localhost:8080/midpoint` | Base URL with the context path |
| `-midpoint.username` | `MIDPOINT_USERNAME` | | |
| `-midpoint.password-file` | `MIDPOINT_PASSWORD`, `MIDPOINT_PASSWORD_FILE` | | |
| `-midpoint.timeout` | `MIDPOINT_TIMEOUT` | `15s` | One request |
| `-midpoint.ca-file`, `-midpoint.insecure-skip-verify` | `MIDPOINT_CA_FILE`, `MIDPOINT_INSECURE_SKIP_VERIFY` | | TLS towards midPoint |
| `-midpoint.auth-backoff` | `MIDPOINT_AUTH_BACKOFF` | `15m` | Pause after a 401, see below |
| `-interval` | `INTERVAL` | `1m` | How often midPoint is read and metrics are pushed |
| `-inventory.interval` | `INVENTORY_INTERVAL` | `5m` | How often objects are counted |
| `-collectors` | `COLLECTORS` | all | `probe,actuator,nodes,resources,tasks,inventory` |
| `-actuator.meters` | `ACTUATOR_METERS` | built-in selection | `all`, or a list of meter names |
| `-actuator.prefix` | `ACTUATOR_PREFIX` | `midpoint_` | |
| `-tasks.limit` | `TASKS_LIMIT` | `200` | Open root tasks exported one by one |
| `-inventory.types` | `INVENTORY_TYPES` | `users,roles,orgs,services,archetypes,resources,cases,accessCertificationCampaigns` | REST names |
| `-inventory.shadow-kinds` | `INVENTORY_SHADOW_KINDS` | `account,entitlement,generic` | Object types of other kinds are not counted |
| `-web.listen-address` | `LISTEN_ADDRESS` | `:9740` | Empty: no listener |
| `-web.self-metrics` | `SELF_METRICS` | `false` | Go runtime metrics of the exporter |
| `-remote-write.url` | `REMOTE_WRITE_URL` | | Empty: no pushing |
| `-remote-write.username`, `-remote-write.password-file` | `REMOTE_WRITE_USERNAME`, `REMOTE_WRITE_PASSWORD(_FILE)` | | HTTP Basic |
| `-remote-write.bearer-token-file` | `REMOTE_WRITE_BEARER_TOKEN(_FILE)` | | |
| `-remote-write.headers` | `REMOTE_WRITE_HEADERS` | | `name=value,...`, e.g. `X-Scope-OrgID=team` |
| `-remote-write.labels` | `REMOTE_WRITE_LABELS` | `job=midpoint,instance=<host>` | Added to pushed series |
| `-remote-write.queue-size` | `REMOTE_WRITE_QUEUE_SIZE` | `120` | Rounds kept during an outage |
| `-remote-write.timeout` | `REMOTE_WRITE_TIMEOUT` | `30s` | |
| `-remote-write.ca-file`, `-remote-write.insecure-skip-verify` | `REMOTE_WRITE_CA_FILE`, `REMOTE_WRITE_INSECURE_SKIP_VERIFY` | | TLS towards the receiver |
| `-log.format` | `LOG_FORMAT` | `text` | or `json` |

## The user in midPoint

Do not give the exporter the administrator. `deploy/role-metrics-exporter.xml` (and its JSON twin
for `POST /ws/rest/roles`) is a read-only role with exactly what the exporter uses:

- actuator: `metrics` and `info`;
- REST: `getSelf`, `getObjects`, `searchObjects`;
- read of the *items* the metrics are made of, type by type. Of a user that is the name and the
  activation status, of a shadow the resource, kind, intent, situation and the dead flag, of a resource
  the name, the operational state and the kind and intent of its object types. The role does not open the connector configuration of
  resources (it holds credentials), the node secret, account attributes or personal data.

Import the role, create a user, assign the role, set a password.

If you trim the role, keep every item the exporter *filters* by. midPoint does not refuse a search
whose filter names an item the user may not read: it answers `200` with no objects, so the metric
quietly becomes zero. Up to v0.1.1 the role lacked the `intent` of shadows and every
`midpoint_shadows` series was 0 under it. A test (`role_test.go`) now ties the filters to the role.

Two things about that user are worth knowing before the first night shift:

- **Lockout.** midPoint locks a user after a few failed logins, and each further attempt keeps
  the lock on (observed in the lab linked below, with the default security policy). A poller with
  an expired password would lock its account for good. The exporter
  therefore stops after the first `401`: nothing that needs the credentials is sent for
  `midpoint.auth-backoff`, then one request tries again. `midpoint_exporter_authentication_paused`
  is 1 meanwhile, and `midpoint_up` keeps working, because the health endpoint needs no login.
- **Audit.** Every request is a login without a session. Whether midPoint writes an audit record
  for each is decided by `audit/eventRecording/recordSessionlessAccess` in the system
  configuration. With the configuration midPoint 4.11.2 starts with (no `audit` element) it does
  not: about 200 authenticated requests of the exporter and three refused logins left no row in
  `ma_audit_event`. If you record sessionless access, `midpoint_exporter_http_requests_total`
  tells how many requests there are; lower `interval` or the list of meters if that is too many
  for your audit table.

## What has been tested

| Check | Result |
|---|---|
| Unit tests (`go test -race ./...`): a stand-in midPoint with answers copied from 4.11.2, and a remote write receiver that decodes what it gets | 16 tests pass. They cover every collector, the quirks of midPoint's JSON, the pause after a `401`, a midPoint that is down, object types of resources, remote write encoding, external labels, staleness markers, retry, rejection, the bounded queue, and that the role lets the exporter read every item it filters by |
| The exporter, pull mode, against the public demo of midPoint (4.11.2, three resources, as its administrator) | Every collector succeeds, about 380 series, no request refused. A round takes midPoint about 60 requests and under 2 seconds; counting objects adds about 60 more every five minutes |
| Push mode, the same demo into Prometheus 3 started with `--web.enable-remote-write-receiver` | 237 series arrive with `job`, `instance` and the extra label; nothing in the log of Prometheus. With the receiver stopped for a minute the rounds wait in the queue and arrive afterwards, in order, without a gap and without a dropped sample |
| The role in `deploy/`, on midPoint 4.11.2: imported as JSON and as XML, assigned to a test user, and every REST request of the exporter sent as that user (`Switch-To-Principal`) | All answered `200`, and every count equals the one the administrator gets (the comparison found the missing `intent` item described above). A node comes back without its secret; a resource with its name, state and the kind and intent of its object types, without its configuration; a change, a raw read and the system configuration answer `403` |
| The role with a real login: a user `exporter` with nothing but that role, on midPoint 4.11.2 in Kubernetes | All six collectors succeed, the actuator ones included (impersonation could not test those). Objects, users by status, tasks by state, shadows per object type, linked and dead shadows and open cases equal what the administrator counts at the same moment |
| What the polling leaves in the audit, read from `ma_audit_event` of that midPoint | Nothing, with the default configuration: see *Audit* above |
| Push the way a midPoint in a DMZ would do it: over the internet to `https://.../api/v1/write` of a Prometheus behind Cloudflare and ingress-nginx, HTTP Basic from a Secret (`remoteWrite.existingSecret`) | Requests answered `204`, 237 series arrive, nothing dropped. The ingress exposes that one path only; without the password it answers `401` |
| The Helm chart | `helm lint` and `helm template`, for one midPoint and for a list of them. Installed by Argo CD with two entries in `instances`: one midPoint scraped through a `ServiceMonitor` of kube-prometheus-stack, one pushing to the remote write receiver of the same Prometheus; both arrive with the same `job` and their own `instance`, `env` and `country` |

Not tested: midPoint versions other than 4.11.2, a cluster of several nodes, and push against
Grafana Mimir, VictoriaMetrics or Thanos.

## Others who did this before

- [We-Know-Identity/monitoring-setup](https://github.com/We-Know-Identity/monitoring-setup) is a
  careful lab for midPoint 4.8 and 4.11 with a Python exporter for actuator meters and tasks, alert
  rules and a dashboard. Its notes are where the lockout behaviour and the fate of the Prometheus
  registry jar are written down; both are quoted above.
- [tomaspekarovic/midpoint-exporter](https://github.com/tomaspekarovic/midpoint-exporter): a small
  Go exporter for task and resource status.
- `inalogy/midpoint-prometheus-exporter` on Docker Hub: an image without a description or public
  source.

None of them pushes, and none counts the objects midPoint manages, which is why this one exists.

## Building

```bash
go test -race ./...
go build -ldflags "-X main.version=$(git describe --tags --always)" .
docker build --build-arg VERSION=dev -t midpoint-exporter .
```

A tag `v*` makes the CI publish the container image and a release with the Linux binaries.

## Licence

[MIT](LICENSE). Evolveum and anybody else may take it, with or without changes.

This project is not affiliated with or endorsed by Evolveum. midPoint is a trademark of Evolveum.
