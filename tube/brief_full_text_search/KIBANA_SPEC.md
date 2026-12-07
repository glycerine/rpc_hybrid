# KIBANA_SPEC.md — Elasticsearch wire compatibility required to run Kibana

**Status:** draft v0.1, 2026-12-06
**Target:** Kibana `9.7.0` (Kibana `main` at commit `f5b045bb6cf2`, 2026-12-06). Pin a released Kibana version for your first milestone and update this spec against that tag. This is checked out locally in ~/go/src/github.com/elastic/kibana too for reference.
**Audience:** implementers of the brief full-text-search server in Go.

---

## 0. How to read this document

Kibana is not a small client of Elasticsearch (ES). It stores *all of its own state* in ES. That includes saved objects, the task queue, alerts, the event log and usage counters. It runs schema migrations against ES on every start, and it uses ES as a distributed lock and job queue. Supporting Kibana therefore means supporting four kinds of ES behaviour:

1. a **handshake** that convinces Kibana it is talking to a compatible ES;
2. a **document store with optimistic concurrency** (`_seq_no`/`_primary_term`), aliases, mappings, write blocks and near-real-time refresh semantics;
3. a **search engine** that implements the subset of Query DSL and aggregations that Kibana's apps generate;
4. a long tail of **resource-management APIs** (index templates, ILM, data streams, pipelines, security). Plugins call these at startup.

The endpoints are grouped into **tiers**. A tier is a milestone. Each tier lists what Kibana does with an endpoint and why. It also gives the request parameters Kibana actually sends, the behaviour and response shape you must reproduce, and the error contracts Kibana branches on. A **Tests** section closes each tier, and §11 describes the cross-cutting test infrastructure.

| Tier | Goal | You can... |
|---|---|---|
| T0 | Handshake | get Kibana past "Unable to retrieve version information from Elasticsearch nodes" |
| T1 | Saved-objects storage and migrations | get Kibana to boot to a working UI |
| T2 | Task manager | stop background-job error spam; alerting and reporting become possible |
| T3 | Data views, Discover, Dashboards, Lens | do actual search and visualisation of user data |
| T4 | Plugin resource APIs | get green plugin status instead of `degraded` |
| T5 | Optional: ES\|QL, SQL, EQL, security, ML, transforms | use specialised apps |

### 0.1 Evidence and confidence

Each requirement is tagged with where it came from:

- **[src]** read directly in the Kibana 9.7.0 source. File paths are given so you can re-check them when you bump versions.
- **[es]** standard ES REST behaviour that Kibana's client relies on, from the ES API reference.
- **[capture]** a requirement this spec infers but has not verified line by line. Confirm it with the traffic-capture method in §11.2 before treating it as final.

**The capture method in §11.2 is the authoritative source of truth, not this document.** Kibana has more than 200 plugins and calls well over a hundred distinct ES APIs. The exact set depends on Kibana version, license level and configuration. Use this spec to plan the work and capture to close the gaps.

---

## 1. Global protocol requirements (all tiers)

### 1.1 Transport

- HTTP/1.1, default port 9200. TLS optional (Kibana `elasticsearch.ssl.*`).
- Kibana uses keep-alive connection pools with many concurrent sockets. Do not serialise requests per connection.
- Support `HEAD` on every endpoint that ES supports `HEAD` on. It returns the same status code as `GET`, with no body.
- Accept request bodies on `GET` as well as `POST`. The ES JS client sends search bodies with `POST`, but other tools use `GET` with a body.
- Accept `Content-Encoding: gzip` requests and honour `Accept-Encoding: gzip` [es].
- Size limits: Kibana handles `413 Request Entity Too Large` from `_bulk` explicitly and splits batches [src: `migration-server-internal/src/actions/bulk_overwrite_transformed_documents.ts`]. Pick a limit (ES default `http.max_content_length` = 100 MB) and return 413 above it.

### 1.2 Headers

| Direction | Header | Requirement |
|---|---|---|
| Response | `X-Elastic-Product: Elasticsearch` | **Mandatory on every response, including errors and 404s.** Kibana treats a 404 without this header as coming from a proxy, not from ES. Some code paths then refuse to act on it, for example deleting saved objects. The official client also refuses to work at all if this header is absent. [src: `elasticsearch/server-internal/src/supported_server_response_check.ts`] |
| Response | `Content-Type` | `application/json` for normal responses, or `application/vnd.elasticsearch+json;compatible-with=9` if the request used that media type. Also mirror charset handling. |
| Request | `Accept` / `Content-Type: application/vnd.elasticsearch+json; compatible-with=9` | Treat it as `application/json`. Reject `compatible-with=N` for N other than your major (or N-1 if you choose to support REST compatibility). Return 400 `media_type_header_exception` otherwise. [es] |
| Request | `Content-Type: application/x-ndjson` / `application/vnd.elasticsearch+x-ndjson; compatible-with=9` | `_bulk` and `_msearch` bodies. |
| Request | `X-Elastic-Product-Origin: kibana` | Kibana sends this on internal requests [src: `client-server-internal/src/headers.ts`]. ES uses it to allow access to *system indices* without deprecation warnings. You may ignore it, or use it to gate access to `.kibana*` indices (§1.7). |
| Request | `X-Opaque-Id` | Kibana sends a per-request ID. Echo it back in the response header `X-Opaque-Id` and include it in your slow and audit logs. |
| Request | `traceparent` | W3C trace context. Ignore it or propagate it. |
| Request | `Authorization` | `Basic`, `Bearer` or `ApiKey`. If you implement no security, accept anything (see §9). |
| Response | `Warning: 299 Elasticsearch-9.7.0 "..."` | Deprecation warnings. Optional, but Kibana logs them, so never emit spurious ones. |
| Response | `X-Elasticsearch-Async-Id`, `X-Elasticsearch-Async-Is-Running` | **Required for async search** (§6.4). Kibana reads the search ID and the running state from these headers, not only from the body. [src: `data/server/search/strategies/ese_search/response_utils.ts`] |

### 1.3 Common query parameters

These must be accepted on every endpoint. An unknown parameter must produce `400 illegal_argument_exception` with reason `request [<path>] contains unrecognized parameter: [<name>]`. That matches ES, and it catches spec drift early in tests.

| Param | Semantics |
|---|---|
| `filter_path` | **Must implement.** Kibana uses it on critical paths: `nodes.*.version`, `nodes.*.http.publish_address`, `nodes.*.ip`, `nodes.*.timestamp`, `items.*.error`. Comma-separated paths with `*` (one level) and `**` (any depth) wildcards, and `-` prefix exclusion. Apply it to the response JSON after it is built. Removing all content yields `{}`. [src] |
| `pretty`, `human`, `error_trace` | Accept. `pretty` may indent. `error_trace=true` adds `stack_trace` to errors (optional). |
| `timeout`, `master_timeout` | Time values (`30s`, `300s`, `1m`, `100ms`, `-1`). Parse ES time units: `d h m s ms micros nanos`. |
| `wait_for_active_shards` | Kibana sends `all` [src: `actions/constants.ts`]. With N replicas configured, `all` means primary plus all replicas available. Map it to your replication: fail with `unavailable_shards_exception` (503) if the required copies are not available within `timeout`. |
| `ignore_unavailable`, `allow_no_indices`, `expand_wildcards` | Index-resolution options (§1.6). |

### 1.4 Error response format

Every error must have this shape [es]:

```json
{
  "error": {
    "root_cause": [{ "type": "index_not_found_exception", "reason": "no such index [foo]",
                     "index": "foo", "resource.type": "index_or_alias", "resource.id": "foo",
                     "index_uuid": "_na_" }],
    "type": "index_not_found_exception",
    "reason": "no such index [foo]",
    "index": "foo", "resource.type": "index_or_alias", "resource.id": "foo", "index_uuid": "_na_"
  },
  "status": 404
}
```

Kibana branches on `error.type`. In some places it also matches **substrings of `error.reason` in order**, so reason strings are part of the contract. The table lists the types Kibana is known to check, with status and required reason format.

| `type` | HTTP | When | Reason format Kibana matches |
|---|---|---|---|
| `index_not_found_exception` | 404 | target index/alias missing | `no such index [<name>]` |
| `resource_already_exists_exception` | 400 | create existing index | `index [<name>/<uuid>] already exists` |
| `version_conflict_engine_exception` | 409 | OCC failure, `op_type=create` on existing id | `[<id>]: version conflict, ...` |
| `document_missing_exception` | 404 | `_update` without upsert on missing doc | `[<id>]: document missing` |
| `cluster_block_exception` | 403 | write to index with `index.blocks.write=true` | **must contain, in order:** `index [` … `] blocked by: [FORBIDDEN/8/` … ` (api)]`. Use exactly `index [<name>] blocked by: [FORBIDDEN/8/index write (api)];` [src: `actions/es_errors.ts`] |
| `strict_dynamic_mapping_exception` | 400 | unmapped field into `dynamic: strict` mapping | `[<path>] mapping set to strict, dynamic introduction of [<field>] within [<path>] is not allowed` |
| `document_parsing_exception` / `mapper_parsing_exception` | 400 | value does not fit mapping | free text |
| `illegal_argument_exception` | 400 | bad params, incompatible mapping update | free text |
| `unavailable_shards_exception` | 503 | not enough copies for `wait_for_active_shards` | free text |
| `search_phase_execution_exception` | 400/500/503 | search failure; wraps `caused_by` and `failed_shards` | Kibana retries some cases [src: `pickup_updated_mappings.ts`] |
| `timeout_exception`, `receive_timeout_transport_exception` | 408/500 | `_tasks` wait timed out | Kibana maps these to "wait for task timeout" [src: `actions/wait_for_task.ts`] |
| `resource_not_found_exception` | 404 | unknown task ID, async search ID, PIT ID | — |
| `search_context_missing_exception` | 404 | expired PIT or scroll | — |
| `parsing_exception`, `x_content_parse_exception` | 400 | malformed JSON or unknown query clause | include `line` and `col` if you can |
| `script_exception` | 400 | unsupported Painless script (§8) | include `script` and `lang` |
| `validation_exception` | 400 | shard limit etc. | — |
| `media_type_header_exception` | 400 | bad `compatible-with` | — |

**Retryable statuses.** Kibana's migration engine treats `401, 403, 408, 410, 429, 503` and connection errors as retryable, with exponential backoff [src: `actions/catch_retryable_es_client_errors.ts`]. So return 503 or 429 for transient overload or leadership changes in your cluster. **Never return 500 for a transient condition.**

### 1.5 Document metadata and concurrency model

Kibana relies on ES's per-document versioning:

- `_seq_no` (int64, monotonically increasing per shard) and `_primary_term` (int64, incremented on primary failover). Conditional writes use `if_seq_no` + `if_primary_term`. A mismatch returns `409 version_conflict_engine_exception`.
- `_version` (int64, +1 per write to the doc, starting at 1).
- With yogadb plus Hermes or Raft, a natural mapping is: shard leader epoch → `_primary_term`, and the per-shard commit index → `_seq_no`. The invariant you must keep: **(seq_no, primary_term) identifies exactly one version of a document. A conditional write succeeds iff the stored doc's pair matches exactly.**
- Saved objects encode `version` in the API as `base64(JSON([seq_no, primary_term]))`. Kibana does this itself, but it means both values must round-trip losslessly as JSON numbers. Stay below 2^53.

### 1.6 Index name resolution

Every `{index}` path segment and `index` body field accepts:

- a concrete index, an alias, or a data stream;
- comma-separated lists;
- wildcards `*` (e.g. `logs-*`, `.kibana_9.7.0_*`);
- exclusions `-foo*` inside a list;
- `_all` or `*`.

Kibana also sends **date-math index names** in some solutions, e.g. `<logs-{now/d}>`. Support these in T4 if capture shows them.

Wildcard expansion is governed by:

- `expand_wildcards`: `open` (default), `closed`, `hidden`, `all`, `none`; comma-combinable.
- **Hidden indices.** An index with setting `index.hidden: true`, or an alias with `is_hidden: true`, is excluded from wildcard matches unless `expand_wildcards` includes `hidden`. Names beginning with `.` are matched by wildcards only if the pattern itself starts with `.` (ES behaviour). Kibana's system indices are hidden.
- `ignore_unavailable=true`: missing *concrete* names are skipped silently.
- `allow_no_indices=false`: a wildcard that resolves to nothing is a 404 `index_not_found_exception`.

**Aliases.** An alias may point to several indices, with at most one `is_write_index: true`. Writes to an alias pointing to more than one index with no write index return `400 illegal_argument_exception`. `require_alias=true` on a write means: fail with `404 index_not_found_exception` if the target name is not an alias. This exists so Kibana never auto-creates a `.kibana` index with wrong mappings [src: `bulk_overwrite_transformed_documents.ts`].

**Auto-create.** Writing to a missing index auto-creates it with dynamic mapping, unless `require_alias` is set or a matching index template says otherwise (T4).

### 1.7 System indices used by Kibana

Kibana creates and owns these [src: `saved-objects/server/src/saved_objects_index_pattern.ts`] [capture for the non-saved-object ones]:

| Alias | Purpose |
|---|---|
| `.kibana` | main saved objects (config, spaces, …) |
| `.kibana_task_manager` | task queue |
| `.kibana_analytics` | dashboards, visualisations, data views, searches |
| `.kibana_ingest` | Fleet |
| `.kibana_alerting_cases` | rules, cases |
| `.kibana_security_solution` | security solution |
| `.kibana_usage_counters` | telemetry counters |
| `.kibana_search_solution` | search solution |
| `.kibana-event-log-*` (data stream) | event log (T4) |
| `.alerts-*` | alerts-as-data indices/data streams (T4) |
| `.tasks` | **owned by ES**: results of `wait_for_completion=false` tasks (§3.8) |

Each saved-object alias `X` points to a concrete hidden index named `X_<kibanaVersion>_<NNN>`, e.g. `.kibana_9.7.0_001`, with a second alias `X_<kibanaVersion>`. You must **not** special-case these names. Implement aliases and hidden indices generically.

### 1.8 Refresh and visibility semantics

Kibana's correctness depends on ES's near-real-time model:

- `GET /{index}/_doc/{id}` and `_mget` are **real-time**: they see the latest acknowledged write, even before refresh.
- `_search`, `_count`, `_msearch`, `field_caps` emptiness and aggregations see only **refreshed** data.
- `refresh` param on writes:
  - `false` (default): return immediately.
  - `true`: refresh the affected shards before responding.
  - `wait_for`: respond only after a refresh (periodic or forced) has made the write visible.
  - **Saved objects default to `wait_for`** [src: `api-server-internal/src/lib/constants.ts`].
- `POST /{index}/_refresh` forces visibility.
- Periodic refresh: `index.refresh_interval` (default `1s`, `-1` disables).

**Simplest compliant implementation:** make every acknowledged write immediately searchable. That treats `refresh` as always satisfied. It is allowed: ES guarantees a *lower bound* on visibility, not an upper bound. If your indexing pipeline batches Bleve segments, you must implement real `wait_for` instead.

---

## 2. Tier 0: handshake and cluster introspection

On startup Kibana:

1. pings;
2. polls node versions (every `elasticsearch.healthCheck.delay`, default 2.5 s);
3. samples node clocks for skew;
4. fetches license and feature info;
5. checks cluster routing settings before migrations.

Until steps 1–2 succeed with a compatible version, Kibana stays in the "waiting for Elasticsearch" state.

### 2.1 `GET /` and `HEAD /`: root info and ping

- **Used by:** the client's product check, `ping()` [src: many call sites].
- **Response 200:**

```json
{
  "name": "node-1",
  "cluster_name": "yogadb",
  "cluster_uuid": "q8Zb...22 chars base64url...",
  "version": {
    "number": "9.7.0",
    "build_flavor": "default",
    "build_type": "tar",
    "build_hash": "0000000000000000000000000000000000000000",
    "build_date": "2026-12-01T00:00:00.000Z",
    "build_snapshot": false,
    "lucene_version": "10.2.0",
    "minimum_wire_compatibility_version": "8.19.0",
    "minimum_index_compatibility_version": "8.0.0"
  },
  "tagline": "You Know, for Search"
}
```

- **Version rule** [src: `elasticsearch/server-internal/src/version_check/es_kibana_version_compatability.ts`]:
  - `version.number` must be valid semver;
  - the **major must equal** Kibana's major;
  - the **minor must be ≥** Kibana's minor;
  - a newer patch or minor produces only a warning.
  - **Make the reported version configurable** and default it to the Kibana version you test against.
- `build_flavor` must be `"default"`. `"oss"` is rejected by modern clients. [es]
- `HEAD /` returns 200 with no body and the product header.

### 2.2 `GET /_nodes` (node info, filtered)

- **Kibana sends:** `GET /_nodes?filter_path=nodes.*.version,nodes.*.http.publish_address,nodes.*.ip` [src: `version_check/nodes_version.ts`]
- **Response:**

```json
{ "nodes": { "<nodeId>": { "version": "9.7.0",
                           "http": { "publish_address": "10.0.0.5:9200" },
                           "ip": "10.0.0.5" } } }
```

- **Behaviour:**
  - one entry per *data-serving node in your cluster*;
  - node IDs are stable 22-character URL-safe base64 strings;
  - **every node's `version` must satisfy the version rule.** Kibana fails if any node is incompatible and warns on mismatches between nodes;
  - during rolling upgrades of your own cluster, keep the reported version constant or upgrade it atomically.
- **Also support** `GET /_nodes/{node_id}`, `/_nodes/{metric}` and `/_nodes/{node_id}/{metric}` for metrics `http, os, process, jvm, settings, plugins, ingest, transport, thread_pool`. Kibana Stack Monitoring and the dev tools touch these [capture]. Unknown metrics return 400.

### 2.3 `GET /_nodes/_all/stats/os` (clock skew)

- **Kibana sends:** `nodes.stats({ node_id: '_all', metric: 'os', filter_path: ['nodes.*.timestamp'] })` → `GET /_nodes/_all/stats/os?filter_path=nodes.*.timestamp` [src: `version_check/clock_skew.ts`]
- **Response:** `{ "nodes": { "<id>": { "timestamp": 1765065600123 } } }`. That is epoch milliseconds of the node's wall clock at response time.
- Kibana compares this with its own clock and warns about skew. Return true node time; do not fake it.
- `GET /_nodes/stats` (all metrics) is used by monitoring [src: `.nodes.stats(` in usage collectors] [capture]. Minimum viable shape: `{"_nodes":{"total":N,"successful":N,"failed":0},"cluster_name":"...","nodes":{id:{"timestamp":...,"name":...,"host":...,"ip":...,"roles":[...]}}}`.

### 2.4 `GET /_xpack` (license and feature info)

- **Kibana sends:** `xpack.info()` → `GET /_xpack` [src: `licensing/server/license_fetcher.ts`]. It polls periodically (default every 30 s) with retries.
- **Response:**

```json
{
  "build": { "hash": "...", "date": "2026-12-01T00:00:00.000Z" },
  "license": { "uid": "uuid-v4", "type": "basic", "mode": "basic", "status": "active" },
  "features": {
    "security":   { "available": true,  "enabled": false },
    "ml":         { "available": false, "enabled": false },
    "watcher":    { "available": false, "enabled": false },
    "graph":      { "available": false, "enabled": false },
    "monitoring": { "available": true,  "enabled": true  },
    "rollup":     { "available": true,  "enabled": true  },
    "transform":  { "available": true,  "enabled": false },
    "ilm":        { "available": true,  "enabled": true  },
    "slm":        { "available": true,  "enabled": false },
    "data_streams": { "available": true, "enabled": true },
    "searchable_snapshots": { "available": false, "enabled": false },
    "enrich":     { "available": true,  "enabled": false },
    "eql":        { "available": true,  "enabled": false },
    "esql":       { "available": true,  "enabled": false },
    "sql":        { "available": true,  "enabled": false },
    "spatial":    { "available": true,  "enabled": true  },
    "voting_only":{ "available": true,  "enabled": true  },
    "ccr":        { "available": false, "enabled": false },
    "logstash":   { "available": false, "enabled": false },
    "aggregate_metric": { "available": true, "enabled": true },
    "analytics":  { "available": true,  "enabled": true  },
    "frozen_indices": { "available": true, "enabled": true },
    "archive":    { "available": false, "enabled": false },
    "enterprise_search": { "available": false, "enabled": false },
    "universal_profiling": { "available": false, "enabled": false }
  },
  "tagline": "You know, for X"
}
```

- **Design lever.** `features.<x>.enabled=false` and `license.type="basic"` make many Kibana plugins disable license-gated functionality *before* calling the corresponding ES APIs. Use this deliberately to shrink your T4/T5 surface. **Advertise only what you implement.** The exact feature key set Kibana reads should be confirmed by capture [capture].
- **Security.** If you set `security.enabled=false`, Kibana runs with no login screen. That is the recommended setting for the first milestones; see §9.
- Also implement `GET /_license` → `{"license":{"status":"active","uid":"...","type":"basic","issue_date":"...","issue_date_in_millis":0,"max_nodes":1000,"max_resource_units":null,"issued_to":"yogadb","issuer":"elasticsearch","start_date_in_millis":-1}}` [capture].

### 2.5 `GET /_cluster/settings`

- **Kibana sends:** `GET /_cluster/settings?flat_settings=true` [src: `actions/check_cluster_routing_allocation.ts`]
- **Response:** `{"persistent":{},"transient":{}}` with flat keys when `flat_settings=true`.
- **Contract:** migrations abort if `cluster.routing.allocation.enable` is present and not `"all"`. Return `{}` maps unless you support cluster settings.
- Optional: `PUT /_cluster/settings` storing arbitrary flat settings and echoing them back. `include_defaults=true` may be requested by monitoring [capture].

### 2.6 `GET /_cluster/health` and `GET /_cluster/health/{index}`

- **Kibana sends:** `cluster.health({ index, wait_for_status: 'yellow'|'green', timeout })`, with HTTP status 408 tolerated [src: `actions/wait_for_index_status.ts`].
- **Response:**

```json
{ "cluster_name": "yogadb", "status": "green", "timed_out": false,
  "number_of_nodes": 3, "number_of_data_nodes": 3,
  "active_primary_shards": 12, "active_shards": 36, "relocating_shards": 0,
  "initializing_shards": 0, "unassigned_shards": 0, "unassigned_primary_shards": 0,
  "delayed_unassigned_shards": 0, "number_of_pending_tasks": 0,
  "number_of_in_flight_fetch": 0, "task_max_waiting_in_queue_millis": 0,
  "active_shards_percent_as_number": 100.0 }
```

- **Status mapping:**
  - `green`: every shard has all configured replicas in sync;
  - `yellow`: every primary is available but some replicas are missing;
  - `red`: some primary is unavailable;
  - map these from your replication layer's view of each shard group.
- `wait_for_status=S` blocks until status ≥ S (green > yellow > red) or `timeout`. On timeout it returns **HTTP 408** with `"timed_out": true` and the current status.
- With `{index}`, health covers only that index's shards. A missing index with `wait_for_status` waits until it exists or the timeout fires (ES behaviour).
- `level=indices|shards` adds per-index breakdowns (monitoring) [capture].

### 2.7 `GET /_cluster/allocation/explain`

- **Kibana sends:** `cluster.allocationExplain({ index, shard: 0, primary: true|false, master_timeout: '30s' })` when an index fails to go green, to produce diagnostics [src: `bulk_overwrite_transformed_documents.ts`, lines ~160–170].
- **Response:** at least `{"index":"...","shard":0,"primary":true,"current_state":"started","can_allocate":"yes","allocate_explanation":"..."}`. Return a meaningful explanation from your placement layer. This is diagnostics only, but it must not error.

### 2.8 T0 tests

**Unit, per handler (Go `httptest`, table-driven):**

1. `GET /` returns 200; body validates against the JSON shape; `X-Elastic-Product: Elasticsearch` is present; `Content-Type` is JSON.
2. `HEAD /` returns 200 with an empty body and the product header present.
3. **Product header on every route:** iterate the router's registered routes. For each, send a request that yields (a) success, (b) 400, (c) 404. Assert the header is present in all three. This is a single test that enumerates routes, so new routes are covered automatically.
4. Version rule: property test over (esVersion, kibanaVersion) pairs. Assert that your configured version satisfies a Go port of `esVersionCompatibleWithKibana`, as a guard against misconfiguration.
5. `filter_path` (table-driven, run against a fixed response document):
   - `nodes.*.version` keeps only versions;
   - `-nodes.*.ip` excludes;
   - `**.timestamp` matches at any depth;
   - no matches → `{}`;
   - arrays: `items.*.error` keeps only error objects inside array elements and *drops array elements that become empty*. Verify ES behaviour with the differential test in §11.3.
6. `_nodes` with `filter_path` returns exactly the three requested keys per node, for a 1-node and a 3-node fake cluster.
7. `_nodes/_all/stats/os` timestamp lies within the test's [before, after] wall-clock window.
8. `_xpack`: response contains `license.type`, `license.status`, and the `features.*` keys from the configured capability set. Toggling a capability in config toggles `enabled`.
9. `_cluster/health`:
   - fake replication states produce green, yellow and red;
   - `wait_for_status=green` when already green returns immediately;
   - when the cluster is yellow, it returns 408 with `timed_out:true` after the timeout (use a fake clock);
   - a state change mid-wait returns 200 before the timeout;
   - index-scoped health ignores other indices' red shards.
10. `_cluster/settings?flat_settings=true` returns flat keys; nested form without the flag.
11. Unknown query parameter → 400 `illegal_argument_exception` with an exact reason string.

**Integration:** start Kibana pointed at the server (§11.4) and assert from Kibana's log that it passes the "elasticsearch" core service status within 30 s.

---

## 3. Tier 1: storage APIs for saved objects and migrations

Kibana's saved-objects migrator is a state machine: `INIT → … → DONE` [src: `migration-server-internal/src/state.ts`]. It runs on every Kibana start, against each saved-object index, from **every Kibana instance concurrently**. That is why it relies on OCC, `conflicts=proceed` and idempotent operations. Each endpoint below is annotated with the migrator steps that use it. You can boot Kibana once every endpoint in this tier works.

### 3.1 `PUT /{index}`: create index

- **Kibana sends:** `indices.create({ index, mappings, settings, aliases?, wait_for_active_shards: 'all', timeout: '300s' })` [src: `actions/create_index.ts`]. Step `CREATE_NEW_TARGET`.
- **Body:**

```json
{
  "mappings": { "dynamic": "strict", "_meta": { "...": "opaque, must round-trip byte-for-byte as JSON" },
                "properties": { "...": "..." } },
  "settings": { "index": { "number_of_shards": "1", "auto_expand_replicas": "0-1",
                           "refresh_interval": "1s", "priority": 10, "hidden": true,
                           "mapping.total_fields.limit": 1500 } },
  "aliases": { "alias-name": { "is_write_index": true, "is_hidden": true } }
}
```

  The settings keys are illustrative [capture]. Accept both nested (`index.number_of_shards`) and flat (`"index.number_of_shards"`) forms, and the `index.` prefix as optional.
- **Response 200:** `{"acknowledged":true,"shards_acknowledged":true,"index":"<name>"}`
  - `shards_acknowledged:false` if `wait_for_active_shards` was not met within `timeout`. The index still exists.
- **Errors:**
  - existing name → 400 `resource_already_exists_exception`;
  - name collides with an alias → 400 `invalid_index_name_exception`;
  - invalid name (uppercase, starting with `_`/`-`/`+`, containing `\ / * ? " < > | , #` or space, `.`/`..`, longer than 255 bytes) → 400 `invalid_index_name_exception`.
- **Settings you must honour:**
  - `number_of_shards` → your shard count for that index;
  - `number_of_replicas` / `auto_expand_replicas` → replication factor;
  - `hidden`;
  - `refresh_interval`;
  - `blocks.write`, `blocks.read_only`, `blocks.read_only_allow_delete`;
  - `mapping.total_fields.limit` (default 1000; exceeding it → 400 `illegal_argument_exception` `Limit of total fields [N] has been exceeded`).
  - Store unknown `index.*` settings verbatim and return them in `GET`. Do not reject them.
- **Concurrency:** two Kibana nodes may race to create the same index. Exactly one gets 200; the other gets 400 `resource_already_exists_exception`. Kibana then treats the index as created by its peer.

### 3.2 Mappings: the field types you must support

Saved-object mappings are generated by Kibana plugins. Field types seen in Kibana saved-object, task-manager and alerts mappings include [capture for the complete list; derive it from captured `PUT` bodies]:

| Type | Indexing semantics for Bleve |
|---|---|
| `keyword` | not analysed; exact match, sort, terms aggs; `ignore_above`, `normalizer` (lowercase) |
| `text` | analysed (`standard` analyser); `fields` sub-fields (e.g. `title.raw: keyword`) |
| `match_only_text` | text without positions/scoring; treat as `text` |
| `date` | ms precision; `format` (default `strict_date_optional_time\|\|epoch_millis`) |
| `date_nanos` | ns precision |
| `long`, `integer`, `short`, `byte`, `double`, `float`, `half_float`, `scaled_float`, `unsigned_long` | numeric range, term, sort, aggs |
| `boolean` | accepts `true`/`false`/`"true"`/`"false"`/`""` |
| `object` | with `enabled: false` → stored in `_source` but not indexed. Kibana relies on this heavily: attributes it never queries |
| `nested` | separate hidden sub-documents; `nested` query (§4.4). Used for `references` in saved objects |
| `flattened` | entire object indexed as keyword leaf values; queryable by `field.subkey` |
| `binary` | base64, not indexed |
| `ip` | IPv4/IPv6, CIDR term queries |
| `geo_point`, `geo_shape` | T3+ for maps; may defer |
| `version` | semver-ordered keyword (Fleet) |
| `alias` (field alias) | `{"type":"alias","path":"other.field"}` |
| `wildcard`, `constant_keyword` | alerts and data streams (T4) |
| `dense_vector`, `semantic_text`, `sparse_vector` | T5 / AI features; defer |

**Mapping parameters to support:**

- `dynamic`: `true` | `false` | `strict` | `runtime`. Inherited down the object tree, overridable per object.
- `properties`, `fields`, `index: false`, `doc_values: false`, `store`, `null_value`, `copy_to`, `ignore_malformed`, `coerce`, `format`, `scaling_factor`, `normalizer`, `analyzer`, `search_analyzer`.
- `_meta` at the root: arbitrary JSON, **stored and returned verbatim**. The migrator compares `_meta.mappingVersions` or hashes to decide whether to update mappings [src: `actions/check_target_mappings.ts`]. Re-serialising it with different key order is fine (it is JSON-compared), but losing keys or converting numbers into strings breaks migrations.
- `_source`: `enabled: false`, `includes`/`excludes`. Rare in Kibana; support at least default-on.
- `dynamic_templates`: used by alerts/data-stream templates (T4).

**Dynamic mapping rules** (`dynamic: true`):

- JSON string → `text` with a `.keyword` sub-field (`ignore_above: 256`), unless it parses as a date per `dynamic_date_formats` → `date`;
- integer → `long`; float → `float`; boolean → `boolean`; object → `object`; array → type of its first non-null element.
- `dynamic: false`: unknown fields are kept in `_source` but not indexed.
- `dynamic: strict`: unknown fields → `strict_dynamic_mapping_exception`.

### 3.3 `GET /{index}`: get index

- **Kibana sends:** `indices.get({ index: [names...], ignore_unavailable: true })` [src: `actions/fetch_indices.ts`]. Step `INIT`: discovers the current `.kibana*` indices and their aliases and mappings.
- **Response:** an object keyed by *concrete* index name:

```json
{ ".kibana_9.7.0_001": {
    "aliases": { ".kibana": {}, ".kibana_9.7.0": { "is_hidden": true } },
    "mappings": { "dynamic": "strict", "_meta": {}, "properties": {} },
    "settings": { "index": { "number_of_shards": "1", "number_of_replicas": "1",
                             "hidden": "true", "uuid": "…", "version": { "created": "9070099" },
                             "creation_date": "1765065600000", "provided_name": ".kibana_9.7.0_001",
                             "blocks": { "write": "true" } } } } }
```

- **Settings values are strings**, as in ES. Booleans and numbers are serialised as strings in `GET` responses.
- Querying an alias returns entries for the concrete indices behind it.
- With `ignore_unavailable=true`, missing names are omitted. If nothing matches, the response is `{}` with status 200.
- **Closed indices are included** (the comment in Kibana source notes this ES quirk).
- Also: `features=aliases,mappings,settings` to restrict output; `flat_settings`; `include_defaults`.
- `HEAD /{index}` → 200 or 404 [src: `.indices.exists(`].

### 3.4 Aliases

**`POST /_aliases`** (`indices.updateAliases`) [src: `actions/update_aliases.ts`]. Steps `MARK_VERSION_INDEX_READY` and `CHECK_VERSION_INDEX_READY_ACTIONS`.

```json
{ "actions": [
  { "remove": { "index": ".kibana_9.6.0_001", "alias": ".kibana", "must_exist": true } },
  { "add":    { "index": ".kibana_9.7.0_001", "alias": ".kibana", "is_hidden": true } },
  { "remove_index": { "index": ".kibana_9.7.0_reindex_temp" } }
], "timeout": "300s" }
```

- **All actions are atomic.** Either all apply or none do. This is the linearisation point of a Kibana upgrade, so it **must be a single transaction in your metadata/placement consensus group.**
- `must_exist: true` on `remove`: if the alias does not exist on that index, the whole request fails with 404 `aliases_not_found_exception`. Kibana uses this to detect another instance having completed the step. In Kibana that leads to `MARK_VERSION_INDEX_READY_CONFLICT`.
- `remove_index`: deletes the index atomically with the alias changes. It must refer to a concrete index, not an alias.
- `add` options: `is_write_index`, `is_hidden`, `filter` (a query; T3 for filtered aliases), `routing`, `index_routing`, `search_routing`.
- **Response:** `{"acknowledged":true,"errors":false}`.

**`GET /_alias`, `GET /_alias/{name}`, `GET /{index}/_alias`, `GET /{index}/_alias/{name}`** (`indices.getAlias`) [src: data views `callIndexAliasApi` with `ignore_unavailable: true, allow_no_indices: false`]

- Response: `{ "<concrete>": { "aliases": { "<alias>": { …options } } } }`.
- An alias name that does not exist → 404 with body `{"error":"alias [x] missing","status":404}`. **This is a non-standard error shape that ES really returns for this API**; mirror it and verify by differential test.
- `HEAD /_alias/{name}` → 200/404.

Also implement `PUT /{index}/_alias/{name}` and `DELETE /{index}/_alias/{name}` (simple single-alias forms) [es].

### 3.5 Mapping updates

**`PUT /{index}/_mapping`** (`indices.putMapping`) [src: `actions/update_mappings.ts`, `update_and_pickup_mappings.ts`, `update_source_mappings_properties.ts`]. Steps `UPDATE_TARGET_MAPPINGS_PROPERTIES`, `UPDATE_TARGET_MAPPINGS_META`, `UPDATE_SOURCE_MAPPINGS_PROPERTIES`.

- Body: `{ "properties": {...}, "_meta": {...}, "dynamic": "strict" }`. All parts are optional. `timeout: 300s`.
- **Merge semantics:**
  - new fields are added;
  - existing fields may gain new `fields` (multi-fields) and change some updatable params (`ignore_above`, `search_analyzer`);
  - **changing a field's `type` → 400 `illegal_argument_exception`** (`mapper [x] cannot be changed from type [keyword] to [text]`). The migrator catches this as an *incompatible mapping* and falls back to reindexing into a new index;
  - `_meta` is **replaced** wholesale, not merged.
- Adding a mapped field does **not** index it for existing documents. That is why Kibana follows with `_update_by_query` (§3.8) to "pick up" new mappings: it re-indexes documents in place so new fields become searchable. Your implementation must re-index each document's `_source` against the current mapping when it is updated.
- Response: `{"acknowledged":true}`.

**`GET /{index}/_mapping`** (`indices.getMapping`) → `{ "<concrete>": { "mappings": {...} } }`.

**`GET /{index}/_mapping/field/{fields}`** (field-level) [capture]. Optional in T1.

### 3.6 Index settings and write blocks

- **`PUT /{index}/_settings`** (`indices.putSettings`) [src: found in startup plugins]. Body: `{"index": {"blocks.write": true}}` or flat `{"index.blocks.write": true}`.
- **`PUT /{index}/_block/write`** (`indices.addBlock`). Older migration versions used this to freeze the source index before reindexing. Not found in 9.7 sources, but implement it (it is trivial) because older or newer Kibana versions use it.
  - Response: `{"acknowledged":true,"shards_acknowledged":true,"indices":[{"name":"x","blocked":true}]}`.
- **Write-block semantics:**
  - `index.blocks.write=true`: every write (index, create, update, delete, bulk items, update/delete-by-query) on that index fails with 403 `cluster_block_exception` and the exact reason format from §1.4;
  - in `_bulk`, the failure is per item, with item `status: 403`;
  - reads and searches still work;
  - `blocks.read_only` additionally forbids metadata changes;
  - **the block must take effect atomically across all replicas** before the settings request returns `acknowledged: true`. Kibana relies on "after this call returns, no further write will succeed".
- **`GET /{index}/_settings`**, **`GET /{index}/_settings/{name}`**: settings values as strings; `flat_settings`, `include_defaults`.

### 3.7 `POST /{index}/_refresh`

- [src: `actions/refresh_index.ts`; task manager `task_store.ts:518`]. Steps `REFRESH_SOURCE`, `OUTDATED_DOCUMENTS_REFRESH`.
- Response: `{"_shards":{"total":2,"successful":2,"failed":0}}`.
- Contract: when this returns, every write acknowledged before the call is visible to search on *all* copies that will serve reads.

### 3.8 Async-by-task: `_update_by_query`, `_delete_by_query`, `_tasks`

**`POST /{index}/_update_by_query`** [src: `actions/pickup_updated_mappings.ts`; saved objects `remove_references_to.ts`, `delete_by_namespace.ts`]

- Query params Kibana sends:
  - `conflicts=proceed`;
  - `allow_no_indices=false`;
  - `scroll_size=<batch>` (default 1000);
  - `refresh=true`;
  - `wait_for_completion=false` (migrations; saved-object deletes may wait);
  - `ignore_unavailable`.
- Body: `{ "query": {...}, "script": { "source": "...", "lang": "painless", "params": {...} } }`. Both are optional. With no script, each document is re-indexed unchanged (the "pickup mappings" use case).
- **Semantics:**
  1. take a point-in-time snapshot of matching documents;
  2. for each doc, apply the script to `ctx._source`. The script may set `ctx.op = "delete"` or `"noop"`;
  3. write the result back with OCC against the snapshot's `(seq_no, primary_term)`;
  4. on conflict: with `conflicts=proceed`, count it in `version_conflicts` and continue; with `conflicts=abort` (default), stop and report.
- **Synchronous response** (`wait_for_completion=true`):

```json
{ "took": 147, "timed_out": false, "total": 120, "updated": 118, "deleted": 0,
  "batches": 1, "version_conflicts": 2, "noops": 0,
  "retries": { "bulk": 0, "search": 0 }, "throttled_millis": 0,
  "requests_per_second": -1.0, "throttled_until_millis": 0, "failures": [] }
```

- **Asynchronous response:** `{"task": "<nodeId>:<taskNumber>"}`. Kibana does `String(taskId)` on it.
- **Scripts:** Painless. See §8 for the *known-script registry* strategy. These scripts are fixed strings inside Kibana.

**`POST /{index}/_delete_by_query`** [src: `actions/delete_by_query.ts`, `cleanup_unknown_and_excluded.ts`]. Same params (`conflicts`, `refresh=false`, `wait_for_completion=false`) and body `{query}`. Response counts use `deleted`.

**`GET /_tasks/{task_id}`** [src: `actions/wait_for_task.ts`]

- Kibana sends `wait_for_completion=true&timeout=<t>`. It blocks until the task completes or the timeout fires.
- **Response:**

```json
{ "completed": true,
  "task": { "node": "…", "id": 1234, "type": "transport", "action": "indices:data/write/update/byquery",
            "status": { "total": 120, "updated": 118, "version_conflicts": 2, "...": "..." },
            "description": "update-by-query [.kibana_9.7.0_001]", "start_time_in_millis": 0,
            "running_time_in_nanos": 0, "cancellable": true, "cancelled": false },
  "response": { "…same as synchronous response…": true } }
```

  On task failure, add `"error": { "type": "...", "reason": "..." }`.
- **Timeout:** 408 with `timeout_exception`, `reason: "Timed out waiting for completion of task [..]"`.
- **Unknown task:** 404 `resource_not_found_exception`. Kibana treats a 404 for a task that is "neither running nor stored in `.tasks`" specially [src: comment in `wait_for_task.ts`].
- **Persistence:** ES stores completed task results in the `.tasks` index so they survive node restarts. You must persist task results durably (yogadb) so that a Kibana instance polling after your node restarts gets either the result or a definitive 404. A task that was **running on a node that died** must eventually be reported as failed, not hang forever. Pick a deterministic rule, e.g. the task owner's lease expires → result `error: node_disconnected_exception`. Kibana retries the whole step.

**`GET /_tasks`** (list, with `actions=*byquery&detailed`) and **`POST /_tasks/{id}/_cancel`**: implement for completeness [es].

### 3.9 Single-document APIs

**`PUT|POST /{index}/_doc/{id}`** (index), **`POST /{index}/_doc`** (auto-ID), **`PUT|POST /{index}/_create/{id}`** (create-only) [src: saved-objects `client.index(`, `client.create(`]

- Params:
  - `refresh` (`wait_for` default for saved objects);
  - `require_alias`;
  - `if_seq_no` and `if_primary_term`, which must be supplied together, else 400;
  - `op_type=create|index`;
  - `routing`, `pipeline`, `timeout`;
  - `version` and `version_type=external|external_gte` (rare).
- **Response 201** (created) or **200** (updated):

```json
{ "_index": ".kibana_9.7.0_001", "_id": "config:9.7.0", "_version": 3, "result": "updated",
  "_shards": { "total": 2, "successful": 2, "failed": 0 }, "_seq_no": 42, "_primary_term": 1 }
```

- `_index` is the **concrete** index even when the request targeted an alias.
- **Errors:**
  - `_create` on an existing id → 409 `version_conflict_engine_exception` (`[id]: version conflict, document already exists (current version [N])`);
  - OCC mismatch → 409 (`... required seqNo [x], primary term [y]. current document has seqNo [a] and primary term [b]`);
  - OCC on a missing doc → 409 as well (ES behaviour); verify by differential test;
  - strict mapping violation → 400;
  - write block → 403;
  - alias with no write index → 400.
- **Durability:** respond only after the write is durable on the required copies (§3.1 `wait_for_active_shards`, plus your Hermes/Raft commit rule).

**`GET /{index}/_doc/{id}`** (`client.get`) [src]

- Params:
  - `_source` (`false` or a field list); `_source_includes`, `_source_excludes` [src: saved-objects get uses `_source_includes` in places];
  - `realtime` (default `true`), `refresh`, `routing`, `preference`, `stored_fields`, `version`.
- Found:

```json
{ "_index": "…", "_id": "…", "_version": 3, "_seq_no": 42, "_primary_term": 1, "found": true, "_source": {…} }
```

- **Missing doc:** 404 with **body** `{"_index":"...","_id":"...","found":false}`. This is not an error object, and it **must carry `X-Elastic-Product`**.
- Missing index: 404 `index_not_found_exception`.
- `HEAD /{index}/_doc/{id}`: 200/404. `GET|HEAD /{index}/_source/{id}`: raw `_source`.

**`DELETE /{index}/_doc/{id}`** [src]

- Params: `refresh`, `if_seq_no`/`if_primary_term`, `require_alias` (not supported by ES for delete; verify).
- Found → 200 `result: "deleted"`. Missing → **404 with body** `{"_index":...,"_id":...,"_version":N,"result":"not_found",...}`.
- A delete increments `_seq_no` and `_version`. Keep **tombstones** long enough that a delete followed by a conditional create with a stale `if_seq_no` fails correctly. ES keeps delete tombstones for `index.gc_deletes` = 60 s.

**`POST /{index}/_update/{id}`** [src: saved-objects update, increment counter; task manager]

- Body forms:
  - `{"doc": {...}}`: partial merge, recursive into objects; arrays are replaced;
  - `{"doc": {...}, "doc_as_upsert": true}`;
  - `{"doc": {...}, "upsert": {...}}`;
  - `{"script": {...}, "upsert": {...}, "scripted_upsert": false}`;
  - `"_source": true|false|[fields]`: if set, the response includes `get: {_source:{...}, found:true, _seq_no, _primary_term}`;
  - `"detect_noop": true` (default): if the merged doc is identical, return `result: "noop"` and do not bump seq_no.
- Params: `refresh`, `retry_on_conflict` (Kibana uses it [src]; retry the read-modify-write N times internally), `if_seq_no`/`if_primary_term`, `require_alias`.
- Missing doc without an upsert → 404 `document_missing_exception`.
- **Implementation:** read-modify-write on the leader under the document's version, as one atomic replicated op (Hermes RMW / Raft entry), or as a Zeus-style transaction.

**`POST /_mget`, `POST /{index}/_mget`** [src: saved-objects bulk_get, task manager]

- Body: `{"docs":[{"_index":"...","_id":"...","_source":["a","b"]}]}` or `{"ids":[...]}` (with `{index}` in the path).
- Response: `{"docs":[ {…like GET…}, {"_index":"...","_id":"...","found":false}, {"_index":"...","_id":"...","error":{…}} ]}`.
  - **Order matches the request order.**
  - Per-doc errors (e.g. missing index) appear inline. The HTTP status is still 200.

### 3.10 `POST /_bulk`, `POST /{index}/_bulk`

- **Kibana sends:** migrations with `require_alias`, `wait_for_active_shards=all`, `refresh`, `timeout`, `filter_path=items.*.error` [src: `bulk_overwrite_transformed_documents.ts`]; saved-objects `bulk_create`, `bulk_update`, `bulk_delete`; task manager partial updates with OCC [src: `task_store.ts:1225-1253`].
- **Body:** NDJSON. Each line is a JSON object; the body must end with `\n`. Action lines:
  - `{"index":{"_index":"i","_id":"x","if_seq_no":1,"if_primary_term":1,"require_alias":true,"routing":"r","pipeline":"p","dynamic_templates":{}}}` + source line
  - `{"create":{…}}` + source line
  - `{"update":{"_id":"x","if_seq_no":1,"if_primary_term":1,"retry_on_conflict":3,"_source":true}}` + `{"doc":{…}}` / `{"doc":…,"doc_as_upsert":true}` / `{"script":…,"upsert":…}`
  - `{"delete":{"_index":"i","_id":"x"}}` with no source line
  - `_index` in an action overrides the path index. Version params in action metadata may appear as `if_seq_no`/`if_primary_term`. Task manager decodes its version string into exactly these.
- **Response** (always 200 unless the request as a whole is malformed):

```json
{ "took": 12, "errors": true, "items": [
  { "index":  { "_index": "i", "_id": "x", "_version": 2, "result": "updated", "_shards": {…},
                "_seq_no": 5, "_primary_term": 1, "status": 200 } },
  { "create": { "_index": "i", "_id": "y", "status": 409,
                "error": { "type": "version_conflict_engine_exception", "reason": "…", "index": "i", "shard": "0", "index_uuid": "…" } } },
  { "delete": { "_index": "i", "_id": "z", "result": "not_found", "status": 404, … } } ] }
```

- **Semantics:**
  - Items are **independent**: partial success is normal.
  - Items for the same `_id` are applied **in request order**.
  - `errors` is true iff any item has an `error`.
  - The `items` order matches the actions order.
  - With `filter_path=items.*.error`, successful items are dropped from `items`. **Check ES's precise behaviour for array elements reduced to `{}`** with the differential test.
- **Errors Kibana distinguishes per item:** `version_conflict_engine_exception` (ignored by migrations), `cluster_block_exception` write block, `index_not_found_exception` (with `require_alias`), `unavailable_shards_exception`, `strict_dynamic_mapping_exception`, `mapper_parsing_exception`, `document_parsing_exception` [src: `actions/es_errors.ts`].
- **Whole-request errors:** malformed NDJSON → 400 `illegal_argument_exception` (`Malformed action/metadata line [N], expected …`). Body too large → 413.
- **Implementation:** group items by shard and apply each shard's sub-batch as one replicated batch, preserving per-id order. A batch may be partially applied across shards, but **never acknowledge an item that is not durable**.

### 3.11 Point-in-time and paginated reads

**`POST /{index}/_pit?keep_alive=10m`** (`openPointInTime`) [src: `actions/open_pit.ts`; saved-objects `createPointInTimeFinder`; data plugin]

- Params:
  - `keep_alive` (required);
  - `ignore_unavailable`, `expand_wildcards`, `preference`, `routing`;
  - `index_filter` (body);
  - `allow_partial_search_results`.
- Response: `{"id":"<opaque base64>","_shards":{"total":1,"successful":1,"skipped":0,"failed":0}}`.
- **Semantics:** a consistent, repeatable snapshot of the targeted indices as of open time. Subsequent searches with `pit.id` see exactly that snapshot regardless of later writes. Expiry is `keep_alive` from the *last use*.
- **Implementation on yogadb + Bleve:** pin a yogadb MVCC snapshot (or seq_no watermark per shard) plus a Bleve index reader snapshot (scorch segments are immutable, so a snapshot is a refcounted segment list). The PIT ID must encode enough to route to the nodes holding those snapshots: a shard → (node, snapshot id) map. **If a node holding a PIT shard dies, searches must fail with 404 `search_context_missing_exception`, never silently return a different snapshot.** Kibana's migration relies on this to avoid data loss [src: comment in `read_with_pit.ts`].

**`DELETE /_pit`** body `{"id":"..."}` → `{"succeeded":true,"num_freed":1}`. An unknown ID → `{"succeeded":true,"num_freed":0}` (200, not 404; verify by differential test).

**Search with PIT** (part of §4.1):

```json
{ "pit": { "id": "…", "keep_alive": "10m" }, "size": 1000, "sort": "_shard_doc:asc",
  "search_after": [12345], "seq_no_primary_term": true, "allow_partial_search_results": false,
  "track_total_hits": true, "query": {…} }
```

- **No index in the path** when `pit` is present. An index in the path → 400.
- **`_shard_doc` sort:** a cheap, total, deterministic tiebreaker. Encode it as `(shardIndex << 32) | docOrdinalWithinSnapshot` (one int64). `search_after` takes that value. Every response with `pit` returns `pit_id` (possibly updated). Kibana always uses the returned one [src: `read_with_pit.ts`].
- Any sort with `pit` gets an implicit `_shard_doc` tiebreaker appended; its value appears in each hit's `sort` array.

**Scroll** (`POST /{index}/_search?scroll=1m`, `POST /_search/scroll`, `DELETE /_search/scroll`): legacy and mostly replaced by PIT in Kibana. Implement in T4 if capture shows it, e.g. CSV reporting [capture].

### 3.12 T1 tests

**Unit/handler tests, per endpoint.** Each row of the matrix below is a table-driven `t.Run` case. Every test asserts status, exact `error.type`, the reason format where Kibana matches on it, and response shape (golden JSON with volatile fields masked).

| Endpoint | Cases |
|---|---|
| `PUT /{index}` | create ok; create exists (400); invalid names (each forbidden char, uppercase, `.`, `..`, 256 bytes); alias collision; nested vs flat settings equivalence; unknown `index.*` setting round-trips; `_meta` round-trip (deep-equal JSON incl. large ints, unicode, nested arrays); `wait_for_active_shards=all` with a replica down → `shards_acknowledged:false` after timeout; **race:** 2–16 goroutines create the same index, exactly one 200 |
| mappings | every field type in §3.2: index a doc, read it back, search each field (once T3 exists); `dynamic` true/false/strict/runtime incl. inheritance and override at depth; strict violation reason string; `enabled:false` object stored but not searchable; dynamic date detection; `total_fields.limit` exceeded; `copy_to`; `ignore_above`; `null_value` |
| `GET /{index}` | concrete name; alias → concrete keys; wildcard incl/excl hidden; `.`-prefix wildcard rule; `ignore_unavailable` with a mix of present and missing; all missing → `{}`; settings values are strings |
| `POST /_aliases` | add/remove/remove_index; **atomicity:** inject a failure in action 3 of 3 and assert no change; `must_exist` failure → 404 with no partial application; write index uniqueness; hidden alias excluded from wildcards; concurrent conflicting alias swaps from N goroutines → linearizable outcome (exactly one wins when both use `must_exist` on the same alias) |
| `GET _alias` | missing alias non-standard 404 body; multiple indices per alias |
| `PUT _mapping` | add field; add multi-field; type change → 400 with reason; `_meta` replaced not merged; new field not searchable for old docs until update-by-query, searchable after |
| write block | set block → index/create/update/delete/bulk/ubq/dbq each → 403 with exact reason (ordered-substring check identical to Kibana's `hasAllKeywordsInOrder`, ported to Go); reads still OK; unset block → writes OK; **block linearizability:** a concurrent writer goroutine hammers the index; after `PUT _settings` returns, zero writes succeed with a seq_no greater than the max acknowledged before the block response |
| `_refresh` | write with `refresh=false`, search sees nothing (if your engine is NRT); refresh; search sees it. If your engine is synchronous, assert "write then search sees it" for all refresh modes |
| `refresh=wait_for` | response only after visibility: assert search immediately after the response sees the doc, 1000 iterations |
| doc index/create | 201 vs 200; `_version` increments; `_seq_no` strictly increases per shard; `_index` is concrete when written via alias; `require_alias` with a concrete name → 404; `_create` twice → 409 with reason; OCC match/mismatch/missing-doc; only one of `if_seq_no`/`if_primary_term` → 400; auto-ID uniqueness (1e5 IDs); IDs up to 512 bytes, unicode, `/`, `%2F` in path |
| doc get | found/missing (404 non-error body **with product header**); missing index; `_source=false`; includes/excludes with wildcards; realtime read-your-write without refresh |
| doc delete | found/missing bodies; seq_no bump; tombstone: delete then `if_seq_no`=old → 409 |
| `_update` | doc merge (nested objects merge, arrays replace); `doc_as_upsert`; `upsert`; missing → 404 `document_missing_exception`; `detect_noop` → `noop` and no seq_no bump; `_source:true` → `get` block; `retry_on_conflict` under contention (N goroutines × M increments via the counter script → final value exactly N×M) |
| `_mget` | order preserved; mixed found/missing/error; `_source` per doc; `ids` form |
| `_bulk` | each action type; mixed success/failure; per-id ordering (index, then update, then delete of the same id in one request); `errors` flag; `filter_path=items.*.error` (golden vs real ES); malformed line N → 400 reason; missing trailing newline; 413 limit; OCC in action metadata; `require_alias` per item; write block per item; **crash test:** kill a replica mid-bulk (DST), assert every item reported success is durable after recovery |
| ubq/dbq + `_tasks` | sync and async; `conflicts=proceed` counts conflicts (inject concurrent writers); `conflicts=abort` stops; `scroll_size` batching visible in `batches`; script `ctx.op=delete`/`noop`; no-script reindex makes new mapping fields searchable; `_tasks` wait completes; wait timeout → 408 `timeout_exception`; unknown → 404; **task survives node restart:** the result is retrievable after restart; **owner dies:** the task reports failed within a lease period |
| PIT | open → search returns snapshot; concurrent writes invisible; delete visible only to new PIT; keep_alive expiry → 404 `search_context_missing_exception` (fake clock); renewal by use; close → num_freed; close unknown; PIT + index in path → 400; `_shard_doc` paging over 10k docs with page sizes {1, 7, 1000} covers each doc exactly once; **node holding the snapshot dies → 404, never a silently different result** |

**Scenario tests (the migration state machine):**

1. **Golden replay of a real migration.** Capture Kibana's request sequence on (a) an empty cluster and (b) an upgrade from the previous minor (§11.2). Replay it against your server and assert per-step response equivalence (§11.3).
2. **Concurrent Kibana boot.** Start 3 Kibana instances simultaneously against one empty server. All must reach "available". Afterwards there must be exactly one `.kibana_9.7.0_001`, and the aliases must be correct.
3. **Interrupted migration.** Kill Kibana at each migration step (inject via a proxy that drops the connection after step N). Restart; it must converge. Run this for every N in the captured sequence.
4. **DST.** Run your server under your deterministic simulator (Pont/DSim) with fault injection (node crash, partition, disk fsync loss on one replica) while the captured migration replays. Check invariants: no acknowledged write lost; aliases never point to an index missing docs; `must_exist` alias swaps are linearizable.

---

## 4. Tier 1–3: search

`_search` is used in T1 by saved objects (find, PIT reads), in T2 by task manager, and in T3 by every app. Implement the request surface below incrementally. Return `400 parsing_exception` (`unknown query [x]`) or `400 illegal_argument_exception` for anything unimplemented. **Never ignore an unknown clause silently.** Silent acceptance makes results wrong in ways Kibana cannot detect.

### 4.1 `GET|POST /{index}/_search`, `GET|POST /_search`

**Query params** (Kibana sends these as params or in the body):

- `ignore_unavailable`, `allow_no_indices`, `expand_wildcards`;
- `preference` (saved objects send it; treat as a routing hint for replica stickiness);
- `rest_total_hits_as_int` (saved objects [src]; render `hits.total` as a plain integer);
- `track_total_hits`;
- `typed_keys` (aggregation names get a `type#` prefix, e.g. `date_histogram#histo`; the data plugin may request it [capture]);
- `batched_reduce_size`, `ccs_minimize_roundtrips`, `max_concurrent_shard_requests`, `pre_filter_shard_size` (accept and ignore unless relevant);
- `ignore_throttled` (accept, deprecated);
- `allow_partial_search_results` (default `true`);
- `request_cache`, `search_type`, `routing`, `timeout`, `terminate_after`, `seq_no_primary_term`, `version`, `_source`, `_source_includes`, `_source_excludes`, `q` (Lucene query string; low priority), `sort`, `from`, `size`.

**Body keys:**

| Key | Requirement |
|---|---|
| `query` | §4.4 |
| `from`, `size` | default 0/10; `from+size > index.max_result_window` (default 10000) → 400 `illegal_argument_exception` with `Result window is too large` |
| `sort` | string, array, or objects: `{"field":{"order":"asc|desc","missing":"_last|_first|<v>","unmapped_type":"keyword","mode":"min|max|avg","numeric_type":"date|long|double","format":"strict_date_optional_time_nanos"}}`; special `_score`, `_doc`, `_shard_doc`; `_script` sorts (§8) [src: task manager claim sort]. Kibana Discover sends `unmapped_type` and `numeric_type` [capture] |
| `search_after` | array matching the sort values |
| `track_total_hits` | `true` (exact), `false` (omit `hits.total`), integer N (exact up to N, then `relation: "gte"`), default 10000 |
| `_source` | `true`/`false`/pattern list/`{includes,excludes}` with wildcards |
| `fields` | `["*"]` or `[{"field":"@timestamp","format":"strict_date_optional_time"}, {"field":"*","include_unmapped":"true"}]` → per-hit `fields: {name: [values]}`. Always arrays. Values formatted by mapping type (dates as strings in the given format). **Discover uses `fields` heavily** [capture] |
| `docvalue_fields`, `stored_fields` | legacy Discover paths: `stored_fields: ["*"]` [capture] |
| `script_fields` | scripted fields (§8): legacy, data views may still have them |
| `runtime_mappings` | runtime fields (§8). Data views and task manager metrics [src: `task_manager/server/metrics/task_metrics_collector.ts`] |
| `aggs` / `aggregations` | §4.5 |
| `highlight` | Discover: `{"pre_tags":["@kibana-highlighted-field@"],"post_tags":["@/kibana-highlighted-field@"],"fields":{"*":{}},"fragment_size":2147483647}` [capture]. Return `hit.highlight: {field: [fragments]}`. **Kibana's own highlight tags must be passed through verbatim** |
| `pit` | §3.11 |
| `seq_no_primary_term` | add `_seq_no`, `_primary_term` to each hit |
| `version` | add `_version` |
| `timeout` | per-shard soft timeout → `timed_out: true`, partial results |
| `terminate_after` | max docs per shard → `terminated_early: true` |
| `post_filter`, `min_score`, `collapse`, `rescore`, `suggest`, `indices_boost`, `stats`, `explain`, `profile` | low priority; reject with 400 until implemented. `post_filter` and `collapse` show up in some solutions [capture] |

**Response:**

```json
{
  "took": 5, "timed_out": false,
  "_shards": { "total": 3, "successful": 3, "skipped": 0, "failed": 0, "failures": [] },
  "hits": {
    "total": { "value": 1234, "relation": "eq" },
    "max_score": 1.2,
    "hits": [ { "_index": "logs-2026.12.06", "_id": "abc", "_score": 1.2,
                "_source": {}, "fields": {}, "highlight": {}, "sort": [1765065600000, 17],
                "_seq_no": 5, "_primary_term": 1, "_version": 2 } ]
  },
  "aggregations": {},
  "pit_id": "…",
  "terminated_early": false
}
```

**Details:**

- `max_score` and `_score` are `null` when sorting by a field and not tracking scores.
- `_shards.failures[]` entries look like `{"shard":0,"index":"i","node":"n","reason":{type,reason}}`.
  - With `allow_partial_search_results=false` and any shard failure → whole-request **503 `search_phase_execution_exception`** with `failed_shards`. **Kibana's migrator depends on this** to avoid silently skipping documents [src: `read_with_pit.ts`].
- Searching a pattern that matches no indices, with `allow_no_indices=true` (default) → 200 with zero hits and `_shards.total: 0`.
- **Scoring:** BM25 (k1=1.2, b=0.75), per shard (ES default `query_then_fetch`, no global IDF). Kibana does not depend on exact scores, but Discover's relevance sort shows them. Exact parity is not required; *ordering stability* is. Use `(score desc, shard, docOrdinal)` as a deterministic tiebreak.
- **Date math everywhere a date is accepted:** `now`, `now-15m`, `now/d`, `2026-12-06||+1M/d`, with `time_zone` and rounding semantics (`gt` rounds up, `gte` rounds down, etc.). The Kibana time picker relies on this.

### 4.2 `POST /_msearch`, `POST /{index}/_msearch`

- [src: task manager claim `task_store.ts:1666-1681`; some apps].
- NDJSON pairs: header `{"index":"i","preference":"…","ignore_unavailable":true}` (or `{}` to use the path index), then a body like `_search`.
- Response: `{"took":N,"responses":[ {…search response…, "status":200}, {"error":{…},"status":404} ]}`. Per-item errors do not fail the request.
- Order preserved. Params: `max_concurrent_searches`, `rest_total_hits_as_int`, `typed_keys`.

### 4.3 `GET|POST /{index}/_count`

- Body `{query}` → `{"count":N,"_shards":{…}}`. Uses refreshed data.

### 4.4 Query DSL subset

Below is the set Kibana generates. KQL is compiled to DSL **inside Kibana** [src: `kbn-es-query/src/kuery/functions/*`]. Saved objects build DSL directly [src: `api-server-internal/src/lib/search/search_dsl/*`]. Frequencies are from a source scan of `kbn-es-query`: `query_string` 78, `bool` 45, `range` 27, `nested` 23, `exists` 21, `match_phrase` 20, `match_all` 20, `match` 16, `wildcard` 5, `term` 5, `multi_match` 2.

**T1 queries (saved objects, task manager):**

| Query | Required options |
|---|---|
| `bool` | `must`, `filter`, `should`, `must_not` (each object or array); `minimum_should_match` (int, negative int, percentage; default 1 if only `should` and no `must`/`filter`, else 0); `boost` |
| `term` | `{"f": "v"}` or `{"f": {"value": "v", "boost": 1, "case_insensitive": false}}` |
| `terms` | `{"f": ["a","b"]}`; terms lookup (`{"index","id","path"}`) is optional |
| `ids` | `{"values": [...]}` |
| `exists` | `{"field": "f"}` |
| `range` | `gt gte lt lte`, `format`, `time_zone`, `relation` (for range fields); dates and numbers; date math |
| `nested` | `path`, `query`, `score_mode` (`avg sum min max none`), `ignore_unmapped`, `inner_hits` (optional). **Saved-object reference filters use it** [src: `search_dsl/references_filter.ts`] |
| `simple_query_string` | `query`, `fields` (with `^boost` and `*` wildcards), `default_operator` (`OR`/`AND`), `flags`, `analyze_wildcard`, `lenient`. Syntax `+ \| - " * ( ) ~N`. Saved-object `find` search box [src: `search_dsl/query_params.ts`] |
| `match_all`, `match_none` | `boost` |

**T3 queries (KQL, filters, apps):**

| Query | Required options |
|---|---|
| `match` | `query`, `operator`, `analyzer`, `fuzziness` (`AUTO`, 0, 1, 2), `lenient`, `zero_terms_query`, `minimum_should_match` |
| `match_phrase` | `query`, `slop`, `analyzer`. KQL `field:"quoted value"` and Kibana phrase filters [src] |
| `multi_match` | `type: best_fields` (unquoted KQL value) or `phrase` (quoted), `fields` (`["*"]` when no field given), `lenient: true` [src: `kuery/functions/is.ts:77-91`]. Also `most_fields`, `cross_fields`, `phrase_prefix`, `bool_prefix` for some UIs [capture] |
| `query_string` | `query`, `default_field`, `fields`, `analyze_wildcard: true`, `lenient`, `time_zone`, `default_operator`, `allow_leading_wildcard`. **The Lucene syntax search bar compiles to this**, so it is the biggest parser to write: field:value, ranges `[a TO b]`/`{a TO b}`, `AND/OR/NOT/+/-`, grouping, phrase with slop, wildcard `*?`, regex `/re/`, fuzzy `~`, boost `^`, `_exists_:f`, escaping. KQL wildcard values also compile to `query_string` [src] |
| `wildcard` | `value`, `case_insensitive` (KQL `caseInsensitive` config) [src: `is.ts:163,204`] |
| `prefix`, `regexp`, `fuzzy` | standard options [capture] |
| `script` | from legacy scripted-field filters; §8 |
| `geo_bounding_box`, `geo_distance`, `geo_polygon`/`geo_shape` | maps; defer to a later milestone |
| `terms_set`, `more_like_this`, `function_score`, `dis_max`, `constant_score`, `boosting` | **Partly confirmed by capture** [capture]: `constant_score` and `dis_max` appear in some solutions |

**Semantics notes:**

- **Wildcard field names in `fields` and `default_field: "*"`:** expand to all eligible fields of the index mapping (text, keyword, numeric, date, …). Respect `index.query.default_field` (default `*`). With `lenient: true`, type-mismatched fields (e.g. text query on a numeric field) are skipped instead of raising an error. **`multi_match` with `fields:["*"]` and `lenient:true` is the default KQL free-text search**, so make it correct and fast: it hits every field.
- **Field resolution:**
  - a queried field that is not mapped in an index matches nothing in that index. This is not an error, except `nested` without `ignore_unmapped` → 400 `query_shard_exception`;
  - multi-index searches resolve mappings per index.
- **`keyword` vs `text`:** `term` on a `text` field compares against analysed tokens (usually a gotcha, but required for parity). `match` on `keyword` is exact.
- **Scoring context:** `filter` and `must_not` clauses do not score.

### 4.5 Aggregations

Discover's histogram, Lens, the visualisation editors, the field statistics sidebar, maps and dashboards all use these. The table orders them by priority.

| Priority | Aggregation | Notes |
|---|---|---|
| P0 | `date_histogram` | `field`, `fixed_interval` (`30s`, `1h`), `calendar_interval` (`1d`, `1w`, `1M`, `1q`, `1y`, `minute`, `hour`, `day`…), `time_zone` (IANA, DST-correct buckets), `min_doc_count` (0 → empty buckets), `extended_bounds`, `hard_bounds`, `offset`, `format`, `order`, `keyed`. Buckets: `{key_as_string, key, doc_count}`. Discover's histogram [capture] |
| P0 | `terms` | `field`, `size`, `shard_size`, `order` (`_count`, `_key`, sub-agg metric path), `min_doc_count`, `missing`, `include`/`exclude` (regex or arrays), `execution_hint` (ignore), `show_term_doc_count_error`. Response `doc_count_error_upper_bound`, `sum_other_doc_count`. Also used by value suggestions when `terms_enum` is unavailable [src: `kql/server/autocomplete/terms_agg.ts`] |
| P0 | `filter`, `filters` | `filters` keyed/anonymous, `other_bucket`, `other_bucket_key` |
| P0 | `min`, `max`, `avg`, `sum`, `value_count`, `cardinality` | `cardinality`: HyperLogLog++ with `precision_threshold`; approximate OK. Field statistics sidebar |
| P0 | `top_hits` | `size`, `sort`, `_source`, `fields`. Lens "last value" |
| P1 | `percentiles`, `percentile_ranks` | `percents`, `keyed`, `tdigest.compression`. Task-manager health uses `percentiles` over a runtime field [src: `queries/aggregate_task_overdue_percentiles_for_type.ts`] |
| P1 | `histogram`, `range`, `date_range`, `ip_range` | `interval`, `ranges` with `key`, `keyed` |
| P1 | `stats`, `extended_stats`, `median_absolute_deviation` | — |
| P1 | `missing`, `nested`, `reverse_nested`, `global` | — |
| P1 | `composite` | `sources` (`terms`, `date_histogram`, `histogram`), `after`, `size`. Used for paginating all buckets |
| P1 | `sampler`, `random_sampler` | Lens/Discover field stats sample big indices with `random_sampler { probability }` [capture] |
| P2 | `multi_terms`, `rare_terms`, `significant_terms`, `significant_text` | — |
| P2 | `top_metrics`, `weighted_avg`, `t_test`, `rate`, `boxplot`, `string_stats` | Lens advanced functions |
| P2 | pipeline: `bucket_script`, `bucket_selector`, `bucket_sort`, `cumulative_sum`, `derivative`, `moving_fn`, `moving_avg` (removed), `serial_diff`, `avg_bucket`, `max_bucket`, `min_bucket`, `sum_bucket`, `stats_bucket` | Lens formula and "time shift" |
| P2 | `geotile_grid`, `geohash_grid`, `geo_bounds`, `geo_centroid` | maps |

**Common:**

- `meta` passthrough;
- `missing`;
- sub-aggregations (`aggs` under a bucket agg);
- `script` sources (§8);
- `format` for keys;
- `typed_keys` naming;
- `keyed` output forms;
- `doc_count` correctness under `nested`.

**Accuracy contract:**

- Metric aggs and `date_histogram` and `terms` counts must be **exact** when the index has one shard, and **ES-equivalent** with multiple shards. That means `terms` with `shard_size` uses the same over-request heuristic (`size*1.5+10`) and reports `doc_count_error_upper_bound`.
- `cardinality` and `percentiles` are approximate. Test them within error bounds, not for equality.

### 4.6 T3 search tests

1. **Per-query unit tests**, against a small fixed corpus (≈200 documents covering every field type, nulls, arrays, missing fields, unicode, case variants, nested arrays, date edge cases at DST transitions and leap days). For each query type and each option, write a table entry (query JSON → expected set of `_id`s). Expected sets are produced by running the same table against real ES once and checking the result in as golden files (§11.3). That is cheaper and more trustworthy than hand-computing expectations.
2. **Parser tests:**
   - `query_string` and `simple_query_string`: fuzz with Go's native fuzzing (`go test -fuzz`) for crash safety;
   - grammar golden tests for 300+ query strings taken from the Lucene/ES test suites and KQL compiler output;
   - every escape character; `default_field` expansion with `lenient`.
3. **Date math:** table of (expression, now, time_zone, rounding role) → expected epoch ms. Include DST boundaries in `America/New_York` and `Europe/London`, `/w` week rounding, month-end arithmetic (`2026-01-31||+1M`).
4. **Aggregations:** golden tests per agg × option. `date_histogram` across DST transitions with `calendar_interval: 1d` and `fixed_interval: 24h` (they differ). `extended_bounds` with `min_doc_count: 0`. `terms` order by sub-agg. `composite` pagination covers all buckets exactly once.
5. **Response-shape tests:** `hits.total` in all three `track_total_hits` modes and with `rest_total_hits_as_int`; `fields` formatting (dates as strings, arrays always); `highlight` with Kibana tags passes through; `typed_keys`; `_shards.failures` shape.
6. **Partial-failure tests:** inject a shard failure. With `allow_partial_search_results=true` → 200 plus a `failures` entry. With `false` → 503 `search_phase_execution_exception`.
7. **Differential fuzzing (most important):** a generator produces random mappings, random documents and random queries/aggs from the supported subset. Run each against real ES and against your server, then compare hit-ID sets, counts, ordering for deterministic sorts, and agg results (approximate aggs within tolerance). Run nightly with a fixed seed corpus and a rotating random seed. Promote any divergence to a golden regression test.
8. **Kibana-generated queries:** extract every distinct query body from the capture corpus (§11.2) and replay it as a regression suite.

---

## 5. Tier 2: task manager

Task manager stores tasks as saved objects in `.kibana_task_manager` and claims them with the **`mget` claim strategy** (default in 9.7, `claim_strategy: 'mget'`) [src: `task_manager/server/config.ts:35,241`]. Every Kibana node polls every few seconds (default 3 s). Each poll:

1. **`_msearch`** with one search per task partition [src: `task_claimers/strategy_mget.ts:395-445`]. Each search carries:
   - `query`: `bool` with `must`/`should`/`filter`, `term`/`terms` on `task.taskType`, `task.status`, `task.enabled`, `range` on `task.runAt`/`task.retryAt` with `now`, and partition filters;
   - `sort`: **a Painless `_script` sort by priority** (`type: number`, `order: desc`) followed by `SortByRunAtAndRetryAt`, which is also a `_script` sort [src: `queries/mark_available_tasks_as_claimed.ts:112-145`];
   - `size`;
   - `seq_no_primary_term: true`.
2. **`_mget`** of the candidates to read their current versions.
3. **`_bulk`** of `update` actions with `if_seq_no`/`if_primary_term` from step 1/2 [src: `task_store.ts:1225-1253`]. Each item that succeeds is a task this node owns. 409 items lost the race.
4. Updates after running a task: `_update`/`_bulk` with OCC, `refresh: false`.
5. Periodic `_refresh` [src: `task_store.ts:518`].

**Monitoring and health:** aggregation searches with `runtime_mappings` whose Painless script calls `emit(...)`, plus `percentiles` [src: `queries/aggregate_task_overdue_percentiles_for_type.ts`, `metrics/task_metrics_collector.ts`].

**What this requires of you beyond T1:**

- **`_msearch`** (§4.2).
- **`_script` sort** and **runtime fields** with specific Painless scripts. Use the §8 registry.
- **OCC under high contention.** N Kibana nodes race to claim the same task documents every few seconds. Your OCC must be linearizable per document. **Exactly one claimant may win each `(seq_no, primary_term)`.**

**T2 tests:**

1. Unit: `_script` sort via the registry. Synthesise the exact script strings from Kibana source, including the `${TaskPriority.Standard}` interpolation, which resolves to the literal `50`. Assert the order on a fixture.
2. **Claim race (essential):** simulate K ∈ {2, 5, 20} claimers × T ∈ {10, 1000} tasks, replaying the exact `_msearch` → `_bulk`(OCC) sequence. Invariant: every task is claimed by **at most one** claimer per round, and claimed tasks are never lost.
   - Run it under DST with message reordering and leader failover between `_msearch` and `_bulk`.
   - A failover bumps `_primary_term`, so all stale claims must fail.
3. Real Kibana: run 3 Kibana nodes for 1 hour against your server. Assert zero `TaskManager` claim errors in logs, and that the task manager health API (`GET /api/task_manager/_health` on Kibana) reports `OK`. Check the drift and load percentiles too.

---

## 6. Tier 3: data views, Discover, dashboards, Lens

### 6.1 `GET|POST /{index}/_field_caps`

- **Kibana sends:** `fieldCaps({ index, fields, ignore_unavailable: true, index_filter, expand_wildcards, types, include_empty_fields (default true), runtime_mappings, include_unmapped?, allow_no_indices: false })` [src: `data_views/server/fetcher/lib/es_api.ts:95-112`]. This is the backbone of data views: the field list in every app.
- **Response:**

```json
{
  "indices": ["logs-a", "logs-b"],
  "fields": {
    "@timestamp": { "date": { "type": "date", "metadata_field": false, "searchable": true, "aggregatable": true } },
    "status": {
      "keyword": { "type": "keyword", "metadata_field": false, "searchable": true, "aggregatable": true, "indices": ["logs-a"] },
      "long":    { "type": "long",    "metadata_field": false, "searchable": true, "aggregatable": true, "indices": ["logs-b"] } },
    "message": { "text": { "type": "text", "metadata_field": false, "searchable": true, "aggregatable": false } },
    "_id":     { "_id":  { "type": "_id", "metadata_field": true, "searchable": true, "aggregatable": false } }
  }
}
```

- **Semantics:**
  - Field paths are flattened with dots. Objects appear as type `object`, nested as `nested`.
  - Multi-fields appear as `message.keyword`.
  - When types conflict across indices, one entry per type, each with an `indices` list. `non_searchable_indices` and `non_aggregatable_indices` appear when they differ.
  - `aggregatable` ⇔ doc values (keyword, numeric, date, boolean, ip). `text` is not aggregatable unless `fielddata`.
  - Include metadata fields `_id`, `_index`, `_source`, `_score`, `_seq_no`, `_version`, `_doc_count`, `_ignored`, `_tier`, `_data_stream_timestamp`, etc., with `metadata_field: true`.
  - **`include_empty_fields=false`** omits fields with no values in any targeted index. Discover uses this. You need per-index "field has values" tracking.
  - `index_filter` (a query, typically a time range) restricts which indices contribute. Implement it by checking whether any document matches, or cheaply via per-index min/max of the filtered date field.
  - `types` filter: e.g. `["date","date_nanos"]` to list time fields.
  - `runtime_mappings` adds runtime fields to the output.
  - `fields`: wildcard patterns (`*`, `@timestamp`, `event.*`).
- **Errors:** with `allow_no_indices=false` and nothing matched → 404 `index_not_found_exception`. Kibana converts that into "no matching indices" in the UI.

### 6.2 `GET /_resolve/index/{name}`

- **Used by** the data-view creation UI to show matching sources [src: `data_view_management/server/routes/resolve_index.ts`]. Params: `expand_wildcards`, `ignore_unavailable`, `allow_no_indices`, `mode` [capture].
- **Response:**

```json
{ "indices": [ { "name": "logs-a", "aliases": ["logs"], "attributes": ["open"] },
               { "name": ".ds-logs-x-2026.12.06-000001", "attributes": ["open","hidden"], "data_stream": "logs-x" } ],
  "aliases":  [ { "name": "logs", "indices": ["logs-a"] } ],
  "data_streams": [ { "name": "logs-x", "backing_indices": [".ds-logs-x-2026.12.06-000001"], "timestamp_field": "@timestamp" } ] }
```

- Also `GET /_resolve/cluster/{name}` (cross-cluster search; `indices.resolveCluster` [src]). For a single cluster, return `{"(local)":{"connected":true,"skip_unavailable":false,"matching_indices":true,"version":{"number":"9.7.0","build_flavor":"default","minimum_wire_compatibility_version":"…","minimum_index_compatibility_version":"…"}}}` [capture].

### 6.3 `POST /{index}/_terms_enum`

- **Used by** KQL value suggestions [src: `kql/server/autocomplete/terms_enum.ts`].
- Body: `{"field":"host.name","string":"web","size":10,"timeout":"1s","case_insensitive":true,"index_filter":{range on time field},"search_after":"..."}`.
- Response: `{"_shards":{…},"terms":["web-01","web-02"],"complete":true}`.
- Semantics: keyword, constant_keyword, flattened, version and ip fields; prefix match on indexed terms; lexicographically sorted; deduplicated across shards; documents restricted by `index_filter`. This is efficient with Bleve's FST term dictionary (vellum) because it is a prefix range scan. `complete:false` if the timeout hits.

### 6.4 Async search: `_async_search`

The data plugin's default search strategy is **`ese`** (enhanced ES = async search) [src: `data/server/search/search_service.ts:187-188`, `strategies/ese_search/*`]. Discover, dashboards and Lens all go through it. **This is not optional for T3.**

**`POST /{index}/_async_search`** (submit)

- Params Kibana sends [src: `ese_search/request_utils.ts:43-60`]:
  - `wait_for_completion_timeout` (e.g. `100ms`, `2000ms`);
  - `keep_alive` (e.g. `60000ms`);
  - `keep_on_completion` (`false` by default; `true` for "send to background" and search sessions);
  - `batched_reduce_size`;
  - `ccs_minimize_roundtrips: true` (not with PIT);
  - `ignore_unavailable`, `track_total_hits`, `max_concurrent_shard_requests`, `ignore_throttled`;
  - plus every `_search` body key.
- Behaviour:
  1. start the search;
  2. wait up to `wait_for_completion_timeout`;
  3. if it finished and `keep_on_completion=false` → return the full result with no `id` stored;
  4. otherwise → return the partial state with an `id` and store the result until `keep_alive` expires.
- **Response:**

```json
{ "id": "FmRl…opaque…", "is_partial": true, "is_running": true,
  "start_time_in_millis": 1765065600000, "expiration_time_in_millis": 1765065660000,
  "completion_time_in_millis": 1765065600150,
  "response": { "…normal _search response, possibly partial…": {} } }
```

  `id` is omitted when complete and not kept. `completion_time_in_millis` appears only when completed.
- **Response headers (mandatory):** `X-Elasticsearch-Async-Id: <id>` (when an id exists) and `X-Elasticsearch-Async-Is-Running: ?1` or `?0` (RFC 8941 structured-field booleans). Kibana reads these, not only the body [src: `ese_search/response_utils.ts:28-31`]. Kibana may request the body **streamed** (`asStream`) and forward it to the browser as-is, so the body must be valid on its own.

**`GET /_async_search/{id}`**

- Params: `wait_for_completion_timeout`, `keep_alive` (extends expiry), `typed_keys`, `return_intermediate_results` [src: `ese_search_strategy.ts:55-58`].
- Same response shape. Partial results:
  - `response.hits` and `aggregations` reflect the shards completed so far;
  - `_shards.successful` < `total` while running;
  - `num_reduce_phases` may increase.
- Unknown or expired id → 404 `resource_not_found_exception`.

**`GET /_async_search/status/{id}`** → `{"id","is_running","is_partial","start_time_in_millis","expiration_time_in_millis","completion_status":200,"_shards":{…}}` [src: `.asyncSearch.status(`].

**`DELETE /_async_search/{id}`** → `{"acknowledged":true}`. This cancels a running search and deletes the stored result. Kibana treats 404 as "already gone" [src: `ese_search_strategy.ts:45`].

**Implementation notes:**

- Store async results in an internal yogadb keyspace, not a user-visible index (ES uses hidden `.async-search`).
- They must be readable from **any** node, since Kibana's next poll may hit a different node. So the result store must be replicated, or the ID must encode the owning node and other nodes must proxy to it.
- Expiry is by `keep_alive`. **Cancellation must stop shard work promptly**: Discover cancels on every query change.
- Security: results belong to the submitting user. With no security, any caller can read them.

**Simplest compliant first version:** run the search synchronously within `wait_for_completion_timeout`. If it finishes, return it complete. If not, keep running in a goroutine, store the final result under an ID, and report `is_running:true` with an empty partial response (`hits.total.value:0`, `_shards.successful:0`). Kibana tolerates no progressive results; partial results are a UX nicety.

### 6.5 Other T3 endpoints

| Endpoint | Used by | Notes |
|---|---|---|
| `POST /_search/scroll`, `DELETE /_search/scroll` | CSV export in reporting (if enabled) [capture] | `scroll_id` opaque; expiry |
| `POST /_pit` with `index_filter`, search with `pit` + `ese` | Discover "load more" and CSV [src: `request_utils.ts` PIT branches] | §3.11 |
| `GET /_mapping`, `GET /{index}/_mapping/field/{f}` | some UIs | §3.5 |
| `POST /_query`, `POST /_query/async`, `GET/DELETE /_query/async/{id}`, `POST /_query/async/{id}/stop` | **ES\|QL**: Discover's ES\|QL mode, many solutions [src: `esql_search`, `esql_async_search`] | T5. Advertise `esql.enabled: false` in `_xpack` and verify that Discover hides ES\|QL mode [capture] |
| `POST /_sql`, `/_sql/async/{id}`, `/_sql/close` | SQL search strategy [src: `sql_search`] | T5 |
| `POST /{index}/_eql/search`, `GET /_eql/search/{id}` | EQL strategy (security) [src: `eql_search`] | T5 |
| `GET /{index}/_rollup/data`, `POST /{index}/_rollup_search` | rollup strategy [src: `.rollup.*`] | Respond as feature disabled |

### 6.6 T3 tests

- **`field_caps`:**
  - goldens for single and multi-index (with conflicting types), multi-fields, nested and object paths;
  - metadata fields; `include_empty_fields` true/false after deleting the only doc that had a field (the field disappears in the `false` mode);
  - `index_filter` excluding an index by time range; `types` filter; wildcard `fields`; `allow_no_indices` 404; hidden-index exclusion.
- **`_resolve/index`:** aliases, data streams, hidden attributes, wildcard, no-match.
- **`_terms_enum`:**
  - prefix, case-insensitive, `size`, `index_filter`, dedupe across shards, sort order, `search_after`;
  - timeout → `complete:false` (inject a slow shard);
  - unsupported field type → 400.
- **Async search:**
  - fast search with `keep_on_completion=false` → complete, no id, headers `?0`;
  - slow search (inject delay) → id, `?1`, then `GET` until complete, then data matches a sync `_search`;
  - `keep_alive` expiry (fake clock) → 404;
  - `DELETE` cancels: the shard workers observe cancellation within X ms (instrument a counter);
  - GET from a different node than the submit;
  - submitting node crashes → GET returns either the result or an error. **It must never hang past `wait_for_completion_timeout`.**
- **Discover end-to-end:** Playwright/Kibana functional test (§11.4) that creates a data view, opens Discover, runs KQL and Lucene queries, adds a filter, changes the time range and opens a document. Assert that the counts match the same flow against real ES.

---

## 7. Tier 4: resource-management APIs called by plugins at startup

On boot, Kibana plugins (alerting framework, event log, Fleet, security solution, observability, …) install templates, policies and data streams. Plugin status goes to `degraded` if these fail, but core Kibana keeps working. The calls observed in a source scan of a subset of plugins are listed below [src: grep of `.indices.*`, `.cluster.*`, `.ilm.*`, `.ingest.*`, `.transform.*`]. **Get the full list by capture.**

**Strategy:** implement each as a **stored resource with faithful CRUD and GET round-trip**, applying semantics only where they affect data:

- index templates do affect index creation;
- ILM does not need to actually roll over in the first milestone;
- pipelines need not execute until you support ingest.

| Endpoint | ES API | Minimum semantics |
|---|---|---|
| `PUT/GET/DELETE /_index_template/{name}`, `HEAD`, `GET /_index_template` | composable templates | Store. **Apply on index/data-stream auto-creation:** highest-`priority` template whose `index_patterns` match, merged with its `composed_of` component templates in order. `data_stream: {}` makes matching names data streams. Response for GET: `{"index_templates":[{"name":..,"index_template":{…}}]}` |
| `PUT/GET/DELETE /_component_template/{name}` | component templates | Store; GET → `{"component_templates":[{"name","component_template":{…}}]}` |
| `POST /_index_template/_simulate_index/{name}`, `POST /_index_template/_simulate/{name}` | template simulation [src: `.simulateIndexTemplate(`, `.simulateTemplate(`] | Return the resolved `{"template":{"settings","mappings","aliases"},"overlapping":[]}` |
| `PUT/GET/DELETE /_template/{name}` | legacy templates [src: `.putTemplate(`] | Store; lower precedence than composable templates |
| `PUT/GET/DELETE /_data_stream/{name}`, `GET /_data_stream/{name}/_stats` | data streams [src: `.createDataStream(`, `.getDataStream(`, `.dataStreamsStats(`] | A data stream = name + generation + backing indices `.ds-<name>-<yyyy.MM.dd>-<gen 000001>`; append-only (`op_type=create` only, `@timestamp` required); search fans out to backing indices; GET response with `status` (health), `template`, `ilm_policy`, `hidden`, `system` |
| `POST /{alias-or-ds}/_rollover` | [src: `.rollover(`] | New write index/generation, swap write alias atomically; `conditions` may be ignored → always roll |
| `PUT/GET/DELETE /_ilm/policy/{name}`, `GET /_ilm/status` | ILM [src: `.ilm.putLifecycle(`, `.ilm.getLifecycle(`] | Store and echo; `{"<name>":{"version":1,"modified_date":"…","policy":{…},"in_use_by":{…}}}`. Optional executor later |
| `PUT/GET/DELETE /_ingest/pipeline/{id}`, `POST /_ingest/pipeline/_simulate` | ingest [src: `.ingest.putPipeline(`] | Store and echo. **If a write specifies `pipeline=` (or `index.default_pipeline` is set), either execute the pipeline or reject with 400. Never silently skip it.** Common processors for Kibana-installed pipelines: `set`, `remove`, `rename`, `date`, `script` (§8), `json`, `dot_expander`, `pipeline` |
| `GET /{index}/_stats`, `GET /_stats` | [src: `.indices.stats(`] | `docs.count`, `store.size_in_bytes`, `indexing`, `search` counters |
| `GET /_cluster/stats` | telemetry [src: `.cluster.stats(`] | Counts; may be minimal |
| `GET /_nodes/usage` | telemetry [src: `.nodes.usage(`] | `{"_nodes":…, "nodes":{id:{"rest_actions":{},"aggregations":{}}}}` |
| `GET /_cat/indices`, `/_cat/aliases`, `/_cat/health`, … | dev tools, index management [capture] | `format=json` support |
| `GET/PUT /_transform/*` | [src: `.transform.*`] | Respond as feature unavailable (§9) unless you implement it |
| `PUT /_ml/trained_models/*` etc. | [src: `.ml.*`] | Same |
| `GET /_features`, `POST /_features/_reset` | [capture] | Optional |
| `POST /_snapshot/...`, `GET /_slm/*` | snapshot UI | T5; map onto your own backup system if desired |

**Design note:** auto-creation via templates is where T4 meets T1. Alerts-as-data writes into `.alerts-*` names that **only work correctly if the matching template is applied** at creation. Without templates, dynamic mapping produces wrong field types and later queries misbehave.

**T4 tests:**

- CRUD round-trip per resource: PUT, then GET equals PUT (modulo added defaults such as `version`); DELETE; GET → 404.
- Template resolution: priority ordering, `composed_of` merge order (later overrides earlier, the index template's own `template` overrides all), overlapping patterns with equal priority → 400 on PUT, `data_stream` flag.
- `_simulate_index` golden vs real ES.
- Data stream lifecycle: auto-create on first write; reject non-create ops; `@timestamp` required; search across generations; rollover increments the generation; backing index names.
- Ingest: pipeline referenced but unsupported → 400 (never silent).
- **Startup integration:** fresh Kibana boot. Every plugin reports `available` in `GET /api/status` (except those intentionally disabled via the `_xpack` features).

---

## 8. Painless scripts: the known-script registry

Kibana sends Painless scripts in:

- `_update` (increment counter);
- `_update_by_query` (remove references, delete by namespace);
- `_script` sorts (task claiming);
- `runtime_mappings` (task metrics; user-defined runtime fields in data views);
- `script_fields` and `script` queries (legacy scripted fields);
- ingest `script` processors [src: §5, `api-server-internal/src/lib/apis/remove_references_to.ts:70-80`, `delete_by_namespace.ts:53-63`, `internals/increment_counter_internal.ts:130-144`].

Implementing Painless is a large project: a Java-like language over the Java standard library, with `ZonedDateTime`, `Collections` and more. **Recommended strategy, in two layers:**

1. **Known-script registry.** Normalise script `source` by collapsing whitespace and stripping comments, then hash it. Map each known hash to a native Go implementation that receives `params` and a `ctx`/`doc` accessor. Generate the registry from Kibana source per release with a small extractor that greps `source:` template literals and evaluates the interpolations, which are compile-time constants. Unknown script → 400:

   ```json
   {"error":{"type":"script_exception","reason":"compile error","script":"<first 100 chars>","lang":"painless",
             "caused_by":{"type":"illegal_argument_exception","reason":"yogadb: unsupported painless script (not in registry)"}},"status":400}
   ```

2. **(Later) a Painless subset interpreter** for user-written runtime fields. It needs `doc['f'].value`, `.size()`, `.empty`, `emit()`, arithmetic, string ops, `if`/`for`, `params`, `ctx._source` get/set, `ctx.op`, and a few `java.time` methods. Consider an embedded Go interpreter, e.g. a restricted transpile to Starlark or expr. Ship it behind a feature flag.

**Known scripts in Kibana 9.7.0 (extract and verify per release):**

| Where | Script purpose | Context |
|---|---|---|
| saved objects `increment_counter_internal.ts` | add `params.counts[i]` to `ctx._source[type][counterFieldNames[i]]` (init if null); set `updated_at` | `_update` + upsert |
| saved objects `remove_references_to.ts` | remove `references[]` items matching type and id | `_update_by_query` |
| saved objects `delete_by_namespace.ts` | remove namespace from `namespaces[]`; `ctx.op="delete"` if empty or absent | `_update_by_query` |
| task manager `mark_available_tasks_as_claimed.ts` | priority sort: `doc['task.priority']` or `params.priority_map[taskType]` or `50` | `_script` sort, type number |
| task manager `mark_available_tasks_as_claimed.ts` | runAt/retryAt sort: `retryAt` if present, else `runAt`, as epoch ms | `_script` sort |
| task manager `aggregate_task_overdue_percentiles_for_type.ts`, `task_metrics_collector.ts` | runtime field: `now - runAt` (or `retryAt`) → `emit` | `runtime_mappings` |
| task manager claim (older `update_by_query` strategy) | mark tasks claimed | not used with `mget`; verify |
| others | **discover by capture** | — |

**Tests:**

- For each registry entry, unit-test the Go implementation on fixture documents. Assert identical `_source`/sort-value output versus real ES running the original Painless (differential, §11.3).
- A CI job that runs the extractor on the pinned Kibana tag and **fails if a script hash is new or changed.** This is your early warning when upgrading Kibana.

---

## 9. Security (T5, but decide early)

Two choices:

**A. No security (recommended through T3).**

- Advertise `features.security.enabled:false` in `_xpack`.
- Accept any `Authorization` header.
- Kibana then runs without login. Some plugins that require security (e.g. Fleet, alerting API keys, encrypted saved objects with key rotation) degrade or need `xpack.encryptedSavedObjects.encryptionKey` set in `kibana.yml`.
- Network-isolate the cluster.

**B. Implement the security APIs Kibana uses** [src: `.security.*` calls]:

- `GET /_security/_authenticate` → `{"username","roles":[],"full_name","email","metadata":{},"enabled":true,"authentication_realm":{"name","type"},"lookup_realm":{…},"authentication_type":"realm"}`
- `POST /_security/user/_has_privileges` (cluster, index and application privileges)
- `POST /_security/oauth2/token`, `DELETE /_security/oauth2/token` (session tokens)
- `POST/PUT/DELETE /_security/api_key`, `POST /_security/api_key/grant`, `PUT /_security/api_key/{id}` (alerting and Fleet API keys)
- `PUT/GET/DELETE /_security/privilege/kibana-.kibana` (Kibana registers its application privileges at startup)
- `GET/PUT /_security/role/*`, `/_security/user/*` (management UI)
- System-index access rules for the `kibana_system` user.

Option B is a substantial project: realms, roles and per-index privilege evaluation. Defer it.

**Tests for A:** Kibana boots and has no login page. Requests with arbitrary auth headers succeed. `_xpack` reports security disabled.

---

## 10. Behaviour that is not an endpoint but that Kibana depends on

1. **Linearizable metadata.** Index creation, alias changes, mapping changes, settings and write blocks must be linearizable cluster-wide. Kibana instances coordinate *only* through ES. Put them in the Raft-replicated control plane.
2. **Per-document linearizable OCC** (§1.5, §5).
3. **Durability of acknowledged writes.** Kibana deletes the old saved-object index after migrating. If you lose acknowledged writes to the new index, the user's dashboards are gone.
4. **Monotonic `_seq_no` per shard across failover**, with `_primary_term` strictly increasing on each leadership change.
5. **Bounded staleness of replicas used for reads.** If replicas serve `_search` (Hermes local reads), "refresh then search" must see the refreshed data on *any* replica. Real-time `GET` must be served linearizably (Hermes gives you that).
6. **Time.** Kibana schedules tasks with `now` in queries. Keep node clocks synchronised (NTP). The clock-skew endpoint exists to surface this.

---

## 11. Test strategy and infrastructure

### 11.1 Layout

```
internal/esapi/            # one handler file per endpoint family
internal/esapi/test_vectors/   # golden request/response pairs, fixtures, corpora
internal/esapi/*_test.go   # unit + handler tests (fast, hermetic, default `go test`)
test/differential/         # build tag `differential`: needs Docker ES
test/kibana/               # build tag `kibana`: needs Docker Kibana + ES
test/dst/                  # Pont/DSim scenarios
tools/esproxy/             # capture proxy (§11.2)
tools/scriptextract/       # Painless registry extractor (§8)
```

**Handler test conventions:**

- Use `httptest.NewServer(router)` and the **official Go ES client** (`github.com/elastic/go-elasticsearch/v9`) as the test client. It performs the product check itself, which catches header regressions.
- Compare golden JSON with masking. Normalise volatile fields (`took`, `_shards.*` totals if the shard count varies, ids of PIT/async/tasks, timestamps, `cluster_uuid`, `_score` rounded to 1e-3) before diffing. Keep one masking function shared by unit and differential tests.
- Every endpoint test file must include the **standard matrix**:
  1. happy path;
  2. each documented param on/off;
  3. each error in that endpoint's error table, with exact `type` and HTTP status;
  4. `filter_path` applied;
  5. unknown param → 400;
  6. product header present (covered globally by the route-enumeration test);
  7. alias and wildcard targets where applicable;
  8. hidden-index handling;
  9. concurrency (race detector on: `go test -race`).

### 11.2 Capture: the source of truth

Build `tools/esproxy`, a ~150-line `httputil.ReverseProxy` between Kibana and **real** Elasticsearch of the matching version. It logs each exchange as one JSON line: `{ts, method, path, query, reqHeaders(subset), reqBody, status, respHeaders(subset), respBody, durationMs}`. Decompress gzip, and split NDJSON bodies into arrays for readability.

Run the following capture scenarios and check the logs in as `test_vectors/capture/<kibanaVersion>/<scenario>.jsonl`:

1. Fresh boot on an empty cluster: idle 10 minutes (startup + task-manager steady state).
2. Upgrade boot: start Kibana N-1 minor, create sample data (Kibana "Add sample data": flights, logs, ecommerce), stop it, start Kibana N.
3. Discover session: create data view → KQL queries → Lucene queries → filters → time-range changes → open doc → field stats.
4. Dashboard: open each sample-data dashboard and change the time range.
5. Lens: build each chart type, a formula, a "last value", a percentile and a time shift.
6. Saved objects management: search, export, import, delete, copy to space.
7. Alerting (if in scope): create an ES-query rule and let it run 10 minutes.

Also enable Kibana's ES query logger as a cross-check (`kibana.yml`):

```yaml
logging.loggers:
  - name: elasticsearch.query
    level: debug
```

**Derived artifacts:**

- **Endpoint inventory:** `(method, normalised path template, query-param names)` with counts, per scenario. Diff it against this spec in CI. A new entry means a spec gap.
- **Replay suite:** each exchange becomes a test that sends the request to your server (after the state-building prefix of the same scenario) and diffs the masked response.
- **Query corpus:** every distinct `query`/`aggs` body, for the differential runner.

### 11.3 Differential testing against real ES

Under build tag `differential`, `testcontainers-go` starts `docker.elastic.co/elasticsearch/elasticsearch:9.7.0` (single node, security off) next to your server. A harness sends identical request sequences to both and compares the masked responses. Use it for:

- §4.6 random query/agg fuzzing (seeded; failures print the seed and minimised case);
- reason-string and error-shape confirmation (the error tables in this spec);
- `filter_path` and `_bulk` response shaping;
- scripts (§8);
- every **[capture]** and "verify" item in this document. Each becomes a differential test before it is marked confirmed.

Run it in nightly CI with a pinned ES image digest.

### 11.4 Real-Kibana integration

Under build tag `kibana`, start your server (3 nodes) and `docker.elastic.co/kibana/kibana:9.7.0` with `elasticsearch.hosts` pointing at it. Then run:

1. **Boot gate:** poll `GET /api/status` until `overall.level == "available"` (timeout 5 min). On failure, attach your server's request log and Kibana's log.
2. **Smoke flows:** scripted with Playwright, or with Kibana's HTTP APIs, which is simpler and more stable:
   - `POST /api/sample_data/flights`;
   - `POST /api/data_views/data_view`;
   - `POST /internal/search/ese` (the same API the browser uses for Discover queries);
   - `GET /api/saved_objects/_find`;
   - `POST /api/saved_objects/_export`;
   - `GET /api/task_manager/_health`.
   Compare the results against the same script run with real ES.
3. **Multi-Kibana:** 3 Kibana instances started simultaneously (migration race, §3.12) and left running (task claim race, §5).
4. **Upgrade:** previous Kibana minor + sample data → stop → current Kibana. All saved objects survive (export before and after; compare).

Kibana's own test suites (the migration integration tests and the API integration tests under the Functional Test Runner) are written against real ES managed by Kibana's tooling. Pointing them at an external cluster may be possible but is unverified. Investigate it as a stretch goal: it would give you thousands of ready-made assertions.

### 11.5 Deterministic simulation

Run your server in Pont/DSim with replayed capture traffic and fault injection (crash, partition, slow disk, fsync loss on one replica, clock skew). Check these invariants after every step:

- no acknowledged write lost;
- per-document `(seq_no, primary_term)` uniqueness;
- alias atomicity;
- write-block linearizability;
- PIT snapshot stability or explicit 404;
- task results eventually resolve;
- async-search GET never hangs past its timeout.

Every DST failure becomes a seeded regression test.

---

## 12. Appendix: endpoint checklist

Status key: ☐ todo · ◐ partial · ☑ done (all §11.1 matrix tests pass + differential parity).

| Tier | Method & path | Section |
|---|---|---|
| T0 | `GET /`, `HEAD /` | 2.1 |
| T0 | `GET /_nodes[/{id}][/{metric}]` | 2.2 |
| T0 | `GET /_nodes[/{id}]/stats[/{metric}]` | 2.3 |
| T0 | `GET /_xpack`, `GET /_license` | 2.4 |
| T0 | `GET/PUT /_cluster/settings` | 2.5 |
| T0 | `GET /_cluster/health[/{index}]` | 2.6 |
| T0 | `GET /_cluster/allocation/explain` | 2.7 |
| T1 | `PUT/GET/HEAD/DELETE /{index}` | 3.1, 3.3 |
| T1 | `POST /_aliases`, `GET/HEAD /_alias…`, `PUT/DELETE /{index}/_alias/{name}` | 3.4 |
| T1 | `PUT/GET /{index}/_mapping`, `GET /{index}/_mapping/field/{f}` | 3.5 |
| T1 | `PUT/GET /{index}/_settings`, `PUT /{index}/_block/write` | 3.6 |
| T1 | `POST /{index}/_refresh` | 3.7 |
| T1 | `POST /{index}/_update_by_query`, `POST /{index}/_delete_by_query` | 3.8 |
| T1 | `GET /_tasks/{id}`, `GET /_tasks`, `POST /_tasks/{id}/_cancel` | 3.8 |
| T1 | `PUT/POST /{index}/_doc[/{id}]`, `PUT/POST /{index}/_create/{id}` | 3.9 |
| T1 | `GET/HEAD /{index}/_doc/{id}`, `GET/HEAD /{index}/_source/{id}` | 3.9 |
| T1 | `DELETE /{index}/_doc/{id}`, `POST /{index}/_update/{id}` | 3.9 |
| T1 | `POST [/{index}]/_mget` | 3.9 |
| T1 | `POST [/{index}]/_bulk` | 3.10 |
| T1 | `POST /{index}/_pit`, `DELETE /_pit` | 3.11 |
| T1 | `GET/POST [/{index}]/_search` (T1 subset) | 4.1, 4.4 |
| T1 | `GET/POST [/{index}]/_count` | 4.3 |
| T2 | `POST [/{index}]/_msearch` | 4.2 |
| T2 | `_script` sort, `runtime_mappings`, Painless registry | 5, 8 |
| T3 | `_search` full subset + aggregations | 4.1, 4.4, 4.5 |
| T3 | `GET/POST /{index}/_field_caps` | 6.1 |
| T3 | `GET /_resolve/index/{name}`, `GET /_resolve/cluster/{name}` | 6.2 |
| T3 | `POST /{index}/_terms_enum` | 6.3 |
| T3 | `POST /{index}/_async_search`, `GET/DELETE /_async_search/{id}`, `GET /_async_search/status/{id}` | 6.4 |
| T3 | `POST /_search/scroll`, `DELETE /_search/scroll` | 6.5 |
| T4 | `_index_template`, `_component_template`, `_template`, simulate APIs | 7 |
| T4 | `_data_stream`, `_rollover` | 7 |
| T4 | `_ilm/policy`, `_ilm/status` | 7 |
| T4 | `_ingest/pipeline`, `_simulate` | 7 |
| T4 | `_stats`, `_cluster/stats`, `_nodes/usage`, `_cat/*` | 7 |
| T5 | `_query` (ES\|QL), `_sql`, `_eql` | 6.5 |
| T5 | `_security/*` | 9 |
| T5 | `_transform/*`, `_ml/*`, `_snapshot/*`, `_slm/*` | 7 |

---

## 13. Maintaining this spec

On every Kibana version bump:

1. Update the pinned Kibana and ES versions (§0) and the reported version (§2.1).
2. Re-run the capture scenarios (§11.2). CI diffs the endpoint inventory and the query corpus.
3. Re-run the Painless extractor (§8). CI fails on new or changed hashes.
4. Re-run the source scan that produced the **[src]** references. File paths move between Kibana releases (Kibana has reorganised its directory layout between releases).
5. Re-run the differential and Kibana integration suites. Resolve every diff into either a spec change or a bug.
