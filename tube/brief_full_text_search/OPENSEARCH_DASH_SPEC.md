# OPENSEARCH_DASH_SPEC.md — OpenSearch wire compatibility required to run OpenSearch-Dashboards

**Status:** draft v0.1, 2026-12-06
**Target:**
- OpenSearch-Dashboards (OSD) `3.11.0`: `main` at `bc29a62c16` (2026-12-05), checked out in `~/go/src/github.com/opensearch-project/OpenSearch-Dashboards`.
- OpenSearch `3.11.0`: `main` at `bb12b445bf1` (2026-12-05), checked out in `~/go/src/github.com/opensearch-project/opensearch`.
- Captures were taken with the released docker images `opensearchproject/opensearch:latest` (3.10.1) and `opensearchproject/opensearch-dashboards:latest` (3.10.0).

**Audience:** implementers of the Brief full-text-search server in Go.

**Why this replaces KIBANA_SPEC.md:** current Kibana is no longer Apache-2 licensed. OSD is the Apache-2 fork of Kibana 7.10.2 (2021), and OpenSearch is the Apache-2 fork of Elasticsearch 7.10.2. Brief targets that pair. KIBANA_SPEC.md and the `es_*.go` code it produced are prior art: most of the REST surface is shared, and this document says where OpenSearch differs.

---

## 0. How to read this document

OSD, like Kibana, keeps all of its own state in the search engine. That covers saved objects in `.kibana`, and, for some plugins, their configuration and job indices. It also runs a migration on every start. OSD is much smaller than Kibana 9, though. It has:
- no task manager;
- no alerting framework in core;
- no Fleet, no ILM, no data streams at boot;
- no async search, no ES|QL;
- no `X-Elastic-Product` product check.

Core OSD boots against OpenSearch with **9 distinct calls** (§2.9). The extra load comes from the 16 plugins bundled in the docker image (§6). Each plugin talks to its own OpenSearch server plugin under `/_plugins/...`.

| Tier | Goal | You can... |
|---|---|---|
| T0 | Handshake and identity | get OSD past the version poll and plugin cross-compatibility check |
| T1 | Saved objects and migrations | boot core OSD (the plugin-free build) to a working UI |
| T2 | Discover, Visualize, Dashboards | create an index pattern, search, aggregate and visualise user data |
| T3 | Bundled-plugin server APIs | boot the official docker image (all plugins) with green status |
| T4 | Optional: PPL/SQL, ML, k-NN, security, alerting engines | use the specialised apps |

### 0.1 Evidence and confidence

Each requirement is tagged with its source:
- **[osd]** read in the OSD 3.11.0 source. The path is relative to the OSD checkout.
- **[os]** read in the OpenSearch 3.11.0 source. The path is relative to the OpenSearch checkout, usually under `server/src/main/java/org/opensearch/`.
- **[cap]** seen in a capture of real OSD talking to real OpenSearch (§8.2). The captures are under `test_vectors/capture/os3.10.1/`.
- **[infer]** inferred and not yet confirmed. Confirm with a capture before treating it as final.

As with Kibana, **the capture is the source of truth**. The set of calls depends on the OSD version, its bundled plugins and its configuration.

### 0.2 Persona: one server, two dialects

Brief keeps serving Kibana's Elasticsearch dialect, and adds OpenSearch's. They differ in the identity Brief presents (§2.1, §2.2), in headers (§1.2), in a few error type names (§1.4) and in PIT routes (§4.6). Brief picks the dialect per request, with no flag:

- **Elasticsearch dialect.** The request carries an Elasticsearch vendor media type (`application/vnd.elasticsearch+json` in `Accept` or `Content-Type`) or the `X-Elastic-Product-Origin` header. Kibana and the official ES clients always send one of these.
- **OpenSearch dialect** otherwise, which includes curl and OSD. OSD sends `x-opensearch-product-origin: opensearch-dashboards` [osd: `src/core/server/opensearch/default_headers.ts`]. Plain clients send neither header.

The OpenSearch dialect is the default. Routes that exist in only one product (for example `/_xpack` and `/_pit`, or `/_search/point_in_time` and `/_plugins/...`) are served in both dialects. They do not conflict, and serving both costs nothing.

---

## 1. Global protocol requirements

### 1.1 Transport

These match KIBANA_SPEC §1.1:
- HTTP/1.1 with keep-alive and concurrent requests per connection pool;
- `HEAD` wherever OpenSearch has it;
- bodies on `GET`;
- gzip only if OSD's `opensearch.requestCompression` is true (default false [osd: `opensearch_config.ts:135`]).

OpenSearch also routes `GET` for several "write-ish" actions that ES 9 rejects:
- `GET /{index}/_refresh` [os: `rest/action/admin/indices/RestRefreshAction.java`]. **OSD sends it at the end of every migration** [cap].
- `GET /_refresh`, `GET /{index}/_flush`.

### 1.2 Headers

| Direction | Header | Requirement |
|---|---|---|
| Response | `X-OpenSearch-Version: OpenSearch/<version> (opensearch)` | On every response, including errors [os: `http/DefaultRestChannel.java:74-79,162`]. OSD does not read it [osd: grep], so this is for fidelity. Send it in the OpenSearch dialect only. |
| Response | `X-Elastic-Product` | **Never** in the OpenSearch dialect. OpenSearch has no such header [os: grep]. |
| Response | `Content-Type: application/json; charset=UTF-8` | OpenSearch includes the charset [os: `XContentType.java:69`; cap]. |
| Response | `X-Opaque-Id`, `X-Request-Id` | Echoed if sent [os: `DefaultRestChannel.java:150-156`]. OSD sends `x-opaque-id` on user-scoped requests [osd: `client/cluster_client.ts:138-160`]. Two distinct values of either header give 400 `multiple values for single-valued header [X].` [os: `RestController.java:433-439`]. |
| Response | `Warning: 299 OpenSearch-<ver>-<hash> "<msg>"` | Deprecation warnings, for example `master_timeout` [os: `common/logging/HeaderWarning.java`]. Optional. |
| Request | `Content-Type` | `application/json`, `application/x-ndjson` (treated as JSON; bulk and msearch bodies are split on newlines), `application/vnd.opensearch+json[;compatible-with=N]`. An unknown media type with a body gives **406** `{"error":"Content-Type header [<v>] is not supported","status":406}`; a body without a Content-Type gives the same 406 with an empty value, `Content-Type header [] is not supported` (measured on OpenSearch 3.10.1; Brief matches) [os: `RestController.java:331-335,416-425`]. In the ES dialect the ES media types stay accepted as now. |
| Request | `Accept` | An unknown value is ignored and the response is JSON [os: `AbstractRestChannel.java:118-136`]. |
| Request | `x-opensearch-product-origin: opensearch-dashboards` | Sent by OSD on every request [osd: `default_headers.ts`]. In OpenSearch it only silences system-index deprecation warnings; Brief may ignore it. |

### 1.3 Common query parameters

These are the same as in KIBANA_SPEC §1.3:
- `pretty`, `human`, `error_trace`;
- `filter_path` (OSD uses it heavily: `_nodes` and the usage collectors);
- `format=json|JSON` on `_cat` (case-insensitive: OSD sends both [cap]);
- `ignore_unavailable`, `allow_no_indices`, `expand_wildcards`;
- `timeout`.

OpenSearch-specific additions:
- `cluster_manager_timeout` is accepted everywhere `master_timeout` is.
- `master_timeout` still works, with a deprecation `Warning`. Sending both gives 400 `parse_exception` [os: `rest/BaseRestHandler.java:254-271`].
- An unknown query parameter is a 400 `illegal_argument_exception`: `request [<path>] contains unrecognized parameter(s): [x]` [os: `BaseRestHandler.java:115-170`]. Brief may stay lenient. OSD only sends parameters OpenSearch accepts, so leniency is never observable to OSD.

### 1.4 Error format

The error shape is the same as ES:

```
{"error":{"root_cause":[...],"type","reason",<metadata>,"caused_by"?},"status":N}
```

The metadata keys on the wire are `index`, `index_uuid`, `resource.type`, `resource.id` and `shard` [os: `OpenSearchException.java:395-447`; cap]. Differences from the ES dialect:

| Case | OpenSearch | ES (current Brief) |
|---|---|---|
| No handler for the path | 400 `{"error":"no handler found for uri [<path>] and method [GET]"}`. **No `status` field, and the query string is stripped** [os: `RestController.java:573-589`]. | the same message with the query string kept, plus `"status":400` |
| Wrong method on a known path | 405 `{"error":"Incorrect HTTP method for uri [<uri>] and method [M], allowed: [A, B]","status":405}` with an `Allow` header [os: `RestController.java:521-549`] | Brief's own 405 object |
| `GET /_unknown` (a single `_` segment) | 400 `invalid_index_name_exception` `Invalid index name [_unknown], must not start with '_'.`, because `GET /{index}` matches [cap] | ES 9: the same in practice |
| Rejected execution | `rejected_execution_exception` | `es_rejected_execution_exception` |
| No cluster manager | `cluster_manager_not_discovered_exception` | `master_not_discovered_exception` |
| Generic | `exception`, `status_exception`, `parse_exception`, `timeout_exception` (the `OpenSearch` class prefix is dropped [os: `OpenSearchException.java:724-731`]) | the same names |

All other types Brief produces are named identically in both products:
- `index_not_found_exception` (with `resource.type: index_or_alias`);
- `resource_already_exists_exception`;
- `version_conflict_engine_exception`;
- `document_missing_exception`;
- `illegal_argument_exception`;
- `parsing_exception`;
- `search_phase_execution_exception`;
- `search_context_missing_exception`;
- `cluster_block_exception`.

**What OSD branches on:**
- `decorateOpenSearchError` maps 400/401/403/404/409/413/429/503 to saved-object errors and reads `body.error.reason` [osd: `saved_objects/service/lib/decorate_opensearch_error.ts`].
- Migrations wait in a loop on `resource_already_exists_exception`, reading `body.error.type` and `body.error.index` (§3.3).
- The index-pattern fetcher turns `index_not_found_exception` into 404 `no_matching_indices` [osd: `data/server/index_patterns/fetcher/lib/errors.ts`].
- `delete` maps `error.type==='index_not_found_exception'` to 404.
- Bulk item errors special-case `version_conflict_engine_exception` and `document_missing_exception`.

### 1.5 Documents and concurrency

These are identical to ES 7+ [os: `action/DocWriteResponse.java:334-342`]:
- write responses carry `_index, _id, _version, result, [forced_refresh], _shards, _seq_no, _primary_term`, with no `_type`;
- `if_seq_no` and `if_primary_term`;
- `version_type=external`;
- `refresh=true|false|wait_for`.

OSD encodes a saved object's version as `base64(JSON([_seq_no,_primary_term]))` and sends it back as `if_seq_no`/`if_primary_term` [osd: `saved_objects/version/*`]. Brief's existing implementation already conforms (KIBANA_SPEC §1.5).

### 1.6 Index names and system indices

OSD's indices are:
- **`.kibana`**: an alias over `.kibana_<N>`; the name was never changed [osd: `opensearch_dashboards_config.ts:52`].
- `.opensearch_dashboards_dynamic_config_<N>`: only when `dynamic_config_service.enabled`, which defaults to false.
- `.opensearch_dashboards_config`: the application_config plugin, disabled by default.
- `opensearch_dashboards_sample_data_*`: sample data.
- Each bundled plugin's own indices, for example `.opendistro-ism-config`, `.opendistro-job-scheduler-lock`, `.plugins-ml-config`, `.opendistro-alerting-config` (§6).

Names starting with `.` are legal (as in ES).

---

## 2. Tier 0: handshake and identity

### 2.1 `GET /` and `HEAD /`

In the OpenSearch dialect the body is the following, in this field order [os: `action/main/MainResponse.java:113-131`; cap]:

```json
{
  "name" : "<node name>",
  "cluster_name" : "<cluster>",
  "cluster_uuid" : "<22-char base64url>",
  "version" : {
    "distribution" : "opensearch",
    "number" : "3.11.0",
    "build_type" : "tar",
    "build_hash" : "<40 hex>",
    "build_date" : "<ISO-8601>",
    "build_snapshot" : false,
    "lucene_version" : "10.6.0",
    "minimum_wire_compatibility_version" : "2.19.0",
    "minimum_index_compatibility_version" : "2.0.0"
  },
  "tagline" : "The OpenSearch Project: https://opensearch.org/"
}
```

- OpenSearch pretty-prints the root response even without `?pretty` [os: `RestMainAction.java:83-85`; cap]. JSON clients do not care, so Brief may send it compact.
- There is no `build_flavor`.
- `version.distribution == "opensearch"` or a tagline containing `opensearch` is how OSD code (backend_compatibility, data_source; both disabled by default) recognises OpenSearch [osd: `plugins/backend_compatibility/server/transport/backend_detector.ts:31-33`, `plugins/data_source/server/routes/data_source_connection_validator.ts:55-67`].

**Version choice:** report `3.11.0`. OSD's compatibility rule is: the same major, and the OpenSearch minor ≥ the OSD minor (with 7.10.2 always allowed) [osd: `version_check/opensearch_opensearch_dashboards_version_compatability.ts`]. `3.11.0` is then compatible with every OSD 3.0–3.11. A mismatch is only logged by default, because `opensearch.ignoreVersionMismatch` defaults to true [osd: `opensearch_config.ts:132`].

Callers of `GET /`:
- usage_collection `/api/stats` (`cluster_uuid`);
- telemetry;
- data_source_management (`version.number`);
- backend_compatibility.

**Core does not call it at boot** [osd], but the captured boot shows two `GET /` calls [cap], which come from the version-info route.

### 2.2 `GET /_nodes` — the version poll

```
GET /_nodes?filter_path=nodes.*.version,nodes.*.http.publish_address,nodes.*.ip
```

OSD sends this at start and then **every 2.5 s forever** [osd: `version_check/ensure_opensearch_version.ts:273-277`; `opensearch_service.ts:100-106`; cap: 11 calls in the boot]. The response is:

```json
{"nodes":{"<node id>":{"http":{"publish_address":"127.0.0.1:9200"},"ip":"127.0.0.1","version":"3.11.0"}}}
```

- `version` **must be valid semver**: `semver.major()` throws otherwise.
- An empty `nodes` makes OSD mark OpenSearch incompatible, and **blocks saved-object migrations, so OSD never becomes ready** [osd: `ensure_opensearch_version.ts:167-175`; `saved_objects_service.ts:547-550`].
- `publish_address` is `host:port` with no scheme [cap]. When the host is a name and not a literal IP, it is `name/ip:port` [os: `http/HttpInfo.java:88-108`].
- **Brief today returns `"http://127.0.0.1:9333"`.** OSD logs the address in its warnings and does not otherwise parse it [osd], but fix it for fidelity.
- With `opensearch.optimizedHealthcheck.id` set, OSD sends `GET /_cluster/state/nodes?local=true&filter_path=nodes.*.attributes.<id>` and then `GET /_nodes/_local/process?filter_path=...` [osd: `ensure_opensearch_version.ts:57-115`]. This is T3.

The full unfiltered `/_nodes` response is T3. Its fields are:
- top level: `_nodes{total,successful,failed}`, `cluster_name`;
- per node: `name, transport_address, host, ip, version, build_type, build_hash, roles[], attributes, settings, os, process, http{bound_address,publish_address,max_content_length_in_bytes}`.

Roles use **`cluster_manager`**, not `master` [os: `cluster/node/DiscoveryNodeRole.java:227`].

### 2.3 `GET /_cat/plugins?format=JSON` — plugin cross-compatibility

When a plugin starts, OSD core lists the server plugins [osd: `src/core/server/plugins/plugins_system.ts:177-190`, `cross_compatibility_service.ts:39`; cap]. It reads `component` and `version` from each row, as in `[{"name":"<node>","component":"opensearch-alerting","version":"3.10.1.0"}]`. An error is treated as `[]`.

**Brief returns `[]` with format=json; the text form is empty.**
- An OSD plugin whose required server plugin is missing (`requiredOpenSearchPlugins` in its manifest) then reports incompatibility in a log line and keeps running.
- Do not claim plugins Brief does not implement: a fake row only moves the failure to the first `/_plugins/...` call.

### 2.4 `GET /_cluster/health`

Core OSD and its core plugins never call it [osd: grep]. Several bundled plugins do (§6). The OpenSearch response adds `discovered_cluster_manager` beside `discovered_master`, both with the same value [os: `action/admin/cluster/health/ClusterHealthResponse.java:471-506`]. Brief adds the field in the OpenSearch dialect.

### 2.5 `_cat` renames

These matter only to people using the console. OpenSearch:
- serves `/_cat/cluster_manager`, with `/_cat/master` as a deprecated alias;
- uses the column `cluster_manager` (aliases `cm`, `m`, `master`) in `/_cat/nodes`;
- uses `discovered_cluster_manager` in `/_cat/health` [os: `rest/action/cat/*`].

### 2.6 T0 tests

These are golden replays (§8.3) recorded from real OpenSearch, scrubbed of uuids, hashes, dates, node ids and IPs:
1. `GET /`: the shape and field set, `distribution == "opensearch"`, a semver `number`, and no `X-Elastic-Product` header.
2. The `_nodes` version poll: exactly one node, `version` semver with major 3, `publish_address` without a scheme.
3. `GET /_cat/plugins?format=JSON` and `?format=json`: a JSON array.
4. Dialect selection: the same `GET /` with `Accept: application/vnd.elasticsearch+json;compatible-with=9` returns the ES 9 body and `X-Elastic-Product`, as now. KIBANA_SPEC's T0 tests keep passing.
5. Error shapes: the no-handler 400 has no `status` field and no query string; the wrong-method 405 has an `Allow` header; `GET /_unknown` is an `invalid_index_name_exception`.

---

## 3. Tier 1: saved objects and migrations

### 3.1 The captured core boot

The complete core boot on a fresh OpenSearch [cap: `osd_core_boot.jsonl`]:

| # | Request | Status | Notes |
|---|---|---|---|
| 1 | `GET /_nodes?filter_path=nodes.*.version,nodes.*.http.publish_address,nodes.*.ip` | 200 | §2.2, repeats every 2.5 s |
| 2 | `GET /` | 200 | §2.1 |
| 3 | `GET /.kibana` | 404 | `index_not_found_exception`: fresh install |
| 4 | `GET /_cat/templates/opensearch_dashboards_index_template*?format=json` | 200 | `[]` (§3.4) |
| 5 | `PUT /.kibana_1` | 200 | `{mappings:{dynamic:"strict",_meta,properties}, settings:{number_of_shards:1, auto_expand_replicas:"0-1"}}` (§3.2) |
| 6 | `GET /_alias/.kibana` | 404 | `{"error":"alias [.kibana] missing","status":404}`: a plain-string error |
| 7 | `POST /_aliases` | 200 | `{actions:[{add:{alias:".kibana",index:".kibana_1"}}]}` |
| 8 | `GET /.kibana_1/_refresh` | 200 | **GET**, not POST (§1.1) |
| 9 | `GET /_cat/plugins?format=JSON` | 200 | §2.3 |

Brief fails today at rows 1–2 (identity: Brief reports ES 9.5.0), row 4 (`_cat/templates` has no handler), row 8 (405) and row 9 (no handler).

### 3.2 Index creation and `GET /{index}`

`PUT /.kibana_<N>` sends:
- the root mapping with `dynamic:"strict"`;
- `migrationVersion{dynamic:"true",type:"object"}`, where `dynamic` is **the string `"true"`**;
- `type`, `namespace`, `namespaces` and `originId` as keyword, `updated_at` as date, and `references` as nested (`name`/`type`/`id` keyword);
- every saved-object type's properties;
- `_meta.migrationMappingPropertyHashes` (an md5 per root property) [osd: `saved_objects/migrations/core/build_active_mappings.ts:181-225`; cap].

The settings are `{number_of_shards:1, auto_expand_replicas:"0-1"}`.

On every later start OSD reads `GET /.kibana` and checks [osd: `migrations/core/opensearch_index.ts:62,311`; `build_active_mappings.ts:107-122`; `index_migrator.ts:83-112`]:
- `aliases[".kibana"]` is present;
- `mappings.dynamic === "strict"` as a string;
- `mappings._meta.migrationMappingPropertyHashes` round-trips exactly. A missing or changed hash triggers a full migration to `.kibana_<N+1>`.

`mappings.properties` must be present (OSD throws otherwise). Brief's `canonicalMappings` (KIBANA_SPEC work) already round-trips `dynamic` as a string and `_meta`. A test must pin that **`migrationVersion`'s `dynamic: "true"` and `type: "object"` survive GET**. Brief's ES canonicalisation drops `"type":"object"` on an object that has properties, as ES 9 does. OSD compares only the `_meta` hashes, not the property bodies, so this is harmless — but confirm against an OpenSearch golden.

`auto_expand_replicas: "0-1"` must be accepted. Brief may ignore it: replica count is its own copyset policy.

### 3.3 Migration algorithm (when a migration is needed)

The defaults are `batchSize` 100, `scrollDuration` `15m`, `pollInterval` 1500 ms [osd: `saved_objects_config.ts:38-40`]. OSD uses no PIT, no write block, no update_by_query and no `_tasks` here, except in the reindex path.

1. **Up-to-date check:**
   - `POST /.kibana/_count` with a `bool.should` of `{bool:{must:[{exists:{field:<type>}},{bool:{must_not:{term:{"migrationVersion.<type>":<v>}}}}]}}`.
   - It needs `count == 0` and `_shards.successful == _shards.total`. It retries on 503 [osd: `opensearch_index.ts:173-226,327-340`].
2. **Obsolete templates:** `GET /_cat/templates/opensearch_dashboards_index_template*?format=json`, then `DELETE /_template/<name>` for each row's `name`.
3. **Create the destination:** `PUT /.kibana_<N+1>`.
   - A `resource_already_exists_exception` means another OSD instance is migrating. This OSD polls step 1 every `pollInterval` until it passes [osd: `migration_coordinator.ts:85-134`].
4. **Convert a concrete `.kibana` index into an alias** (legacy only):
   - `POST /_reindex?refresh=true&wait_for_completion=false` with `{source:{index,size:100},dest:{index}}`. OSD reads `task`.
   - It polls `GET /_tasks/<task>` every 250 ms, reading `completed` and `error.{type,reason}`.
   - The alias swap includes `{remove_index:{index:".kibana"}}`.
5. **Copy:**
   - `POST /<source>/_search?scroll=15m` with `{size:100}`, then `POST /_search/scroll` with `{scroll, scroll_id}`, until a page is empty.
   - Then `DELETE /_search/scroll` with `{scroll_id:[...]}` [infer: the body forms of opensearch-js 2.13].
   - OSD reads `_scroll_id`, `hits.hits[]._id/_source` and `_shards`.
6. **Write:** `POST /_bulk` with `{index:{_id,_index}}` lines and no refresh. Any `items[].index.error` fails the migration.
7. **Claim the alias:**
   - `GET /_alias/.kibana` (404 allowed).
   - `POST /_aliases` with `remove` for every holder and `add` for the destination.
   - `GET /.kibana_<N+1>/_refresh`.

Brief already implements every call above for Kibana except:
- `_cat/templates`;
- the GET form of `_refresh`;
- `_reindex` with `wait_for_completion=false` (verify Brief's task path).

### 3.4 `GET /_cat/templates[/{name}]`

This lists legacy and composable templates:
- columns `name, index_patterns, order, version, composed_of`;
- `format=json` gives `[{"name","index_patterns":"[a*, b*]","order","version","composed_of":"[]"}]`;
- a name with no match gives `[]`, not 404 [os: `rest/action/cat/RestTemplatesAction.java`; cap].

`index_patterns` and `composed_of` are **strings** in the `[x, y]` form, not JSON arrays [infer from the cat table renderer; pin with a golden].

### 3.5 The saved-objects repository

Every operation is listed in the survey in [osd: `saved_objects/service/lib/repository.ts`]. All of them are calls Brief already serves for Kibana. These need explicit tests in the OpenSearch dialect:

| Operation | Request | Contract OSD relies on |
|---|---|---|
| create | `PUT /.kibana/_create/<rawId>?refresh=wait_for`, or `PUT /.kibana/_doc/<rawId>?refresh=wait_for[&if_seq_no&if_primary_term]` | `_seq_no`, `_primary_term`; 409 → conflict |
| bulkCreate | optional `POST /_mget` with `{docs:[{_id,_index,_source:["type","namespaces"]}]}`, then `POST /_bulk?refresh=wait_for` | per-item `error.{type,reason}`; `docs[i].found` |
| get | `GET /.kibana/_doc/<rawId>` (404 allowed) | `found`, `_source`, `_seq_no`, `_primary_term` |
| find | `POST /.kibana/_search?size&from&_source=<list>&rest_total_hits_as_int=true` with `{seq_no_primary_term:true, query, sort}` | **`hits.total` as an integer**; `hits.hits[]._seq_no/_primary_term/sort` |
| update | `POST /.kibana/_update/<rawId>?refresh=wait_for&_source_includes=namespace,namespaces,originId` with `{doc:{...}}` | **`get._source` in the response** (OSD reads `get._source.originId`) |
| bulkUpdate | `POST /_bulk?refresh=wait_for&_source_includes=originId` with `update` actions | **each successful `items[i].update` must carry `get._source`, or OSD throws** [osd: `repository.ts:1551`] |
| incrementCounter | `POST /.kibana/_update/<rawId>?refresh=wait_for&_source=true` with a Painless `script` and `upsert` | `get._source`; the script is in §5 |
| delete | `DELETE /.kibana/_doc/<rawId>?refresh=wait_for` (404 allowed) | `result: "not_found"` |
| deleteByNamespace / deleteByWorkspace | `POST /.kibana/_update_by_query?refresh&conflicts=proceed` with a Painless script | the scripts are in §5 |

`_source_includes` on `_update` and on `_bulk` update items must return the filtered `get` object (`{_seq_no,_primary_term,found:true,_source:{...}}`). **This is new work for Brief** unless the Kibana path already covers it (check `es_doc.go`).

The find query DSL [osd: `saved_objects/service/lib/search_dsl/*`] uses:
- `bool` with `filter`, `should`, `must`, `must_not` and `minimum_should_match`;
- `term`, `terms`, `exists`, `match_none`;
- `nested` on `references`;
- `simple_query_string` with `fields` (default `["*"]`, `lenient:true`) and `default_operator`;
- `match_phrase_prefix` with `boost`;
- DQL output;
- sort as `{<field>:{order, unmapped_type}}`.

All of these are in Brief's query subset (KIBANA_SPEC §4.4).

### 3.6 T1 tests

1. A golden replay of the captured core boot (§3.1), byte-compared after scrubbing (§8.3).
2. A golden of a second boot over an existing `.kibana_1`: `GET /.kibana` (200, mapping round-trip), the `_count` up-to-date check, no migration.
3. A migration golden: change one type's mapping hash, so the boot copies `.kibana_1` to `.kibana_2` through scroll, bulk and the alias swap.
4. Saved-object CRUD goldens recorded from OSD's API (`POST /api/saved_objects/index-pattern`, `PUT`, `_find`, `_bulk_get`, `DELETE`) through the proxy.
5. Concurrent migration: two OSD-shaped migrators `PUT` the same `.kibana_2`; exactly one wins and the other observes `resource_already_exists_exception` with `error.index`.
6. **Real OSD (§8.4):** the official image with `OSD_CORE=1` boots to green on `brief serve`.

---

## 4. Tier 2: Discover, Visualize, Dashboards

### 4.1 Search: `POST /{index}/_search` from the data plugin

The search strategy `opensearch` [osd: `data/server/search/opensearch_search/opensearch_search_strategy.ts:57-112`, `get_default_search_params.ts:43-60`] sends:
- query parameters `ignore_unavailable=true`, `track_total_hits=true` and `timeout=30000ms`;
- `preference=<Date.now()>`, a **numeric** session preference (`courier:setRequestPreference` defaults to `sessionId`);
- `max_concurrent_shard_requests` only when configured.

The body comes from SearchSource [osd: `common/search/search_source/search_source.ts:686-728`]. It can contain:
- `query`, `aggs`, `size`, `sort`;
- `_source`, `stored_fields: ["*"]`, `script_fields`, `docvalue_fields`;
- `highlight` (with `pre_tags: ["@opensearch-dashboards-highlighted-field@"]` [infer]);
- `version`, `track_total_hits`.

`hits.total` comes back as `{value,relation}` and is passed to the browser unchanged. Brief must accept a numeric `preference`, which it may ignore.

### 4.2 `POST /_msearch`

`/internal/_msearch` is used only with `courier:batchSearches=true` (default false) [osd: `data/server/search/routes/call_msearch.ts:47-108`]. The query string adds `ignore_throttled=true` and `ignore_unavailable=true`. OpenSearch 3.x accepts both [infer; pin with a golden]. Brief must not reject `ignore_throttled`.

### 4.3 Index patterns: `_field_caps`, `_alias`, `_resolve/index`

| Call | Source | Contract |
|---|---|---|
| `GET /<pattern>/_field_caps?fields=*&ignore_unavailable=true&allow_no_indices=false` | [osd: `data/server/index_patterns/fetcher/lib/opensearch_api.ts:87-101`] | `fields.<name>.<type>.{type,searchable,aggregatable,indices?,non_searchable_indices?,non_aggregatable_indices?,meta?}`. **OpenSearch has no `metadata_field`** and rejects `include_empty_fields` and `filters` [os: `action/fieldcaps/FieldCapabilities.java:146-171`, `rest/action/RestFieldCapabilitiesAction.java`]. Omit `metadata_field` in the OpenSearch dialect. A pattern with no match gives 404 `index_not_found_exception`. Metadata fields (`_id`, `_index`, `_source`, ...) are listed, as in ES. |
| `GET /<wildcard>/_alias?ignore_unavailable=true&allow_no_indices=false` | time-pattern index patterns | `{<index>:{aliases:{...}}}` |
| `GET /_resolve/index/<expr>[?expand_wildcards=...]` | index-pattern creation wizard [osd: `index_pattern_management/server/routes/resolve_index.ts`] | `{indices:[{name,aliases?,attributes:["open"],data_stream?}],aliases:[{name,indices}],data_streams:[{name,backing_indices,timestamp_field}]}` [os: `RestResolveIndexAction.java`] |
| `POST /<idx>/_search` with `{size:0,aggs:{indices:{terms:{field:"_index",size}}}}` | the wizard, for cross-cluster patterns | a `terms` aggregation on `_index` |

### 4.4 Value suggestions (filter autocomplete)

```
POST /<pattern>/_search
{"size":0,"timeout":"1000ms","terminate_after":100000,
 "query":{"bool":{"filter":[...]}},
 "aggs":{"suggestions":{"terms":{"field":F,"include":"<escaped prefix>.*","execution_hint":"map","shard_size":10}}}}
```

[osd: `data/server/autocomplete/value_suggestions_route.ts:66-147`]. OSD reads `aggregations.suggestions.buckets[].key`. Nested fields are wrapped in a `nested` aggregation.

**Brief must support** `terms.include` as a **regex string**, `execution_hint` (ignored), `shard_size` (ignored) and `terminate_after`. There is no `_terms_enum`: OpenSearch does not have it.

### 4.5 Visualizations, TSVB, Timeline

These are aggregation-heavy searches, all through the search strategy. The aggregation set is the OSD 7.10 set:
- bucket: `date_histogram` (`fixed_interval`/`calendar_interval`, `min_doc_count`, `extended_bounds`, `time_zone`), `histogram`, `terms` (`order`, `missing_bucket`, `size`), `filters`, `range`, `date_range`, `ip_range`, `significant_terms`, `geohash_grid`/`geotile_grid`;
- metric: `avg`, `sum`, `min`, `max`, `cardinality`, `percentiles`, `percentile_ranks`, `top_hits`, `std_deviation`/`extended_stats`;
- pipeline: `derivative`, `cumulative_sum`, `moving_fn`, `bucket_script`, `serial_diff` [infer].

Brief's aggregation coverage (KIBANA_SPEC §4.5) is a superset of the common part. Gaps are found by capture (§8.2: drive Discover, a bar chart, a TSVB panel and a Timeline expression).

TSVB puts `timeout` inside the body. Timeline reads `_shards.total == 0` as "index not found".

### 4.6 Point in time: OpenSearch's routes

OSD core does not use PIT [osd: grep]. OpenSearch's own PIT API differs from ES's, and it is part of "OpenSearch-compatible" [os: `rest/action/search/Rest*PitAction.java`]:

| Request | Response |
|---|---|
| `POST /{index}/_search/point_in_time?keep_alive=1m[&allow_partial_pit_creation&preference&routing]` (no body; `keep_alive` required → 400 `keep alive not specified`) | `{"pit_id":"...","_shards":{...},"creation_time":<ms>}` |
| `GET /_search/point_in_time/_all` | `{"pits":[{"pit_id","creation_time","keep_alive"}]}` |
| `DELETE /_search/point_in_time` with `{"pit_id":["..."]}` or a string | `{"pits":[{"successful":true,"pit_id":"..."}]}`, always 200 |
| `DELETE /_search/point_in_time/_all` | the same shape |
| Search with `{"pit":{"id":"...","keep_alive":"1m"}}`, with no index in the path | a search response carrying `"pit_id"` |

An unknown pit id in a delete gives `successful: false`, not 404 [os: `DeletePitResponse.java`].

Brief's PIT machinery (ES `_pit`) carries over unchanged; only the routes and shapes are new. `_shard_doc` sort requires a PIT. Errors:
- `[indices] cannot be used with point in time` when combined with path indices;
- `_shard_doc is only supported with point-in-time (PIT)` [os: `rest/action/search/RestSearchAction.java:378-412`, `action/search/SearchRequest.java:376-417`].

### 4.7 Other OpenSearch search differences

- **No `runtime_mappings`**, and **no `_async_search`**: async search is the asynchronous-search plugin at `/_plugins/_asynchronous_search`, which is T4. **No `_terms_enum`.**
  - In the OpenSearch dialect a body with `runtime_mappings` is a 400 `parsing_exception` (`Unknown key for a START_OBJECT in [runtime_mappings]`) [os: `search/builder/SearchSourceBuilder.java`] [infer: the exact reason text; pin with a golden].
  - Brief keeps serving `runtime_mappings` in the ES dialect.
- **Derived fields** replace runtime fields: the body key `"derived":{"<name>":{"type","script"}}` and the mapping type `derived` [os: `SearchSourceBuilder.java:118`, `index/mapper/DerivedFieldMapper.java`]. They are a natural fit for Brief's runtime-field code. T3, because no OSD core path sends them.
- `phase_took` appears only with `?phase_took=true` [os: `RestSearchAction.java:217-221`].
- The search response field order is `[_scroll_id] [pit_id] took [phase_took] timed_out [terminated_early] [num_reduce_phases] _shards [_clusters] hits [aggregations]`. `_clusters` appears only for cross-cluster search [os: `action/search/SearchResponse.java:340-370`].
- `dfs_query_then_fetch` is the same as in ES. Brief implements it (DETAILED_DESIGN §20.9).

### 4.8 Console

`/api/console/proxy` forwards arbitrary user requests with `?pretty=true` appended and `content-type` passed through. It returns `statusCode`, body, `warnings` and the response `content-type` [osd: `console/server/routes/api/console/proxy/create_handler.ts`]. Autocomplete issues `GET _mapping`, `GET _aliases` and `GET _template`. Brief must honour `pretty=true` (it may also ignore it).

### 4.9 Sample data

OSD's sample data installer [osd: `home/server/services/sample_data/routes/install.ts`, `list.ts`, `uninstall.ts`] issues:
- `DELETE /<idx>` (errors ignored);
- `PUT /<idx>` with `{settings:{index:{number_of_shards:1,auto_expand_replicas:"0-1"}},mappings}`;
- `POST /_bulk` in batches of 500, then saved objects through `bulkCreate`;
- `HEAD /<idx>` and `POST /<idx>/_count` to list;
- `DELETE /<idx>` to uninstall.

Installing the three sample sets (flights, ecommerce, logs) is the canonical T2 smoke test, because each set ships dashboards that exercise most of §4.5.

### 4.10 T2 tests

1. Goldens recorded from OSD's own API through the proxy:
   - `POST /api/sample_data/flights`;
   - `GET /api/index_patterns/_fields_for_wildcard?pattern=opensearch_dashboards_sample_data_flights`;
   - `POST /internal/search/opensearch` with a Discover body and a date_histogram body;
   - value suggestions.
2. Every OpenSearch request in those captures replayed against Brief; differences triaged with `esDiff`.
3. **Real OSD:** install the flights sample, then open every dashboard panel through `GET /api/saved_objects/_find` plus the panel's search request (driven by a script like `tools/kibana/drive.sh`). Every panel's search returns 200 and the same aggregation buckets as real OpenSearch on the same data.
4. OpenSearch PIT routes (§4.6): create, search, list, delete and delete-all goldens.
5. `runtime_mappings` rejected in the OpenSearch dialect and accepted in the ES dialect.

---

## 5. Painless

OSD core's server-side scripts, verbatim [osd: `saved_objects/service/lib/repository.ts:695-704,744-753,1626-1634`]:

```
if (!ctx._source.containsKey('namespaces')) {
  ctx.op = "delete";
} else {
  ctx._source['namespaces'].removeAll(Collections.singleton(params['namespace']));
  if (ctx._source['namespaces'].empty) {
    ctx.op = "delete";
  }
}
```

The workspace variant replaces `namespaces` with `workspaces` and `params['namespace']` with `params['workspace']`. incrementCounter, with params `{count, time, type, counterFieldName}`:

```
if (ctx._source[params.type][params.counterFieldName] == null) {
  ctx._source[params.type][params.counterFieldName] = params.count;
}
else {
  ctx._source[params.type][params.counterFieldName] += params.count;
}
ctx._source.updated_at = params.time;
```

Brief's two-tier approach carries over unchanged:
- **Tier 1:** the fingerprint registry (`es_script.go`), keyed on whitespace-normalised source, gets these three. The source is indented inside a template literal, so normalisation must ignore leading whitespace and blank lines.
- **Tier 2:** the interpreter (`es_painless.go`) gains:
  - the update context: `ctx._source`, `ctx.op`, indexing with `[...]`, `+=`;
  - `containsKey`, `removeAll`, `Collections.singleton`, `.empty`, `== null`.

  With these the three scripts run without registry entries. The registry entries stay as the fast path and as a pin on the expected behaviour.

User scripts reach Brief through `script_fields` (scripted fields, previewed by `index_pattern_management/server/routes/preview_scripted_field.ts`) and through `script` sorts and filters. They run in the interpreter's subset. Anything outside it gives 400 `script_exception`, as now.

---

## 6. Tier 3: the bundled plugins

The docker image bundles 16 OSD plugins:
- alertingDashboards, anomalyDetectionDashboards, assistantDashboards, customImportMapDashboards;
- flowFrameworkDashboards, indexManagementDashboards, investigationDashboards, mlCommonsDashboards;
- notificationsDashboards, observabilityDashboards, queryInsightsDashboards, queryWorkbenchDashboards;
- reportsDashboards, searchRelevanceDashboards, securityAnalyticsDashboards, securityDashboards.

Each one is a UI for an OpenSearch server plugin of the same family, reached under `/_plugins/<name>` (older routes: `/_opendistro/<name>`). The server plugins in the 3.10.1 image are:
- alerting, anomaly-detection, asynchronous-search, cross-cluster-replication;
- custom-codecs, flow-framework, geospatial, index-management;
- job-scheduler, knn, ltr, ml;
- neural-search, notifications, notifications-core, observability;
- performance-analyzer, reports-scheduler, search-relevance, security;
- security-analytics, skills, sql, system-templates;
- ubi, query-insights [cap: `_cat/plugins`].

The boot traffic of the full image is in `test_vectors/capture/os3.10.1/osd_full_boot.jsonl`; §6.1 lists it.

**Policy.** Brief implements a plugin's server API only when the plugin's dashboards are wanted. Until then:
- `_cat/plugins` does not list the plugin;
- its routes return OpenSearch's real no-handler 400;
- the OSD plugin shows its own "plugin not installed" state.

That is the same thing a user sees running these dashboards against an OpenSearch without the server plugin. **Booting to green does not depend on any `/_plugins/*` route** (§6.1).

The ranked candidates, by how much of OSD they unlock and how well they fit Brief:
1. **index-management (ISM)**: `/_plugins/_ism/*`, the Index Management app. It is the policy engine ILM was in KIBANA_SPEC. Brief has the index operations it needs (rollover, delete, read-only, replica count).
2. **query-workbench / SQL and PPL**: `/_plugins/_sql` and `/_plugins/_ppl`. It is also used by query_enhancements in core OSD when a user switches Discover to PPL or SQL. A PPL subset over Brief's query engine is a large project: T4.
3. **observability**: `/_plugins/_observability/object` stores notebooks and saved queries in an index; it is cheap.
4. **notifications, alerting, reports-scheduler**: these depend on a job scheduler. Out of scope until Brief has a scheduler.
5. **ml, knn, neural-search, flow-framework, skills, assistant**: these need vectors and models. Out of scope.
6. **security**: `/_plugins/_security/*`. Brief has no authentication yet (KIBANA_SPEC §9). Out of scope; run OSD with `DISABLE_SECURITY_DASHBOARDS_PLUGIN=true`.

### 6.1 Captured full-image boot

The full image on a fresh OpenSearch 3.10.1 reached green with **136 requests**, all of them core calls [cap: `osd_full_boot.jsonl`]:
- the nine calls of the core boot (§3.1), with the `_nodes` poll repeated 125 times over the run;
- **four saved-object `find` searches** of `.kibana`:
  - `POST /.kibana/_search?size=1000|10000&from=0&rest_total_hits_as_int=true` with `seq_no_primary_term:true`;
  - three come from application-usage rollups (`application_usage_transactional`, `application_usage_totals`, and `application_usage_daily` with a `range` on `application_usage_daily.timestamp` `lt: now-90d`);
  - one comes from the alerting plugin's `slo-rule-ref` type: a `match` of the number `0` on `slo-rule-ref.refcount`, a field that is not mapped in the index (a match on an unmapped field matches nothing).

So **no bundled plugin calls `/_plugins/*` while booting**. They call their server plugins only when the user opens their app. Booting the full image on Brief needs only T1 plus a `find` that handles:
- a `range` with date math on an unmapped field;
- a `match` on an unmapped field.

Both must return zero hits and not an error.

---

## 7. What OSD does not need (but OpenSearch has)

None of the following is called by OSD core [osd: grep over `src/core/server` and `src/plugins/*/server`]:
- `_cluster/health`;
- PIT (any form);
- async search;
- `_terms_enum`;
- write blocks (`_block/write`);
- index templates, except the obsolete-template cleanup;
- ingest pipelines;
- snapshots;
- data streams.

They are OpenSearch API surface and belong in "OpenSearch-compatible", but they are not on OSD's critical path. Brief already has most of them from the Kibana work. The OpenSearch shapes that differ from ES:
- **Data streams:** `GET /_data_stream` gives `{"data_streams":[{"name","timestamp_field":{"name"},"indices":[...],"generation","status","template"}]}`, with no `hidden`, `system`, `ilm_policy` or `_meta` [os: `action/admin/indices/datastream/GetDataStreamAction.java`].
- **Index settings:** `index.version.created` is the OpenSearch version id (3.11.0 → `"137327827"`). `index.replication.type` is `"DOCUMENT"` [os: `cluster/metadata/MetadataCreateIndexService.java`, `IndexMetadata.java`].
- **`_cluster/state`** carries both `master_node` and `cluster_manager_node`.
- OpenSearch-only APIs, all T4: `/_list/indices`, `/_list/shards` (paginated cat), `/_search/pipeline/{id}`, `/_cat/pit_segments`, `/_cat/segment_replication`.

---

## 8. Test strategy and infrastructure

### 8.1 Layout

The same layout as KIBANA_SPEC §11.1:
- `es_*_test.go` unit and golden tests;
- `test_vectors/replay/*.json` golden steps;
- `test_vectors/capture/<product><version>/*.jsonl` raw captures.

OpenSearch goldens go in `test_vectors/replay/os_*.json` so the two dialects never mix.

### 8.2 Capture

`tools/osd/capture.sh <out.jsonl> [backend]` runs the following on 127.0.0.1 with host networking:
- real OpenSearch, in container `osgold` on :9278 with security off;
- `tools/esproxy` on :9321, recording every request and response as JSONL;
- the OSD image, in container `osd` on :5612, pointed at the proxy.

The script waits for `overall.state == green` and for the capture to go quiet. With `OSD_CORE=1` it removes the bundled plugins and blanks `opensearch_dashboards.yml` (it names security-plugin keys, which are fatal without the plugin). That gives the core build. With a backend argument it captures OSD against that backend instead, for example `brief serve` on :9333.

To capture user actions, drive OSD's HTTP API (`/api/...`, `/internal/search/...` with the `osd-xsrf: true` header) through a script while the capture runs.

### 8.3 Differential goldens

`tools/esreplay_record.py --target http://127.0.0.1:9278` records a steps file against real OpenSearch: method, path, query, request body, status, response body. `TestES_KibanaReplay` replays every `test_vectors/replay/*.json` against Brief and compares status and the scrubbed body.

For OpenSearch steps:
- the test runner sends no Elasticsearch headers, so Brief answers in the OpenSearch dialect;
- the scrubber additionally masks `build_hash`, `build_date`, `cluster_uuid`, node ids, IPs, `creation_time` and `pit_id`.

### 8.4 Real OSD

Two runs, both from `tools/osd/capture.sh` with `brief serve -local 1 -http 127.0.0.1:9333` as the backend:
1. `OSD_CORE=1`: OSD reaches green.
2. The full image: OSD reaches green, with plugins reporting "not installed" (§6).

After each run, diff the method/path/status multiset against the same run on real OpenSearch. A path where real OpenSearch answers 2xx and Brief does not is either a bug or a deliberate T3/T4 omission listed in §6.

### 8.5 Regression

KIBANA_SPEC's tests stay green. The ES dialect is selected by Kibana's headers, so the Kibana goldens and `TestES_*` must keep passing unchanged. The ES test client already sends those headers.

---

## 9. Appendix: endpoint checklist

Status: ✅ Brief serves it with the OpenSearch shape; 🟡 served, but the shape or method differs from OpenSearch; ❌ missing.

| Tier | Endpoint | Status |
|---|---|---|
| T0 | `GET /`, `HEAD /` (OpenSearch identity) | ✅ distribution `opensearch`, 3.11.0 |
| T0 | `GET /_nodes` (filtered) | ✅ version 3.11.0, bare `host:port` publish_address |
| T0 | `GET /_cat/plugins` | ✅ an empty list (real OpenSearch lists its 26 bundled plugins; OSD only reads it) |
| T0 | `X-OpenSearch-Version`; no `X-Elastic-Product` | ✅ |
| T0 | no-handler 400 without `status`; 405 with `allowed:` | ✅ |
| T0 | 406 for an unsupported or missing Content-Type | ✅ |
| T1 | `GET /{index}` (mapping round-trip) | ✅ golden `os_saved_objects` |
| T1 | `GET /_cat/templates[/{name}]` | ✅ |
| T1 | `GET|POST /{index}/_refresh`, `GET /_refresh` | ✅ |
| T1 | `GET /_alias/{name}` (plain 404) | ✅ |
| T1 | `POST /_aliases` (add/remove/remove_index) | ✅ `{"acknowledged":true}` without `errors` |
| T1 | `PUT /{index}` with `auto_expand_replicas` | ✅ golden |
| T1 | `_count`, `_search?scroll`, `_search/scroll`, clear scroll | ✅ |
| T1 | `_bulk`, `_mget`, doc CRUD with `if_seq_no` | ✅ OpenSearch's conflict messages |
| T1 | `_update` with `_source_includes` → `get._source` | ✅ |
| T1 | `_bulk` update items with `get._source` | ✅ |
| T1 | `_update_by_query` with the namespace scripts | ✅ (`os_painless_test.go`) |
| T1 | update with the incrementCounter script | ✅ |
| T1 | `_reindex?wait_for_completion=false`, `GET /_tasks/{id}` | ✅ |
| T1 | `DELETE /_template/{name}` | ✅ |
| T2 | `_search` with numeric `preference`, `timeout`, `ignore_unavailable` | ✅ |
| T2 | `_msearch` with `ignore_throttled` | ✅ |
| T2 | `_field_caps` without `metadata_field` | ✅ |
| T2 | `_resolve/index` | ✅ |
| T2 | `terms` aggregation with an `include` regex, `execution_hint`, `terminate_after` | ✅ Lucene regexp syntax translated |
| T2 | OSD 7.10 aggregation set (§4.5) | ✅ 74 bodies match OpenSearch (`TestOS_AggsDifferential`); `holt_winters`, `cumulative_cardinality`, `hdr` percentiles are 400s |
| T2 | `geo_bounding_box` query (coordinate map) | ✅ constant score; an unmapped field matches nothing instead of a 400 |
| T2 | OpenSearch PIT routes (§4.6) | ✅ opens at the primary's LCP |
| T2 | `runtime_mappings` → 400 in the OpenSearch dialect | ✅ |
| T2 | `search_type=dfs_query_then_fetch` | ✅ global statistics; OpenSearch BM25 without the k1+1 factor |
| T3 | `derived` fields | ✅ the script subset Brief runs |
| T3 | `/_plugins/_ism/*` | ✅ policies, add/remove/change/retry, explain, a runner; actions Brief cannot run fail visibly |
| T3 | `/_plugins/_observability/object` | ✅ |
| T3 | `_cluster/health` with `discovered_cluster_manager` | ✅ |
| T3 | `_snapshot` (fs repositories), `_split` | ✅ |
| T4 | `/_plugins/_sql`, `/_plugins/_ppl`, `/_plugins/_async_query` | ❌ out of scope (no-handler 400) |
| T4 | security, ml, knn, alerting, notifications, reports | ❌ out of scope |

Boot: OSD 3.10.1, core-only and the full official image with all 16
plugins, reaches `dashboards overall: green` on Brief with the same calls
and statuses as on OpenSearch (`test_vectors/capture/os3.10.1/osd_*_on_brief.jsonl`).
Checked by probing a Brief build on 2026-12-06 with OSD's headers.

---

## 10. Maintaining this spec

When bumping OSD or OpenSearch:
1. Re-run both captures (core and full) against real OpenSearch.
2. Diff the method/path multiset against the previous capture.
3. Re-read the files cited with [osd] and [os] for changed contracts.
4. Update §2.1's reported version so that it is at least the OSD minor (§2.1 rule).
