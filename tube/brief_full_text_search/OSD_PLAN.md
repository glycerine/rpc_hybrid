# OSD_PLAN.md: running OpenSearch-Dashboards on Brief

Goal: OpenSearch-Dashboards (OSD) runs on a Brief server with nothing
else, as a user runs it: `brief osd`, then the sample data, Discover,
Visualize and the dashboards all work. Brief should keep its small memory
and disk footprint and its ingest and query speed while it gains what OSD
needs.

This file is the working plan. Each item is marked **DONE**, **TODO** or
**NOT PLANNED**, with the commit that did it. OPENSEARCH_DASH_SPEC.md is
the wire contract: what each OSD call needs, endpoint by endpoint (§9 is
the endpoint checklist). This plan tracks what is still missing, found
three ways:

1. **Running OSD for real.** `TestOSDOnBrief` (`tube/cmd/brief/osd_test.go`)
   is described in §1.
2. **Reading OSD's source.** I took every OpenSearch client call in OSD's
   non-test sources (`src/`, `plugins/`, `packages/` of the 3.11.0
   checkout) and probed each against Brief (§3).
3. **Comparing with OpenSearch 3.10.1.** The same dashboard, screenshotted
   on OpenSearch and on Brief, and the same query sent to both, decide
   whether a difference is Brief's.

## 1. Running OSD on Brief

| Item | Status |
|---|---|
| `brief osd`: launches OSD against a Brief node: a local OSD (`-home`, a distribution or a bootstrapped source checkout), or the official docker image (pulled unless `-no-pull`). `-core` leaves out the 16 bundled plugins; `-memonly` starts an in-memory Brief as well. It waits for status green and stops OSD (its process group or container) on Ctrl-C. | **DONE** 5d5e834f |
| `TestOSDOnBrief` (`BRIEF_OSD_TEST=core`, `full`, or `core,full`). Brief runs on disk behind a recording proxy and is driven through `brief osd`. The test installs the three sample data sets through OSD's API and runs Discover's search. Then headless Chrome (go-rod) opens every sample dashboard, Discover, the visualize list and home, waiting for `data-render-complete`. It fails on a Brief 5xx, an OSD API call that fails, a JavaScript exception, a danger toast, a panel in error, or a page that does not finish rendering. | **DONE** 5d5e834f |
| OSD from source (`-home` on the checkout). This needs `yarn osd bootstrap` (Node 22); `brief osd` says so when `node_modules` is missing. | **DONE** (detects and explains); not yet run, since the checkout is not bootstrapped |

Results, 2026-12-09, OSD 3.10.0 image:
- **core:** all 7 pages pass (b73dca5a, 91e7f9fa, fb61ebc8).
- **full:** every page failed on `/api/dataconnections`. After 2f67770d all 7 pages pass.

## 2. Gaps found by running OSD

| # | Gap | Found by | Status |
|---|---|---|---|
| 1 | Dates `2026-12-02T` (a bare T) and `2026-12-02TZ`. OSD's flights sample data translates timestamps into this form, and installing flights failed. | sample data install | **DONE** 9b7c5a76 (test), b73dca5a |
| 2 | `bucket_script` with `lang: expression` (Lucene expressions): variables are bare (`count * 1`), not `params.count`, and so are functions (`abs`, `sqrt`, `ln`). TSVB sends these: the eCommerce revenue dashboard failed with `compile error: unknown variable [count]`. | browser | **DONE** 09a3ccb3 (test), 91e7f9fa |
| 3 | Field aliases (`{"type":"alias","path":...}`) were ignored in searches. The logs sample maps `@timestamp` as an alias of `timestamp`, so its VisBuilder, Vega and Timeline panels found nothing. A search now rewrites its query, post_filter, aggs, sort and collapse to the alias targets once, before running. This costs nothing at index time and nothing per document. | browser, compared with OpenSearch | **DONE** 74c71e67 (test), fb61ebc8 |
| 4 | `GET /_plugins/_query/_datasources` (the SQL plugin's data source list). With the full image, every page threw on `/api/dataconnections`. | browser (full) | **DONE** 2f67770d: list, get, delete with none configured |
| 5 | The `[Logs] Host, Visits and Bytes Table` (TSVB) shows "Error" over a months-long range. OpenSearch does the same: an hourly histogram per term over 120 days exceeds `search.max_buckets` (65535), and OpenSearch answers 503 `too_many_buckets_exception`. Brief answers instead. The test now uses an eight-day range. | browser, compared with OpenSearch | **NOT A GAP**. Brief could enforce `search.max_buckets` to match OpenSearch's error (see §4). |

## 3. OpenSearch calls OSD makes that Brief lacks

These come from the source sweep, each one probed against Brief and
against OpenSearch 3.10.1 with security disabled.

| # | Call | Used by | OpenSearch's answer | Status |
|---|---|---|---|---|
| 6 | `POST /_reindex` (with `wait_for_completion=false`, `script`), then `GET /_tasks/{id}` | Core saved-objects migration, converting a concrete `.kibana` index to an alias (`opensearch_index.ts:357`). Also the Index Management plugin's Reindex page. Spec §3.3 claimed it was served, but it was not (405). | task, then completed | **DONE** e6b36d98 (test), e2cb259e (Painless `+ - * / %`, which reindex scripts need), b5cf3379. Remote reindex, slices and throttling are not served. |
| 7 | `script_fields` in a search. Brief accepted the key and ignored it. | Discover and saved searches: an index pattern's scripted fields (the logs sample's `hour_of_day`) are sent as `script_fields` by `search_source.ts`. | `fields.<name>` per hit | **DONE** 4ef3b88e (test), 1388fbb4. A script that does not compile is a 400 `script_exception`, as Brief's sort scripts are; OpenSearch wraps it in `search_phase_execution_exception` (all shards failed), for every script kind (#22). |
| 8 | `GET /_cat/aliases/{pattern}` | `backend_compatibility` plugin; it catches the error and uses `[]` | `[]` / rows | **DONE** 1dab6bcc (test), fc4a9c8d |
| 9 | `GET /_remote/info` | `query_enhancements` data-source connection routes | `{}` | **DONE** 1dab6bcc (test), fc4a9c8d |
| 10 | `GET /_cluster/state/metadata/{index}` | Not called by OSD: it was in my probe list, not in the sweep. Brief's `_cluster/state` is a stub. | metadata for the index | **NOT NEEDED** by OSD |
| 11 | `GET /_cluster/state/nodes?local=true&filter_path=nodes.*.attributes.<id>` | Core version check, only with `opensearch.optimizedHealthcheck.id` set | `{}` with no such attribute | **DONE** already (Brief answers `{}` too) |
| 12 | `GET /_plugins/_security/api/account`, `POST .../api/obo/token` | Security dashboards and the chat plugin, only with security on | 400 no handler (security disabled) | **DONE** already: same as OpenSearch with security off; `brief serve -security` serves account |
| 13 | `/_plugins/_ml/agents/*`, `/_plugins/_ml/config/*`, `/_plugins/_ml/memory_containers/*` | Chat and query assist (assistantDashboards) | ML agents | **NOT PLANNED** (spec §6: agents and memory out of scope) |
| 14 | `/_plugins/_query/_datasources` POST/PUT/PATCH (create an S3, Glue or Prometheus connector) | Data source management | connector validation | **NOT PLANNED** (no external engines) |

Probed and already served by Brief:
- `GET /`, `_nodes`, `_cat/plugins`, `_cluster/health`, `_cluster/stats`;
- `_cluster/settings` with `include_defaults` and `filter_path` (PPL Calcite and pattern-mode settings);
- `_tasks` and `_tasks/{id}/_cancel`;
- `_resolve/index` (including `remote:*`), `{index}/_mapping/field/*`, `_mapping`, `_cat/indices`, `_alias`;
- `_aliases`, `_refresh`, `_settings`, `_template` delete, `_snapshot*`;
- `_search` with scroll, `_msearch`, `_count`, `_field_caps`, `_mget`;
- `_update_by_query`, `_delete_by_query`, `{index}/_search/point_in_time`;
- `_plugins/_ppl` (also `_explain` and `_grammar`), `_plugins/_sql`, `_plugins/_async_query`.

## 4. Coverage still to add to TestOSDOnBrief

What the test exercises today is §1. These are the next flows a user
takes, to be added to the test, and fixed where they fail:

| # | Flow | Status |
|---|---|---|
| 15 | `full`: the pages of the bundled plugins whose server side Brief serves: Index Management (indices, policies), Alerting (dashboard, monitors), Query Workbench, Notebooks, Notifications, Reports | **DONE** 27152a61 |
| 16 | Discover: PPL and SQL through query enhancements (`/api/enhancements/search/{ppl,sql}`) | **DONE** 7b4a8932 |
| 16b | Discover in the browser with a DQL query, a Lucene query and a filter pill, each showing the hit count Brief gives the same query directly | **DONE** d91fe045; a field's top values (computed in the browser from the sample hits) is not checked |
| 17 | Index pattern management: create a pattern and read its fields | **DONE** 7b4a8932; a scripted field (Painless) in Discover: **DONE** 58d97365 |
| 18 | Saved objects management: export, then import with overwrite (67 objects) | **DONE** 7b4a8932 |
| 19 | Dev Tools console: a proxied `_count`; filter value suggestions too | **DONE** 7b4a8932 |
| 20 | OSD and Brief restart on persisted Brief data: all dashboards still there, no re-migration, Web Traffic and Discover render | **DONE** 7b4a8932 |
| 20b | Upgrade migration: OSD 3.10 started on saved objects older versions wrote, from OSD's own fixtures (`tube/cmd/brief/test_vectors/osd_migrate`): a Kibana 7.x `.kibana_1` (141 objects), and a legacy `.kibana` index of 10000 objects, which OSD reindexes, replaces by an alias and migrates on. Every object comes through at a newer migration version; the 141 migrated objects are identical, field by field, to OpenSearch 3.10.1's migration of the same archive. Needed #24 (and #23). | **DONE** 1934c6f0 |
| 22 | Script errors in a search: `search_phase_execution_exception` "all shards failed" (400) with the `script_exception` as root cause, cause and each failed shard's reason, as OpenSearch does. A search pipeline's script runs on the coordinator and stays a bare `script_exception`, also as in OpenSearch. | **DONE** 16f6e6b9 (test), ccf0dcd3 |
| 23 | Scroll stopped at 10000 hits (the result window); OpenSearch scrolls them all. OSD's saved-objects migration and export read `.kibana` by scroll, so a large `.kibana` would have lost objects. Found by copying the 14074-doc logs sample by scroll. | **DONE** 025332e5 (test), a9f4cf7d; paged since: 0d46ac7d (test), 08941a58, e360fe93 (see §6) |
| 24 | `_aliases` refused `remove_index X` + `add alias X` in one request (an index replaced by an alias of its name), which OSD's migration of a legacy `.kibana` index sends; OpenSearch checks the add after the request's index removals, in either order. The refusal of an alias over a live index now has OpenSearch's wording. | **DONE** 282a1b68 (test), 3350a452 |
| 25 | from + size past the result window: OpenSearch fails every shard (`search_phase_execution_exception`, one failed shard per index, the cause nested); Brief answered the bare `illegal_argument_exception`. Seen as the message of OSD's saved objects page with over 10000 objects, which fails on OpenSearch too (OSD pages its counts by from/size). | **DONE** 4533642e (test), 442426be |
| 21 | `search.max_buckets` (default 65535): over it, the search fails with OpenSearch's 503 `too_many_buckets_exception`. A histogram's fill of empty buckets stops at the limit, so the cap also bounds a request's memory. OpenSearch also counts on each shard while collecting, so it refuses some requests whose response would fit; Brief refuses every response over the limit. | **DONE** c718cb7d (test), 908af851 |

## 5. Cosmetic differences seen

- Brief's JSON objects have sorted keys; OpenSearch keeps its own order (for example `_count` puts `count` first). Clients do not depend on it, but the Dev Tools console shows the response as-is.

## 6. Performance

The fixes above add nothing to indexing or to stored size:
- Alias resolution is one walk of the request JSON per search, and only when a searched index has an alias.
- Expression scripts are compiled once per aggregation.

Paged scrolls (#23): a scroll opens its own point in time; each shard evaluates the query once and keeps the sorted matches as light references (id, score, sort values); each page loads only its documents' stored bytes, as of the PIT, and the coordinator merges a page-sized buffer per shard. Scrolling 100k 2 KB documents 1000 at a time, peak RSS over a warm baseline: +31 MiB, against +150 to +465 MiB when a scroll kept every hit; 5.6 s in all against 4.7 s (each page reads its documents from the store). Searches whose coordinator needs every hit (its own aggregations, post_filter, collapse, min_score, terminate_after) still scroll a snapshot of the hits.

The ingest and size tests (`TestIngestSpeed`, `TestTantivySize`, `TestSourceCompressionRatio`) are the yardsticks. They are rerun after each feature that touches indexing or storage.
