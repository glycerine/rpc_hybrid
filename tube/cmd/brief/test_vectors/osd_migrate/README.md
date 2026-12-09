# OSD upgrade migration inputs

Saved-objects indices written by older Kibana / OpenSearch-Dashboards
versions, for `TestOSDUpgradeMigration` (osd_test.go): OSD 3.x started
on them migrates them, as it does on an upgrade.

Both come from OpenSearch-Dashboards' own test fixtures (Apache License
2.0, https://github.com/opensearch-project/OpenSearch-Dashboards, commit
d7cbe4f402a626ae6f52d171774d83e8872dfb47), in opensearch_archiver form:
`mappings.json` holds index records, `data.json[.gz]` document records.

- `kibana7/`: `test/functional/fixtures/opensearch_archiver/dashboard/current/opensearch_dashboards`,
  unchanged. A `.kibana_1` index behind the `.kibana` alias holding 141
  objects at Kibana 7.3-7.8 migration versions.
- `legacy10k/`: `test/api_integration/fixtures/opensearch_archiver/saved_objects/10k`.
  A legacy `.kibana` index (not an alias) of 10000 objects in 6.x form:
  `mappings.json` is unchanged; `data.json` keeps its three distinct
  documents (an index pattern, a visualization, a dashboard), and the
  test makes the 9998 visualizations of the original from the one.
