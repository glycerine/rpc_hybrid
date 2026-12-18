brief: distributed full-text-search in Golang
=============================================

Brief is similar to Elasticsearch or Quickwit, but written in Golang instead of Java/Rust.

Brief combines three main components, each already in Go:

1) bleve for in-process full-text-search indexing;

2) yogadb for document storage; and

3) tube for Raft distributed consensus.

Originally Brief was aimed at being API compatible with the ElasticSearch API. However, we 
then noticed that ElasticSearch had changed its license back in 2021, and that OpenSearch was the true
open source Apache2 licensed successor. 

Brief implements the OpenSearch API. The OpenSearch Dashboard (OSD) is the Apache2 licensed fork of elastic's Kibana.
Our brief is now able to run OSD. [See the OSD section below](#osd) and the "brief osd" command.

## performance: benchmark Brief (Go) versus QuickWit (Rust)

Brief ingested the 20,869-file corpus (tube/brief_full_text_search/test_vectors/corpus.tar.gz but uncompressed) 
in 1.44 s copied in and 0.71 s by path. 

Quickwit took 4.11 s until all documents were searchable. On the 869-file corpus Quickwit took about 4.0 s, against brief's 0.27 s.
  
Single runs each, using the same pre-built bulk requests (200 documents, 4 in flight), timed until a search finds every document:

~~~
┌──────────────────────┬────────────────────┬─────────────────────────────────┐
│                      │ 869 files, 14.2 MB │      20,869 files, 63.2 MB      │
├──────────────────────┼────────────────────┼─────────────────────────────────┤
│ brief copied in (fc) │ 0.27 s (53 MB/s)   │ 1.44 s (14,500 docs/s, 44 MB/s) │
├──────────────────────┼────────────────────┼─────────────────────────────────┤
│ brief by path (fi)   │ 0.14 s (101 MB/s)  │ 0.71 s (29,500 docs/s, 89 MB/s) │
├──────────────────────┼────────────────────┼─────────────────────────────────┤
│ Quickwit 0.9.3       │ 4.03 s (3.5 MB/s)  │ 4.11 s (5,100 docs/s, 15 MB/s)  │
└──────────────────────┴────────────────────┴─────────────────────────────────┘
~~~

Where Quickwit's time goes:

* Taking the documents in: on the 20k corpus, all but the last 
  request were answered by 1.9 s. That included resending 1,368 rate-limited
  documents, since Quickwit throttles per ingest shard when it's busy.

* Becoming searchable: documents are searchable only after a commit.
  Forcing one on the last request took another 2.2 s, and about 3.9 sec 
  on the small corpus. So Quickwit has a fixed few-second wait before 
  new data shows up, while brief's refresh takes milliseconds.
										
   Without the forced commit, Quickwit's default is to commit every 60 s, so documents could take up to a minute to appear.
										  
The test is TestIngestSpeed in tube/brief_full_text_search/ingest_speed_test.go, 
committed as f6484e2e. Run it on any directory:

~~~
BRIEF_COMPARE_INGEST=/path/to/corpus go test -run TestIngestSpeed -v ./tube/brief_full_text_search/
~~~

 * It builds the requests before the clock starts, so file reading isn't timed.
 * It times brief both copied in and by path.
 * It logs when the requests were answered separately from when the documents became searchable.
 * It resends rate-limited documents, as a client of Quickwit has to.
 * BRIEF_INGEST_INFLIGHT sets how many requests are in flight.
 * Quickwit runs only if Docker and its docker image are present. 
   The test never pulls the image; pull it first with
   docker pull quickwit/quickwit:latest.

disk space used
---------------

After importing the 20k corpus, Quickwit's data directory takes 138 MB on disk. Brief takes 74 MB copied in and 50 MB by path. Most of Quickwit's space is not the index itself:

~~~
┌─────────────────────────────────────────────────────────────────────┬───────────────────┐
│                    Quickwit after the 20k import                    │ allocated on disk │
├─────────────────────────────────────────────────────────────────────┼───────────────────┤
│ write-ahead log (wal)                                               │ 63.6 MB           │
├─────────────────────────────────────────────────────────────────────┼───────────────────┤
│ the split: documents and index (indexes)                            │ 37.3 MB           │
├─────────────────────────────────────────────────────────────────────┼───────────────────┤
│ a second copy of the split in its local cache (indexer-split-cache) │ 37.3 MB           │
├─────────────────────────────────────────────────────────────────────┼───────────────────┤
│ queues                                                              │ ~0                │
├─────────────────────────────────────────────────────────────────────┼───────────────────┤
│ total                                                               │ 138 MB            │
└─────────────────────────────────────────────────────────────────────┴───────────────────┘
~~~

The file sizes add up to 343 MB, but the two 134 MB write-ahead-log files are 
preallocated and mostly unwritten, so they use far less disk. The log still
holds the raw documents just ingested. It is trimmed later,
and the cache copy can be capped in Quickwit's configuration, so a 
quiet node would settle nearer the 37 MB split.

~~~
┌──────────────────────────────────────────────────────────────┬───────────────────┐
│                 brief after the same import                  │ allocated on disk │
├──────────────────────────────────────────────────────────────┼───────────────────┤
│ copied in: documents docs.yoga 44.2 MB + bleve index 29.5 MB │ 73.8 MB           │
└──────────────────────────────────────────────────────────────┴───────────────────┘
~~~

The import timings were the same as before, this time read from your archive: 
brief 1.43 s copied in and 0.76 s by path, Quickwit 4.13 s.
										  
The real gap is with Quickwit's 37 MB split. Brief's 
settled data is larger, for three reasons:

* Unmerged index segments: brief's index sits in 12 segments, 
   about 30 MB. In one merged segment it should be closer to 
   tantivy's 20 MB. Brief has no forcemerge yet.
   
* Records per document: by-path mode stores only small file 
   references, yet docs.yoga is 20.2 MB. That's about 1 KB of 
   document record, op-log record and file reference per 
   document. It's worth looking into, and it would shrink
   copied-in mode by the same amount.

* Per-document compression: copied in, the documents compress 
   to about 28.6 MB on their own with zstd:07, while Quickwit 
   compresses many documents together in its doc store.
														  
Test changes (commit bc6f9479):

* TestIngestSpeed, TestTantivySizeComparison and 
   TestSourceCompressionRatio now take a directory or a .tar.gz, which 
   they unpack into the test's temp directory. For example:
 
~~~
BRIEF_COMPARE_INGEST=test_vectors/corpus.tar.gz go test -run TestIngestSpeed -v ./tube/brief_full_text_search/
~~~

* The ingest test now waits for brief's segments to settle 
  before measuring. Without that wait, the first disk figures for brief were understated.

* It logs both the space allocated (what du counts) and file 
  sizes for each part, for brief and Quickwit.

## query languages

Brief supports four query languages plus a scripting language, derived from OpenSearch.

1. Elasticsearch Query DSL — structured JSON

~~~
  {"query":{"bool":{"must":[
    {"match":{"title":"database"}},
    {"range":{"year":{"gte":2020}}}
  ]}}}
~~~

  Composable Boolean expressions, full-text search, fuzzy matching, nested documents, BM25 ranking, geospatial queries, vector search and aggregations.

2. Lucene query syntax — compact text

~~~
  title:"distributed database" AND year:[2020 TO 2026]
~~~

Supports parentheses, wildcards, Boolean operators, field selection and ranges.

3. OpenSearch PPL — Piped Processing Language

~~~
  source=orders | where price > 100 | stats count() by country
~~~

Unix-style pipelines with filtering, projection, aggregation, sorting, deduplication and computed columns.

4. OpenSearch SQL

~~~
  SELECT country, count(*) FROM orders WHERE price > 100 GROUP BY country
~~~

Translates eligible predicates into the underlying Query DSL.

5. Painless

A subset of Elasticsearch's scripting language for computed fields, sorting and predicates.


## a simple demo (a web search interface, like Google)

![image](brief_web_search.png)

~~~
# install brief:
git clone https://github.com/glycerine/rpc_hybrid
cd rpc_hybrid/tube && make # build the 'brief' full-text-search tool. installs into $GOPATH/bin

# start a tube (Raft) node, if you don't already have a tube cluster running, with:
tube -demo &> log.tube.demo & # omit if tube cluster already available.

# set up one backend indexer. One replica per shard is the default;
# with N nodes, brief serve -replicas N keeps each shard on N of them.
# The Brief data (documents and bleve indexes) is kept on disk, in
# ~/.local/share/_brief-full-text-search/ ($XDG_DATA_HOME/_brief-full-text-search/
# if set; it may be a symlink to a directory on a bigger disk);
# -data DIR elsewhere.
# A restarted brief serve has it all again.
brief serve &> log.brief.serve &

# add documents
brief index docs brief_full_text_search/ # use the local source repo, just as an example
# says: indexed 222 files from 1 path(s) into docs

brief webdemo  # searches the brief serve node at http://localhost:9200 by default (-backend URL for another)
# says: brief webdemo: open http://127.0.0.1:8080/ (searching index "docs" via http://localhost:9200)

# open browser, point it at http://127.0.0.1:8080/, and search!

# to start over: stop brief serve, then delete every brief record in Tube
# and this host's brief data (it lists what it will delete and asks first)
brief wipe
~~~

an even simpler demo is this, which does all three steps for you.
This uses just one process. It does not run tube:

~~~
brief webdemo -memonly # loaded with Brief's design documents as a demo
~~~

# OSD 

OSD is the open source (Apache2 licensed) fork of Kibana. It has evolved separately since 2021.

If you have docker installed, you can launch the OpenSearchDashboard (OSD).

Prepare by pulling down the OSD docker image with: 

~~~
docker pull opensearchproject/opensearch-dashboards:3.10.0
~~~

and then launch OSD with
~~~
brief osd
~~~

## notes on the "brief osd" command

By default you start "brief serve" separately from "brief osd". "brief osd" 
does not start a backend; it connects to a Brief node that's already
running:

~~~
brief serve   # terminal 1: listens on localhost:9200, data kept on disk

brief osd     # terminal 2: OSD UI at http://127.0.0.1:5601
~~~

If nothing answers at the backend address, brief osd stops right 
away with: "no Brief node answers at http://localhost:9200 ...
start one with brief serve, or give -backend, or use -memonly".
           
You have two other options:
           
 * brief osd -backend URL uses a node at another address.
 
 * brief osd -memonly starts a Brief node inside the brief osd
   process, so you need only one command. That node lives in memory
   only, so everything you index or create in OSD (sample data, 
   dashboards) is gone when brief osd exits. It's good for a quick
   try; use brief serve for anything you want to keep.
                         
 The flags -memonly and -backend cannot both be used at once.

## Q: which version of OSD is run?

By default, "brief osd" uses the docker image opensearchproject/opensearch-dashboards:3.10.0, 
set as DefaultOSDImage in tube/brief_full_text_search/osd_launch.go. 
The version is pinned: it is the OSD that brief is tested with 
(TestOSDOnBrief and TestOSDUpgradeMigration in tube/cmd/brief/osd_test.go), 
so a new OSD release cannot change what "brief osd" runs. Moving to a 
newer OSD is a change to DefaultOSDImage, made once those tests pass on it.

You can choose another with -image. For example if 3.11.0 gets published in the future
and you want to try it/see what it breaks, you could do:
~~~
brief osd -image opensearchproject/opensearch-dashboards:3.11.0
~~~
though brief may not have been tested with that version.
    
When the image is missing, it pulls it: brief osd runs docker image inspect <image>, 
and if docker doesn't have it, it runs docker pull <image> before starting.
        
 * With -no-pull it doesn't pull. It stops with: "docker has no image ... (docker pull ...)".
 
 * When the OSD 3.10.0 default image is already among the local docker images,
   brief osd uses that copy and never checks for a newer one.

 * With -home {localOSDdir}, docker isn't used at all; it runs a local 
   OpenSearch-Dashboards installation instead. You would have had to 
   check that out previously with, for example, 
   `git clone https://github.com/opensearch-project/OpenSearch-Dashboards`,
   and then supply the path to the checkout as the argument to -home.
