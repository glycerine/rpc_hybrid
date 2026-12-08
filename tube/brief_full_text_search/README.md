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

So we now implement the OpenSearch API. The OpenSearch Dashboard (OSD) is the Apache2 licensed fork of elastic's Kibana.

a simple web search demo:
~~~
# install brief:
git clone https://github.com/glycerine/rpc_hybrid
cd rpc_hybrid/tube && make # build the 'brief' full-text-search tool. installs into $GOPATH/bin

# start a tube (Raft) node, if you don't already have a tube cluster running, with:
tube -demo &> log.tube.demo & # omit if tube cluster already available.

# set up one backend indexer. One replica per shard is the default;
# with N nodes, brief serve -replicas N keeps each shard on N of them.
# The Brief data (documents and bleve indexes) is kept on disk, in the
# brief/ directory of the DataDir in brief serve's Tube config
# (~/.config/tube/brief.default.config); if that DataDir is empty, in
# ~/.local/share/rpc_hybrid/brief/ ($RPC25519_SERVER_DATA_DIR/brief/ if set);
# -data DIR elsewhere. A restarted brief serve has it all again.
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

an even simpler demo (does all three steps for you, in one process):
~~~
brief webdemo -memonly # starts one node in this process, in memory, loaded with Brief's design documents
~~~
