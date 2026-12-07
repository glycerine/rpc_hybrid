brief: similar to Elasticsearch but in Golang. Distributed full-text-search, in Go.
==============================================

Our 'Brief' project for distributed full-text-search combines three main components.

1) bleve for in-process full-text-search indexing in Go;

2) yogadb for document storage in Go; and

3) tube for Raft distributed consensus in Go.

Originally Brief was aimed at being API compatible with the ElasticSearch API. However, we 
then noticed that ElasticSearch had changed its license back in 2021, and that OpenSearch was the true
open source Apache2 licensed successor. 

So we now implement the OpenSearch API. The OpenSearch Dashboard (OSD) is the Apache2 licensed fork of elastic's Kibana.

a simple web search demo:
~~~
# install brief:
git clone https://github.com/glycerine/rpc_hybrid
cd rpc_hybrid/tube && make # build the 'brief' full-text-search tool. installs into $GOPATH/bin

# set up one backend indexer, with only one replica.
brief serve -replicas 1

# add documents
brief index docs brief_full_text_search/ # use the local source repo, just as an example
# says: indexed 222 files from 1 path(s) into docs

brief webdemo -backend http://127.0.0.1:9200
# says: brief webdemo: open http://127.0.0.1:8080/ (searching index "docs" via http://127.0.0.1:9200)

# open browser, point it at http://127.0.0.1:8080/, and search!
~~~

an even simpler demo (does all three steps for you):
~~~
brief webdemo
~~~
