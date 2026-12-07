#!/usr/bin/env python3
"""Writes test_vectors/os_knn/setup.json and cases.json (the k-NN corpus of
os_knn_test.go):

  python3 test_vectors/os_knn/gen.py test_vectors/os_knn

then re-record golden.json against a real OpenSearch 3.10.1 with
OS_KNN_RECORD=http://127.0.0.1:9278 go test -count=1 -run TestOS_KNNDifferential .

Every index is named knn-*. Datasets are small, so that HNSW returns the
exact top k, and their scores have no ties at a k boundary.

knn-m has two shards. OpenSearch routes an _id by murmur3 and Brief by
blake3, so its ids are ones both products put on the same shard
(d2 d7 d10 d15 d27 d31 on shard 0; d4 d6 d13 d16 d19 d33 d39 on shard 1):
the per-shard top k then has the same members in both.
"""
import json, sys

out = sys.argv[1]
setup, cases = [], []


def req(m, p, b=None, nd=None):
    s = {"method": m, "path": p}
    if b is not None:
        s["body"] = b
    if nd is not None:
        s["ndjson"] = "".join(json.dumps(x) + "\n" for x in nd)
    return s


def bulk(index, docs):
    nd = []
    for i, d in docs:
        nd.append({"index": {"_index": index, "_id": i}})
        nd.append(d)
    return req("POST", "/_bulk?refresh=true", nd=nd)


def case(name, m, p, b=None, nd=None, **kw):
    c = req(m, p, b, nd)
    c["name"] = name
    c.update(kw)
    cases.append(c)


def search(name, index, body, **kw):
    case(name, "POST", "/" + index + "/_search", body, **kw)


KNN1 = {"index.knn": True, "number_of_shards": 1, "number_of_replicas": 0}

# ---- knn-s: every space type and engine on one shard ----
smap = {"properties": {
    "l2": {"type": "knn_vector", "dimension": 3},
    "cos": {"type": "knn_vector", "dimension": 3, "space_type": "cosinesimil"},
    "ip": {"type": "knn_vector", "dimension": 3, "space_type": "innerproduct"},
    "ll2": {"type": "knn_vector", "dimension": 3, "method": {"name": "hnsw", "engine": "lucene"}},
    "lcos": {"type": "knn_vector", "dimension": 3, "method": {"name": "hnsw", "engine": "lucene", "space_type": "cosinesimil"}},
    "lip": {"type": "knn_vector", "dimension": 3, "method": {"name": "hnsw", "engine": "lucene", "space_type": "innerproduct"}},
    "bin": {"type": "knn_vector", "dimension": 16, "data_type": "binary"},
    "by": {"type": "knn_vector", "dimension": 3, "data_type": "byte"},
    "lby": {"type": "knn_vector", "dimension": 3, "data_type": "byte", "method": {"name": "hnsw", "engine": "lucene", "space_type": "cosinesimil"}},
    "hf": {"type": "knn_vector", "dimension": 3, "data_type": "half_float"},
    "tag": {"type": "keyword"},
    "n": {"type": "integer"},
}}
setup.append(req("PUT", "/knn-s", {"settings": KNN1, "mappings": smap}))
vecs = [[1, 2, 3], [-1, 0.5, 2], [3, -2, 0], [0.3, 0.7, 1.1], [-2, -2.5, 4]]
bins = [[7, -3], [0, 0], [127, -128], [1, 2], [-1, 64]]
bys = [[1, 2, 3], [-1, 5, 2], [3, -2, 0], [10, 20, 30], [-7, 0, 9]]
sdocs = []
for i, v in enumerate(vecs):
    d = {k: v for k in ("l2", "cos", "ip", "ll2", "lcos", "lip", "hf")}
    d.update({"bin": bins[i], "by": bys[i], "lby": bys[i], "tag": "ab"[i % 2], "n": i})
    sdocs.append((str(i + 1), d))
sdocs.append(("6", {"tag": "c", "n": 6}))
setup.append(bulk("knn-s", sdocs))

Q = [0.5, 1, 1]
for f in ("l2", "cos", "ip", "ll2", "lcos", "lip", "hf"):
    search("space_" + f, "knn-s", {"query": {"knn": {f: {"vector": Q, "k": 10}}}})
for f in ("ip", "lip"):
    search("space_%s_negative" % f, "knn-s", {"query": {"knn": {f: {"vector": [-0.5, -1, -1], "k": 10}}}})
search("space_hamming", "knn-s", {"query": {"knn": {"bin": {"vector": [5, 3], "k": 10}}}})
search("space_byte_l2", "knn-s", {"query": {"knn": {"by": {"vector": [1, 1, 1], "k": 10}}}})
search("space_byte_lucene_cos", "knn-s", {"query": {"knn": {"lby": {"vector": [1, 1, 1], "k": 10}}}})
search("k2", "knn-s", {"query": {"knn": {"l2": {"vector": Q, "k": 2}}}})
search("k3_size1", "knn-s", {"query": {"knn": {"l2": {"vector": Q, "k": 3}}}, "size": 1})
search("k1_size5", "knn-s", {"query": {"knn": {"l2": {"vector": Q, "k": 1}}}, "size": 5})
search("filter", "knn-s", {"query": {"knn": {"l2": {"vector": Q, "k": 2, "filter": {"term": {"tag": "a"}}}}}})
search("filter_range", "knn-s", {"query": {"knn": {"cos": {"vector": Q, "k": 2, "filter": {"range": {"n": {"gte": 2}}}}}}})
search("filter_lucene", "knn-s", {"query": {"knn": {"lip": {"vector": Q, "k": 2, "filter": {"term": {"tag": "b"}}}}}})
search("min_score", "knn-s", {"query": {"knn": {"l2": {"vector": Q, "min_score": 0.15}}}})
search("min_score_filter", "knn-s", {"query": {"knn": {"l2": {"vector": Q, "min_score": 0.05, "filter": {"term": {"tag": "a"}}}}}})
search("max_distance_l2", "knn-s", {"query": {"knn": {"l2": {"vector": Q, "max_distance": 5}}}})
search("max_distance_cos", "knn-s", {"query": {"knn": {"cos": {"vector": Q, "max_distance": 0.5}}}})
search("max_distance_ip", "knn-s", {"query": {"knn": {"ip": {"vector": Q, "max_distance": -2}}}})
search("max_distance_lucene", "knn-s", {"query": {"knn": {"ll2": {"vector": Q, "max_distance": 5}}}})
search("boost", "knn-s", {"query": {"knn": {"l2": {"vector": [1, 2, 3], "k": 2, "boost": 2}}}})
search("named", "knn-s", {"query": {"knn": {"l2": {"vector": [1, 2, 3], "k": 2, "_name": "x"}}}})
search("method_parameters", "knn-s", {"query": {"knn": {"l2": {"vector": [1, 2, 3], "k": 2, "method_parameters": {"ef_search": 10}}}}})
search("rescore", "knn-s", {"query": {"knn": {"l2": {"vector": [1, 2, 3], "k": 2, "rescore": {"oversample_factor": 2}}}}})
search("bool_should", "knn-s", {"query": {"bool": {"should": [{"knn": {"l2": {"vector": [1, 2, 3], "k": 1}}}, {"term": {"tag": "c"}}]}}})
search("bool_must_filter", "knn-s", {"query": {"bool": {"must": [{"knn": {"l2": {"vector": Q, "k": 3}}}], "filter": [{"term": {"tag": "a"}}]}}})
search("hybrid_two_knn", "knn-s", {"query": {"bool": {"should": [{"knn": {"l2": {"vector": Q, "k": 2}}}, {"knn": {"ip": {"vector": Q, "k": 2}}}]}}})
search("post_filter", "knn-s", {"query": {"knn": {"l2": {"vector": Q, "k": 3}}}, "post_filter": {"term": {"tag": "b"}}})
search("fields", "knn-s", {"query": {"knn": {"by": {"vector": [1, 1, 1], "k": 1}}}, "_source": False, "fields": ["by", "l2"]})
# errors
search("err_no_vector", "knn-s", {"query": {"knn": {"l2": {"k": 2}}}})
search("err_dimension", "knn-s", {"query": {"knn": {"l2": {"vector": [1, 2], "k": 2}}}})
search("err_no_k", "knn-s", {"query": {"knn": {"l2": {"vector": [1, 2, 3]}}}})
search("err_k0", "knn-s", {"query": {"knn": {"l2": {"vector": [1, 2, 3], "k": 0}}}})
search("err_k_big", "knn-s", {"query": {"knn": {"l2": {"vector": [1, 2, 3], "k": 10001}}}})
search("err_k_and_min_score", "knn-s", {"query": {"knn": {"l2": {"vector": [1, 2, 3], "k": 2, "min_score": 0.1}}}})
search("err_negative_min_score", "knn-s", {"query": {"knn": {"l2": {"vector": [1, 2, 3], "min_score": -1}}}})
search("err_unknown_key", "knn-s", {"query": {"knn": {"l2": {"vector": [1, 2, 3], "k": 2, "foo": 1}}}})
search("err_unmapped", "knn-s", {"query": {"knn": {"nope": {"vector": [1, 2, 3], "k": 2}}}})
search("err_not_knn", "knn-s", {"query": {"knn": {"tag": {"vector": [1, 2, 3], "k": 2}}}})
search("err_two_fields", "knn-s", {"query": {"knn": {"l2": {"vector": [1, 2, 3], "k": 2}, "cos": {"vector": [1, 2, 3], "k": 2}}}})
search("err_bad_vector", "knn-s", {"query": {"knn": {"l2": {"vector": "abc", "k": 2}}}})
search("err_method_param", "knn-s", {"query": {"knn": {"l2": {"vector": [1, 2, 3], "k": 2, "method_parameters": {"nprobes": 10}}}}})
search("err_method_param_unknown", "knn-s", {"query": {"knn": {"l2": {"vector": [1, 2, 3], "k": 2, "method_parameters": {"foo": 10}}}}})
search("err_expand_not_nested", "knn-s", {"query": {"knn": {"l2": {"vector": [1, 2, 3], "k": 2, "expand_nested_docs": True}}}})
search("err_byte_float", "knn-s", {"query": {"knn": {"by": {"vector": [1.5, 2, 3], "k": 2}}}})
search("err_byte_range", "knn-s", {"query": {"knn": {"by": {"vector": [300, 2, 3], "k": 2}}}})
search("err_binary_range", "knn-s", {"query": {"knn": {"bin": {"vector": [300, 2], "k": 2}}}})
search("err_binary_dimension", "knn-s", {"query": {"knn": {"bin": {"vector": [1, 2, 3], "k": 2}}}})
search("err_bad_filter", "knn-s", {"query": {"knn": {"l2": {"vector": [1, 2, 3], "k": 2, "filter": {"nope": {}}}}}})
search("err_zero_cosine", "knn-s", {"query": {"knn": {"cos": {"vector": [0, 0, 0], "k": 2}}}})

# knn_score and the painless functions
def ks(field, qv, space, query=None):
    return {"query": {"script_score": {"query": query or {"match_all": {}}, "script": {
        "source": "knn_score", "lang": "knn", "params": {"field": field, "query_value": qv, "space_type": space}}}}}


for sp in ("l2", "l1", "linf", "cosinesimil", "innerproduct"):
    search("knn_score_" + sp, "knn-s", ks("l2", Q, sp))
search("knn_score_innerproduct_negative", "knn-s", ks("l2", [-0.5, -1, -1], "innerproduct"))
search("knn_score_hamming", "knn-s", ks("bin", [5, 3], "hamming"))
search("knn_score_byte", "knn-s", ks("by", [1, 1, 1], "l2"))
search("knn_score_filtered", "knn-s", ks("l2", Q, "l2", {"term": {"tag": "a"}}))
search("knn_score_err_space", "knn-s", ks("l2", Q, "foo"))
search("knn_score_err_dimension", "knn-s", ks("l2", [0.5, 1], "l2"))
search("knn_score_err_not_knn", "knn-s", ks("tag", Q, "l2"))


def pl(src, q, field="l2"):
    return {"query": {"script_score": {"query": {"exists": {"field": field}},
                                       "script": {"source": src, "params": {"q": q}}}}}


search("painless_l2Squared", "knn-s", pl("1.0 + l2Squared(params.q, doc['l2'])", Q))
search("painless_l2_inverse", "knn-s", pl("1 / (1 + l2Squared(params.q, doc['l2']))", Q))
search("painless_l1Norm", "knn-s", pl("1 / (1 + l1Norm(params.q, doc['l2']))", Q))
search("painless_lInfNorm", "knn-s", pl("1.0 / (1 + lInfNorm(params.q, doc['l2']))", Q))
search("painless_cosineSimilarity", "knn-s", pl("1 + cosineSimilarity(params.q, doc['l2'])", Q))
search("painless_dotProduct", "knn-s", pl("dotProduct(params.q, doc['l2']) + 10", Q))
search("painless_hamming", "knn-s", pl("1.0 / (1 + hamming(params.q, doc['bin']))", [5, 3], "bin"))
search("painless_score", "knn-s", pl("_score + l2Squared(params.q, doc['l2'])", Q))
search("painless_min_score", "knn-s", {"query": {"script_score": {"query": {"exists": {"field": "l2"}}, "min_score": 6,
    "script": {"source": "l2Squared(params.q, doc['l2'])", "params": {"q": Q}}}}})
search("knn_score_boost", "knn-s", {"query": {"script_score": {"query": {"exists": {"field": "l2"}}, "boost": 2, "script": {
    "source": "knn_score", "lang": "knn", "params": {"field": "l2", "query_value": Q, "space_type": "l2"}}}}})
search("knn_score_err_script", "knn-s", {"query": {"script_score": {"query": {"match_all": {}}, "script": {
    "source": "foo", "lang": "knn", "params": {"field": "l2", "query_value": Q, "space_type": "l2"}}}}})
search("painless_ternary", "knn-s", pl("doc['l2'].size() == 0 ? 0 : 1 / (1 + l2Squared(params.q, doc['l2']))", Q))

# documents that do not fit the mapping
for name, doc in [("dim", {"l2": [1, 2]}), ("string_element", {"l2": [1, 2, "x"]}),
                  ("byte_float", {"by": [1.5, 2, 3]}), ("byte_range", {"by": [300, 2, 3]}),
                  ("zero_cosine", {"cos": [0, 0, 0]}), ("object", {"l2": {"a": 1}}),
                  ("binary_length", {"bin": [1, 2, 3]}), ("nested_array", {"l2": [[1, 2, 3], [1, 2, 3]]})]:
    case("doc_err_" + name, "PUT", "/knn-s/_doc/9", doc)
case("doc_ok_strings", "PUT", "/knn-s/_doc/8?refresh=true", {"l2": ["1", "2", "3"], "cos": [1, 2, 3], "tag": "z"})
case("doc_derived_source", "GET", "/knn-s/_doc/1")
case("doc_derived_source_strings", "GET", "/knn-s/_doc/8")

# ---- knn-n: nested vectors ----
setup.append(req("PUT", "/knn-n", {"settings": KNN1, "mappings": {"properties": {
    "tag": {"type": "keyword"},
    "nest": {"type": "nested", "properties": {"v": {"type": "knn_vector", "dimension": 2}, "c": {"type": "keyword"}}}}}}))
setup.append(bulk("knn-n", [
    ("1", {"tag": "a", "nest": [{"v": [1, 1], "c": "x"}, {"v": [5, 5], "c": "y"}]}),
    ("2", {"tag": "b", "nest": [{"v": [2, 2], "c": "y"}, {"v": [1.5, 1], "c": "x"}, {"v": [0, 0], "c": "x"}]}),
    ("3", {"tag": "a", "nest": {"v": [9, 9], "c": "x"}}),
    ("4", {"tag": "c"}),
]))
NQ = [1, 1]
search("nested_k2", "knn-n", {"query": {"nested": {"path": "nest", "query": {"knn": {"nest.v": {"vector": NQ, "k": 2}}}}}})
search("nested_k10", "knn-n", {"query": {"nested": {"path": "nest", "query": {"knn": {"nest.v": {"vector": NQ, "k": 10}}}}}})
search("nested_filter_parent", "knn-n", {"query": {"nested": {"path": "nest", "query": {"knn": {"nest.v": {"vector": NQ, "k": 10, "filter": {"term": {"tag": "a"}}}}}}}})
search("nested_filter_child", "knn-n", {"query": {"nested": {"path": "nest", "query": {"knn": {"nest.v": {"vector": NQ, "k": 10, "filter": {"term": {"nest.c": "y"}}}}}}}})
search("nested_unwrapped", "knn-n", {"query": {"knn": {"nest.v": {"vector": NQ, "k": 10}}}})
search("nested_expand_max", "knn-n", {"query": {"nested": {"path": "nest", "score_mode": "max", "query": {"knn": {"nest.v": {"vector": NQ, "k": 10, "expand_nested_docs": True}}}}}})
search("nested_expand_avg", "knn-n", {"query": {"nested": {"path": "nest", "query": {"knn": {"nest.v": {"vector": NQ, "k": 10, "expand_nested_docs": True}}}}}})
search("nested_expand_sum_k2", "knn-n", {"query": {"nested": {"path": "nest", "score_mode": "sum", "query": {"knn": {"nest.v": {"vector": NQ, "k": 2, "expand_nested_docs": True}}}}}})

# ---- knn-m: two shards, k per shard ----
setup.append(req("PUT", "/knn-m", {"settings": {"index.knn": True, "number_of_shards": 2, "number_of_replicas": 0},
                                     "mappings": {"properties": {"v": {"type": "knn_vector", "dimension": 2}, "s": {"type": "integer"}}}}))
shard0 = ["d2", "d7", "d10", "d15", "d27", "d31"]
shard1 = ["d4", "d6", "d13", "d16", "d19", "d33", "d39"]
mdocs = []
for j, i in enumerate(shard0):
    mdocs.append((i, {"v": [j * 1.1, 0.5], "s": 0}))
for j, i in enumerate(shard1):
    mdocs.append((i, {"v": [j * 1.3 + 0.2, -0.4], "s": 1}))
setup.append(bulk("knn-m", mdocs))
search("shards_k2", "knn-m", {"query": {"knn": {"v": {"vector": [0, 0], "k": 2}}}})
search("shards_k3_size2", "knn-m", {"query": {"knn": {"v": {"vector": [3, 0], "k": 3}}}, "size": 2})
search("shards_k3_size10", "knn-m", {"query": {"knn": {"v": {"vector": [3, 0], "k": 3}}}, "size": 10})
search("shards_k3_from2", "knn-m", {"query": {"knn": {"v": {"vector": [3, 0], "k": 3}}}, "from": 2, "size": 3})
search("shards_filter", "knn-m", {"query": {"knn": {"v": {"vector": [3, 0], "k": 2, "filter": {"term": {"s": 1}}}}}})
search("shards_min_score", "knn-m", {"query": {"knn": {"v": {"vector": [3, 0], "min_score": 0.2}}}})
search("shards_aggs", "knn-m", {"size": 0, "query": {"knn": {"v": {"vector": [3, 0], "k": 2}}}, "aggs": {"s": {"terms": {"field": "s"}}}})

# ---- knn-f: knn_vector without index.knn (exact search only) ----
setup.append(req("PUT", "/knn-f", {"settings": {"number_of_shards": 1, "number_of_replicas": 0},
                                     "mappings": {"properties": {"v": {"type": "knn_vector", "dimension": 3, "space_type": "cosinesimil"}}}}))
setup.append(bulk("knn-f", [("1", {"v": [1, 2, 3]}), ("2", {"v": [1, 0, 0.5]})]))
search("noknn_ann", "knn-f", {"query": {"knn": {"v": {"vector": [1, 1, 1], "k": 3}}}})
search("noknn_knn_score", "knn-f", ks("v", [1, 1, 1], "cosinesimil"))
case("noknn_source", "GET", "/knn-f/_doc/1")
case("noknn_doc_err_dim", "PUT", "/knn-f/_doc/3", {"v": [1, 2]})

# ---- mappings and settings ----
mmap = {"properties": {
    "a": {"type": "knn_vector", "dimension": 2, "method": {"name": "hnsw"}},
    "b": {"type": "knn_vector", "dimension": 2, "space_type": "innerproduct"},
    "c": {"type": "knn_vector", "dimension": 2, "method": {"name": "hnsw", "engine": "lucene"}},
    "d": {"type": "knn_vector", "dimension": 2, "method": {"name": "hnsw", "engine": "faiss", "parameters": {"ef_search": 50}}},
    "e": {"type": "knn_vector", "dimension": 2, "data_type": "half_float"},
    "f": {"type": "knn_vector", "dimension": 16, "data_type": "binary", "space_type": "hamming"},
    "g": {"type": "knn_vector", "dimension": 2, "mode": "on_disk", "compression_level": "16x"},
    "h": {"type": "knn_vector", "dimension": 2, "method": {"name": "hnsw", "space_type": "cosinesimil", "engine": "faiss", "parameters": {"m": 8, "ef_construction": 64}}},
    "i": {"type": "knn_vector", "dimension": 2, "data_type": "byte", "method": {"name": "hnsw", "engine": "lucene", "space_type": "l2"}},
    "j": {"type": "knn_vector", "dimension": "3", "space_type": "l2", "method": {"name": "hnsw", "space_type": "l2"}},
    "k": {"type": "knn_vector", "dimension": 2, "data_type": "float"},
    "l": {"type": "knn_vector", "dimension": 2, "mode": "in_memory"},
    "m": {"type": "knn_vector", "dimension": 2, "space_type": "l2", "method": {"name": "hnsw", "engine": "lucene", "parameters": {"m": 4}}},
    "o": {"type": "knn_vector", "model_id": "nope"},
}}
setup.append(req("PUT", "/knn-meta", {"settings": {"index.knn": True, "index.knn.algo_param.ef_search": 64, "number_of_shards": 1, "number_of_replicas": 0}, "mappings": mmap}))
setup.append(req("PUT", "/knn-meta2", {"settings": {"number_of_shards": 1, "number_of_replicas": 0, "index": {"knn": True, "knn.derived_source.enabled": False}},
                                         "mappings": {"properties": {"v": {"type": "knn_vector", "dimension": 3}}}}))
case("meta_get_index", "GET", "/knn-meta")
case("meta_get_mapping", "GET", "/knn-meta/_mapping")
case("meta_get_field_mapping", "GET", "/knn-meta/_mapping/field/h")
case("meta_get_settings", "GET", "/knn-meta/_settings")
case("meta_get_settings_flat", "GET", "/knn-meta/_settings?flat_settings=true")
case("meta_get_index2", "GET", "/knn-meta2")
case("meta_get_noknn", "GET", "/knn-f")
case("meta_put_settings_knn", "PUT", "/knn-meta2/_settings", {"index.knn": False})
case("meta_put_settings_derived", "PUT", "/knn-meta2/_settings", {"index.knn.derived_source.enabled": True})
case("meta_put_settings_ef_search", "PUT", "/knn-meta2/_settings", {"index.knn.algo_param.ef_search": 50})
case("meta_put_settings_ef_search_bad", "PUT", "/knn-meta2/_settings", {"index.knn.algo_param.ef_search": 1})
case("meta_get_settings2", "GET", "/knn-meta2/_settings")
case("meta_put_mapping_new", "PUT", "/knn-meta2/_mapping", {"properties": {"x": {"type": "knn_vector", "dimension": 2}}})
case("meta_put_mapping_conflict", "PUT", "/knn-meta2/_mapping", {"properties": {"v": {"type": "knn_vector", "dimension": 4}}})
case("meta_put_mapping_bad", "PUT", "/knn-meta2/_mapping", {"properties": {"y": {"type": "knn_vector", "dimension": 0}}})
case("meta_get_mapping2", "GET", "/knn-meta2/_mapping")

KS = {"index.knn": True}
bad = [
    ("no_dimension", {"type": "knn_vector"}),
    ("dimension_0", {"type": "knn_vector", "dimension": 0}),
    ("dimension_big", {"type": "knn_vector", "dimension": 20000}),
    ("dimension_lucene_big", {"type": "knn_vector", "dimension": 20000, "method": {"name": "hnsw", "engine": "lucene"}}),
    ("dimension_string", {"type": "knn_vector", "dimension": "abc"}),
    ("space", {"type": "knn_vector", "dimension": 2, "space_type": "foo"}),
    ("engine", {"type": "knn_vector", "dimension": 2, "method": {"name": "hnsw", "engine": "foo"}}),
    ("nmslib", {"type": "knn_vector", "dimension": 2, "method": {"name": "hnsw", "engine": "nmslib"}}),
    ("method_name", {"type": "knn_vector", "dimension": 2, "method": {"name": "foo"}}),
    ("ivf", {"type": "knn_vector", "dimension": 2, "method": {"name": "ivf", "engine": "faiss"}}),
    ("ivf_lucene", {"type": "knn_vector", "dimension": 2, "method": {"name": "ivf", "engine": "lucene"}}),
    ("method_no_name", {"type": "knn_vector", "dimension": 2, "method": {"engine": "faiss"}}),
    ("method_param", {"type": "knn_vector", "dimension": 2, "method": {"name": "hnsw", "parameters": {"foo": 1}}}),
    ("method_param_lucene", {"type": "knn_vector", "dimension": 2, "method": {"name": "hnsw", "engine": "lucene", "parameters": {"ef_search": 1}}}),
    ("space_conflict", {"type": "knn_vector", "dimension": 2, "space_type": "l2", "method": {"name": "hnsw", "space_type": "cosinesimil"}}),
    ("lucene_l1", {"type": "knn_vector", "dimension": 2, "method": {"name": "hnsw", "engine": "lucene", "space_type": "l1"}}),
    ("faiss_l1", {"type": "knn_vector", "dimension": 2, "method": {"name": "hnsw", "engine": "faiss", "space_type": "l1"}}),
    ("linf", {"type": "knn_vector", "dimension": 2, "space_type": "linf"}),
    ("hamming_float", {"type": "knn_vector", "dimension": 2, "space_type": "hamming"}),
    ("binary_dimension", {"type": "knn_vector", "dimension": 12, "data_type": "binary"}),
    ("binary_l2", {"type": "knn_vector", "dimension": 16, "data_type": "binary", "space_type": "l2"}),
    ("byte_hamming", {"type": "knn_vector", "dimension": 2, "data_type": "byte", "space_type": "hamming"}),
    ("data_type", {"type": "knn_vector", "dimension": 2, "data_type": "half"}),
    ("mode", {"type": "knn_vector", "dimension": 2, "mode": "foo"}),
    ("compression", {"type": "knn_vector", "dimension": 2, "compression_level": "3x"}),
    ("unknown_param", {"type": "knn_vector", "dimension": 2, "foo": 1}),
]
for name, fm in bad:
    case("mapping_err_" + name, "PUT", "/knn-bad", {"settings": KS, "mappings": {"properties": {"v": fm}}})
case("mapping_err_method_without_knn", "PUT", "/knn-bad", {"mappings": {"properties": {"v": {"type": "knn_vector", "dimension": 2, "method": {"name": "hnsw"}}}}})
case("settings_err_knn_bool", "PUT", "/knn-bad", {"settings": {"index.knn": "yes"}})
case("settings_err_unknown", "PUT", "/knn-bad", {"settings": {"index.knn.foo": "200"}})
case("settings_err_ef_search", "PUT", "/knn-bad", {"settings": {"index.knn.algo_param.ef_search": "abc"}})
case("settings_err_ef_search_min", "PUT", "/knn-bad", {"settings": {"index.knn.algo_param.ef_search": "1"}})
case("bad_index_absent", "DELETE", "/knn-bad")

# ---- the plugin's REST API ----
case("stats", "GET", "/_plugins/_knn/stats", shape=True)
case("stats_filtered", "GET", "/_plugins/_knn/stats/graph_memory_usage,circuit_breaker_triggered", shape=True)
case("stats_local", "GET", "/_plugins/_knn/_local/stats/hit_count", shape=True)
case("stats_err", "GET", "/_plugins/_knn/stats/foo")
case("warmup", "GET", "/_plugins/_knn/warmup/knn-s")
case("warmup_two", "GET", "/_plugins/_knn/warmup/knn-s,knn-m")
case("warmup_missing", "GET", "/_plugins/_knn/warmup/knn-nope")
case("warmup_noknn", "GET", "/_plugins/_knn/warmup/knn-f")
case("clear_cache", "POST", "/_plugins/_knn/clear_cache/knn-s")
case("clear_cache_missing", "POST", "/_plugins/_knn/clear_cache/knn-nope")
case("clear_cache_noknn", "POST", "/_plugins/_knn/clear_cache/knn-f")
case("clear_cache_get", "GET", "/_plugins/_knn/clear_cache/knn-s")
case("models_search", "POST", "/_plugins/_knn/models/_search", {"query": {"match_all": {}}})
case("models_get", "GET", "/_plugins/_knn/models/abc")
case("models_delete", "DELETE", "/_plugins/_knn/models/abc")
case("models_train_empty", "POST", "/_plugins/_knn/models/abc/_train", {})
# Training would really train on OpenSearch: this golden is fixed, the error
# real OpenSearch 3.10.1 gives while it cannot train (no capacity).
case("models_train", "POST", "/_plugins/_knn/models/abc/_train",
     {"training_index": "knn-s", "training_field": "l2", "dimension": 3,
      "method": {"name": "ivf", "engine": "faiss", "space_type": "l2", "parameters": {"nlist": 1}}},
     fixed={"status": 400, "body": {"error": {"root_cause": [{"type": "validation_exception", "reason": "Validation Failed: 1: Cluster does not have capacity to train;"}],
                                             "type": "validation_exception", "reason": "Validation Failed: 1: Cluster does not have capacity to train;"}, "status": 400}})
case("cat_plugins", "GET", "/_cat/plugins?h=component&format=json", contains={"component": "opensearch-knn"})

json.dump(setup, open(out + "/setup.json", "w"), indent=1)
json.dump(cases, open(out + "/cases.json", "w"), indent=1)
open(out + "/setup.json", "a").write("\n")
open(out + "/cases.json", "a").write("\n")
print(len(setup), "setup,", len(cases), "cases")
