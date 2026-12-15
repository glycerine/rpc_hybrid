package brief

import (
	"context"
	"fmt"
	"reflect"
	"testing"
)

// A document's doc values are the values the engine reads from its
// source (esEnv.docValues): keywords whole (even past esKeywordMax),
// numbers, dates as epoch millis, booleans, in order with duplicates;
// a field the document lacks has none. Text fields have none.
func TestES_DocValuesEqualSource(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	const mapping = `{"properties":{"title":{"type":"text","fields":{"raw":{"type":"keyword"}}},
		"tag":{"type":"keyword"},"n":{"type":"long"},"price":{"type":"double"},"ok":{"type":"boolean"},
		"ts":{"type":"date"},"low":{"type":"keyword","normalizer":"lowercase"},"ip":{"type":"ip"}}}`
	s := esTestShard(t, mapping)
	defer s.Close()
	long := ""
	for len(long) < 400 {
		long += "abcdefghij"
	}
	srcs := []string{
		`{"title":"Quick Fox","tag":["b","a","b"],"n":[3,1,3],"price":1.5,"ok":true,"ts":"2026-01-02T03:04:05Z","low":"MiXed","ip":"10.0.0.1"}`,
		`{"title":"x","tag":"` + long + `","n":"7","ok":"false","ts":1700000000000}`,
		`{"price":[2.25,-0.5],"ok":[true,false,true]}`,
		`{}`,
	}
	var reqs []WriteReq
	for i, src := range srcs {
		reqs = append(reqs, WriteReq{Op: OpIndex, ID: fmt.Sprintf("d%d", i), Source: []byte(src)})
	}
	if _, _, err := s.ApplyPrimary(sess, 1, reqs); err != nil {
		t.Fatal(err)
	}
	v, release, err := ixViewOf(context.Background(), s, []byte(mapping))
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	c, err := compileFor([]byte(mapping), nil, nil, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	paths := []string{"title", "title.raw", "tag", "n", "price", "ok", "ts", "low", "ip"}
	r, err := v.dvReader(paths)
	if err != nil {
		t.Fatal(err)
	}
	for i := range srcs {
		id := fmt.Sprintf("d%d", i)
		iid, err := v.r.InternalID(id)
		if err != nil || iid == nil {
			t.Fatalf("%s: no internal id: %v", id, err)
		}
		if !r.load(int32(iid.Value())) {
			t.Fatalf("%s: no doc values", id)
		}
		_, src, err := s.cachedDoc(sess, id)
		if err != nil {
			t.Fatal(err)
		}
		d := &esDoc{rec: &DocRec{ID: id}, src: src}
		for k, p := range paths {
			got, ok := r.values(k, nil)
			if !ok {
				t.Fatalf("%s %s: doc values unreadable", id, p)
			}
			want := c.env.docValues(d, p)
			if p == "title" {
				want = nil // text: no doc values
			}
			if len(got) != 0 || len(want) != 0 {
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("%s %s: doc values %#v, want %#v", id, p, got, want)
				}
			}
		}
	}
}
