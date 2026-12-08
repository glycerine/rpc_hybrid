package rpc_hybrid

import (
	"bytes"
	"runtime"
	"testing"
	"time"
)

type bufConn struct{ bytes.Buffer }

func (c *bufConn) SetWriteDeadline(t time.Time) error { return nil }
func (c *bufConn) SetReadDeadline(t time.Time) error  { return nil }

// Receiving a message allocates its bytes once: the buffer it is read
// into, which the decoded JobSerz points into, rather than that buffer
// and then a copy of the payload out of it.
func TestReadMessageCopiesPayloadOnce(t *testing.T) {
	cfg := &Config{CompressionOff: true}
	sender := newWorkspace("send", maxMessage, false, cfg, nil, &cliPairState{})
	recv := newWorkspace("recv", maxMessage, true, cfg, &rwPair{}, nil)
	payload := bytes.Repeat([]byte("p"), 1<<20)
	msg := NewMessage()
	msg.JobSerz = payload
	var conn bufConn
	if err := sender.sendMessage(&conn, msg, nil); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	got, err := recv.readMessage(&conn)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.JobSerz, payload) {
		t.Fatal("payload changed in transit")
	}
	alloc := after.TotalAlloc - before.TotalAlloc
	t.Logf("receiving a %d byte payload allocated %d bytes", len(payload), alloc)
	if alloc > uint64(len(payload))*3/2 {
		t.Fatalf("receiving a %d byte payload allocated %d bytes: it was copied", len(payload), alloc)
	}
}
