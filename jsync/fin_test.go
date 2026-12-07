package jsync

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	rpc "github.com/glycerine/rpc_hybrid"
)

// A FIN whose send fails must not hang the transfer (tla/JsyncPush.tla:
// with LossyFin the push hangs; the fix closes the circuit with the
// error, which ends both sides).

func newFinPair(t *testing.T) *JsyncClient {
	c, _ := newFinPair2(t)
	return c
}

func newFinPair2(t *testing.T) (*JsyncClient, *JsyncServer) {
	t.Helper()
	cfg := rpc.NewConfig()
	cfg.TCPonly_no_TLS = true
	cfg.ServerAddr = "127.0.0.1:0"
	cfg.QuietTestMode = true
	srv := rpc.NewServer("fin", cfg)
	addr, err := srv.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { srv.Close() })
	server, err := NewJsyncServer(srv)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	cfg.ClientDialToHostPort = addr.String()
	cli, err := rpc.NewClient("fin", cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cli.Close() })
	client, err := NewJsyncClient(cli)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	return client, server
}

// failFINOnce makes the next FIN of FragOp op fail to send.
func failFINOnce(t *testing.T, op int) {
	faultFINOnce(t, op, fmt.Errorf("injected FIN send failure"))
}

// faultFINOnce makes the next FIN of FragOp op fail with err (errDropFrame:
// look sent, but be lost).
func faultFINOnce(t *testing.T, op int, err error) {
	fired := false
	f := func(o int) error {
		if o == op && !fired {
			fired = true
			return err
		}
		return nil
	}
	finSendFault.Store(&f)
	t.Cleanup(func() { finSendFault.Store(nil) })
}

// pushReturns runs PushFromTo and fails the test if it does not return.
func pushReturns(t *testing.T, client *JsyncClient, from, to string) error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := client.PushFromTo(from, to)
		done <- err
	}()
	select {
	case err := <-done:
		t.Logf("push returned: %v", err)
		return err
	case <-time.After(20 * time.Second):
		t.Fatalf("push %s -> %s hung after a failed FIN send", from, to)
	}
	return nil
}

// The hung case of log.red: same size, other mtime, same contents. The
// taker answers the hash check with its FIN, and that send fails.
func TestFIN_TakerFINSendFailureDoesNotHang(t *testing.T) {
	client := newFinPair(t)
	dir := t.TempDir()
	src, dst := filepath.Join(dir, "src"), filepath.Join(dir, "dst")
	for _, p := range []string{src, dst} {
		if err := os.WriteFile(p, []byte("same contents\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Unix(1234567890, 0)
	if err := os.Chtimes(dst, old, old); err != nil {
		t.Fatal(err)
	}
	failFINOnce(t, OpRsync_AckBackFIN_ToGiver)
	pushReturns(t, client, src, dst)
}

// A changed file: the taker acks all data read, and the giver's FIN back
// fails to send.
func TestFIN_GiverFINSendFailureDoesNotHang(t *testing.T) {
	client := newFinPair(t)
	dir := t.TempDir()
	src, dst := filepath.Join(dir, "src"), filepath.Join(dir, "dst")
	want := bytes.Repeat([]byte("new contents "), 1000)
	if err := os.WriteFile(src, want, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	failFINOnce(t, OpRsync_AckBackFIN_ToTaker)
	pushReturns(t, client, src, dst)
	if got, _ := os.ReadFile(dst); !bytes.Equal(got, want) {
		t.Fatalf("destination has %d bytes, want %d", len(got), len(want))
	}
}

// A FIN that rpc_hybrid reports sent but never delivers: only the idle
// timeout can end it. The push fails with ErrFrameIdleTimeout instead of
// hanging.
func TestFIN_LostFrameEndsByIdleTimeout(t *testing.T) {
	client, server := newFinPair2(t)
	client.rsyncd.IdleTimeout = time.Second
	server.rsyncd.IdleTimeout = time.Second
	dir := t.TempDir()
	src, dst := filepath.Join(dir, "src"), filepath.Join(dir, "dst")
	for _, p := range []string{src, dst} {
		if err := os.WriteFile(p, []byte("same contents\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Unix(1234567890, 0)
	if err := os.Chtimes(dst, old, old); err != nil {
		t.Fatal(err)
	}
	faultFINOnce(t, OpRsync_AckBackFIN_ToGiver, errDropFrame)
	t0 := time.Now()
	err := pushReturns(t, client, src, dst)
	if err == nil || !strings.Contains(err.Error(), ErrFrameIdleTimeout.Error()) {
		t.Fatalf("push error %v, want the idle timeout", err)
	}
	if el := time.Since(t0); el < time.Second || el > 10*time.Second {
		t.Fatalf("ended after %v; idle timeout is 1s", el)
	}
	// the next transfer on the same client works
	if err := pushReturns(t, client, src, dst); err != nil {
		t.Fatalf("push after the timeout: %v", err)
	}
}
