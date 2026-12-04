package selfcert

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// tlsPair returns both ends of a completed TLS 1.3 session over
// loopback TCP. If the handshake fails, the test fails.
func tlsPair(t testing.TB, srvCfg, cliCfg *tls.Config) (srv, cli *tls.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	type res struct {
		c   *tls.Conn
		err error
	}
	ch := make(chan res, 1)
	go func() {
		a, err := ln.Accept()
		if err != nil {
			ch <- res{nil, err}
			return
		}
		s := tls.Server(a, srvCfg)
		ch <- res{s, s.Handshake()}
	}()
	b, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	cli = tls.Client(b, cliCfg)
	if err := cli.Handshake(); err != nil {
		t.Fatalf("client handshake: %v", err)
	}
	r := <-ch
	if r.err != nil {
		t.Fatalf("server handshake: %v", r.err)
	}
	t.Cleanup(func() { cli.Close(); r.c.Close() })
	return r.c, cli
}

type proofEnv struct {
	srvCfg, cliCfg     *tls.Config
	srvCreds, cliCreds *Creds
}

func newProofEnv(t *testing.T) *proofEnv {
	t.Helper()
	d := runSelfySteps(t, "node", "client")
	caCrt := filepath.Join(d.ca, "ca.crt")
	e := &proofEnv{}
	var err error
	e.srvCfg, e.srvCreds, err = LoadNodeTLSConfigProtected(true, caCrt,
		filepath.Join(d.certs, "node.crt"), filepath.Join(d.certs, "node.key"))
	if err != nil {
		t.Fatal(err)
	}
	e.cliCfg, e.cliCreds, err = LoadNodeTLSConfigProtected(false, caCrt,
		filepath.Join(d.certs, "client.crt"), filepath.Join(d.certs, "client.key"))
	if err != nil {
		t.Fatal(err)
	}
	e.cliCfg.ServerName = "localhost"
	return e
}

// exchange runs both sides concurrently.
func exchange(srv, cli *tls.Conn, srvKey, cliKey *HybridPrivateKey, srvVerify, cliVerify bool) (srvErr, cliErr error) {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		cs := srv.ConnectionState()
		srvErr = ExchangeTLSP521Proof(srv, &cs, true, srvKey, srvVerify)
		if srvErr != nil {
			srv.Close() // as rpc_hybrid does: drop the connection.
		}
	}()
	cs := cli.ConnectionState()
	cliErr = ExchangeTLSP521Proof(cli, &cs, false, cliKey, cliVerify)
	if cliErr != nil {
		cli.Close()
	}
	wg.Wait()
	return
}

func wrongP521(t testing.TB, k *HybridPrivateKey) *HybridPrivateKey {
	ec, err := ecdsa.GenerateKey(elliptic.P521(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return &HybridPrivateKey{MLDSA87: k.MLDSA87, P521: ec}
}

func TestTLSP521Proof(t *testing.T) {
	e := newProofEnv(t)
	sk, ck := e.srvCreds.NodePrivateKey, e.cliCreds.NodePrivateKey

	t.Run("both genuine", func(t *testing.T) {
		srv, cli := tlsPair(t, e.srvCfg, e.cliCfg)
		srvErr, cliErr := exchange(srv, cli, sk, ck, true, true)
		if srvErr != nil || cliErr != nil {
			t.Fatalf("srv=%v cli=%v", srvErr, cliErr)
		}
		// the connection is still usable afterwards, in both directions.
		go srv.Write([]byte("after"))
		buf := make([]byte, 5)
		if _, err := cli.Read(buf); err != nil || string(buf) != "after" {
			t.Fatalf("post-proof read: %q %v", buf, err)
		}
	})
	t.Run("client lacks its P-521 key", func(t *testing.T) {
		srv, cli := tlsPair(t, e.srvCfg, e.cliCfg)
		srvErr, cliErr := exchange(srv, cli, sk, wrongP521(t, ck), true, true)
		mustFail(t, srvErr, "did not prove possession")
		mustFail(t, cliErr, "") // dropped before receiving the server's proof
	})
	t.Run("server lacks its P-521 key", func(t *testing.T) {
		srv, cli := tlsPair(t, e.srvCfg, e.cliCfg)
		srvErr, cliErr := exchange(srv, cli, wrongP521(t, sk), ck, true, true)
		if srvErr != nil {
			t.Fatalf("server should have accepted the genuine client: %v", srvErr)
		}
		mustFail(t, cliErr, "did not prove possession")
	})
	t.Run("relaxed verification reads and discards", func(t *testing.T) {
		// rpc_hybrid's SkipVerifyKeys: neither side checks, but the
		// framing stays in step and the connection keeps working.
		srvCfg := e.srvCfg.Clone()
		srvCfg.ClientAuth = tls.NoClientCert
		srv, cli := tlsPair(t, srvCfg, e.cliCfg)
		srvErr, cliErr := exchange(srv, cli, sk, wrongP521(t, ck), false, true)
		if srvErr != nil || cliErr != nil {
			t.Fatalf("srv=%v cli=%v", srvErr, cliErr)
		}
	})
	t.Run("verify without a peer certificate", func(t *testing.T) {
		srvCfg := e.srvCfg.Clone()
		srvCfg.ClientAuth = tls.NoClientCert
		srv, cli := tlsPair(t, srvCfg, e.cliCfg)
		srvErr, _ := exchange(srv, cli, sk, ck, true, true)
		mustFail(t, srvErr, "no certificate")
	})
	t.Run("reflected proof (client signs with the server's role)", func(t *testing.T) {
		srv, cli := tlsPair(t, e.srvCfg, e.cliCfg)
		ccs := cli.ConnectionState()
		proof, err := signTLSProof(&ccs, true /* wrong role */, ck)
		if err != nil {
			t.Fatal(err)
		}
		go writeTLSProof(cli, proof)
		scs := srv.ConnectionState()
		mustFail(t, ExchangeTLSP521Proof(srv, &scs, true, sk, true), "did not prove possession")
	})
	t.Run("proof replayed from another session", func(t *testing.T) {
		_, cliA := tlsPair(t, e.srvCfg, e.cliCfg)
		csA := cliA.ConnectionState()
		proofA, err := signTLSProof(&csA, false, ck)
		if err != nil {
			t.Fatal(err)
		}
		srvB, cliB := tlsPair(t, e.srvCfg, e.cliCfg)
		go writeTLSProof(cliB, proofA)
		csB := srvB.ConnectionState()
		mustFail(t, ExchangeTLSP521Proof(srvB, &csB, true, sk, true), "did not prove possession")
	})
	t.Run("garbage proof", func(t *testing.T) {
		srv, cli := tlsPair(t, e.srvCfg, e.cliCfg)
		// well-formed frame and length, not a valid signature.
		go writeTLSProof(cli, bytes.Repeat([]byte{0x30}, P521RawSignatureSize))
		scs := srv.ConnectionState()
		mustFail(t, ExchangeTLSP521Proof(srv, &scs, true, sk, true), "did not prove possession")
	})
	// frames whose length is fine but whose payload is not.
	genuineFrame := func(t *testing.T, cli *tls.Conn) []byte {
		cs := cli.ConnectionState()
		proof, err := signTLSProof(&cs, false, ck)
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		if err := writeTLSProof(&buf, proof); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	reframe := func(payload []byte) []byte {
		return append(binary.BigEndian.AppendUint16(nil, uint16(len(payload))), payload...)
	}
	for name, mutate := range map[string]func(frame []byte) []byte{
		"payload with trailing byte": func(f []byte) []byte { return reframe(append(append([]byte(nil), f[2:]...), 0)) },
		"non-canonical payload": func(f []byte) []byte {
			// bin8 (0xc4, 132) re-encoded as bin16 (0xc5, 0, 132).
			p := f[2:]
			i := bytes.Index(p, []byte{0xc4, P521RawSignatureSize})
			if i < 0 {
				panic("test setup: bin8 header not found")
			}
			return reframe(append(append(append([]byte(nil), p[:i]...), 0xc5, 0, P521RawSignatureSize), p[i+2:]...))
		},
		"DER signature in payload": func(f []byte) []byte {
			w := tlsProofWire{P521: bytes.Repeat([]byte{0x30}, 139)}
			b, _ := w.MarshalMsg(nil)
			return reframe(b)
		},
		"empty payload struct": func(f []byte) []byte {
			b, _ := (&tlsProofWire{}).MarshalMsg(nil)
			return reframe(b)
		},
	} {
		t.Run("bad payload: "+name, func(t *testing.T) {
			srv, cli := tlsPair(t, e.srvCfg, e.cliCfg)
			frame := mutate(genuineFrame(t, cli))
			go func() {
				cli.Write(frame)
				cli.CloseWrite()
			}()
			scs := srv.ConnectionState()
			mustFail(t, ExchangeTLSP521Proof(srv, &scs, true, sk, true), "TLS P-521 proof")
		})
	}
	for name, frame := range map[string][]byte{
		"zero length":      {0, 0},
		"oversize length":  binary.BigEndian.AppendUint16(nil, MaxTLSProofBytes+1),
		"max uint16":       {0xff, 0xff},
		"truncated length": {0},
		"truncated proof":  {0, 10, 1, 2, 3},
	} {
		t.Run("bad frame: "+name, func(t *testing.T) {
			srv, cli := tlsPair(t, e.srvCfg, e.cliCfg)
			go func() {
				cli.Write(frame)
				cli.CloseWrite()
			}()
			scs := srv.ConnectionState()
			mustFail(t, ExchangeTLSP521Proof(srv, &scs, true, sk, true), "TLS P-521 proof")
		})
	}
	t.Run("silent peer times out", func(t *testing.T) {
		if testing.Short() {
			t.Skip("waits for TLSProofTimeout")
		}
		srv, _ := tlsPair(t, e.srvCfg, e.cliCfg)
		scs := srv.ConnectionState()
		t0 := time.Now()
		err := ExchangeTLSP521Proof(srv, &scs, true, sk, true)
		mustFail(t, err, "timeout")
		if d := time.Since(t0); d < TLSProofTimeout-time.Second || d > TLSProofTimeout+5*time.Second {
			t.Fatalf("timed out after %v, want about %v", d, TLSProofTimeout)
		}
	})
	t.Run("incomplete key or state", func(t *testing.T) {
		srv, _ := tlsPair(t, e.srvCfg, e.cliCfg)
		scs := srv.ConnectionState()
		mustFail(t, ExchangeTLSP521Proof(srv, &scs, true, &HybridPrivateKey{MLDSA87: sk.MLDSA87}, true), "incomplete")
		var empty tls.ConnectionState
		mustFail(t, ExchangeTLSP521Proof(srv, &empty, true, sk, true), "handshake not complete")
	})
}

// FuzzTLSP521ProofFrame: whatever arrives on the wire, the server
// side must never panic and must never accept anything but the
// genuine proof of this session.
func FuzzTLSP521ProofFrame(f *testing.F) {
	fx := loadFuzzFixture(f)
	// one TLS session per fuzz worker process, from the fixture.
	pool := poolOf(fx.ca.Cert)
	pair := func(c *HybridCertificate, k *HybridPrivateKey) tls.Certificate {
		return tls.Certificate{Certificate: [][]byte{c.Cert.Raw}, PrivateKey: k.MLDSA87, Leaf: c.Cert}
	}
	// the fixture leaf acts as both client and server identity.
	srvCfg := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair(fx.leaf, fx.leafKey)},
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool}
	cliCfg := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair(fx.leaf, fx.leafKey)},
		RootCAs: pool, ServerName: "localhost"}
	srv, cli := tlsPair(f, srvCfg, cliCfg)
	scs, ccs := srv.ConnectionState(), cli.ConnectionState()
	genuine, err := signTLSProof(&ccs, false, fx.leafKey)
	if err != nil {
		f.Fatal(err)
	}
	if err := verifyTLSProof(&scs, true, genuine); err != nil {
		f.Fatalf("fixture: genuine proof must verify: %v", err)
	}
	var gf bytes.Buffer
	if err := writeTLSProof(&gf, genuine); err != nil {
		f.Fatal(err)
	}
	f.Add(gf.Bytes())
	f.Add([]byte{0, 0})
	f.Add([]byte{0xff, 0xff, 1})
	f.Fuzz(func(t *testing.T, wire []byte) {
		proof, err := readTLSProof(bytes.NewReader(wire))
		if err != nil {
			return
		}
		if len(proof) != P521RawSignatureSize {
			t.Fatalf("readTLSProof returned a bad length %v", len(proof))
		}
		if verifyTLSProof(&scs, true, proof) == nil && !bytes.Equal(proof, genuine) {
			t.Fatalf("accepted a proof other than the genuine one: %x", proof)
		}
	})
}
