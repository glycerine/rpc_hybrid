package rpc_hybrid

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"os"
	"testing"
	"time"

	"github.com/glycerine/rpc_hybrid/selfcert"
	"github.com/quic-go/quic-go"
)

// Right after the TLS handshake, an rpc_hybrid server must prove
// possession of its P-521 key, and must drop a client that cannot
// prove possession of its own, even if that client's certificate
// is genuine and it holds the ML-DSA-87 key (which is all that
// TLS itself checks). This is what makes TLS authentication hybrid.
func Test017_TLS_P521_proof_of_possession(t *testing.T) {
	if faketime {
		t.Skip("skip under synctest, net calls will never settle.")
		return
	}
	dir := "temp-ca-for-p521-proof-testing"
	panicOn(SelfyNewKey("node", dir))
	panicOn(SelfyNewKey("client", dir))
	defer os.RemoveAll(dir)
	certs := dir + "/certs"

	cliCfg, creds, err := selfcert.LoadNodeTLSConfigProtected(false,
		certs+"/ca.crt", certs+"/client.crt", certs+"/client.key")
	panicOn(err)
	cliCfg.ServerName = "localhost"

	wrongEC, err := ecdsa.GenerateKey(elliptic.P521(), rand.Reader)
	panicOn(err)
	// genuine ML-DSA-87 key (so TLS succeeds), wrong P-521 key.
	impostor := &selfcert.HybridPrivateKey{MLDSA87: creds.NodePrivateKey.MLDSA87, P521: wrongEC}

	for _, useQUIC := range []bool{false, true} {
		name := "TLS"
		if useQUIC {
			name = "QUIC"
		}
		t.Run(name, func(t *testing.T) {
			scfg := NewConfig()
			scfg.UseQUIC = useQUIC
			scfg.ServerAddr = "127.0.0.1:0"
			scfg.CertPath = certs
			scfg.ServerKeyPairName = "node"
			srv := NewServer("srv_test017", scfg)
			serverAddr, err := srv.Start()
			panicOn(err)
			defer srv.Close()

			// prove runs the client side of the exchange with key.
			prove := func(key *selfcert.HybridPrivateKey) error {
				if useQUIC {
					ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
					defer cancel()
					conn, err := quic.DialAddr(ctx, serverAddr.String(), cliCfg.Clone(),
						&quic.Config{InitialPacketSize: 1200})
					if err != nil {
						return err
					}
					defer conn.CloseWithError(0, "")
					stream, err := conn.OpenStream()
					if err != nil {
						return err
					}
					cs := conn.ConnectionState().TLS
					return selfcert.ExchangeTLSP521Proof(stream, &cs, false, key, true)
				}
				conn, err := tls.Dial("tcp", serverAddr.String(), cliCfg.Clone())
				if err != nil {
					return err
				}
				defer conn.Close()
				cs := conn.ConnectionState()
				return selfcert.ExchangeTLSP521Proof(conn, &cs, false, key, true)
			}

			// the genuine client gets a valid proof back from the server.
			if err := prove(creds.NodePrivateKey); err != nil {
				t.Fatalf("genuine client: expected the server's valid P-521 proof, got: %v", err)
			}
			// the impostor is dropped before it gets the server's proof.
			if err := prove(impostor); err == nil {
				t.Fatal("impostor without the P-521 private key was not rejected")
			}
		})
	}
}

// Both transports must use the hybrid post-quantum SecP384r1MLKEM1024
// key exchange, and a client offering only classical X25519, or
// only the weaker X25519MLKEM768 hybrid, must be refused.
func Test018_TLS_and_QUIC_require_MLKEM(t *testing.T) {
	if faketime {
		t.Skip("skip under synctest, net calls will never settle.")
		return
	}
	dir := "temp-ca-for-mlkem-testing"
	panicOn(SelfyNewKey("node", dir))
	panicOn(SelfyNewKey("client", dir))
	defer os.RemoveAll(dir)
	certs := dir + "/certs"

	cliCfg, _, err := selfcert.LoadNodeTLSConfigProtected(false,
		certs+"/ca.crt", certs+"/client.crt", certs+"/client.key")
	panicOn(err)
	cliCfg.ServerName = "localhost"

	// a foreign client: no ML-KEM, and none of our checks.
	classical := cliCfg.Clone()
	classical.CurvePreferences = []tls.CurveID{tls.X25519}
	classical.VerifyConnection = nil

	// a foreign client offering only the weaker X25519MLKEM768 hybrid.
	weakerHybrid := cliCfg.Clone()
	weakerHybrid.CurvePreferences = []tls.CurveID{tls.X25519MLKEM768}
	weakerHybrid.VerifyConnection = nil

	for _, useQUIC := range []bool{false, true} {
		name := "TLS"
		if useQUIC {
			name = "QUIC"
		}
		t.Run(name, func(t *testing.T) {
			scfg := NewConfig()
			scfg.UseQUIC = useQUIC
			scfg.ServerAddr = "127.0.0.1:0"
			scfg.CertPath = certs
			scfg.ServerKeyPairName = "node"
			srv := NewServer("srv_test018", scfg)
			serverAddr, err := srv.Start()
			panicOn(err)
			defer srv.Close()

			dial := func(cfg *tls.Config) (tls.CurveID, error) {
				if useQUIC {
					ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
					defer cancel()
					conn, err := quic.DialAddr(ctx, serverAddr.String(), cfg.Clone(),
						&quic.Config{InitialPacketSize: 1200})
					if err != nil {
						return 0, err
					}
					defer conn.CloseWithError(0, "")
					return conn.ConnectionState().TLS.CurveID, nil
				}
				conn, err := tls.Dial("tcp", serverAddr.String(), cfg.Clone())
				if err != nil {
					return 0, err
				}
				defer conn.Close()
				return conn.ConnectionState().CurveID, nil
			}

			curve, err := dial(cliCfg)
			if err != nil {
				t.Fatalf("genuine client: %v", err)
			}
			if curve != tls.SecP384r1MLKEM1024 {
				t.Fatalf("negotiated %v, want SecP384r1MLKEM1024", curve)
			}
			if curve, err := dial(classical); err == nil {
				t.Fatalf("client offering only X25519 was accepted (negotiated %v)", curve)
			}
			if curve, err := dial(weakerHybrid); err == nil {
				t.Fatalf("client offering only X25519MLKEM768 was accepted (negotiated %v)", curve)
			}
		})
	}
}
