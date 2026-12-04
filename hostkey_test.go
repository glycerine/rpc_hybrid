package rpc_hybrid

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/glycerine/rpc_hybrid/selfcert"
)

// makeHybridPair makes a hybrid CA and a leaf it signed.
func makeHybridPair(t *testing.T) (ca, leaf *selfcert.HybridCertificate) {
	t.Helper()
	caKey, err := selfcert.GenerateHybridKey()
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := selfcert.GenerateHybridKey()
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "hostkey test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := selfcert.CreateHybridCertificate(caTmpl, caTmpl, caKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	if ca, err = selfcert.ParseHybridCertificateDER(caDER); err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber:   big.NewInt(2),
		Subject:        pkix.Name{CommonName: "leaf"},
		NotBefore:      time.Now().Add(-time.Hour),
		NotAfter:       time.Now().Add(time.Hour),
		EmailAddresses: []string{"leaf@example.com"},
	}
	leafDER, err := selfcert.CreateHybridCertificate(leafTmpl, ca.Cert, leafKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	if leaf, err = selfcert.ParseHybridCertificateDER(leafDER); err != nil {
		t.Fatal(err)
	}
	return
}

func TestHostKeyVerifiesHybridTOFU(t *testing.T) {
	ca, leaf := makeHybridPair(t)
	fp, err := leaf.Public.Fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	wantID := "pubkey@rpc_hybrid-mldsa87-p521-b58c-" + toBase58Check(fp[:])

	path := filepath.Join(t.TempDir(), "known_server_keys")
	// TOFU recording is enabled by the file's existence.
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	st := func(c *selfcert.HybridCertificate) *tls.ConnectionState {
		return &tls.ConnectionState{PeerCertificates: []*x509.Certificate{c.Cert}}
	}

	// first contact: recorded.
	good, bad, wasNew, err := hostKeyVerifies(path, st(leaf), "10.0.0.1:443")
	if err != nil || !wasNew || len(good) != 1 || len(bad) != 0 {
		t.Fatalf("first contact: good=%v bad=%v new=%v err=%v", good, bad, wasNew, err)
	}
	if !strings.HasPrefix(good[0], wantID+":") {
		t.Fatalf("identity %q does not start with %q", good[0], wantID)
	}
	content, _ := os.ReadFile(path)
	if !strings.Contains(string(content), "10.0.0.1 "+wantID+":leaf@example.com") {
		t.Fatalf("known keys file content:\n%s", content)
	}

	// the file must parse back.
	kn, err := readknownKeys(path)
	if err != nil {
		t.Fatal(err)
	}
	if kh := kn.PubKeyMap[toBase58Check(fp[:])]; kh == nil || kh.KeyType != selfcert.HybridKeyTypeName {
		t.Fatalf("readknownKeys: %#v", kn.PubKeyMap)
	}

	// second contact, different address: recognized, not new.
	good, _, wasNew, err = hostKeyVerifies(path, st(leaf), "10.9.9.9:1")
	if err != nil || wasNew || len(good) != 1 {
		t.Fatalf("second contact: good=%v new=%v err=%v", good, wasNew, err)
	}

	// read-only file: a stranger is rejected.
	if err := os.Chmod(path, 0400); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(path, 0600)
	if isWritable(path) {
		t.Skip("cannot make file read-only (running as root?)")
	}
	good, bad, _, err = hostKeyVerifies(path, st(ca), "10.0.0.2:443")
	if err != errPubKeyUnknown || len(good) != 0 || len(bad) != 1 {
		t.Fatalf("stranger: good=%v bad=%v err=%v", good, bad, err)
	}
	// ... while the known one is still accepted.
	if good, _, _, err = hostKeyVerifies(path, st(leaf), "10.0.0.3:443"); err != nil || len(good) != 1 {
		t.Fatalf("known after read-only: %v %v", good, err)
	}
}

func TestHostKeyVerifiesRejectsNonHybrid(t *testing.T) {
	ec, _ := ecdsa.GenerateKey(elliptic.P521(), rand.Reader)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "classical"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &ec.PublicKey, ec)
	if err != nil {
		t.Fatal(err)
	}
	c, _ := x509.ParseCertificate(der)
	path := filepath.Join(t.TempDir(), "known_client_keys")
	os.WriteFile(path, nil, 0600)
	_, _, _, err = hostKeyVerifies(path, &tls.ConnectionState{PeerCertificates: []*x509.Certificate{c}}, "10.0.0.1:443")
	if err == nil || !strings.Contains(err.Error(), "not a hybrid") {
		t.Fatalf("expected rejection of a non-hybrid certificate, got %v", err)
	}
	if content, _ := os.ReadFile(path); len(content) != 0 {
		t.Fatalf("nothing should have been recorded, got:\n%s", content)
	}
}

func TestReadKnownKeysRejectsOldEd25519Format(t *testing.T) {
	path := filepath.Join(t.TempDir(), "known_server_keys")
	old := "127.0.0.1 pubkey@edwardsRPC-ed25519-b58c-9ZrrEXxvoqmj9UkgiPjHNZP41N9wuLyQTEUCg5S7VjPuJbXXL8a:froggy@example.com\n"
	os.WriteFile(path, []byte(old), 0600)
	if _, err := readknownKeys(path); err == nil {
		t.Fatal("old ed25519 known-keys lines must be rejected")
	}
}
