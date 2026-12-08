package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// testCert writes a self-signed certificate for 127.0.0.1 and its key
// as PEM files, and returns their paths and a pool trusting it.
func testCert(t *testing.T) (certFile, keyFile string, pool *x509.CertPool) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "brief-test"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	kb, _ := x509.MarshalECPrivateKey(key)
	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "c.pem"), filepath.Join(dir, "k.pem")
	os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
	os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kb}), 0o600)
	c, _ := x509.ParseCertificate(der)
	pool = x509.NewCertPool()
	pool.AddCert(c)
	return certFile, keyFile, pool
}

// "brief serve -tls-cert c -tls-key k" serves the API over HTTPS.
func TestServe_TLS(t *testing.T) {
	certFile, keyFile, pool := testCert(t)
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan []string, 1)
	done := make(chan int, 1)
	go func() {
		done <- serve(ctx, []string{"-memory", "-local", "1", "-http", "127.0.0.1:0", "-tls-cert", certFile, "-tls-key", keyFile}, io.Discard, func(urls []string) { ready <- urls })
	}()
	var urls []string
	select {
	case urls = <-ready:
	case code := <-done:
		cancel()
		t.Fatalf("serve exited %d", code)
	case <-time.After(30 * time.Second):
		t.Fatal("serve did not become ready")
	}
	defer func() {
		cancel()
		<-done
	}()
	if !strings.HasPrefix(urls[0], "https://") {
		t.Fatalf("url %s", urls[0])
	}
	cl := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}}
	resp, err := cl.Get(urls[0] + "/")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(b), `"number"`) {
		t.Fatalf("GET / over TLS: %d %s", resp.StatusCode, b)
	}
	// plain HTTP to the TLS port is refused
	if resp, err := http.Get(strings.Replace(urls[0], "https://", "http://", 1) + "/"); err == nil {
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("plain HTTP answered %d", resp.StatusCode)
		}
		resp.Body.Close()
	}
}

// -tls-cert and -tls-key come together, and must load.
func TestServe_TLSBadFlags(t *testing.T) {
	certFile, keyFile, _ := testCert(t)
	for _, args := range [][]string{
		{"serve", "-local", "1", "-tls-cert", certFile},
		{"serve", "-local", "1", "-tls-key", keyFile},
		{"serve", "-local", "1", "-tls-cert", keyFile, "-tls-key", certFile},
	} {
		var errb bytes.Buffer
		if code := run(context.Background(), args, nil, io.Discard, &errb); code != 2 || !strings.Contains(errb.String(), "tls") {
			t.Errorf("%v: exit %d: %s", args, code, errb.String())
		}
	}
}
