package selfcert

import (
	"crypto/ed25519"
	"crypto/x509"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// old-style (upstream rpc25519) encrypted Ed25519 keys encrypt
// PKCS#8 DER. They must decrypt and parse via the legacy path,
// and the hybrid path must refuse them with the -old25519 hint.
func TestLegacyEd25519EncryptedKey(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	pw := []byte("pw")
	enc, err := encryptPrivateKey(der, pw, nil)
	if err != nil {
		t.Fatal(err)
	}
	plain, err := decryptPrivateKeyPlaintext(enc, pw)
	if err != nil {
		t.Fatal(err)
	}
	got, err := parseEd25519PKCS8(plain)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Equal(priv) {
		t.Fatal("legacy encrypted roundtrip mismatch")
	}
	_, _, err = decryptPrivateKey(enc, pw)
	if err == nil || !strings.Contains(err.Error(), "-old25519") {
		t.Fatalf("hybrid decrypt of legacy key: want -old25519 hint, got %v", err)
	}
}

// Full old-style generate / view / verify cycle, un-encrypted,
// plus the hybrid loaders refusing old files with the hint.
func TestLegacyEd25519Steps(t *testing.T) {
	d := t.TempDir()
	ca := filepath.Join(d, "ca")
	certs := filepath.Join(d, "certs")
	if _, err := Step1_MakeCertificateAuthorityEd25519(ca, false, false, 0); err != nil {
		t.Fatal(err)
	}
	k, err := Step2_MakeEd25519PrivateKey("node", certs, false, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := Step3_MakeCertSigningRequestEd25519(k, "node", "n@x", certs); err != nil {
		t.Fatal(err)
	}
	// nil CA key: load ca.key from disk.
	if err := Step4_MakeCertificateEd25519(nil, ca, "node", certs, 0, false); err != nil {
		t.Fatal(err)
	}
	crt := filepath.Join(certs, "node.crt")
	key := filepath.Join(certs, "node.key")
	if _, err := os.Stat(filepath.Join(certs, "node.csr")); err == nil {
		t.Fatal("csr not removed")
	}
	if err := Step7_VerifyCertIsSignedByCertificateAuthorityEd25519(crt, filepath.Join(ca, "ca.crt"), false); err != nil {
		t.Fatal(err)
	}
	out := captureStdout(t, func() {
		c, err, wasPriv := Step5_ViewCertificateEd25519(crt)
		if err != nil || wasPriv || !c.PublicKey.(ed25519.PublicKey).Equal(k.Public()) {
			t.Errorf("view: %v %v", err, wasPriv)
		}
		_, err, wasPriv = Step5_ViewCertificateEd25519(key)
		if err != nil || !wasPriv {
			t.Errorf("view key: %v %v", err, wasPriv)
		}
	})
	for _, want := range []string{"ED25519 Public-Key:", "email:n@x", "Successfully loaded Ed25519 private key"} {
		if !strings.Contains(out, want) {
			t.Errorf("view output lacks %q", want)
		}
	}

	if _, err, _ := loadCertificate(crt); err == nil || !strings.Contains(err.Error(), "-old25519") {
		t.Errorf("hybrid view of old cert: want hint, got %v", err)
	}
	if _, err, _ := loadCertificate(key); err == nil || !strings.Contains(err.Error(), "-old25519") {
		t.Errorf("hybrid view of old key: want hint, got %v", err)
	}
	if err := Step7_VerifyCertIsSignedByCertificateAuthority(crt, filepath.Join(ca, "ca.crt"), false); err == nil || !strings.Contains(err.Error(), "-old25519") {
		t.Errorf("hybrid verify of old cert: want hint, got %v", err)
	}
}
