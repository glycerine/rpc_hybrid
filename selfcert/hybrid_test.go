package selfcert

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// ======================= fixtures and helpers =======================

func caTemplate(cn string) *x509.Certificate {
	return &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn, Organization: []string{"hybrid test"}},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageAny},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
}

func leafTemplate(cn string) *x509.Certificate {
	return &x509.Certificate{
		SerialNumber:   big.NewInt(2),
		Subject:        pkix.Name{CommonName: cn},
		NotBefore:      time.Now().Add(-time.Hour),
		NotAfter:       time.Now().Add(24 * time.Hour),
		KeyUsage:       x509.KeyUsageDigitalSignature,
		ExtKeyUsage:    []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		DNSNames:       []string{"localhost"},
		EmailAddresses: []string{"leaf@example.com"},
	}
}

var anyUsage = x509.VerifyOptions{KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny}}

func mustKey(t testing.TB) *HybridPrivateKey {
	t.Helper()
	k, err := GenerateHybridKey()
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func mkCA(t testing.TB, key *HybridPrivateKey, cn string) (*HybridCertificate, []byte) {
	t.Helper()
	tmpl := caTemplate(cn)
	der, err := CreateHybridCertificate(tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	hc, err := ParseHybridCertificateDER(der)
	if err != nil {
		t.Fatal(err)
	}
	return hc, der
}

func mkLeaf(t testing.TB, ca *HybridCertificate, caKey, leafKey *HybridPrivateKey) (*HybridCertificate, []byte) {
	t.Helper()
	der, err := CreateHybridCertificate(leafTemplate("leaf"), ca.Cert, leafKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	hc, err := ParseHybridCertificateDER(der)
	if err != nil {
		t.Fatal(err)
	}
	return hc, der
}

type hybridFixture struct {
	caKey, leafKey, otherKey *HybridPrivateKey
	ca, leaf                 *HybridCertificate
	caDER, leafDER           []byte
}

var (
	fixOnce sync.Once
	fix     *hybridFixture
)

func getFixture(t testing.TB) *hybridFixture {
	fixOnce.Do(func() {
		f := &hybridFixture{caKey: mustKey(t), leafKey: mustKey(t), otherKey: mustKey(t)}
		f.ca, f.caDER = mkCA(t, f.caKey, "test CA")
		f.leaf, f.leafDER = mkLeaf(t, f.ca, f.caKey, f.leafKey)
		fix = f
	})
	if fix == nil {
		t.Fatal("fixture creation failed")
	}
	return fix
}

// refPreTBS is an independent preTBSCertificate implementation
// using encoding/asn1 (not cryptobyte). It only handles the
// v3, no-unique-ID TBSCertificates that crypto/x509 produces.
func refPreTBS(t testing.TB, rawTBS []byte) []byte {
	t.Helper()
	var tbs struct {
		Version, Serial, SigAlg, Issuer, Validity, Subject, SPKI, Exts asn1.RawValue
	}
	rest, err := asn1.Unmarshal(rawTBS, &tbs)
	if err != nil || len(rest) != 0 {
		t.Fatalf("refPreTBS: unmarshal TBS: %v (rest %v)", err, len(rest))
	}
	if tbs.Exts.Class != asn1.ClassContextSpecific || tbs.Exts.Tag != 3 {
		t.Fatalf("refPreTBS: unexpected extensions tag %v/%v", tbs.Exts.Class, tbs.Exts.Tag)
	}
	var exts []pkix.Extension
	rest, err = asn1.Unmarshal(tbs.Exts.Bytes, &exts)
	if err != nil || len(rest) != 0 {
		t.Fatalf("refPreTBS: unmarshal extensions: %v", err)
	}
	var kept []pkix.Extension
	for _, e := range exts {
		if !e.Id.Equal(OIDAltSignatureValue) {
			kept = append(kept, e)
		}
	}
	pre := struct {
		Version, Serial, Issuer, Validity, Subject, SPKI asn1.RawValue
		Exts                                             []pkix.Extension `asn1:"explicit,tag:3"`
	}{tbs.Version, tbs.Serial, tbs.Issuer, tbs.Validity, tbs.Subject, tbs.SPKI, kept}
	out, err := asn1.Marshal(pre)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func altSPKIExt(t testing.TB, pub any) pkix.Extension {
	t.Helper()
	b, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	return pkix.Extension{Id: OIDSubjectAltPublicKeyInfo, Value: b}
}

func altAlgExt() pkix.Extension {
	return pkix.Extension{Id: OIDAltSignatureAlgorithm, Value: ecdsaWithSHA512AlgDER}
}

func altValExt(t testing.TB, sig []byte) pkix.Extension {
	t.Helper()
	v, err := asn1.Marshal(asn1.BitString{Bytes: sig, BitLength: 8 * len(sig)})
	if err != nil {
		t.Fatal(err)
	}
	return pkix.Extension{Id: OIDAltSignatureValue, Value: v}
}

// signAltWith returns an alt signer that signs the given
// message-builder's output with k (SHA-512, ECDSA).
func signAltWith(t testing.TB, k *ecdsa.PrivateKey) func(pre []byte) pkix.Extension {
	return func(pre []byte) pkix.Extension {
		d := sha512.Sum512(pre)
		sig, err := ecdsa.SignASN1(rand.Reader, k, d[:])
		if err != nil {
			t.Fatal(err)
		}
		return altValExt(t, sig)
	}
}

// manualCert builds a certificate with crypto/x509 directly,
// bypassing CreateHybridCertificate, so tests can construct
// arbitrary (and arbitrarily wrong) alternative extensions.
// If alt != nil, a first pass computes the preTBS with the
// independent refPreTBS, and alt's extension is appended last.
// pre, if non-nil, may transform the TBS-to-be-signed choice:
// it receives (rawTBS, refPreTBS) and returns what to sign.
func manualCert(t testing.TB, tmpl, parent *x509.Certificate, pubML any, signer crypto.Signer,
	exts []pkix.Extension, choose func(rawTBS, pre []byte) []byte, alt func(msg []byte) pkix.Extension) []byte {
	t.Helper()
	create := func(e []pkix.Extension) []byte {
		tt := *tmpl
		tt.ExtraExtensions = e
		p := parent
		if parent == tmpl {
			p = &tt
		}
		der, err := x509.CreateCertificate(rand.Reader, &tt, p, pubML, signer)
		if err != nil {
			t.Fatalf("manualCert: %v", err)
		}
		return der
	}
	der := create(exts)
	if alt == nil {
		return der
	}
	c, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	msg := refPreTBS(t, c.RawTBSCertificate)
	if choose != nil {
		msg = choose(c.RawTBSCertificate, msg)
	}
	return create(append(exts[:len(exts):len(exts)], alt(msg)))
}

// manualLeaf: a leaf issued by f.ca with ML-DSA signer mlSigner,
// alt key altPub, and alt signature by altSigner.
func manualLeaf(t testing.TB, f *hybridFixture, mlSigner crypto.Signer, altPub any, altSigner *ecdsa.PrivateKey) []byte {
	return manualCert(t, leafTemplate("manual"), f.ca.Cert, f.leafKey.MLDSA87.PublicKey(), mlSigner,
		[]pkix.Extension{altSPKIExt(t, altPub), altAlgExt()}, nil, signAltWith(t, altSigner))
}

func parseAndVerify(f *hybridFixture, der []byte) error {
	hc, err := ParseHybridCertificateDER(der)
	if err != nil {
		return err
	}
	return VerifyHybrid(hc, f.ca, anyUsage)
}

func mustFail(t *testing.T, err error, wantSubstr string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected an error containing %q, got nil", wantSubstr)
	}
	if wantSubstr != "" && !strings.Contains(err.Error(), wantSubstr) {
		t.Fatalf("expected error containing %q, got: %v", wantSubstr, err)
	}
}

// ======================= certificate tests =======================

func TestHybridCAAndLeafVerify(t *testing.T) {
	f := getFixture(t)

	if err := VerifyHybrid(f.leaf, f.ca, anyUsage); err != nil {
		t.Fatalf("leaf should verify: %v", err)
	}
	if err := VerifyHybrid(f.ca, f.ca, anyUsage); err != nil {
		t.Fatalf("CA should verify against itself: %v", err)
	}
	if err := f.leaf.CheckSignatureFrom(f.ca); err != nil {
		t.Fatal(err)
	}
	if err := f.ca.CheckSignatureFrom(f.ca); err != nil {
		t.Fatal(err)
	}
	// a leaf cannot sign anything
	if err := f.leaf.CheckSignatureFrom(f.leaf); err == nil {
		t.Fatal("leaf must not verify as its own issuer")
	}
	if err := VerifyHybrid(f.ca, f.leaf, anyUsage); err == nil {
		t.Fatal("a leaf must not act as root")
	}

	// structure
	for _, hc := range []*HybridCertificate{f.ca, f.leaf} {
		c := hc.Cert
		if c.SignatureAlgorithm != x509.MLDSA87 {
			t.Fatalf("primary sig alg = %v", c.SignatureAlgorithm)
		}
		n := len(c.Extensions)
		if !c.Extensions[n-1].Id.Equal(OIDAltSignatureValue) {
			t.Fatalf("altSignatureValue should be the last extension")
		}
		seen := 0
		for _, e := range c.Extensions {
			if isAltOID(e.Id) {
				seen++
				if e.Critical {
					t.Fatalf("alt extension %v is critical", e.Id)
				}
			}
		}
		if seen != 3 {
			t.Fatalf("want 3 alt extensions, got %v", seen)
		}
		if len(c.UnhandledCriticalExtensions) != 0 {
			t.Fatalf("unhandled critical: %v", c.UnhandledCriticalExtensions)
		}
	}
	if !f.leaf.Public.Equal(f.leafKey.Public()) {
		t.Fatal("leaf public key mismatch")
	}
	if !f.ca.Public.Equal(f.caKey.Public()) {
		t.Fatal("CA public key mismatch")
	}
	if err := f.leaf.MatchesPrivateKey(f.leafKey); err != nil {
		t.Fatal(err)
	}
	if err := f.leaf.MatchesPrivateKey(f.otherKey); err == nil {
		t.Fatal("wrong private key should not match")
	}
	// half-matching keys must not match either.
	if err := f.leaf.MatchesPrivateKey(&HybridPrivateKey{MLDSA87: f.leafKey.MLDSA87, P521: f.otherKey.P521}); err == nil {
		t.Fatal("key with wrong P-521 half should not match")
	}
	if err := f.leaf.MatchesPrivateKey(&HybridPrivateKey{MLDSA87: f.otherKey.MLDSA87, P521: f.leafKey.P521}); err == nil {
		t.Fatal("key with wrong ML-DSA-87 half should not match")
	}
}

func TestHybridPreTBSMatchesIndependentReference(t *testing.T) {
	f := getFixture(t)
	for name, hc := range map[string]*HybridCertificate{"ca": f.ca, "leaf": f.leaf} {
		ref := refPreTBS(t, hc.Cert.RawTBSCertificate)
		if !bytes.Equal(ref, hc.PreTBS) {
			t.Fatalf("%v: preTBS differs from independent encoding/asn1 reference", name)
		}
		// the preTBS really lacks the signature field and altSignatureValue:
		// it should be shorter than the TBS by exactly those two encodings.
		var all struct {
			Version, Serial, SigAlg, Issuer, Validity, Subject, SPKI, Exts asn1.RawValue
		}
		if _, err := asn1.Unmarshal(hc.Cert.RawTBSCertificate, &all); err != nil {
			t.Fatal(err)
		}
		sigAlgLen := len(all.SigAlg.FullBytes)
		var altValLen int
		for _, e := range hc.Cert.Extensions {
			if e.Id.Equal(OIDAltSignatureValue) {
				b, _ := asn1.Marshal(e)
				altValLen = len(b)
			}
		}
		if d := len(hc.Cert.RawTBSCertificate) - len(hc.PreTBS); d < sigAlgLen+altValLen {
			t.Fatalf("%v: preTBS only %v bytes shorter, want >= %v", name, d, sigAlgLen+altValLen)
		}
	}
}

func TestHybridManualBuildAgreesWithLibrary(t *testing.T) {
	// a leaf built entirely by the test harness (crypto/x509 +
	// encoding/asn1 preTBS) must verify under the library. This
	// cross-checks the two implementations against each other.
	f := getFixture(t)
	der := manualLeaf(t, f, f.caKey.MLDSA87, &f.leafKey.P521.PublicKey, f.caKey.P521)
	if err := parseAndVerify(f, der); err != nil {
		t.Fatalf("manually built hybrid leaf should verify: %v", err)
	}
}

func TestHybridWrongCA(t *testing.T) {
	f := getFixture(t)
	otherCA, _ := mkCA(t, f.otherKey, "test CA") // same name, different keys
	mustFail(t, VerifyHybrid(f.leaf, otherCA, anyUsage), "ML-DSA-87 chain")
}

func TestHybridMixedCAHalves(t *testing.T) {
	f := getFixture(t)

	// CA' shares the ML-DSA-87 key AND name with the real CA, but has a
	// different P-521 key. The primary chain of f.leaf verifies under
	// CA', so only the alternative signature check can reject it.
	sharedML := &HybridPrivateKey{MLDSA87: f.caKey.MLDSA87, P521: f.otherKey.P521}
	caShareML, _ := mkCA(t, sharedML, "test CA")
	if _, err := f.leaf.Cert.Verify(x509.VerifyOptions{Roots: poolOf(caShareML.Cert), KeyUsages: anyUsage.KeyUsages}); err != nil {
		t.Fatalf("test setup: primary chain should verify under CA': %v", err)
	}
	mustFail(t, VerifyHybrid(f.leaf, caShareML, anyUsage), "P-521 alternative signature")

	// CA'' shares the P-521 key but not ML-DSA-87: primary must reject.
	sharedEC := &HybridPrivateKey{MLDSA87: f.otherKey.MLDSA87, P521: f.caKey.P521}
	caShareEC, _ := mkCA(t, sharedEC, "test CA")
	if err := f.leaf.CheckAltSignature(caShareEC.Public.P521); err != nil {
		t.Fatalf("test setup: alt signature should verify under CA'': %v", err)
	}
	mustFail(t, VerifyHybrid(f.leaf, caShareEC, anyUsage), "ML-DSA-87 chain")
}

func poolOf(c *x509.Certificate) *x509.CertPool {
	p := x509.NewCertPool()
	p.AddCert(c)
	return p
}

func TestHybridForgedAlternativeSignatures(t *testing.T) {
	f := getFixture(t)
	wrongEC, _ := ecdsa.GenerateKey(elliptic.P521(), rand.Reader)
	leafAlt := &f.leafKey.P521.PublicKey

	t.Run("alt signed by wrong P-521 key", func(t *testing.T) {
		der := manualLeaf(t, f, f.caKey.MLDSA87, leafAlt, wrongEC)
		mustFail(t, parseAndVerify(f, der), "P-521 alternative signature")
	})
	t.Run("alt signed by subject's own P-521 key", func(t *testing.T) {
		der := manualLeaf(t, f, f.caKey.MLDSA87, leafAlt, f.leafKey.P521)
		mustFail(t, parseAndVerify(f, der), "P-521 alternative signature")
	})
	t.Run("primary signed by wrong ML-DSA-87 key, alt fine", func(t *testing.T) {
		// crypto/x509 refuses to sign with a key that does not match
		// the parent, so present it a parent copy with the wrong key.
		fakeParent := *f.ca.Cert
		fakeParent.PublicKey = f.otherKey.MLDSA87.PublicKey()
		der := manualCert(t, leafTemplate("manual"), &fakeParent, f.leafKey.MLDSA87.PublicKey(), f.otherKey.MLDSA87,
			[]pkix.Extension{altSPKIExt(t, leafAlt), altAlgExt()}, nil, signAltWith(t, f.caKey.P521))
		hc, err := ParseHybridCertificateDER(der)
		if err != nil {
			t.Fatal(err)
		}
		if err := hc.CheckAltSignature(f.ca.Public.P521); err != nil {
			t.Fatalf("setup: alt should be fine: %v", err)
		}
		mustFail(t, VerifyHybrid(hc, f.ca, anyUsage), "ML-DSA-87 chain")
	})

	// Alternative signatures over the wrong message.
	wrongMsgs := map[string]func(rawTBS, pre []byte) []byte{
		// (in pass 1 there is no altSignatureValue yet, so the full TBS
		// is exactly "preTBS with the signature field kept".)
		"over full TBS (with signature field)": func(rawTBS, pre []byte) []byte { return rawTBS },
		"over SHA-512 of preTBS (double hash)": func(rawTBS, pre []byte) []byte {
			d := sha512.Sum512(pre)
			return d[:]
		},
		"over truncated preTBS": func(rawTBS, pre []byte) []byte { return pre[:len(pre)-1] },
		"over empty message":    func(rawTBS, pre []byte) []byte { return nil },
	}
	for name, choose := range wrongMsgs {
		t.Run(name, func(t *testing.T) {
			der := manualCert(t, leafTemplate("manual"), f.ca.Cert, f.leafKey.MLDSA87.PublicKey(), f.caKey.MLDSA87,
				[]pkix.Extension{altSPKIExt(t, leafAlt), altAlgExt()}, choose, signAltWith(t, f.caKey.P521))
			mustFail(t, parseAndVerify(f, der), "P-521 alternative signature")
		})
	}

	t.Run("alt signature with SHA-256 instead of SHA-512", func(t *testing.T) {
		der := manualCert(t, leafTemplate("manual"), f.ca.Cert, f.leafKey.MLDSA87.PublicKey(), f.caKey.MLDSA87,
			[]pkix.Extension{altSPKIExt(t, leafAlt), altAlgExt()}, nil,
			func(pre []byte) pkix.Extension {
				d := sha256.Sum256(pre)
				sig, _ := ecdsa.SignASN1(rand.Reader, f.caKey.P521, d[:])
				return altValExt(t, sig)
			})
		mustFail(t, parseAndVerify(f, der), "P-521 alternative signature")
	})

	t.Run("alt key swapped after signing", func(t *testing.T) {
		// sign a preTBS that names leafAlt, then ship a cert naming another key.
		var signedFor []byte
		_ = manualCert(t, leafTemplate("manual"), f.ca.Cert, f.leafKey.MLDSA87.PublicKey(), f.caKey.MLDSA87,
			[]pkix.Extension{altSPKIExt(t, leafAlt), altAlgExt()}, nil,
			func(pre []byte) pkix.Extension { signedFor = pre; return signAltWith(t, f.caKey.P521)(pre) })
		d := sha512.Sum512(signedFor)
		sig, _ := ecdsa.SignASN1(rand.Reader, f.caKey.P521, d[:])
		der := manualCert(t, leafTemplate("manual"), f.ca.Cert, f.leafKey.MLDSA87.PublicKey(), f.caKey.MLDSA87,
			[]pkix.Extension{altSPKIExt(t, &wrongEC.PublicKey), altAlgExt(), altValExt(t, sig)}, nil, nil)
		mustFail(t, parseAndVerify(f, der), "P-521 alternative signature")
	})
}

func TestHybridMalformedAlternativeExtensions(t *testing.T) {
	f := getFixture(t)
	leafAlt := &f.leafKey.P521.PublicKey
	p384, _ := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)

	build := func(t *testing.T, exts []pkix.Extension, alt func([]byte) pkix.Extension) []byte {
		return manualCert(t, leafTemplate("manual"), f.ca.Cert, f.leafKey.MLDSA87.PublicKey(), f.caKey.MLDSA87, exts, nil, alt)
	}
	good := signAltWith(t, f.caKey.P521)

	cases := []struct {
		name string
		der  func(t *testing.T) []byte
		want string
	}{
		{"no alt extensions at all", func(t *testing.T) []byte { return build(t, nil, nil) }, "missing subjectAltPublicKeyInfo"},
		{"missing subjectAltPublicKeyInfo", func(t *testing.T) []byte {
			return build(t, []pkix.Extension{altAlgExt()}, good)
		}, "missing subjectAltPublicKeyInfo"},
		{"missing altSignatureAlgorithm", func(t *testing.T) []byte {
			return build(t, []pkix.Extension{altSPKIExt(t, leafAlt)}, good)
		}, "missing altSignatureAlgorithm"},
		{"missing altSignatureValue", func(t *testing.T) []byte {
			return build(t, []pkix.Extension{altSPKIExt(t, leafAlt), altAlgExt()}, nil)
		}, "missing altSignatureValue"},
		{"critical subjectAltPublicKeyInfo", func(t *testing.T) []byte {
			e := altSPKIExt(t, leafAlt)
			e.Critical = true
			return build(t, []pkix.Extension{e, altAlgExt()}, good)
		}, "must not be critical"},
		{"critical altSignatureValue", func(t *testing.T) []byte {
			return build(t, []pkix.Extension{altSPKIExt(t, leafAlt), altAlgExt()}, func(pre []byte) pkix.Extension {
				e := good(pre)
				e.Critical = true
				return e
			})
		}, "must not be critical"},
		{"alternative key is P-384", func(t *testing.T) []byte {
			return build(t, []pkix.Extension{altSPKIExt(t, &p384.PublicKey), altAlgExt()}, good)
		}, "not a P-521 public key"},
		{"alternative key is ML-DSA-87", func(t *testing.T) []byte {
			return build(t, []pkix.Extension{altSPKIExt(t, f.otherKey.MLDSA87.PublicKey()), altAlgExt()}, good)
		}, "not an ECDSA public key"},
		{"alternative key is garbage", func(t *testing.T) []byte {
			return build(t, []pkix.Extension{{Id: OIDSubjectAltPublicKeyInfo, Value: []byte{0x30, 0x00}}, altAlgExt()}, good)
		}, "subjectAltPublicKeyInfo"},
		{"alt algorithm ecdsa-with-SHA256", func(t *testing.T) []byte {
			v, _ := asn1.Marshal(pkix.AlgorithmIdentifier{Algorithm: asn1.ObjectIdentifier{1, 2, 840, 10045, 4, 3, 2}})
			return build(t, []pkix.Extension{altSPKIExt(t, leafAlt), {Id: OIDAltSignatureAlgorithm, Value: v}}, good)
		}, "altSignatureAlgorithm must be ecdsa-with-SHA512"},
		{"alt algorithm with NULL parameters", func(t *testing.T) []byte {
			v, _ := asn1.Marshal(pkix.AlgorithmIdentifier{Algorithm: OIDECDSAWithSHA512, Parameters: asn1.NullRawValue})
			return build(t, []pkix.Extension{altSPKIExt(t, leafAlt), {Id: OIDAltSignatureAlgorithm, Value: v}}, good)
		}, "altSignatureAlgorithm must be ecdsa-with-SHA512"},
		{"alt signature BIT STRING with unused bits", func(t *testing.T) []byte {
			return build(t, []pkix.Extension{altSPKIExt(t, leafAlt), altAlgExt()}, func(pre []byte) pkix.Extension {
				d := sha512.Sum512(pre)
				sig, _ := ecdsa.SignASN1(rand.Reader, f.caKey.P521, d[:])
				// valid DER padding (the unused bit is zero), so that it
				// is our whole-bytes rule, not DER, that rejects it.
				sig[len(sig)-1] &^= 1
				v, _ := asn1.Marshal(asn1.BitString{Bytes: sig, BitLength: 8*len(sig) - 1})
				return pkix.Extension{Id: OIDAltSignatureValue, Value: v}
			})
		}, "whole bytes"},
		{"alt signature BIT STRING with non-zero padding bit", func(t *testing.T) []byte {
			return build(t, []pkix.Extension{altSPKIExt(t, leafAlt), altAlgExt()}, func(pre []byte) pkix.Extension {
				d := sha512.Sum512(pre)
				sig, _ := ecdsa.SignASN1(rand.Reader, f.caKey.P521, d[:])
				sig[len(sig)-1] |= 1
				v, _ := asn1.Marshal(asn1.BitString{Bytes: sig, BitLength: 8*len(sig) - 1})
				return pkix.Extension{Id: OIDAltSignatureValue, Value: v}
			})
		}, "altSignatureValue"},
		{"alt signature as OCTET STRING", func(t *testing.T) []byte {
			return build(t, []pkix.Extension{altSPKIExt(t, leafAlt), altAlgExt()}, func(pre []byte) pkix.Extension {
				d := sha512.Sum512(pre)
				sig, _ := ecdsa.SignASN1(rand.Reader, f.caKey.P521, d[:])
				v, _ := asn1.Marshal(sig)
				return pkix.Extension{Id: OIDAltSignatureValue, Value: v}
			})
		}, "altSignatureValue"},
		{"alt signature value with trailing data", func(t *testing.T) []byte {
			return build(t, []pkix.Extension{altSPKIExt(t, leafAlt), altAlgExt()}, func(pre []byte) pkix.Extension {
				e := good(pre)
				e.Value = append(e.Value, 0)
				return e
			})
		}, "trailing data"},
		{"empty alt signature", func(t *testing.T) []byte {
			return build(t, []pkix.Extension{altSPKIExt(t, leafAlt), altAlgExt()}, func(pre []byte) pkix.Extension {
				return altValExt(t, nil)
			})
		}, "non-empty"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseHybridCertificateDER(tc.der(t))
			mustFail(t, err, tc.want)
		})
	}
}

func TestHybridDuplicateAlternativeExtensions(t *testing.T) {
	f := getFixture(t)
	for _, dup := range []pkix.Extension{altSPKIExt(t, &f.leafKey.P521.PublicKey), altAlgExt()} {
		tmpl := leafTemplate("dup")
		tmpl.ExtraExtensions = []pkix.Extension{altSPKIExt(t, &f.leafKey.P521.PublicKey), altAlgExt(), dup}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, f.ca.Cert, f.leafKey.MLDSA87.PublicKey(), f.caKey.MLDSA87)
		if err != nil {
			continue // crypto/x509 refuses to create duplicates: fine.
		}
		if _, err := ParseHybridCertificateDER(der); err == nil {
			t.Fatalf("duplicate %v accepted", dup.Id)
		}
	}
}

func TestHybridRejectsWrongPrimaryAlgorithms(t *testing.T) {
	f := getFixture(t)
	leafAlt := &f.leafKey.P521.PublicKey
	ml65, _ := mldsa.GenerateKey(mldsa.MLDSA65())
	ec, _ := ecdsa.GenerateKey(elliptic.P521(), rand.Reader)

	t.Run("ML-DSA-65 subject key", func(t *testing.T) {
		der := manualCert(t, leafTemplate("m"), f.ca.Cert, ml65.PublicKey(), f.caKey.MLDSA87,
			[]pkix.Extension{altSPKIExt(t, leafAlt), altAlgExt()}, nil, signAltWith(t, f.caKey.P521))
		_, err := ParseHybridCertificateDER(der)
		mustFail(t, err, "ML-DSA-87")
	})
	t.Run("ECDSA primary signature", func(t *testing.T) {
		// self-signed CA with ECDSA P-521 primary key and signature.
		tmpl := caTemplate("ec CA")
		der := manualCert(t, tmpl, tmpl, &ec.PublicKey, ec,
			[]pkix.Extension{altSPKIExt(t, leafAlt), altAlgExt()}, nil, signAltWith(t, ec))
		_, err := ParseHybridCertificateDER(der)
		mustFail(t, err, "primary signature algorithm must be ML-DSA-87")
	})
	t.Run("ML-DSA-65 issuer", func(t *testing.T) {
		tmpl := caTemplate("65 CA")
		der := manualCert(t, tmpl, tmpl, ml65.PublicKey(), ml65,
			[]pkix.Extension{altSPKIExt(t, leafAlt), altAlgExt()}, nil, signAltWith(t, ec))
		_, err := ParseHybridCertificateDER(der)
		mustFail(t, err, "ML-DSA-87")
	})
}

func TestHybridCreateRejectsBadInputs(t *testing.T) {
	f := getFixture(t)

	t.Run("template already has alt extension", func(t *testing.T) {
		tmpl := leafTemplate("x")
		tmpl.ExtraExtensions = []pkix.Extension{altAlgExt()}
		_, err := CreateHybridCertificate(tmpl, f.ca.Cert, f.leafKey.Public(), f.caKey)
		mustFail(t, err, "already has alternative extension")
	})
	t.Run("nil serial", func(t *testing.T) {
		tmpl := leafTemplate("x")
		tmpl.SerialNumber = nil
		_, err := CreateHybridCertificate(tmpl, f.ca.Cert, f.leafKey.Public(), f.caKey)
		mustFail(t, err, "SerialNumber")
	})
	t.Run("issuer key does not match parent", func(t *testing.T) {
		_, err := CreateHybridCertificate(leafTemplate("x"), f.ca.Cert, f.leafKey.Public(), f.otherKey)
		mustFail(t, err, "does not match parent")
	})
	t.Run("issuer key half-matches parent", func(t *testing.T) {
		half := &HybridPrivateKey{MLDSA87: f.caKey.MLDSA87, P521: f.otherKey.P521}
		_, err := CreateHybridCertificate(leafTemplate("x"), f.ca.Cert, f.leafKey.Public(), half)
		mustFail(t, err, "does not match parent")
	})
	t.Run("self-signed with foreign subject key", func(t *testing.T) {
		tmpl := caTemplate("x")
		_, err := CreateHybridCertificate(tmpl, tmpl, f.leafKey.Public(), f.caKey)
		mustFail(t, err, "self-signed")
	})
	t.Run("non-hybrid parent", func(t *testing.T) {
		ec, _ := ecdsa.GenerateKey(elliptic.P521(), rand.Reader)
		tmpl := caTemplate("ec")
		der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &ec.PublicKey, ec)
		if err != nil {
			t.Fatal(err)
		}
		parent, _ := x509.ParseCertificate(der)
		_, err = CreateHybridCertificate(leafTemplate("x"), parent, f.leafKey.Public(), f.caKey)
		mustFail(t, err, "parent")
	})
	t.Run("incomplete keys", func(t *testing.T) {
		_, err := CreateHybridCertificate(leafTemplate("x"), f.ca.Cert, &HybridPublicKey{MLDSA87: f.leafKey.MLDSA87.PublicKey()}, f.caKey)
		mustFail(t, err, "incomplete")
		_, err = CreateHybridCertificate(leafTemplate("x"), f.ca.Cert, f.leafKey.Public(), &HybridPrivateKey{MLDSA87: f.caKey.MLDSA87})
		mustFail(t, err, "incomplete")
		_, err = CreateHybridCertificate(leafTemplate("x"), f.ca.Cert, nil, f.caKey)
		mustFail(t, err, "incomplete")
	})
	t.Run("P-384 subject alt key", func(t *testing.T) {
		p384, _ := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
		_, err := CreateHybridCertificate(leafTemplate("x"), f.ca.Cert,
			&HybridPublicKey{MLDSA87: f.leafKey.MLDSA87.PublicKey(), P521: &p384.PublicKey}, f.caKey)
		mustFail(t, err, "P-521")
	})
}

func TestHybridVerifyRespectsX509Constraints(t *testing.T) {
	f := getFixture(t)

	t.Run("expired leaf", func(t *testing.T) {
		tmpl := leafTemplate("old")
		tmpl.NotBefore = time.Now().Add(-48 * time.Hour)
		tmpl.NotAfter = time.Now().Add(-24 * time.Hour)
		der, err := CreateHybridCertificate(tmpl, f.ca.Cert, f.leafKey.Public(), f.caKey)
		if err != nil {
			t.Fatal(err)
		}
		mustFail(t, parseAndVerify(f, der), "expired")
	})
	t.Run("wrong extended key usage", func(t *testing.T) {
		tmpl := leafTemplate("codesign")
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageCodeSigning}
		der, err := CreateHybridCertificate(tmpl, f.ca.Cert, f.leafKey.Public(), f.caKey)
		if err != nil {
			t.Fatal(err)
		}
		hc, _ := ParseHybridCertificateDER(der)
		mustFail(t, VerifyHybrid(hc, f.ca, x509.VerifyOptions{
			KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}), "")
	})
	t.Run("leaf cannot issue", func(t *testing.T) {
		// a hybrid cert signed (both halves) by a non-CA leaf.
		_, err := CreateHybridCertificate(leafTemplate("grandchild"), f.leaf.Cert, f.otherKey.Public(), f.leafKey)
		if err != nil {
			// crypto/x509 may refuse to create it; also fine.
			return
		}
	})
	t.Run("non-CA root", func(t *testing.T) {
		mustFail(t, VerifyHybrid(f.leaf, f.leaf, anyUsage), "not a CA")
	})
	t.Run("nil args", func(t *testing.T) {
		mustFail(t, VerifyHybrid(nil, f.ca, anyUsage), "nil")
		mustFail(t, VerifyHybrid(f.leaf, nil, anyUsage), "nil")
		_, err := ParseHybridCertificate(nil)
		mustFail(t, err, "nil")
	})
}

// Every single-bit change anywhere in the leaf must be rejected,
// and every single-bit change in the CA must make the genuine
// leaf fail to verify.
func TestHybridEveryBitFlipRejected(t *testing.T) {
	f := getFixture(t)
	stride := 1
	if testing.Short() {
		stride = 97
	}
	for _, target := range []struct {
		name string
		der  []byte
		ca   bool
	}{{"leaf", f.leafDER, false}, {"ca", f.caDER, true}} {
		const chunk = 256
		for lo := 0; lo < len(target.der); lo += chunk {
			hi := min(lo+chunk, len(target.der))
			t.Run(fmt.Sprintf("%v/bytes_%v-%v", target.name, lo, hi), func(t *testing.T) {
				t.Parallel()
				for i := lo; i < hi; i += stride {
					for _, bit := range []byte{0x01, 0x80} {
						m := append([]byte(nil), target.der...)
						m[i] ^= bit
						var err error
						if target.ca {
							var ca *HybridCertificate
							ca, err = ParseHybridCertificateDER(m)
							if err == nil {
								err = VerifyHybrid(f.leaf, ca, anyUsage)
							}
						} else {
							err = parseAndVerify(f, m)
						}
						if err == nil {
							t.Fatalf("flipping bit %#x of byte %v was accepted", bit, i)
						}
					}
				}
			})
		}
	}
}

func TestHybridPEMHelpers(t *testing.T) {
	f := getFixture(t)
	p := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: f.leafDER})
	hc, err := ParseHybridCertificatePEM(p)
	if err != nil {
		t.Fatal(err)
	}
	if !hc.Cert.Equal(f.leaf.Cert) {
		t.Fatal("PEM roundtrip mismatch")
	}
	_, err = ParseHybridCertificatePEM(append(p, p...))
	mustFail(t, err, "unexpected data after")
	_, err = ParseHybridCertificatePEM(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: f.leafDER}))
	mustFail(t, err, "CERTIFICATE")
	_, err = ParseHybridCertificatePEM(nil)
	mustFail(t, err, "CERTIFICATE")
}

// ======================= message signature tests =======================

func TestHybridSignVerify(t *testing.T) {
	f := getFixture(t)
	k, pub := f.leafKey, f.leafKey.Public()
	msg := []byte("ephemeral public key bytes")
	const ctx = "test context"

	sig, err := k.Sign(msg, ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := pub.Verify(msg, sig, ctx); err != nil {
		t.Fatalf("good signature rejected: %v", err)
	}
	mustFail(t, pub.Verify(msg, sig, "other context"), "")
	mustFail(t, pub.Verify(append(msg, 0), sig, ctx), "")
	mustFail(t, f.otherKey.Public().Verify(msg, sig, ctx), "")

	var hs hybridSigWire
	if err := decodeGreenpackStrict(&hs, sig); err != nil {
		t.Fatal(err)
	}
	if len(hs.P521) != P521RawSignatureSize || len(hs.MLDSA87) != mldsa.MLDSA87SignatureSize {
		t.Fatalf("unexpected sizes %v %v", len(hs.MLDSA87), len(hs.P521))
	}
	enc := func(w hybridSigWire) []byte {
		b, err := w.MarshalMsg(nil)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	// each half alone is not enough
	other, _ := f.otherKey.Sign(msg, ctx)
	var ohs hybridSigWire
	if err := decodeGreenpackStrict(&ohs, other); err != nil {
		t.Fatal(err)
	}
	d := sha512.Sum512(msg)
	bare, _ := signP521Raw(k.P521, d[:])
	derSig, _ := ecdsa.SignASN1(rand.Reader, k.P521, p521Digest(ctx, msg))
	n := elliptic.P521().Params().N
	fixed := func(r, s *big.Int) []byte {
		out := make([]byte, P521RawSignatureSize)
		r.FillBytes(out[:p521ScalarSize])
		s.FillBytes(out[p521ScalarSize:])
		return out
	}
	r0 := new(big.Int).SetBytes(hs.P521[:p521ScalarSize])
	s0 := new(big.Int).SetBytes(hs.P521[p521ScalarSize:])
	for name, mix := range map[string]hybridSigWire{
		"wrong ML-DSA half": {MLDSA87: ohs.MLDSA87, P521: hs.P521},
		"wrong P-521 half":  {MLDSA87: hs.MLDSA87, P521: ohs.P521},
		"empty P-521 half":  {MLDSA87: hs.MLDSA87, P521: nil},
		"empty ML-DSA half": {MLDSA87: nil, P521: hs.P521},
		"halves swapped":    {MLDSA87: hs.P521, P521: hs.MLDSA87},
		// the P-521 half must be context-bound too: an ECDSA
		// signature over the bare SHA-512(msg) must not verify.
		"P-521 over bare SHA-512(msg)": {MLDSA87: hs.MLDSA87, P521: bare},
		// DER is not accepted any more, only fixed-width r || s.
		"P-521 half as DER":     {MLDSA87: hs.MLDSA87, P521: derSig},
		"P-521 half truncated":  {MLDSA87: hs.MLDSA87, P521: hs.P521[:P521RawSignatureSize-1]},
		"P-521 half extended":   {MLDSA87: hs.MLDSA87, P521: append(append([]byte(nil), hs.P521...), 0)},
		"P-521 r = 0":           {MLDSA87: hs.MLDSA87, P521: fixed(big.NewInt(0), s0)},
		"P-521 s = 0":           {MLDSA87: hs.MLDSA87, P521: fixed(r0, big.NewInt(0))},
		"P-521 r + n":           {MLDSA87: hs.MLDSA87, P521: fixed(new(big.Int).Add(r0, n), s0)},
		"P-521 s + n":           {MLDSA87: hs.MLDSA87, P521: fixed(r0, new(big.Int).Add(s0, n))},
		"ML-DSA half truncated": {MLDSA87: hs.MLDSA87[:len(hs.MLDSA87)-1], P521: hs.P521},
	} {
		if err := pub.Verify(msg, enc(mix), ctx); err == nil {
			t.Fatalf("%v: accepted", name)
		}
	}
	// r + n and s + n still fit in 66 bytes, so they really reach ecdsa.Verify.
	if new(big.Int).Add(r0, n).BitLen() > 8*p521ScalarSize {
		t.Fatal("test setup: r + n does not fit")
	}

	// encoding strictness
	mustFail(t, pub.Verify(msg, append(append([]byte(nil), sig...), 0), ctx), "trailing")
	mustFail(t, pub.Verify(msg, nil, ctx), "")
	mustFail(t, pub.Verify(msg, sig[:len(sig)-1], ctx), "")
	// the same value, re-encoded with a wider (bin32 instead of bin16)
	// length for the ML-DSA bytes: decodes fine, but is not canonical.
	mlLen := mldsa.MLDSA87SignatureSize
	bin16 := []byte{0xc5, byte(mlLen >> 8), byte(mlLen & 0xff)}
	if i := bytes.Index(sig, bin16); i < 0 {
		t.Fatal("test setup: bin16 header of the ML-DSA signature not found")
	} else {
		wide := append(append(append([]byte(nil), sig[:i]...),
			0xc6, 0, 0, bin16[1], bin16[2]), sig[i+3:]...)
		mustFail(t, pub.Verify(msg, wide, ctx), "non-canonical")
	}

	// every bit flip rejected
	stride := 1
	if testing.Short() {
		stride = 31
	}
	for i := 0; i < len(sig); i += stride {
		m := append([]byte(nil), sig...)
		m[i] ^= 0x01
		if pub.Verify(msg, m, ctx) == nil {
			t.Fatalf("bit flip at byte %v accepted", i)
		}
	}

	// context too long for ML-DSA
	_, err = k.Sign(msg, strings.Repeat("x", 256))
	mustFail(t, err, "")
	// incomplete keys
	_, err = (&HybridPrivateKey{MLDSA87: k.MLDSA87}).Sign(msg, ctx)
	mustFail(t, err, "incomplete")
	mustFail(t, (&HybridPublicKey{P521: pub.P521}).Verify(msg, sig, ctx), "incomplete")
}

func TestHybridFingerprint(t *testing.T) {
	f := getFixture(t)
	a, err := f.leafKey.Public().Fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := f.leaf.Public.Fingerprint()
	if a != b {
		t.Fatal("fingerprint of key and cert differ")
	}
	c, _ := f.otherKey.Public().Fingerprint()
	if a == c {
		t.Fatal("different keys, same fingerprint")
	}
	// changing either half changes the fingerprint
	h1, _ := (&HybridPublicKey{MLDSA87: f.leafKey.MLDSA87.PublicKey(), P521: &f.otherKey.P521.PublicKey}).Fingerprint()
	h2, _ := (&HybridPublicKey{MLDSA87: f.otherKey.MLDSA87.PublicKey(), P521: &f.leafKey.P521.PublicKey}).Fingerprint()
	if h1 == a || h2 == a || h1 == h2 {
		t.Fatal("fingerprint must depend on both halves")
	}
	_, err = (&HybridPublicKey{}).Fingerprint()
	mustFail(t, err, "incomplete")
}

// ======================= private key file tests =======================

func keysEqual(a, b *HybridPrivateKey) bool {
	return a.MLDSA87.Equal(b.MLDSA87) && a.P521.Equal(b.P521)
}

func TestHybridPrivateKeyPEM(t *testing.T) {
	f := getFixture(t)
	k := f.leafKey
	p, err := MarshalHybridPrivateKeyPEM(k)
	if err != nil {
		t.Fatal(err)
	}
	k2, err := ParseHybridPrivateKeyPEM(p)
	if err != nil {
		t.Fatal(err)
	}
	if !keysEqual(k, k2) {
		t.Fatal("roundtrip mismatch")
	}
	// tolerated: surrounding whitespace.
	if _, err := ParseHybridPrivateKeyPEM(append(append([]byte("\n \n"), p...), "\n\n"...)); err != nil {
		t.Fatalf("whitespace should be fine: %v", err)
	}

	blk, _ := pem.Decode(p)
	if blk == nil || blk.Type != HybridPrivateKeyPEMType {
		t.Fatalf("unexpected PEM: %s", p)
	}
	var w hybridKeyWire
	if err := decodeGreenpackStrict(&w, blk.Bytes); err != nil {
		t.Fatal(err)
	}
	if len(w.MLDSA87Seed) != mldsa.PrivateKeySize || len(w.P521D) != p521ScalarSize {
		t.Fatalf("unexpected sizes %v %v", len(w.MLDSA87Seed), len(w.P521D))
	}
	asPEM := func(typ string, hdr map[string]string, payload []byte) []byte {
		return pem.EncodeToMemory(&pem.Block{Type: typ, Headers: hdr, Bytes: payload})
	}
	withWire := func(w hybridKeyWire) []byte {
		b, err := w.MarshalMsg(nil)
		if err != nil {
			t.Fatal(err)
		}
		return asPEM(HybridPrivateKeyPEMType, nil, b)
	}
	n := elliptic.P521().Params().N
	scalar := func(v *big.Int) []byte { return v.FillBytes(make([]byte, p521ScalarSize)) }

	// the old two-block PKCS#8 format must be rejected.
	mlDER, _ := x509.MarshalPKCS8PrivateKey(k.MLDSA87)
	ecDER, _ := x509.MarshalPKCS8PrivateKey(k.P521)
	oldFormat := append(asPEM("PRIVATE KEY", nil, mlDER), asPEM("PRIVATE KEY", nil, ecDER)...)

	// the same value with a wider (bin16 instead of bin8) length
	// for the 32-byte seed: decodes fine, but is not canonical.
	var wide []byte
	if i := bytes.Index(blk.Bytes, []byte{0xc4, 0x20}); i < 0 {
		t.Fatal("test setup: bin8 header of the seed not found")
	} else {
		wide = append(append(append([]byte(nil), blk.Bytes[:i]...), 0xc5, 0x00, 0x20), blk.Bytes[i+2:]...)
	}

	bad := map[string][]byte{
		"empty":             nil,
		"two blocks":        append(append([]byte(nil), p...), p...),
		"old PKCS#8 format": oldFormat,
		"wrong type":        asPEM("PRIVATE KEY", nil, blk.Bytes),
		"headers":           asPEM(HybridPrivateKeyPEMType, map[string]string{"X": "y"}, blk.Bytes),
		"leading junk":      append([]byte("junk\n"), p...),
		"trailing junk":     append(append([]byte(nil), p...), "junk"...),
		"truncated":         p[:len(p)-10],
		"garbage payload":   asPEM(HybridPrivateKeyPEMType, nil, []byte{0x30, 0x03, 0x02, 0x01, 0x00}),
		"empty payload":     asPEM(HybridPrivateKeyPEMType, nil, nil),
		"trailing byte":     asPEM(HybridPrivateKeyPEMType, nil, append(append([]byte(nil), blk.Bytes...), 0)),
		"non-canonical":     asPEM(HybridPrivateKeyPEMType, nil, wide),
		"no seed":           withWire(hybridKeyWire{P521D: w.P521D}),
		"no scalar":         withWire(hybridKeyWire{MLDSA87Seed: w.MLDSA87Seed}),
		"short seed":        withWire(hybridKeyWire{MLDSA87Seed: w.MLDSA87Seed[1:], P521D: w.P521D}),
		"long seed":         withWire(hybridKeyWire{MLDSA87Seed: append(append([]byte(nil), w.MLDSA87Seed...), 0), P521D: w.P521D}),
		"short scalar":      withWire(hybridKeyWire{MLDSA87Seed: w.MLDSA87Seed, P521D: w.P521D[1:]}),
		"long scalar":       withWire(hybridKeyWire{MLDSA87Seed: w.MLDSA87Seed, P521D: append([]byte{0}, w.P521D...)}),
		"zero scalar":       withWire(hybridKeyWire{MLDSA87Seed: w.MLDSA87Seed, P521D: scalar(big.NewInt(0))}),
		"scalar = n":        withWire(hybridKeyWire{MLDSA87Seed: w.MLDSA87Seed, P521D: scalar(n)}),
		"scalar > n":        withWire(hybridKeyWire{MLDSA87Seed: w.MLDSA87Seed, P521D: scalar(new(big.Int).Add(n, big.NewInt(1)))}),
		"fields swapped":    withWire(hybridKeyWire{MLDSA87Seed: w.P521D, P521D: w.MLDSA87Seed}),
	}
	for name, data := range bad {
		if _, err := ParseHybridPrivateKeyPEM(data); err == nil {
			t.Errorf("%v: accepted", name)
		}
	}
	// the strictness checks are what catch these, specifically.
	_, err = ParseHybridPrivateKeyPEM(bad["non-canonical"])
	mustFail(t, err, "non-canonical")
	_, err = ParseHybridPrivateKeyPEM(bad["trailing byte"])
	mustFail(t, err, "trailing data")

	_, err = MarshalHybridPrivateKeyPEM(&HybridPrivateKey{MLDSA87: k.MLDSA87})
	mustFail(t, err, "incomplete")
	_, err = MarshalHybridPrivateKeyPEM(nil)
	mustFail(t, err, "incomplete")
}

func TestHybridPrivateKeyEncryptedRoundtrip(t *testing.T) {
	f := getFixture(t)
	p, err := MarshalHybridPrivateKeyPEM(f.leafKey)
	if err != nil {
		t.Fatal(err)
	}
	// Use the real production Argon2id parameters (nil => the
	// hardened DefaultEncryptionParameters), exactly as selfy does.
	pw := []byte("correct horse battery staple")
	enc, err := encryptPrivateKey(p, pw, nil)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(enc, p[40:80]) {
		t.Fatal("ciphertext contains plaintext")
	}
	k, plain, err := decryptPrivateKey(enc, pw)
	if err != nil {
		t.Fatal(err)
	}
	if !keysEqual(k, f.leafKey) || !bytes.Equal(plain, p) {
		t.Fatal("encrypted roundtrip mismatch")
	}
	_, _, err = decryptPrivateKey(enc, []byte("wrong"))
	mustFail(t, err, "")

	// an encrypted single (non-hybrid) key must be rejected after decryption.
	single := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: mustPKCS8(t, f.leafKey.MLDSA87)})
	enc1, err := encryptPrivateKey(single, pw, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = decryptPrivateKey(enc1, pw)
	mustFail(t, err, "unexpected PEM block type")
}

func mustPKCS8(t testing.TB, k any) []byte {
	t.Helper()
	b, err := x509.MarshalPKCS8PrivateKey(k)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// ======================= CSR tests =======================

func TestHybridCSR(t *testing.T) {
	f := getFixture(t)
	dir := t.TempDir()
	csrPath := filepath.Join(dir, "x.csr")
	if err := createCertSigningRequest(f.leafKey, "x@example.com", "", csrPath); err != nil {
		t.Fatal(err)
	}
	csr, err := loadCSR(csrPath)
	if err != nil {
		t.Fatal(err)
	}
	pub, err := hybridPublicKeyFromCSR(csr)
	if err != nil {
		t.Fatal(err)
	}
	if !pub.Equal(f.leafKey.Public()) {
		t.Fatal("CSR public keys mismatch")
	}

	// a CSR without the alt key, or with a P-384 alt key, is rejected.
	mk := func(exts []pkix.Extension) *x509.CertificateRequest {
		der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{
			Subject: pkix.Name{CommonName: "x"}, ExtraExtensions: exts}, f.leafKey.MLDSA87)
		if err != nil {
			t.Fatal(err)
		}
		c, err := x509.ParseCertificateRequest(der)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	_, err = hybridPublicKeyFromCSR(mk(nil))
	mustFail(t, err, "subjectAltPublicKeyInfo")
	p384, _ := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	_, err = hybridPublicKeyFromCSR(mk([]pkix.Extension{altSPKIExt(t, &p384.PublicKey)}))
	mustFail(t, err, "P-521")
	_, err = hybridPublicKeyFromCSR(mk([]pkix.Extension{altSPKIExt(t, &f.leafKey.P521.PublicKey), altAlgExt()}))
	mustFail(t, err, "exactly one")

	// tampered CSR signature
	csr.Signature[10] ^= 1
	_, err = hybridPublicKeyFromCSR(csr)
	mustFail(t, err, "CSR signature")
}

// ======================= selfy flow, viewer, and TLS =======================

type selfyDirs struct {
	ca, certs string
}

func runSelfySteps(t *testing.T, names ...string) selfyDirs {
	t.Helper()
	dir := t.TempDir()
	d := selfyDirs{ca: filepath.Join(dir, "my-keep-private-dir"), certs: filepath.Join(dir, "certs")}
	if _, err := Step1_MakeCertificateAuthority(d.ca, false, false, 0); err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		k, err := Step2_MakeHybridPrivateKey(name, d.certs, false, false)
		if err != nil {
			t.Fatal(err)
		}
		Step3_MakeCertSigningRequest(k, name, name+"@example.com", d.certs)
		Step4_MakeCertificate(nil, d.ca, name, d.certs, 0, false)
	}
	return d
}

func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	orig := os.Stdout
	os.Stdout = w
	done := make(chan []byte)
	go func() {
		b, _ := io.ReadAll(r)
		done <- b
	}()
	defer func() { os.Stdout = orig }()
	fn()
	w.Close()
	os.Stdout = orig
	return string(<-done)
}

func TestHybridSelfyStepsAndViewer(t *testing.T) {
	d := runSelfySteps(t, "node")
	caCrt := filepath.Join(d.ca, "ca.crt")
	nodeCrt := filepath.Join(d.certs, "node.crt")
	nodeKey := filepath.Join(d.certs, "node.key")

	if err := Step7_VerifyCertIsSignedByCertificateAuthority(nodeCrt, caCrt, false); err != nil {
		t.Fatal(err)
	}
	// CSR was cleaned up, CA cert was copied next to the node cert.
	if fileExists(filepath.Join(d.certs, "node.csr")) {
		t.Fatal("CSR should have been removed")
	}
	if !fileExists(filepath.Join(d.certs, "ca.crt")) {
		t.Fatal("ca.crt should have been copied into certs")
	}
	for _, p := range []string{nodeKey, filepath.Join(d.ca, "ca.key")} {
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode().Perm()&0077 != 0 {
			t.Fatalf("%v is accessible by group/other: %v", p, fi.Mode())
		}
	}

	out := captureStdout(t, func() {
		hc, err, wasPriv := Step5_ViewCertificate(nodeCrt)
		if err != nil || wasPriv || hc == nil {
			t.Errorf("view cert: %v %v", err, wasPriv)
		}
	})
	for _, want := range []string{
		"Signature Algorithm: ML-DSA-87",
		"ML-DSA-87 Public-Key: (2592 bytes)",
		"X509v3 Subject Alternative Public Key Info:",
		"Public Key Algorithm: ECDSA P-521",
		"X509v3 Alternative Signature Algorithm:",
		"ecdsa-with-SHA512",
		"X509v3 Alternative Signature Value:",
		"Signature Value: (4627 bytes)",
		"Hybrid key type: mldsa87-p521",
		"Hybrid key fingerprint (SHA-512):",
		"email:node@example.com",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("viewer output lacks %q", want)
		}
	}

	out = captureStdout(t, func() {
		_, err, wasPriv := Step5_ViewCertificate(nodeKey)
		if err != nil || !wasPriv {
			t.Errorf("view key: %v %v", err, wasPriv)
		}
	})
	if !strings.Contains(out, "Successfully loaded private key") || !strings.Contains(out, "Hybrid key fingerprint") {
		t.Errorf("key viewer output: %v", out)
	}
	// the fingerprint printed for the key equals the one for the cert.
	k, _, err := LoadHybridPrivateKey(nodeKey)
	if err != nil {
		t.Fatal(err)
	}
	fp, _ := k.Public().Fingerprint()
	if !strings.Contains(out, strings.ToLower(hexString(fp[:]))) {
		t.Error("key fingerprint not shown")
	}

	captureStdout(t, func() { Step6_LoadKeyPair(nodeKey, nodeCrt) })
}

func hexString(b []byte) string {
	const hx = "0123456789abcdef"
	out := make([]byte, 0, 2*len(b))
	for _, c := range b {
		out = append(out, hx[c>>4], hx[c&15])
	}
	return string(out)
}

func TestHybridLoadRejectsMismatchedKey(t *testing.T) {
	d := runSelfySteps(t, "node", "other")
	_, _, err := LoadNodeTLSConfigProtected(true, filepath.Join(d.ca, "ca.crt"),
		filepath.Join(d.certs, "node.crt"), filepath.Join(d.certs, "other.key"))
	mustFail(t, err, "does not match")
}

func TestHybridLoadRejectsCertNotFromOwnCA(t *testing.T) {
	d1 := runSelfySteps(t, "node")
	d2 := runSelfySteps(t, "other")
	// node's cert and key are consistent, but were issued by
	// CA #1; loading them against CA #2 must fail at load time.
	_, _, err := LoadNodeTLSConfigProtected(true, filepath.Join(d2.ca, "ca.crt"),
		filepath.Join(d1.certs, "node.crt"), filepath.Join(d1.certs, "node.key"))
	mustFail(t, err, "does not verify under CA")
}

// tlsHandshake runs a handshake over a loopback TCP
// connection and returns the server and client errors.
// (Not net.Pipe: being unbuffered, it deadlocks when one side
// sends an alert while the other is still writing its flight.)
func tlsHandshake(t *testing.T, srvCfg, cliCfg *tls.Config) (srvErr, cliErr error, cs tls.ConnectionState) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	deadline := time.Now().Add(20 * time.Second)

	srvDone := make(chan error, 1)
	go func() {
		a, err := ln.Accept()
		if err != nil {
			srvDone <- err
			return
		}
		defer a.Close()
		a.SetDeadline(deadline)
		s := tls.Server(a, srvCfg)
		err = s.Handshake()
		if err == nil {
			// in TLS 1.3 the server checks the client's flight
			// after the client's Handshake already returned;
			// read until the client closes, so it sees any alert.
			io.Copy(io.Discard, s)
		}
		srvDone <- err
	}()

	b, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	b.SetDeadline(deadline)
	c := tls.Client(b, cliCfg)
	cliErr = c.Handshake()
	if cliErr == nil {
		cs = c.ConnectionState()
		// a round trip forces us to learn about a server-side rejection.
		c.Write([]byte("x"))
		c.CloseWrite()
		_, rerr := c.Read(make([]byte, 1))
		if rerr != nil && rerr != io.EOF {
			cliErr = rerr
		}
	}
	b.Close()
	srvErr = <-srvDone
	return
}

func TestHybridTLS(t *testing.T) {
	d := runSelfySteps(t, "node", "client")
	caCrt := filepath.Join(d.ca, "ca.crt")
	load := func(isServer bool, name string) (*tls.Config, *Creds) {
		cfg, creds, err := LoadNodeTLSConfigProtected(isServer, caCrt,
			filepath.Join(d.certs, name+".crt"), filepath.Join(d.certs, name+".key"))
		if err != nil {
			t.Fatal(err)
		}
		if !isServer {
			cfg.ServerName = "localhost"
		}
		return cfg, creds
	}

	t.Run("good handshake", func(t *testing.T) {
		srvCfg, _ := load(true, "node")
		cliCfg, _ := load(false, "client")
		srvErr, cliErr, cs := tlsHandshake(t, srvCfg, cliCfg)
		if srvErr != nil || cliErr != nil {
			t.Fatalf("handshake failed: srv=%v cli=%v", srvErr, cliErr)
		}
		if cs.Version != tls.VersionTLS13 {
			t.Fatalf("version %x", cs.Version)
		}
		if cs.PeerCertificates[0].SignatureAlgorithm != x509.MLDSA87 {
			t.Fatalf("peer cert sig alg %v", cs.PeerCertificates[0].SignatureAlgorithm)
		}
		t.Logf("negotiated key exchange: %v", cs.CurveID)
	})

	// Forge peers whose primary (ML-DSA-87) chain is perfect but
	// whose P-521 alternative CA signature is not.
	caKey, _, err := LoadHybridPrivateKey(filepath.Join(d.ca, "ca.key"))
	if err != nil {
		t.Fatal(err)
	}
	ca, _, err := caLoadCert(caCrt)
	if err != nil {
		t.Fatal(err)
	}
	wrongEC, _ := ecdsa.GenerateKey(elliptic.P521(), rand.Reader)
	forge := func(name string) tls.Certificate {
		k, _, err := LoadHybridPrivateKey(filepath.Join(d.certs, name+".key"))
		if err != nil {
			t.Fatal(err)
		}
		tmpl := leafTemplate(name)
		der := manualCert(t, tmpl, ca.Cert, k.MLDSA87.PublicKey(), caKey.MLDSA87,
			[]pkix.Extension{altSPKIExt(t, &k.P521.PublicKey), altAlgExt()}, nil, signAltWith(t, wrongEC))
		c, _ := x509.ParseCertificate(der)
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: k.MLDSA87, Leaf: c}
	}

	t.Run("server rejects client with bad P-521 CA signature", func(t *testing.T) {
		srvCfg, _ := load(true, "node")
		cliCfg, _ := load(false, "client")
		cliCfg.Certificates = []tls.Certificate{forge("client")}
		srvErr, _, _ := tlsHandshake(t, srvCfg, cliCfg)
		mustFail(t, srvErr, "P-521 alternative signature")
	})
	t.Run("client rejects server with bad P-521 CA signature", func(t *testing.T) {
		srvCfg, _ := load(true, "node")
		srvCfg.Certificates = []tls.Certificate{forge("node")}
		cliCfg, _ := load(false, "client")
		_, cliErr, _ := tlsHandshake(t, srvCfg, cliCfg)
		mustFail(t, cliErr, "P-521 alternative signature")
	})
	t.Run("client from another CA rejected", func(t *testing.T) {
		d2 := runSelfySteps(t, "stranger")
		srvCfg, _ := load(true, "node")
		cliCfg, _, err := LoadNodeTLSConfigProtected(false, filepath.Join(d2.ca, "ca.crt"),
			filepath.Join(d2.certs, "stranger.crt"), filepath.Join(d2.certs, "stranger.key"))
		if err != nil {
			t.Fatal(err)
		}
		cliCfg.ServerName = "localhost"
		srvErr, cliErr, _ := tlsHandshake(t, srvCfg, cliCfg)
		if srvErr == nil && cliErr == nil {
			t.Fatal("stranger handshake should fail")
		}
	})
	t.Run("relaxed verification on cloned configs is honored", func(t *testing.T) {
		// relaxing a Clone() of the loaded config must work too.
		srvBase, _ := load(true, "node")
		srvCfg := srvBase.Clone()
		srvCfg.ClientAuth = tls.NoClientCert
		cliBase, _ := load(false, "client")
		cliCfg := cliBase.Clone()
		cliCfg.InsecureSkipVerify = true
		cliCfg.Certificates = []tls.Certificate{forge("client")}
		srvErr, cliErr, _ := tlsHandshake(t, srvCfg, cliCfg)
		if srvErr != nil || cliErr != nil {
			t.Fatalf("srv=%v cli=%v", srvErr, cliErr)
		}
		// and the other way round: a strict clone of a relaxed config.
		strict := srvCfg.Clone()
		strict.ClientAuth = tls.RequireAndVerifyClientCert
		cliCfg2, _ := load(false, "client")
		cliCfg2.Certificates = []tls.Certificate{forge("client")}
		srvErr, _, _ = tlsHandshake(t, strict, cliCfg2)
		mustFail(t, srvErr, "P-521 alternative signature")
	})
	t.Run("relaxed verification is honored", func(t *testing.T) {
		// SkipVerifyKeys in rpc_hybrid sets these after loading.
		srvCfg, _ := load(true, "node")
		srvCfg.ClientAuth = tls.NoClientCert
		cliCfg, _ := load(false, "client")
		cliCfg.InsecureSkipVerify = true
		cliCfg.Certificates = []tls.Certificate{forge("client")}
		srvErr, cliErr, _ := tlsHandshake(t, srvCfg, cliCfg)
		if srvErr != nil || cliErr != nil {
			t.Fatalf("srv=%v cli=%v", srvErr, cliErr)
		}
	})
}

// TLS sessions must use the hybrid post-quantum SecP384r1MLKEM1024 key
// exchange: the loader pins it, and the connection check rejects any
// other group, even under relaxed (SkipVerifyKeys) verification.
func TestHybridTLSRequiresMLKEM(t *testing.T) {
	d := runSelfySteps(t, "node", "client")
	caCrt := filepath.Join(d.ca, "ca.crt")
	load := func(isServer bool, name string) *tls.Config {
		cfg, _, err := LoadNodeTLSConfigProtected(isServer, caCrt,
			filepath.Join(d.certs, name+".crt"), filepath.Join(d.certs, name+".key"))
		if err != nil {
			t.Fatal(err)
		}
		if !isServer {
			cfg.ServerName = "localhost"
		}
		return cfg
	}
	onlyMLKEM := []tls.CurveID{tls.SecP384r1MLKEM1024}
	mlkemThenX25519 := []tls.CurveID{tls.SecP384r1MLKEM1024, tls.X25519}
	onlyX25519 := []tls.CurveID{tls.X25519}

	t.Run("loader pins SecP384r1MLKEM1024", func(t *testing.T) {
		for _, isServer := range []bool{true, false} {
			name := "client"
			if isServer {
				name = "node"
			}
			got := load(isServer, name).CurvePreferences
			if !slices.Equal(got, onlyMLKEM) {
				t.Fatalf("isServer=%v CurvePreferences = %v, want %v", isServer, got, onlyMLKEM)
			}
		}
	})
	t.Run("loaded configs negotiate SecP384r1MLKEM1024", func(t *testing.T) {
		srvErr, cliErr, cs := tlsHandshake(t, load(true, "node"), load(false, "client"))
		if srvErr != nil || cliErr != nil {
			t.Fatalf("srv=%v cli=%v", srvErr, cliErr)
		}
		if cs.CurveID != tls.SecP384r1MLKEM1024 {
			t.Fatalf("negotiated %v", cs.CurveID)
		}
	})
	t.Run("server refuses a client offering only X25519", func(t *testing.T) {
		cliCfg := load(false, "client")
		cliCfg.CurvePreferences = onlyX25519
		srvErr, cliErr, _ := tlsHandshake(t, load(true, "node"), cliCfg)
		if srvErr == nil || cliErr == nil {
			t.Fatalf("handshake without ML-KEM should fail: srv=%v cli=%v", srvErr, cliErr)
		}
	})
	t.Run("client check rejects a session without ML-KEM", func(t *testing.T) {
		srvCfg := load(true, "node")
		srvCfg.CurvePreferences = onlyX25519
		cliCfg := load(false, "client")
		cliCfg.CurvePreferences = mlkemThenX25519
		_, cliErr, _ := tlsHandshake(t, srvCfg, cliCfg)
		mustFail(t, cliErr, "SecP384r1MLKEM1024")
	})
	t.Run("server check rejects a session without ML-KEM", func(t *testing.T) {
		srvCfg := load(true, "node")
		srvCfg.CurvePreferences = mlkemThenX25519
		cliCfg := load(false, "client")
		cliCfg.CurvePreferences = onlyX25519
		// a foreign client lacking our check, which would
		// otherwise reject the session first.
		cliCfg.VerifyConnection = nil
		srvErr, _, _ := tlsHandshake(t, srvCfg, cliCfg)
		mustFail(t, srvErr, "SecP384r1MLKEM1024")
	})
	t.Run("weaker X25519MLKEM768 hybrid is refused", func(t *testing.T) {
		weaker := []tls.CurveID{tls.X25519MLKEM768}
		cliCfg := load(false, "client")
		cliCfg.CurvePreferences = weaker
		srvErr, cliErr, _ := tlsHandshake(t, load(true, "node"), cliCfg)
		if srvErr == nil || cliErr == nil {
			t.Fatalf("handshake with X25519MLKEM768 should fail: srv=%v cli=%v", srvErr, cliErr)
		}
		// and the connection check rejects it when the
		// preferences have been relaxed to allow it.
		srvCfg := load(true, "node")
		srvCfg.CurvePreferences = []tls.CurveID{tls.SecP384r1MLKEM1024, tls.X25519MLKEM768}
		cliCfg2 := load(false, "client")
		cliCfg2.CurvePreferences = weaker
		cliCfg2.VerifyConnection = nil
		srvErr, _, _ = tlsHandshake(t, srvCfg, cliCfg2)
		mustFail(t, srvErr, "SecP384r1MLKEM1024")
	})
	t.Run("relaxed verification still requires ML-KEM", func(t *testing.T) {
		srvCfg := load(true, "node").Clone()
		srvCfg.ClientAuth = tls.NoClientCert
		srvCfg.CurvePreferences = mlkemThenX25519
		cliCfg := load(false, "client").Clone()
		cliCfg.InsecureSkipVerify = true
		cliCfg.CurvePreferences = onlyX25519
		srvErr, _, _ := tlsHandshake(t, srvCfg, cliCfg)
		mustFail(t, srvErr, "SecP384r1MLKEM1024")

		srvCfg2 := load(true, "node").Clone()
		srvCfg2.ClientAuth = tls.NoClientCert
		srvCfg2.CurvePreferences = onlyX25519
		cliCfg2 := load(false, "client").Clone()
		cliCfg2.InsecureSkipVerify = true
		cliCfg2.CurvePreferences = mlkemThenX25519
		_, cliErr, _ := tlsHandshake(t, srvCfg2, cliCfg2)
		mustFail(t, cliErr, "SecP384r1MLKEM1024")
	})
}
