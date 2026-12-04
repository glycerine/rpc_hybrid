package selfcert

import (
	"bytes"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/cryptobyte"
	cbasn1 "golang.org/x/crypto/cryptobyte/asn1"
)

// The fuzz fixture lives in testdata/hybrid so that every fuzz
// worker process sees the very same CA, leaf and keys (a fixture
// generated at run time would differ per worker, and mutated
// corpus entries would trivially fail to verify). These are
// TEST-ONLY keys. Regenerate with:
//
//	HYBRID_REGEN_FIXTURE=1 go test -run TestRegenerateHybridFuzzFixture ./selfcert

const fixtureDir = "testdata/hybrid"

var (
	fuzzMsg = []byte("rpc_hybrid hybrid fuzz fixture message")
	fuzzCtx = "rpc_hybrid fuzz context"
)

func TestRegenerateHybridFuzzFixture(t *testing.T) {
	if os.Getenv("HYBRID_REGEN_FIXTURE") == "" {
		t.Skip("set HYBRID_REGEN_FIXTURE=1 to regenerate testdata/hybrid")
	}
	caKey, leafKey := mustKey(t), mustKey(t)
	tmpl := caTemplate("fuzz CA")
	tmpl.NotBefore = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	tmpl.NotAfter = maxValidityTime
	caDER, err := CreateHybridCertificate(tmpl, tmpl, caKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, _ := ParseHybridCertificateDER(caDER)
	lt := leafTemplate("fuzz leaf")
	lt.NotBefore = tmpl.NotBefore
	lt.NotAfter = maxValidityTime
	leafDER, err := CreateHybridCertificate(lt, ca.Cert, leafKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	sig, err := leafKey.Sign(fuzzMsg, fuzzCtx)
	if err != nil {
		t.Fatal(err)
	}
	os.MkdirAll(fixtureDir, 0755)
	for name, k := range map[string]*HybridPrivateKey{"ca.key": caKey, "leaf.key": leafKey} {
		p, _ := MarshalHybridPrivateKeyPEM(k)
		if err := os.WriteFile(filepath.Join(fixtureDir, name), p, 0644); err != nil {
			t.Fatal(err)
		}
	}
	for name, der := range map[string][]byte{"ca.crt": caDER, "leaf.crt": leafDER} {
		p := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		if err := os.WriteFile(filepath.Join(fixtureDir, name), p, 0644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(fixtureDir, "msg.sig"), sig, 0644); err != nil {
		t.Fatal(err)
	}
}

type fuzzFixture struct {
	caKey, leafKey *HybridPrivateKey
	ca, leaf       *HybridCertificate
	caDER, leafDER []byte
	sig            []byte
}

var (
	ffOnce sync.Once
	ff     *fuzzFixture
	ffErr  error
)

func loadFuzzFixture(t testing.TB) *fuzzFixture {
	ffOnce.Do(func() {
		f := &fuzzFixture{}
		read := func(name string) []byte {
			b, err := os.ReadFile(filepath.Join(fixtureDir, name))
			if err != nil && ffErr == nil {
				ffErr = err
			}
			return b
		}
		var err error
		if f.caKey, err = ParseHybridPrivateKeyPEM(read("ca.key")); err != nil {
			ffErr = err
			return
		}
		if f.leafKey, err = ParseHybridPrivateKeyPEM(read("leaf.key")); err != nil {
			ffErr = err
			return
		}
		if f.ca, err = ParseHybridCertificatePEM(read("ca.crt")); err != nil {
			ffErr = err
			return
		}
		if f.leaf, err = ParseHybridCertificatePEM(read("leaf.crt")); err != nil {
			ffErr = err
			return
		}
		f.caDER, f.leafDER = f.ca.Cert.Raw, f.leaf.Cert.Raw
		f.sig = read("msg.sig")
		ff = f
	})
	if ffErr != nil || ff == nil {
		t.Fatalf("loading fuzz fixture: %v", ffErr)
	}
	return ff
}

// The fixture itself must be sound, or every fuzz property is vacuous.
func TestHybridFuzzFixtureIsValid(t *testing.T) {
	f := loadFuzzFixture(t)
	if err := VerifyHybrid(f.leaf, f.ca, anyUsage); err != nil {
		t.Fatal(err)
	}
	if err := f.leaf.MatchesPrivateKey(f.leafKey); err != nil {
		t.Fatal(err)
	}
	if err := f.ca.MatchesPrivateKey(f.caKey); err != nil {
		t.Fatal(err)
	}
	if err := f.leafKey.Public().Verify(fuzzMsg, f.sig, fuzzCtx); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(refPreTBS(t, f.leaf.Cert.RawTBSCertificate), f.leaf.PreTBS) {
		t.Fatal("fixture preTBS mismatch")
	}
}

// FuzzHybridCertificate: arbitrary bytes must never panic, and
// nothing but the two genuine certificates may ever verify.
// Because the primary ML-DSA-87 signature covers the whole TBS
// (alt key, alt algorithm, and the alt signature itself), any
// accepted variant would be a real malleability/forgery bug.
func FuzzHybridCertificate(f *testing.F) {
	fx := loadFuzzFixture(f)
	f.Add(fx.leafDER)
	f.Add(fx.caDER)
	f.Add(fx.leafDER[:len(fx.leafDER)/2])
	f.Add([]byte{0x30, 0x00})
	f.Fuzz(func(t *testing.T, data []byte) {
		hc, err := ParseHybridCertificateDER(data)
		if err != nil {
			return
		}
		// structural invariants of anything that parses
		if hc.Public == nil || hc.Public.validate() != nil || len(hc.AltSignature) == 0 || len(hc.PreTBS) == 0 {
			t.Fatal("parsed hybrid certificate with missing parts")
		}
		pre2, _, removed, err := buildPreTBS(hc.Cert.RawTBSCertificate)
		if err != nil || removed != 1 || !bytes.Equal(pre2, hc.PreTBS) {
			t.Fatalf("preTBS not reproducible: %v removed=%v", err, removed)
		}
		// as a leaf
		if VerifyHybrid(hc, fx.ca, anyUsage) == nil &&
			!bytes.Equal(data, fx.leafDER) && !bytes.Equal(data, fx.caDER) {
			t.Fatalf("a non-genuine certificate verified as leaf: %x", data)
		}
		// as a root
		if hc.Cert.IsCA && VerifyHybrid(fx.leaf, hc, anyUsage) == nil && !bytes.Equal(data, fx.caDER) {
			t.Fatalf("a non-genuine certificate verified as root: %x", data)
		}
	})
}

// refPreTBSStrict is a non-fatal, exact-roundtrip-checked variant of
// refPreTBS for the differential fuzz test: ok is false unless the
// encoding/asn1 view of rawTBS re-encodes to exactly rawTBS.
func refPreTBSStrict(rawTBS []byte) (out []byte, removed int, ok bool) {
	var tbs struct {
		Version, Serial, SigAlg, Issuer, Validity, Subject, SPKI, Exts asn1.RawValue
	}
	rest, err := asn1.Unmarshal(rawTBS, &tbs)
	if err != nil || len(rest) != 0 {
		return nil, 0, false
	}
	if again, err := asn1.Marshal(tbs); err != nil || !bytes.Equal(again, rawTBS) {
		return nil, 0, false
	}
	type tag struct{ class, tag int }
	want := []tag{{2, 0}, {0, 2}, {0, 16}, {0, 16}, {0, 16}, {0, 16}, {0, 16}, {2, 3}}
	for i, rv := range []asn1.RawValue{tbs.Version, tbs.Serial, tbs.SigAlg, tbs.Issuer, tbs.Validity, tbs.Subject, tbs.SPKI, tbs.Exts} {
		if rv.Class != want[i].class || rv.Tag != want[i].tag || !rv.IsCompound && (i != 1) {
			return nil, 0, false
		}
	}
	var exts []pkix.Extension
	rest, err = asn1.Unmarshal(tbs.Exts.Bytes, &exts)
	if err != nil || len(rest) != 0 {
		return nil, 0, false
	}
	type wrap struct {
		Exts []pkix.Extension `asn1:"explicit,tag:3"`
	}
	if again, err := asn1.Marshal(wrap{exts}); err != nil || !bytes.Equal(again, tbs.Exts.FullBytes) {
		return nil, 0, false
	}
	var kept []pkix.Extension
	for _, e := range exts {
		if e.Id.Equal(OIDAltSignatureValue) {
			removed++
		} else {
			kept = append(kept, e)
		}
	}
	if len(kept) == 0 {
		return nil, removed, false
	}
	pre := struct {
		Version, Serial, Issuer, Validity, Subject, SPKI asn1.RawValue
		Exts                                             []pkix.Extension `asn1:"explicit,tag:3"`
	}{tbs.Version, tbs.Serial, tbs.Issuer, tbs.Validity, tbs.Subject, tbs.SPKI, kept}
	out, err = asn1.Marshal(pre)
	if err != nil {
		return nil, 0, false
	}
	return out, removed, true
}

// FuzzBuildPreTBS: the cryptobyte TBS walker must never panic,
// must emit a single well-formed DER SEQUENCE, and must agree
// byte-for-byte with an independent encoding/asn1 implementation
// whenever the latter understands the input exactly.
func FuzzBuildPreTBS(f *testing.F) {
	fx := loadFuzzFixture(f)
	f.Add(fx.leaf.Cert.RawTBSCertificate)
	f.Add(fx.ca.Cert.RawTBSCertificate)
	f.Add(fx.leaf.PreTBS)
	f.Add([]byte{0x30, 0x00})
	f.Fuzz(func(t *testing.T, raw []byte) {
		out, oids, removed, err := buildPreTBS(raw)
		ref, refRemoved, refOK := refPreTBSStrict(raw)
		if err != nil {
			if refOK {
				// whatever the exact-roundtrip reference understands
				// is a v3 TBSCertificate we must handle too.
				t.Fatalf("buildPreTBS rejected input the reference accepts: %v", err)
			}
			return
		}
		if removed > len(oids) {
			t.Fatal("removed more extensions than exist")
		}
		in := cryptobyte.String(out)
		var seq cryptobyte.String
		if !in.ReadASN1(&seq, cbasn1.SEQUENCE) || !in.Empty() {
			t.Fatal("preTBS is not a single DER SEQUENCE")
		}
		if len(out) >= len(raw) {
			t.Fatalf("preTBS (%v) not shorter than TBS (%v)", len(out), len(raw))
		}
		again, _, _, err := buildPreTBS(raw)
		if err != nil || !bytes.Equal(again, out) {
			t.Fatal("buildPreTBS not deterministic")
		}
		if refOK {
			if !bytes.Equal(ref, out) || refRemoved != removed {
				t.Fatalf("differential mismatch with encoding/asn1 reference:\n ours %x\n ref  %x", out, ref)
			}
		}
	})
}

// FuzzHybridPrivateKeyPEM: never panic; anything accepted must
// round-trip exactly through Marshal/Parse and be a valid key.
func FuzzHybridPrivateKeyPEM(f *testing.F) {
	fx := loadFuzzFixture(f)
	good, _ := MarshalHybridPrivateKeyPEM(fx.leafKey)
	f.Add(good)
	f.Add(append([]byte("\n"), good...))
	f.Add(good[:len(good)/2])
	f.Add([]byte("-----BEGIN PRIVATE KEY-----\n-----END PRIVATE KEY-----\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		k, err := ParseHybridPrivateKeyPEM(data)
		if err != nil {
			return
		}
		if err := k.validate(); err != nil {
			t.Fatalf("accepted an invalid key: %v", err)
		}
		m, err := MarshalHybridPrivateKeyPEM(k)
		if err != nil {
			t.Fatal(err)
		}
		k2, err := ParseHybridPrivateKeyPEM(m)
		if err != nil {
			t.Fatal(err)
		}
		if !keysEqual(k, k2) {
			t.Fatal("roundtrip changed the key")
		}
		m2, _ := MarshalHybridPrivateKeyPEM(k2)
		if !bytes.Equal(m, m2) {
			t.Fatal("marshal not canonical")
		}
		// the public half must be consistent with the private half
		if !k.Public().MLDSA87.Equal(k.MLDSA87.PublicKey()) {
			t.Fatal("inconsistent ML-DSA public key")
		}
	})
}

// FuzzHybridSignature: never panic; a signature may only verify
// for the one message and context that was actually signed.
func FuzzHybridSignature(f *testing.F) {
	fx := loadFuzzFixture(f)
	f.Add(fuzzMsg, fuzzCtx, fx.sig)
	f.Add(fuzzMsg, fuzzCtx, fx.sig[:len(fx.sig)-1])
	f.Add([]byte{}, "", []byte{0x30, 0x00})
	pub := fx.leafKey.Public()
	f.Fuzz(func(t *testing.T, msg []byte, ctx string, sig []byte) {
		if pub.Verify(msg, sig, ctx) == nil {
			if !bytes.Equal(msg, fuzzMsg) || ctx != fuzzCtx {
				t.Fatalf("signature verified for an unsigned message/context: msg=%x ctx=%q", msg, ctx)
			}
		}
	})
}

// FuzzCreateHybridCertificate: for arbitrary certificate contents,
// creation either fails cleanly or yields a certificate that
// verifies, whose preTBS matches the independent reference, whose
// fields round-trip, and in which any single bit flip is rejected.
func FuzzCreateHybridCertificate(f *testing.F) {
	fx := loadFuzzFixture(f)
	f.Add([]byte{2}, "leaf", "a@b.c", "localhost", int64(0), int64(3600), uint32(0), uint8(1))
	f.Add([]byte{0x7f, 0xff, 0xff}, "", "", "", int64(1e9), int64(1), uint32(12345), uint8(0x80))
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}, "x\x00y", "üñí@code", "*.example.com", int64(-5), int64(1<<40), uint32(999999), uint8(0x10))
	f.Fuzz(func(t *testing.T, serial []byte, cn, email, dns string, startOff, validity int64, flipAt uint32, flipBit uint8) {
		caStart := fx.ca.Cert.NotBefore
		if startOff < 0 {
			startOff = -startOff
		}
		startOff %= 200 * 365 * 24 * 3600 // up to 200 years after the CA's start
		if validity < 1 {
			validity = 1
		}
		validity %= 200 * 365 * 24 * 3600
		if validity < 1 {
			validity = 1
		}
		notBefore := caStart.Add(time.Duration(startOff) * time.Second)
		notAfter := notBefore.Add(time.Duration(validity) * time.Second)

		tmpl := &x509.Certificate{
			SerialNumber: new(big.Int).SetBytes(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    notBefore,
			NotAfter:     notAfter,
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		}
		if email != "" {
			tmpl.EmailAddresses = []string{email}
		}
		if dns != "" {
			tmpl.DNSNames = []string{dns}
		}
		der, err := CreateHybridCertificate(tmpl, fx.ca.Cert, fx.leafKey.Public(), fx.caKey)
		if err != nil {
			return // e.g. invalid serial or SAN strings; rejected cleanly.
		}
		hc, err := ParseHybridCertificateDER(der)
		if err != nil {
			t.Fatalf("created certificate does not parse: %v", err)
		}
		opts := x509.VerifyOptions{
			KeyUsages:   anyUsage.KeyUsages,
			CurrentTime: notBefore.Add(time.Duration(validity/2) * time.Second),
		}
		if err := VerifyHybrid(hc, fx.ca, opts); err != nil {
			// name constraints etc. are not in play; only a broken
			// SAN that x509 accepted at creation could make it fail.
			if hc.Cert.Subject.CommonName != cn {
				t.Fatalf("CN did not round-trip")
			}
			if _, perr := hc.Cert.Verify(x509.VerifyOptions{Roots: poolOf(fx.ca.Cert), KeyUsages: opts.KeyUsages, CurrentTime: opts.CurrentTime}); perr == nil {
				t.Fatalf("primary chain ok but hybrid verify failed: %v", err)
			}
			return
		}
		if hc.Cert.Subject.CommonName != cn || hc.Cert.SerialNumber.Cmp(tmpl.SerialNumber) != 0 {
			t.Fatal("fields did not round-trip")
		}
		if !bytes.Equal(refPreTBS(t, hc.Cert.RawTBSCertificate), hc.PreTBS) {
			t.Fatal("preTBS differs from independent reference")
		}
		if flipBit == 0 {
			flipBit = 1
		}
		m := append([]byte(nil), der...)
		m[int(flipAt)%len(m)] ^= flipBit
		if hc2, err := ParseHybridCertificateDER(m); err == nil {
			if VerifyHybrid(hc2, fx.ca, opts) == nil {
				t.Fatalf("bit flip at %v (%#x) accepted", int(flipAt)%len(m), flipBit)
			}
		}
	})
}
