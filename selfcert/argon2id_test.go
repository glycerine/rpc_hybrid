package selfcert

import (
	"sync"
	"testing"
)

// Concurrent encryptions that share the (default) parameters must
// each produce a key file that decrypts: the salt and nonce written
// into each PEM header must be the ones that were actually used.
func TestEncryptPrivateKeyConcurrentDefaultParams(t *testing.T) {
	f := getFixture(t)
	plain, err := MarshalHybridPrivateKeyPEM(f.leafKey)
	if err != nil {
		t.Fatal(err)
	}
	pw := []byte("concurrent pass phrase")

	const n = 3
	var wg sync.WaitGroup
	encs := make([][]byte, n)
	errs := make([]error, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// nil => the shared, hardened DefaultEncryptionParameters.
			encs[i], errs[i] = encryptPrivateKey(plain, pw, nil)
		}()
	}
	wg.Wait()
	for i := range n {
		if errs[i] != nil {
			t.Fatal(errs[i])
		}
		k, _, err := decryptPrivateKey(encs[i], pw)
		if err != nil {
			t.Fatalf("encryption %v does not decrypt: %v", i, err)
		}
		if !keysEqual(k, f.leafKey) {
			t.Fatalf("encryption %v decrypted to the wrong key", i)
		}
	}
}
