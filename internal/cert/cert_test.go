// cert_test.go — Tests for CA bundle generation.
package cert

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// makeTestCA generates a self-signed CA certificate for testing.
func makeTestCA(t *testing.T) *x509.Certificate {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test-ca"},
		NotBefore:    time.Now(),
		NotAfter:     time.Now().Add(time.Hour),
		IsCA:         true,
		KeyUsage:     x509.KeyUsageCertSign,
	}

	derBytes, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}

	cert, err := x509.ParseCertificate(derBytes)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}

	return cert
}

func TestFindSystemCertBundle(t *testing.T) {
	t.Parallel()

	path, err := FindSystemCertBundle()
	assert.NoError(t, err)
	assert.NotEmpty(t, path)

	// The file should exist and be readable.
	info, err := os.Stat(path)
	assert.NoError(t, err)
	assert.False(t, info.IsDir())
}

func TestFindSystemCertBundleRespectsEnv(t *testing.T) {
	// Cannot use t.Parallel() — t.Setenv modifies process state.

	// Create a temporary file to act as a cert bundle.
	dir := t.TempDir()
	fakeCert := filepath.Join(dir, "fake-certs.pem")
	assert.NoError(t, os.WriteFile(fakeCert, []byte("fake"), 0600))

	t.Setenv("SSL_CERT_FILE", fakeCert)

	path, err := FindSystemCertBundle()
	assert.NoError(t, err)
	assert.Equal(t, fakeCert, path)
}

func TestWriteCombinedPEM(t *testing.T) {
	t.Parallel()

	ca := makeTestCA(t)
	dir := t.TempDir()

	path, err := WriteCombinedPEM(ca, dir)
	assert.NoError(t, err)
	assert.Equal(t, filepath.Join(dir, "combined-ca.pem"), path)

	// The combined PEM should contain the system certs plus our CA.
	data, err := os.ReadFile(path)
	assert.NoError(t, err)
	assert.Contains(t, string(data), "BEGIN CERTIFICATE")

	// It should be larger than just the CA cert alone (because it
	// includes the system bundle).
	assert.Greater(t, len(data), 500, "combined PEM should include system certs")
}
