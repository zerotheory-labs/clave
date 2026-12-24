package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeSelfSignedCert(t *testing.T, certPath, keyPath, cn string, modTime time.Time) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(certPath, modTime, modTime)
	_ = os.Chtimes(keyPath, modTime, modTime)
}

func TestCertReloaderHotReloadsRotatedKeypair(t *testing.T) {
	dir := t.TempDir()
	certFile := filepath.Join(dir, "tls.crt")
	keyFile := filepath.Join(dir, "tls.key")

	t0 := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	writeSelfSignedCert(t, certFile, keyFile, "clave-v1.svc", t0)

	reloader, err := newCertReloader(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	c1, err := reloader.GetCertificate(nil)
	if err != nil {
		t.Fatal(err)
	}
	leaf1, err := x509.ParseCertificate(c1.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if leaf1.Subject.CommonName != "clave-v1.svc" {
		t.Fatalf("unexpected initial CN: %s", leaf1.Subject.CommonName)
	}

	t1 := t0.Add(5 * time.Minute)
	writeSelfSignedCert(t, certFile, keyFile, "clave-v2-rotated.svc", t1)

	c2, err := reloader.GetCertificate(nil)
	if err != nil {
		t.Fatal(err)
	}
	leaf2, err := x509.ParseCertificate(c2.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if leaf2.Subject.CommonName != "clave-v2-rotated.svc" {
		t.Fatalf("expected hot-reloaded CN clave-v2-rotated.svc, got %s", leaf2.Subject.CommonName)
	}
}
