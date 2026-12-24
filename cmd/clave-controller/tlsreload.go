package main

import (
	"crypto/tls"
	"os"
	"sync"
	"time"
)

// certReloader dynamically reloads TLS server keypairs whenever cert-manager rotates Secret files on disk.
type certReloader struct {
	certPath string
	keyPath  string

	mu       sync.Mutex
	cached   *tls.Certificate
	certTime time.Time
	keyTime  time.Time
}

func newCertReloader(certPath, keyPath string) (*certReloader, error) {
	r := &certReloader{certPath: certPath, keyPath: keyPath}
	if _, err := r.GetCertificate(nil); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *certReloader) GetCertificate(_ *tls.ClientHelloInfo) (*tls.Certificate, error) {
	cStat, cErr := os.Stat(r.certPath)
	kStat, kErr := os.Stat(r.keyPath)

	r.mu.Lock()
	defer r.mu.Unlock()

	if cErr == nil && kErr == nil && r.cached != nil &&
		cStat.ModTime().Equal(r.certTime) && kStat.ModTime().Equal(r.keyTime) {
		return r.cached, nil
	}

	pair, err := tls.LoadX509KeyPair(r.certPath, r.keyPath)
	if err != nil {
		if r.cached != nil {
			return r.cached, nil
		}
		return nil, err
	}
	r.cached = &pair
	if cErr == nil {
		r.certTime = cStat.ModTime()
	}
	if kErr == nil {
		r.keyTime = kStat.ModTime()
	}
	return r.cached, nil
}
