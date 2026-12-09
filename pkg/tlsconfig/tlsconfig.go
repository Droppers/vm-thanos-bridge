// Package tlsconfig builds the TLS configuration of the gRPC server (StoreAPI,
// InfoAPI and the other Thanos APIs).
//
// The certificate, key and client CA files are read again on every TLS
// handshake and parsed only when their content changed, so certificates
// rotated on disk (e.g. a Kubernetes Secret updated by cert-manager) are used
// for new connections without a restart. If changed files cannot be loaded
// (for example while a rotation has written the certificate but not yet the
// key), the previous certificate or CA stays in use until they can.
package tlsconfig

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"sync"
)

// ServerOptions configures TLS for a server.
type ServerOptions struct {
	CertFile string // server certificate (PEM, may include intermediates)
	KeyFile  string // its private key (PEM)
	// ClientCAFile enables mutual TLS: clients must present a certificate
	// signed by one of these CAs (PEM).
	ClientCAFile string
	// MinVersion is the oldest TLS version accepted: "1.0", "1.1", "1.2" or
	// "1.3" (default, like Thanos).
	MinVersion string
}

// Enabled reports whether any TLS option is set.
func (o ServerOptions) Enabled() bool {
	return o.CertFile != "" || o.KeyFile != "" || o.ClientCAFile != ""
}

var versions = map[string]uint16{
	"1.0": tls.VersionTLS10,
	"1.1": tls.VersionTLS11,
	"1.2": tls.VersionTLS12,
	"1.3": tls.VersionTLS13,
}

// Server returns the server TLS configuration, or nil if no TLS option is set.
// It fails if the files cannot be loaded now, so mistakes show up at start-up.
func Server(o ServerOptions) (*tls.Config, error) {
	if !o.Enabled() {
		return nil, nil
	}
	if o.CertFile == "" || o.KeyFile == "" {
		return nil, errors.New("TLS needs both a certificate and a key file (a client CA alone is not enough)")
	}
	minVersion := uint16(tls.VersionTLS13)
	if o.MinVersion != "" {
		v, ok := versions[o.MinVersion]
		if !ok {
			return nil, fmt.Errorf("unknown TLS version %q, want 1.0, 1.1, 1.2 or 1.3", o.MinVersion)
		}
		minVersion = v
	}

	r := &reloader{certFile: o.CertFile, keyFile: o.KeyFile, caFile: o.ClientCAFile}
	if _, err := r.certificate(); err != nil {
		return nil, err
	}
	base := &tls.Config{
		MinVersion:     minVersion,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return r.certificate() },
		// gRPC requires HTTP/2 to be negotiated with ALPN. grpc-go adds "h2" to
		// the configuration it is given, but not to the one returned by
		// GetConfigForClient below, so it is set here.
		NextProtos: []string{"h2"},
	}
	if o.ClientCAFile == "" {
		return base, nil
	}
	pool, err := r.clientCAs()
	if err != nil {
		return nil, err
	}
	base.ClientAuth = tls.RequireAndVerifyClientCert
	base.ClientCAs = pool
	cfg := base.Clone()
	cfg.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		pool, err := r.clientCAs()
		if err != nil {
			return nil, err
		}
		c := base.Clone()
		c.ClientCAs = pool
		return c, nil
	}
	return cfg, nil
}

// reloader caches the parsed certificate and CA pool together with the file
// contents they were parsed from.
type reloader struct {
	certFile, keyFile, caFile string

	mu              sync.Mutex
	certPEM, keyPEM []byte
	cert            *tls.Certificate
	caPEM           []byte
	pool            *x509.CertPool
}

func (r *reloader) certificate() (*tls.Certificate, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	certPEM, err1 := os.ReadFile(r.certFile)
	keyPEM, err2 := os.ReadFile(r.keyFile)
	if err := errors.Join(err1, err2); err != nil {
		if r.cert != nil {
			return r.cert, nil
		}
		return nil, fmt.Errorf("read TLS certificate: %w", err)
	}
	if r.cert != nil && bytes.Equal(certPEM, r.certPEM) && bytes.Equal(keyPEM, r.keyPEM) {
		return r.cert, nil
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		if r.cert != nil {
			return r.cert, nil // e.g. halfway through a rotation: try again on the next handshake
		}
		return nil, fmt.Errorf("load TLS certificate %s and key %s: %w", r.certFile, r.keyFile, err)
	}
	r.cert, r.certPEM, r.keyPEM = &cert, certPEM, keyPEM
	return r.cert, nil
}

func (r *reloader) clientCAs() (*x509.CertPool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	caPEM, err := os.ReadFile(r.caFile)
	if err != nil {
		if r.pool != nil {
			return r.pool, nil
		}
		return nil, fmt.Errorf("read TLS client CA: %w", err)
	}
	if r.pool != nil && bytes.Equal(caPEM, r.caPEM) {
		return r.pool, nil
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		if r.pool != nil {
			return r.pool, nil
		}
		return nil, fmt.Errorf("no PEM certificates in TLS client CA file %s", r.caFile)
	}
	r.pool, r.caPEM = pool, caPEM
	return r.pool, nil
}
