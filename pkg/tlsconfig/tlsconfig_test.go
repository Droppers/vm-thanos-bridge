package tlsconfig

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type ca struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newCA(t *testing.T, name string) *ca {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	return &ca{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// issue returns a PEM certificate and key signed by the CA.
func (c *ca) issue(t *testing.T, cn string, usage x509.ExtKeyUsage) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, _ := rand.Int(rand.Reader, big.NewInt(1<<62))
	tmpl := &x509.Certificate{
		SerialNumber: serial, Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage},
		DNSNames: []string{"localhost"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, c.cert, &key.PublicKey, c.key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

func write(t *testing.T, path string, b []byte) {
	t.Helper()
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// serve starts a gRPC health server with the given TLS configuration.
func serve(t *testing.T, cfg *tls.Config) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(cfg)))
	healthpb.RegisterHealthServer(srv, health.NewServer())
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// check makes one health call with the given client credentials.
func check(t *testing.T, addr string, creds credentials.TransportCredentials) error {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	return err
}

func clientTLS(t *testing.T, root *ca, certPEM, keyPEM []byte) credentials.TransportCredentials {
	t.Helper()
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(root.pem)
	cfg := &tls.Config{RootCAs: pool, ServerName: "localhost"}
	if certPEM != nil {
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return credentials.NewTLS(cfg)
}

func TestServerTLS(t *testing.T) {
	dir := t.TempDir()
	root := newCA(t, "root")
	certPEM, keyPEM := root.issue(t, "bridge", x509.ExtKeyUsageServerAuth)
	write(t, filepath.Join(dir, "tls.crt"), certPEM)
	write(t, filepath.Join(dir, "tls.key"), keyPEM)

	cfg, err := Server(ServerOptions{CertFile: filepath.Join(dir, "tls.crt"), KeyFile: filepath.Join(dir, "tls.key")})
	if err != nil {
		t.Fatal(err)
	}
	addr := serve(t, cfg)
	if err := check(t, addr, clientTLS(t, root, nil, nil)); err != nil {
		t.Fatalf("TLS client: %v", err)
	}
	if err := check(t, addr, insecure.NewCredentials()); err == nil {
		t.Fatal("a plaintext client must be rejected")
	}
	other := newCA(t, "other")
	if err := check(t, addr, clientTLS(t, other, nil, nil)); err == nil {
		t.Fatal("a client that doesn't trust the server's CA must fail")
	}
}

func TestServerMutualTLS(t *testing.T) {
	dir := t.TempDir()
	root := newCA(t, "root")
	certPEM, keyPEM := root.issue(t, "bridge", x509.ExtKeyUsageServerAuth)
	write(t, filepath.Join(dir, "tls.crt"), certPEM)
	write(t, filepath.Join(dir, "tls.key"), keyPEM)
	clients := newCA(t, "clients")
	write(t, filepath.Join(dir, "ca.crt"), clients.pem)

	cfg, err := Server(ServerOptions{CertFile: filepath.Join(dir, "tls.crt"), KeyFile: filepath.Join(dir, "tls.key"),
		ClientCAFile: filepath.Join(dir, "ca.crt")})
	if err != nil {
		t.Fatal(err)
	}
	addr := serve(t, cfg)

	querierCert, querierKey := clients.issue(t, "thanos-query", x509.ExtKeyUsageClientAuth)
	if err := check(t, addr, clientTLS(t, root, querierCert, querierKey)); err != nil {
		t.Fatalf("client with a certificate from the client CA: %v", err)
	}
	if err := check(t, addr, clientTLS(t, root, nil, nil)); err == nil {
		t.Fatal("a client without a certificate must be rejected")
	}
	strangerCert, strangerKey := newCA(t, "stranger").issue(t, "x", x509.ExtKeyUsageClientAuth)
	if err := check(t, addr, clientTLS(t, root, strangerCert, strangerKey)); err == nil {
		t.Fatal("a client certificate from another CA must be rejected")
	}

	// Rotate the client CA: the new one applies to new connections, without a restart.
	rotated := newCA(t, "clients-2")
	write(t, filepath.Join(dir, "ca.crt"), rotated.pem)
	newCert, newKey := rotated.issue(t, "thanos-query", x509.ExtKeyUsageClientAuth)
	if err := check(t, addr, clientTLS(t, root, newCert, newKey)); err != nil {
		t.Fatalf("client certificate from the rotated CA: %v", err)
	}
	if err := check(t, addr, clientTLS(t, root, querierCert, querierKey)); err == nil {
		t.Fatal("a certificate from the replaced CA must be rejected after the rotation")
	}
}

func TestCertificateRotation(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	root := newCA(t, "root")
	c1, k1 := root.issue(t, "first", x509.ExtKeyUsageServerAuth)
	write(t, certFile, c1)
	write(t, keyFile, k1)
	cfg, err := Server(ServerOptions{CertFile: certFile, KeyFile: keyFile})
	if err != nil {
		t.Fatal(err)
	}
	served := func() string {
		t.Helper()
		cert, err := cfg.GetCertificate(&tls.ClientHelloInfo{})
		if err != nil {
			t.Fatal(err)
		}
		leaf, err := x509.ParseCertificate(cert.Certificate[0])
		if err != nil {
			t.Fatal(err)
		}
		return leaf.Subject.CommonName
	}
	if got := served(); got != "first" {
		t.Fatalf("serving %q", got)
	}

	// Halfway through a rotation (new certificate, old key) the old pair stays in use.
	c2, k2 := root.issue(t, "second", x509.ExtKeyUsageServerAuth)
	write(t, certFile, c2)
	if got := served(); got != "first" {
		t.Fatalf("mismatched certificate and key must not be used, serving %q", got)
	}
	write(t, keyFile, k2)
	if got := served(); got != "second" {
		t.Fatalf("rotated certificate not picked up, serving %q", got)
	}
	// Files removed (e.g. during a Secret update): keep serving the last good pair.
	_ = os.Remove(certFile)
	if got := served(); got != "second" {
		t.Fatalf("serving %q", got)
	}
}

func TestServerOptions(t *testing.T) {
	dir := t.TempDir()
	root := newCA(t, "root")
	certPEM, keyPEM := root.issue(t, "bridge", x509.ExtKeyUsageServerAuth)
	cert, key := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	write(t, cert, certPEM)
	write(t, key, keyPEM)

	if cfg, err := Server(ServerOptions{}); cfg != nil || err != nil {
		t.Fatalf("no options must mean no TLS: %v %v", cfg, err)
	}
	for name, o := range map[string]ServerOptions{
		"cert without key":     {CertFile: cert},
		"key without cert":     {KeyFile: key},
		"client CA only":       {ClientCAFile: cert},
		"unknown version":      {CertFile: cert, KeyFile: key, MinVersion: "1.4"},
		"missing file":         {CertFile: cert, KeyFile: filepath.Join(dir, "missing")},
		"key of another cert":  {CertFile: cert, KeyFile: writeOtherKey(t, dir, root)},
		"CA file without PEMs": {CertFile: cert, KeyFile: key, ClientCAFile: writeFile(t, dir, "empty.crt", []byte("nothing"))},
	} {
		if _, err := Server(o); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}

	cfg, err := Server(ServerOptions{CertFile: cert, KeyFile: key})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MinVersion != tls.VersionTLS13 {
		t.Fatalf("default minimum version must be TLS 1.3, got %x", cfg.MinVersion)
	}
	cfg12, err := Server(ServerOptions{CertFile: cert, KeyFile: key, MinVersion: "1.2"})
	if err != nil || cfg12.MinVersion != tls.VersionTLS12 {
		t.Fatalf("min version 1.2: %v %v", cfg12, err)
	}

	// A TLS 1.2 client is refused by the default configuration.
	addr := serve(t, cfg)
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(root.pem)
	old := credentials.NewTLS(&tls.Config{RootCAs: pool, ServerName: "localhost", MaxVersion: tls.VersionTLS12})
	if err := check(t, addr, old); err == nil {
		t.Fatal("a TLS 1.2 client must be refused with the default minimum version")
	}
}

func writeFile(t *testing.T, dir, name string, b []byte) string {
	t.Helper()
	p := filepath.Join(dir, name)
	write(t, p, b)
	return p
}

func writeOtherKey(t *testing.T, dir string, root *ca) string {
	t.Helper()
	_, k := root.issue(t, "other", x509.ExtKeyUsageServerAuth)
	return writeFile(t, dir, "other.key", k)
}
