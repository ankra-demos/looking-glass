package location

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	backendv1 "go.datum.net/looking-glass/api/lookingglass/backend/v1"
	"go.datum.net/looking-glass/internal/config"
	"go.datum.net/looking-glass/internal/fakebackend"
)

func serveFake(t *testing.T, opts ...grpc.ServerOption) string {
	t.Helper()
	fake, err := fakebackend.New(fakebackend.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(opts...)
	fake.Register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

func TestGRPCSourceLoopback(t *testing.T) {
	addr := serveFake(t)
	cell := fakebackend.DefaultOptions().Cell
	src, err := NewGRPCSource(map[string]config.BackendEndpoint{cell: {Address: addr}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = src.Close() })

	caps, err := src.Capabilities(t.Context(), cell)
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
	if caps.GetCell() != cell || caps.GetApiMajor() != backendv1.APIMajor || !caps.GetEnabled() {
		t.Errorf("capabilities = %v", caps)
	}

	if _, err := src.Capabilities(t.Context(), "cell-unknown"); !errors.Is(err, ErrNoBackend) {
		t.Errorf("unknown cell: err = %v, want ErrNoBackend", err)
	}
}

// TestGRPCSourceMutualTLS checks the client presents its certificate and
// verifies the backend's against the configured CA, as the backend requires.
func TestGRPCSourceMutualTLS(t *testing.T) {
	dir := t.TempDir()
	ca, caKey := newCA(t)
	writePEM(t, filepath.Join(dir, "ca.pem"), "CERTIFICATE", ca.Raw)
	serverCert := issue(t, ca, caKey, "backend.example.com", x509.ExtKeyUsageServerAuth)
	clientCert := issue(t, ca, caKey, "control-plane", x509.ExtKeyUsageClientAuth)
	writePEM(t, filepath.Join(dir, "tls.crt"), "CERTIFICATE", clientCert.Certificate[0])
	keyDER, err := x509.MarshalPKCS8PrivateKey(clientCert.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	writePEM(t, filepath.Join(dir, "tls.key"), "PRIVATE KEY", keyDER)

	pool := x509.NewCertPool()
	pool.AddCert(ca)
	addr := serveFake(t, grpc.Creds(credentials.NewTLS(&tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
	})))

	cell := fakebackend.DefaultOptions().Cell
	endpoint := config.BackendEndpoint{Address: addr, TLS: &config.ClientTLSConfig{
		CAFile:     filepath.Join(dir, "ca.pem"),
		CertFile:   filepath.Join(dir, "tls.crt"),
		KeyFile:    filepath.Join(dir, "tls.key"),
		ServerName: "backend.example.com",
	}}
	src, err := NewGRPCSource(map[string]config.BackendEndpoint{cell: endpoint})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = src.Close() })
	if _, err := src.Capabilities(t.Context(), cell); err != nil {
		t.Fatalf("Capabilities over mutual TLS: %v", err)
	}

	// The wrong server name fails verification.
	endpoint.TLS.ServerName = "other.example.com"
	bad, err := NewGRPCSource(map[string]config.BackendEndpoint{cell: endpoint})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bad.Close() })
	if _, err := bad.Capabilities(t.Context(), cell); err == nil {
		t.Fatal("Capabilities succeeded with a server name the certificate does not cover")
	}
}

func TestNewGRPCSourceRejectsMissingFiles(t *testing.T) {
	_, err := NewGRPCSource(map[string]config.BackendEndpoint{"cell-a": {
		Address: "backend.example.com:9090",
		TLS:     &config.ClientTLSConfig{CAFile: "/nonexistent/ca.pem", CertFile: "/nonexistent/tls.crt", KeyFile: "/nonexistent/tls.key"},
	}})
	if err == nil {
		t.Fatal("NewGRPCSource accepted missing TLS files")
	}
}

func newCA(t *testing.T) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, key
}

func issue(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, name string, usage x509.ExtKeyUsage) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name},
		DNSNames:     []string{name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{usage},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func writePEM(t *testing.T, path, typ string, der []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
}
