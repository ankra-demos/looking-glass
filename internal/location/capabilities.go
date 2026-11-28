package location

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	backendv1 "go.datum.net/looking-glass/api/lookingglass/backend/v1"
	"go.datum.net/looking-glass/internal/config"
)

// capabilitiesTimeout bounds one GetCapabilities call. The backend answers
// from a cache, so a slow answer means an unreachable cell.
const capabilitiesTimeout = 5 * time.Second

// ErrNoBackend means no backend is configured for a cell.
var ErrNoBackend = errors.New("no backend is configured for the cell")

// CapabilitiesSource reads a cell's backend capabilities.
type CapabilitiesSource interface {
	// Capabilities returns the cell's capabilities. It wraps ErrNoBackend
	// when the source cannot reach that cell at all.
	Capabilities(ctx context.Context, cell string) (*backendv1.GetCapabilitiesResponse, error)
}

// GRPCSource calls each cell's backend over gRPC, with mutual TLS unless the
// backend is on a loopback address.
type GRPCSource struct {
	clients map[string]backendv1.DiagnosticServiceClient
	conns   []*grpc.ClientConn
}

// NewGRPCSource builds a client per configured cell. It connects lazily, so
// an unreachable backend fails its calls rather than startup.
func NewGRPCSource(backends map[string]config.BackendEndpoint) (*GRPCSource, error) {
	s := &GRPCSource{clients: map[string]backendv1.DiagnosticServiceClient{}}
	for cell, b := range backends {
		creds := insecure.NewCredentials()
		if b.TLS != nil {
			var err error
			if creds, err = clientTLS(b); err != nil {
				_ = s.Close()
				return nil, fmt.Errorf("cell %q: %w", cell, err)
			}
		}
		// Retries are off, as for the gateway: the controller retries on its
		// own schedule.
		conn, err := grpc.NewClient(b.Address, grpc.WithTransportCredentials(creds), grpc.WithDisableRetry())
		if err != nil {
			_ = s.Close()
			return nil, fmt.Errorf("cell %q: creating backend client: %w", cell, err)
		}
		s.conns = append(s.conns, conn)
		s.clients[cell] = backendv1.NewDiagnosticServiceClient(conn)
	}
	return s, nil
}

// Capabilities implements CapabilitiesSource.
func (s *GRPCSource) Capabilities(ctx context.Context, cell string) (*backendv1.GetCapabilitiesResponse, error) {
	c, ok := s.clients[cell]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrNoBackend, cell)
	}
	ctx, cancel := context.WithTimeout(ctx, capabilitiesTimeout)
	defer cancel()
	return c.GetCapabilities(ctx, &backendv1.GetCapabilitiesRequest{ApiMajor: backendv1.APIMajor, Cell: cell})
}

// Close closes every connection.
func (s *GRPCSource) Close() error {
	var errs []error
	for _, c := range s.conns {
		errs = append(errs, c.Close())
	}
	return errors.Join(errs...)
}

// Start implements manager.Runnable, so the manager closes the connections
// when it stops.
func (s *GRPCSource) Start(ctx context.Context) error {
	<-ctx.Done()
	return s.Close()
}

// clientTLS builds mutual TLS credentials. The client certificate is read
// from disk on every handshake, so a rotated certificate takes effect on the
// next connection; the CA is read once, so a new CA takes a restart.
func clientTLS(b config.BackendEndpoint) (credentials.TransportCredentials, error) {
	certFile, keyFile := b.TLS.CertFile, b.TLS.KeyFile
	if _, err := tls.LoadX509KeyPair(certFile, keyFile); err != nil {
		return nil, fmt.Errorf("loading tls.certFile and tls.keyFile: %w", err)
	}
	pem, err := os.ReadFile(b.TLS.CAFile)
	if err != nil {
		return nil, fmt.Errorf("reading tls.caFile: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errors.New("tls.caFile holds no PEM certificate")
	}
	serverName := b.TLS.ServerName
	if serverName == "" {
		if serverName, _, err = net.SplitHostPort(b.Address); err != nil {
			return nil, fmt.Errorf("address must be host:port: %w", err)
		}
	}
	// The backend accepts TLS 1.3 only.
	return credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS13,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, err := tls.LoadX509KeyPair(certFile, keyFile)
			if err != nil {
				return nil, fmt.Errorf("loading client certificate: %w", err)
			}
			return &cert, nil
		},
		RootCAs:    pool,
		ServerName: serverName,
	}), nil
}

// StaticSource serves fixed responses, for tests and development.
type StaticSource struct {
	mu        sync.Mutex
	responses map[string]*backendv1.GetCapabilitiesResponse
	errs      map[string]error
}

// Set makes cell answer with resp.
func (s *StaticSource) Set(cell string, resp *backendv1.GetCapabilitiesResponse) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.responses == nil {
		s.responses, s.errs = map[string]*backendv1.GetCapabilitiesResponse{}, map[string]error{}
	}
	s.responses[cell] = resp
	delete(s.errs, cell)
}

// Fail makes cell answer with err.
func (s *StaticSource) Fail(cell string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.responses == nil {
		s.responses, s.errs = map[string]*backendv1.GetCapabilitiesResponse{}, map[string]error{}
	}
	s.errs[cell] = err
	delete(s.responses, cell)
}

// Capabilities implements CapabilitiesSource.
func (s *StaticSource) Capabilities(_ context.Context, cell string) (*backendv1.GetCapabilitiesResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err, ok := s.errs[cell]; ok {
		return nil, err
	}
	resp, ok := s.responses[cell]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrNoBackend, cell)
	}
	return resp, nil
}
