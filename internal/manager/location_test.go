package manager

import (
	"net"
	"testing"
	"time"

	milov1alpha1 "go.miloapis.com/locations/api/v1alpha1"
	"google.golang.org/grpc"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lgv1alpha "go.datum.net/looking-glass/api/v1alpha"
	"go.datum.net/looking-glass/internal/config"
	"go.datum.net/looking-glass/internal/fakebackend"
)

// TestManagerFillsLocationsAndAdmitsSessions runs the real manager wiring
// with the static location provider and a fake backend reached over gRPC.
// The location controller must write an available location that admission
// accepts; with no writer, admission refuses every session.
func TestManagerFillsLocationsAndAdmitsSessions(t *testing.T) {
	addr := serveFakeBackend(t, "cell-1", testLoc)
	e := startAdmissionEnvWith(t, func(cfg *config.Manager) {
		cfg.Placement.Static = map[string]string{testLoc: "cell-1"}
		cfg.Locations = config.LocationsConfig{
			Provider: config.LocationProviderStatic,
			Static:   []config.StaticLocation{{Name: testLoc, DisplayName: "Example City"}},
			Backends: map[string]config.BackendEndpoint{"cell-1": {Address: addr}},
		}
	})

	loc := waitForAvailable(t, e.admin)
	if loc.Status.DisplayName != "Example City" {
		t.Errorf("displayName = %q, want Example City", loc.Status.DisplayName)
	}

	if err := e.as(t, prober, "project-a").Create(t.Context(), newSession(ping(publicV4))); err != nil {
		t.Fatalf("session at a controller-written location refused: %v", err)
	}
}

// TestManagerFillsLocationsFromMilo runs the real manager wiring with the
// default milo provider: a Milo Location created after start reaches the
// controller through its watch and becomes a location admission accepts.
func TestManagerFillsLocationsFromMilo(t *testing.T) {
	addr := serveFakeBackend(t, "cell-1", testLoc)
	e := startAdmissionEnvWith(t, func(cfg *config.Manager) {
		cfg.Placement.Static = map[string]string{testLoc: "cell-1"}
		cfg.Locations.Backends = map[string]config.BackendEndpoint{"cell-1": {Address: addr}}
	})

	milo := &milov1alpha1.Location{
		ObjectMeta: metav1.ObjectMeta{Name: testLoc, Annotations: map[string]string{"kubernetes.io/display-name": "Example City"}},
		Spec: milov1alpha1.LocationSpec{
			LocationClassRef: milov1alpha1.LocationClassReference{Name: "example-class"},
			Topology:         map[string]string{milov1alpha1.TopologyCityCodeKey: "XMP"},
		},
	}
	if err := e.admin.Create(t.Context(), milo); err != nil {
		t.Fatal(err)
	}

	loc := waitForAvailable(t, e.admin)
	if loc.Status.DisplayName != "Example City" || loc.Status.Topology == nil || loc.Status.Topology.CityCode != "XMP" {
		t.Errorf("status = %+v, want the Milo display data", loc.Status)
	}
	if err := e.as(t, prober, "project-a").Create(t.Context(), newSession(ping(publicV4))); err != nil {
		t.Fatalf("session at a Milo location refused: %v", err)
	}
}

// waitForAvailable waits for the test location to be available.
func waitForAvailable(t *testing.T, c client.Client) *lgv1alpha.LookingGlassLocation {
	t.Helper()
	var loc lgv1alpha.LookingGlassLocation
	deadline := time.Now().Add(20 * time.Second)
	for {
		err := c.Get(t.Context(), client.ObjectKey{Name: testLoc}, &loc)
		if err == nil && loc.Status.Available {
			return &loc
		}
		if time.Now().After(deadline) {
			t.Fatalf("location never became available: err=%v status=%+v", err, loc.Status)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// serveFakeBackend serves the fake backend on a loopback port until the test
// ends and returns its address.
func serveFakeBackend(t *testing.T, cell, location string) string {
	t.Helper()
	opts := fakebackend.DefaultOptions()
	opts.Cell, opts.Location = cell, location
	fake, err := fakebackend.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	fake.Register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}
