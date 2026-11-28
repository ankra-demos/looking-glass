package location

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	milov1alpha1 "go.miloapis.com/locations/api/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	backendv1 "go.datum.net/looking-glass/api/lookingglass/backend/v1"
	lookingglassv1alpha "go.datum.net/looking-glass/api/v1alpha"
	"go.datum.net/looking-glass/internal/config"
	"go.datum.net/looking-glass/internal/placement"
	"go.datum.net/looking-glass/internal/testcrds"
)

const testCell = "cell-a"

// k8s talks to envtest's API server, with the Looking Glass and Milo
// locations CRDs installed. It is nil when KUBEBUILDER_ASSETS is unset, and
// the envtest tests skip.
var k8s client.Client

func TestMain(m *testing.M) {
	os.Exit(runTests(m))
}

func runTests(m *testing.M) int {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		return m.Run()
	}
	miloCRDs, err := testcrds.MiloLocations()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases"), miloCRDs},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	if err != nil {
		fmt.Fprintf(os.Stderr, "starting envtest: %v\n", err)
		return 1
	}
	defer func() {
		if err := env.Stop(); err != nil {
			fmt.Fprintf(os.Stderr, "stopping envtest: %v\n", err)
		}
	}()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		clientgoscheme.AddToScheme, lookingglassv1alpha.AddToScheme, milov1alpha1.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			fmt.Fprintf(os.Stderr, "building scheme: %v\n", err)
			return 1
		}
	}
	if k8s, err = client.New(cfg, client.Options{Scheme: scheme}); err != nil {
		fmt.Fprintf(os.Stderr, "building client: %v\n", err)
		return 1
	}
	return m.Run()
}

type harness struct {
	t     *testing.T
	ctx   context.Context
	clock *clocktesting.FakeClock
	caps  *StaticSource
	cells map[string]string
	// placeErr, when set, is what reading the placement source returns.
	placeErr error
	// name is a location name unique to the test, since tests share one API
	// server.
	name string
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	if k8s == nil {
		t.Skip("KUBEBUILDER_ASSETS is unset; run `task test` to provide envtest binaries")
	}
	name := strings.ToLower(strings.NewReplacer("/", "-", "_", "-").Replace(t.Name()))
	if len(name) > 63 {
		name = name[len(name)-63:]
	}
	name = strings.Trim(name, "-")
	h := &harness{
		t:     t,
		ctx:   t.Context(),
		clock: clocktesting.NewFakeClock(time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC)),
		caps:  &StaticSource{},
		cells: map[string]string{name: testCell},
		name:  name,
	}
	h.caps.Set(testCell, h.capabilities(func(*backendv1.GetCapabilitiesResponse) {}))
	t.Cleanup(func() {
		ctx := context.Background()
		_ = k8s.Delete(ctx, &milov1alpha1.Location{ObjectMeta: metav1.ObjectMeta{Name: name}})
		_ = k8s.Delete(ctx, &lookingglassv1alpha.LookingGlassLocation{ObjectMeta: metav1.ObjectMeta{Name: name}})
	})
	return h
}

// capabilities returns a healthy response for the harness's location,
// generated now, after edit adjusts it.
func (h *harness) capabilities(edit func(*backendv1.GetCapabilitiesResponse)) *backendv1.GetCapabilitiesResponse {
	both := []backendv1.AddressFamily{backendv1.AddressFamily_ADDRESS_FAMILY_IPV4, backendv1.AddressFamily_ADDRESS_FAMILY_IPV6}
	resp := &backendv1.GetCapabilitiesResponse{
		Cell:     testCell,
		ApiMajor: backendv1.APIMajor,
		Enabled:  true,
		Locations: []*backendv1.LocationCapabilities{{
			Location:        h.name,
			EligibleRouters: 2,
			Operations: []*backendv1.Operation{
				{Type: backendv1.DiagnosticType_DIAGNOSTIC_TYPE_PING, AddressFamilies: both},
				{Type: backendv1.DiagnosticType_DIAGNOSTIC_TYPE_ROUTE_LOOKUP, AddressFamilies: both[:1]},
			},
		}},
		Limits:      &backendv1.Limits{MaxRouters: 4},
		GeneratedAt: timestamppb.New(h.clock.Now()),
	}
	edit(resp)
	return resp
}

// CellFor implements placement.Placer from the harness's cells, or fails
// with placeErr.
func (h *harness) CellFor(ctx context.Context, location string) (string, error) {
	if h.placeErr != nil {
		return "", h.placeErr
	}
	return placement.StaticPlacer{Cells: h.cells}.CellFor(ctx, location)
}

func (h *harness) milo(annotations map[string]string, topology map[string]string, coords *milov1alpha1.Coordinates) {
	h.t.Helper()
	l := &milov1alpha1.Location{
		ObjectMeta: metav1.ObjectMeta{Name: h.name, Annotations: annotations},
		Spec: milov1alpha1.LocationSpec{
			LocationClassRef: milov1alpha1.LocationClassReference{Name: "example-class"},
			Topology:         topology,
			Coordinates:      coords,
		},
	}
	if err := k8s.Create(h.ctx, l); err != nil {
		h.t.Fatalf("creating Milo location: %v", err)
	}
}

// reconcile runs a fresh Reconciler, as a restarted manager would, with the
// given provider, at the harness clock's time.
func (h *harness) reconcile(p Provider, name string) ctrl.Result {
	h.t.Helper()
	r := &Reconciler{
		Client:       k8s,
		Provider:     p,
		Placer:       h,
		Capabilities: h.caps,
		Clock:        h.clock,
	}
	res, err := r.Reconcile(h.ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: name}})
	if err != nil {
		h.t.Fatalf("Reconcile %q: %v", name, err)
	}
	return res
}

func (h *harness) get(name string) (*lookingglassv1alpha.LookingGlassLocation, bool) {
	h.t.Helper()
	var l lookingglassv1alpha.LookingGlassLocation
	if err := k8s.Get(h.ctx, client.ObjectKey{Name: name}, &l); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false
		}
		h.t.Fatalf("getting LookingGlassLocation: %v", err)
	}
	return &l, true
}

func (h *harness) mustGet() *lookingglassv1alpha.LookingGlassLocation {
	h.t.Helper()
	l, ok := h.get(h.name)
	if !ok {
		h.t.Fatalf("LookingGlassLocation %q does not exist", h.name)
	}
	return l
}

func (h *harness) miloProvider() Provider { return MiloProvider{Reader: k8s} }

// TestMiloLocationVisibleToProject checks that each Milo Location in the
// project control plane gets a LookingGlassLocation with the same name and
// display data, and a location the project cannot see gets none.
func TestMiloLocationVisibleToProject(t *testing.T) {
	h := newHarness(t)
	h.milo(map[string]string{DisplayNameAnnotation: "Example City"},
		map[string]string{milov1alpha1.TopologyCityCodeKey: "XMP", TopologyRegionKey: "example-region", "other": "x"},
		&milov1alpha1.Coordinates{Latitude: "12.5", Longitude: "-45.25"})

	res := h.reconcile(h.miloProvider(), h.name)
	got := h.mustGet()
	st := got.Status
	if got.Labels[ManagedByLabel] != ManagedByValue {
		t.Errorf("labels = %v, want %s=%s", got.Labels, ManagedByLabel, ManagedByValue)
	}
	if st.DisplayName != "Example City" {
		t.Errorf("displayName = %q", st.DisplayName)
	}
	if st.Topology == nil || *st.Topology != (lookingglassv1alpha.LocationTopology{CityCode: "XMP", Region: "example-region"}) {
		t.Errorf("topology = %+v", st.Topology)
	}
	if st.Coordinates == nil || *st.Coordinates != (lookingglassv1alpha.LocationCoordinates{Latitude: "12.5", Longitude: "-45.25"}) {
		t.Errorf("coordinates = %+v", st.Coordinates)
	}
	if !st.Available {
		t.Error("available = false, want true")
	}
	if st.ObservedAt == nil || !st.ObservedAt.Time.Equal(h.clock.Now()) {
		t.Errorf("observedAt = %v, want %v", st.ObservedAt, h.clock.Now())
	}
	if res.RequeueAfter != RefreshInterval {
		t.Errorf("requeueAfter = %v, want %v", res.RequeueAfter, RefreshInterval)
	}
	wantVP := []lookingglassv1alpha.VantagePointCapabilities{{
		Type: lookingglassv1alpha.VantagePointRouter,
		Diagnostics: []lookingglassv1alpha.DiagnosticCapability{
			{Type: lookingglassv1alpha.DiagnosticPing, AddressFamilies: []lookingglassv1alpha.AddressFamily{"IPv4", "IPv6"}},
			{Type: lookingglassv1alpha.DiagnosticRouteLookup, AddressFamilies: []lookingglassv1alpha.AddressFamily{"IPv4"}},
		},
	}}
	if !equality.Semantic.DeepEqual(st.VantagePoints, wantVP) {
		t.Errorf("vantagePoints = %+v, want %+v", st.VantagePoints, wantVP)
	}
	if st.Limits == nil || st.Limits.MaxRouters != 4 || st.Limits.ConnectWindow.Duration != 60*time.Second ||
		st.Limits.ExecutionTimeout.Duration != 90*time.Second {
		t.Errorf("limits = %+v", st.Limits)
	}

	hidden := h.name + "-hidden"
	h.reconcile(h.miloProvider(), hidden)
	if _, ok := h.get(hidden); ok {
		t.Errorf("a location with no Milo Location got a LookingGlassLocation")
	}
}

// TestMiloDisplayNameFallback checks the display name without the annotation.
func TestMiloDisplayNameFallback(t *testing.T) {
	h := newHarness(t)
	h.milo(nil, map[string]string{milov1alpha1.TopologyCityCodeKey: "XMP"}, nil)
	h.reconcile(h.miloProvider(), h.name)
	if got := h.mustGet().Status.DisplayName; got != "XMP" {
		t.Errorf("displayName = %q, want the city code XMP", got)
	}
}

// TestUnavailable checks every rule that makes a location unavailable, and
// that fresh, healthy capabilities make it available again.
func TestUnavailable(t *testing.T) {
	tests := map[string]func(h *harness){
		"service disabled": func(h *harness) {
			h.caps.Set(testCell, h.capabilities(func(r *backendv1.GetCapabilitiesResponse) { r.Enabled = false }))
		},
		"no eligible router": func(h *harness) {
			h.caps.Set(testCell, h.capabilities(func(r *backendv1.GetCapabilitiesResponse) { r.Locations[0].EligibleRouters = 0 }))
		},
		"location not served": func(h *harness) {
			h.caps.Set(testCell, h.capabilities(func(r *backendv1.GetCapabilitiesResponse) { r.Locations = nil }))
		},
		"unsupported api major": func(h *harness) {
			h.caps.Set(testCell, h.capabilities(func(r *backendv1.GetCapabilitiesResponse) { r.ApiMajor = backendv1.APIMajor + 1 }))
		},
		"stale capabilities": func(h *harness) {
			h.caps.Set(testCell, h.capabilities(func(r *backendv1.GetCapabilitiesResponse) {
				r.GeneratedAt = timestamppb.New(h.clock.Now().Add(-5*time.Minute - time.Second))
			}))
		},
		"no cell serves the location": func(h *harness) { delete(h.cells, h.name) },
		"backend answers for another cell": func(h *harness) {
			h.caps.Set(testCell, h.capabilities(func(r *backendv1.GetCapabilitiesResponse) { r.Cell = "cell-b" }))
		},
		"backend refuses the api major": func(h *harness) {
			h.caps.Fail(testCell, backendv1.Refuse(codes.FailedPrecondition, backendv1.ReasonVersionUnsupported, "api major 1 is not served"))
		},
		"backend refuses the cell": func(h *harness) {
			h.caps.Fail(testCell, backendv1.Refuse(codes.PermissionDenied, backendv1.ReasonUnauthorized, "another cell"))
		},
	}
	for name, breakIt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.milo(nil, map[string]string{milov1alpha1.TopologyCityCodeKey: "XMP"}, nil)
			h.reconcile(h.miloProvider(), h.name)
			if !h.mustGet().Status.Available {
				t.Fatal("not available before the change")
			}

			// Each cause takes effect at once, while the last capabilities
			// are still fresh.
			breakIt(h)
			h.clock.Step(time.Second)
			h.reconcile(h.miloProvider(), h.name)
			if h.mustGet().Status.Available {
				t.Fatal("still available")
			}

			h.cells[h.name] = testCell
			h.caps.Set(testCell, h.capabilities(func(*backendv1.GetCapabilitiesResponse) {}))
			h.clock.Step(time.Second)
			h.reconcile(h.miloProvider(), h.name)
			if !h.mustGet().Status.Available {
				t.Fatal("fresh capabilities did not make it available again")
			}
		})
	}
}

// TestUnreachableCellAgesOut checks that a cell that stops answering keeps its
// last capabilities until they are 5 minutes old, and no longer.
func TestUnreachableCellAgesOut(t *testing.T) {
	h := newHarness(t)
	h.milo(nil, map[string]string{milov1alpha1.TopologyCityCodeKey: "XMP"}, nil)
	h.reconcile(h.miloProvider(), h.name)
	observed := h.mustGet().Status.ObservedAt

	h.caps.Fail(testCell, errors.New("connection refused"))
	h.clock.Step(4 * time.Minute)
	res := h.reconcile(h.miloProvider(), h.name)
	st := h.mustGet().Status
	if !st.Available || !st.ObservedAt.Equal(observed) {
		t.Fatalf("after 4 min: available=%v observedAt=%v, want true and unchanged", st.Available, st.ObservedAt)
	}
	if want := time.Minute + time.Second; res.RequeueAfter != min(RefreshInterval, want) {
		t.Errorf("requeueAfter = %v", res.RequeueAfter)
	}

	h.clock.Step(time.Minute + time.Second)
	h.reconcile(h.miloProvider(), h.name)
	if h.mustGet().Status.Available {
		t.Fatal("available with capabilities older than 5 minutes")
	}
}

// TestUnreadablePlacementAgesOut checks that a placement source that cannot
// be read keeps the last capabilities until they are stale, rather than
// flapping the location on a transient error.
func TestUnreadablePlacementAgesOut(t *testing.T) {
	h := newHarness(t)
	h.milo(nil, map[string]string{milov1alpha1.TopologyCityCodeKey: "XMP"}, nil)
	h.reconcile(h.miloProvider(), h.name)

	h.placeErr = errors.New("federation hub unreachable")
	h.clock.Step(time.Minute)
	h.reconcile(h.miloProvider(), h.name)
	if st := h.mustGet().Status; !st.Available || len(st.VantagePoints) == 0 {
		t.Fatalf("after 1 min: available=%v, want true with capabilities kept", st.Available)
	}

	h.clock.Step(4*time.Minute + time.Second)
	h.reconcile(h.miloProvider(), h.name)
	if h.mustGet().Status.Available {
		t.Fatal("available with capabilities older than 5 minutes")
	}
}

// TestUnlabelledLocationIsLeftAlone checks that an object the controller did
// not create is neither adopted nor deleted, even at a name the provider
// offers.
func TestUnlabelledLocationIsLeftAlone(t *testing.T) {
	h := newHarness(t)
	manual := &lookingglassv1alpha.LookingGlassLocation{ObjectMeta: metav1.ObjectMeta{Name: h.name}}
	if err := k8s.Create(h.ctx, manual); err != nil {
		t.Fatal(err)
	}
	h.milo(nil, map[string]string{milov1alpha1.TopologyCityCodeKey: "XMP"}, nil)
	h.reconcile(h.miloProvider(), h.name)
	got := h.mustGet()
	if _, ok := got.Labels[ManagedByLabel]; ok || got.Status.DisplayName != "" {
		t.Fatalf("adopted an object it did not create: labels=%v status=%+v", got.Labels, got.Status)
	}

	if err := k8s.Delete(h.ctx, &milov1alpha1.Location{ObjectMeta: metav1.ObjectMeta{Name: h.name}}); err != nil {
		t.Fatal(err)
	}
	h.reconcile(h.miloProvider(), h.name)
	if _, ok := h.get(h.name); !ok {
		t.Fatal("deleted an object it did not create")
	}
}

// TestMiloDisplayDataTheSchemaRefuses checks that Milo values the
// LookingGlassLocation schema would refuse are dropped or shortened, so the
// location is still published.
func TestMiloDisplayDataTheSchemaRefuses(t *testing.T) {
	h := newHarness(t)
	long := strings.Repeat("é", 200)
	// Milo accepts a zero-padded longitude and any city code length; the
	// Looking Glass schema accepts neither.
	h.milo(map[string]string{DisplayNameAnnotation: long},
		map[string]string{milov1alpha1.TopologyCityCodeKey: strings.Repeat("X", 20), TopologyRegionKey: "example-region"},
		&milov1alpha1.Coordinates{Latitude: "1.5", Longitude: "090"})
	h.reconcile(h.miloProvider(), h.name)
	st := h.mustGet().Status
	if want := strings.Repeat("é", 128); st.DisplayName != want {
		t.Errorf("displayName has %d characters, want 128", len([]rune(st.DisplayName)))
	}
	if st.Topology == nil || st.Topology.CityCode != "" || st.Topology.Region != "example-region" {
		t.Errorf("topology = %+v, want the long city code dropped and the region kept", st.Topology)
	}
	if st.Coordinates != nil {
		t.Errorf("coordinates = %+v, want them dropped", st.Coordinates)
	}
	if !st.Available {
		t.Error("not available")
	}
}

// TestRemovedMiloLocationIsRemoved checks that removing a Milo Location
// removes its LookingGlassLocation, and that an object the controller did not
// create is left alone.
func TestRemovedMiloLocationIsRemoved(t *testing.T) {
	h := newHarness(t)
	h.milo(nil, map[string]string{milov1alpha1.TopologyCityCodeKey: "XMP"}, nil)
	h.reconcile(h.miloProvider(), h.name)
	h.mustGet()

	if err := k8s.Delete(h.ctx, &milov1alpha1.Location{ObjectMeta: metav1.ObjectMeta{Name: h.name}}); err != nil {
		t.Fatal(err)
	}
	h.reconcile(h.miloProvider(), h.name)
	if l, ok := h.get(h.name); ok && l.DeletionTimestamp == nil {
		t.Fatal("LookingGlassLocation still exists after its Milo Location was removed")
	}

	unmanaged := &lookingglassv1alpha.LookingGlassLocation{ObjectMeta: metav1.ObjectMeta{Name: h.name + "-manual"}}
	if err := k8s.Create(h.ctx, unmanaged); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8s.Delete(context.Background(), unmanaged) })
	h.reconcile(h.miloProvider(), unmanaged.Name)
	if _, ok := h.get(unmanaged.Name); !ok {
		t.Fatal("deleted a LookingGlassLocation the controller did not create")
	}
}

// TestProvidersAreIndistinguishable checks that the static provider produces
// the same object as the Milo provider for the same location.
func TestProvidersAreIndistinguishable(t *testing.T) {
	h := newHarness(t)
	h.milo(map[string]string{DisplayNameAnnotation: "Example City"},
		map[string]string{milov1alpha1.TopologyCityCodeKey: "XMP", TopologyRegionKey: "example-region"},
		&milov1alpha1.Coordinates{Latitude: "1.5", Longitude: "2.5"})
	h.reconcile(h.miloProvider(), h.name)
	fromMilo := h.mustGet()

	if err := k8s.Delete(h.ctx, fromMilo); err != nil {
		t.Fatal(err)
	}
	static := NewStaticProvider([]config.StaticLocation{{
		Name:        h.name,
		DisplayName: "Example City",
		Topology:    &lookingglassv1alpha.LocationTopology{CityCode: "XMP", Region: "example-region"},
		Coordinates: &lookingglassv1alpha.LocationCoordinates{Latitude: "1.5", Longitude: "2.5"},
	}})
	h.reconcile(static, h.name)
	fromStatic := h.mustGet()

	if !equality.Semantic.DeepEqual(fromStatic.Status, fromMilo.Status) {
		t.Errorf("status differs:\nstatic %s\nmilo   %s", mustJSON(t, fromStatic.Status), mustJSON(t, fromMilo.Status))
	}
	if fmt.Sprint(fromStatic.Labels) != fmt.Sprint(fromMilo.Labels) {
		t.Errorf("labels differ: static %v, milo %v", fromStatic.Labels, fromMilo.Labels)
	}
}

// TestUnchangedStatusIsNotRewritten checks that a reconcile with nothing new
// writes nothing, so the object's resourceVersion stays put.
func TestUnchangedStatusIsNotRewritten(t *testing.T) {
	h := newHarness(t)
	h.milo(nil, map[string]string{milov1alpha1.TopologyCityCodeKey: "XMP"}, nil)
	h.reconcile(h.miloProvider(), h.name)
	before := h.mustGet().ResourceVersion
	h.reconcile(h.miloProvider(), h.name)
	if after := h.mustGet().ResourceVersion; after != before {
		t.Errorf("resourceVersion changed from %s to %s with nothing new", before, after)
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
