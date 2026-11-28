// Package location keeps each project's LookingGlassLocations current.
//
// A location provider says which locations exist, what they display and which
// projects see them. Placement names the cell that serves each one, and that
// cell's backend supplies its capabilities. The controller combines the
// three into one LookingGlassLocation per location.
package location

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"

	milov1alpha1 "go.miloapis.com/locations/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	lookingglassv1alpha "go.datum.net/looking-glass/api/v1alpha"
	"go.datum.net/looking-glass/internal/config"
)

const (
	// DisplayNameAnnotation carries a Milo Location's human-readable name.
	DisplayNameAnnotation = "kubernetes.io/display-name"
	// TopologyRegionKey is the topology key holding a location's region.
	TopologyRegionKey = "topology.datum.net/region"
)

// Location is what a provider says about one location: everything in a
// LookingGlassLocation except its capabilities.
type Location struct {
	Name        string
	DisplayName string
	Topology    *lookingglassv1alpha.LocationTopology
	Coordinates *lookingglassv1alpha.LocationCoordinates
}

// Provider says which locations exist in a project and what they display.
type Provider interface {
	// Get returns the named location, or nil when the project cannot see it.
	Get(ctx context.Context, name string) (*Location, error)
	// Source triggers a reconcile, by location name, whenever the provider's
	// answer for that name may have changed.
	Source(mgr ctrl.Manager) source.Source
}

// MiloProvider reads Milo Locations from the project control plane. Milo
// projects every location a project may use into that project's control
// plane, so a Location exists there exactly when the project can see it.
type MiloProvider struct {
	Reader client.Reader
}

// Get implements Provider.
func (p MiloProvider) Get(ctx context.Context, name string) (*Location, error) {
	var l milov1alpha1.Location
	if err := p.Reader.Get(ctx, client.ObjectKey{Name: name}, &l); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading Milo location %q: %w", name, err)
	}
	if l.DeletionTimestamp != nil {
		return nil, nil
	}
	if err := config.ValidateLocationName(l.Name); err != nil {
		// Sessions could not name it, and the write would fail.
		log.FromContext(ctx).Error(err, "Milo location name cannot name a Looking Glass location", "location", l.Name)
		return nil, nil
	}
	loc := &Location{Name: l.Name}
	// Values the LookingGlassLocation schema would refuse are dropped, so
	// one odd field does not keep the location from being published.
	cityCode := l.Spec.Topology[milov1alpha1.TopologyCityCodeKey]
	if utf8.RuneCountInString(cityCode) > config.MaxCityCodeLength {
		cityCode = ""
	}
	region := l.Spec.Topology[TopologyRegionKey]
	if utf8.RuneCountInString(region) > config.MaxRegionLength {
		region = ""
	}
	if cityCode != "" || region != "" {
		loc.Topology = &lookingglassv1alpha.LocationTopology{CityCode: cityCode, Region: region}
	}
	if c := l.Spec.Coordinates; c != nil &&
		config.LatitudePattern.MatchString(c.Latitude) && config.LongitudePattern.MatchString(c.Longitude) {
		loc.Coordinates = &lookingglassv1alpha.LocationCoordinates{Latitude: c.Latitude, Longitude: c.Longitude}
	}
	explicit := strings.TrimSpace(l.Annotations[DisplayNameAnnotation])
	if r := []rune(explicit); len(r) > config.MaxDisplayNameLength {
		explicit = string(r[:config.MaxDisplayNameLength])
	}
	loc.DisplayName = displayName(l.Name, explicit, loc.Topology)
	return loc, nil
}

// Source implements Provider: a change to a Milo Location reconciles the
// LookingGlassLocation of the same name.
func (p MiloProvider) Source(mgr ctrl.Manager) source.Source {
	return source.Kind(mgr.GetCache(), &milov1alpha1.Location{},
		&handler.TypedEnqueueRequestForObject[*milov1alpha1.Location]{})
}

// StaticProvider serves a fixed list of locations, visible to every project.
type StaticProvider struct {
	locations map[string]Location
	names     []string
}

// NewStaticProvider returns a provider serving locations.
func NewStaticProvider(locations []config.StaticLocation) *StaticProvider {
	p := &StaticProvider{locations: map[string]Location{}}
	for _, s := range locations {
		loc := Location{Name: s.Name, Topology: s.Topology, Coordinates: s.Coordinates}
		loc.DisplayName = displayName(s.Name, s.DisplayName, s.Topology)
		p.locations[s.Name] = loc
		p.names = append(p.names, s.Name)
	}
	return p
}

// Get implements Provider.
func (p *StaticProvider) Get(_ context.Context, name string) (*Location, error) {
	loc, ok := p.locations[name]
	if !ok {
		return nil, nil
	}
	return loc.DeepCopy(), nil
}

// Source implements Provider: the list never changes, so it reconciles each
// location once at start.
func (p *StaticProvider) Source(ctrl.Manager) source.Source {
	return source.Func(func(_ context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
		for _, name := range p.names {
			q.Add(reconcile.Request{NamespacedName: client.ObjectKey{Name: name}})
		}
		return nil
	})
}

// DeepCopy returns a copy that shares no pointers with l.
func (l Location) DeepCopy() *Location {
	out := l
	if l.Topology != nil {
		t := *l.Topology
		out.Topology = &t
	}
	if l.Coordinates != nil {
		c := *l.Coordinates
		out.Coordinates = &c
	}
	return &out
}

// displayName prefers an explicit name, then the city code, then the
// location name, so every location shows something.
func displayName(name, explicit string, t *lookingglassv1alpha.LocationTopology) string {
	switch {
	case explicit != "":
		return explicit
	case t != nil && t.CityCode != "":
		return t.CityCode
	default:
		return name
	}
}

// NewProvider builds the configured provider. reader reads the project
// control plane.
func NewProvider(cfg config.LocationsConfig, reader client.Reader) (Provider, error) {
	switch cfg.Provider {
	case config.LocationProviderMilo, "":
		return MiloProvider{Reader: reader}, nil
	case config.LocationProviderStatic:
		return NewStaticProvider(cfg.Static), nil
	default:
		return nil, fmt.Errorf("unknown location provider %q", cfg.Provider)
	}
}
