package config

import (
	"errors"
	"fmt"
	"net"
	"regexp"
	"strings"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/util/validation"

	lookingglassv1alpha "go.datum.net/looking-glass/api/v1alpha"
)

// Location providers.
const (
	// LocationProviderMilo reads Milo locations.miloapis.com Locations from
	// the project control plane. It is the default.
	LocationProviderMilo = "milo"
	// LocationProviderStatic serves the locations listed in the configuration,
	// for development and deployments without Milo locations.
	LocationProviderStatic = "static"
)

// LocationsConfig configures the location controller: which provider says
// what locations exist, and how to reach each cell's backend for its
// capabilities.
type LocationsConfig struct {
	// Provider is milo (the default) or static.
	Provider string `json:"provider,omitempty"`

	// Static lists the locations the static provider serves. It must be empty
	// for any other provider.
	Static []StaticLocation `json:"static,omitempty"`

	// Backends maps a cell name to its backend. A location whose cell has no
	// entry is unavailable.
	Backends map[string]BackendEndpoint `json:"backends,omitempty"`
}

// StaticLocation is one location the static provider serves.
type StaticLocation struct {
	// Name is the LookingGlassLocation name, which sessions use.
	Name string `json:"name"`

	// DisplayName is a human-readable name. Defaults to the city code, then
	// to the name.
	DisplayName string `json:"displayName,omitempty"`

	// Topology places the location for grouping and filtering.
	Topology *lookingglassv1alpha.LocationTopology `json:"topology,omitempty"`

	// Coordinates place the location on a map.
	Coordinates *lookingglassv1alpha.LocationCoordinates `json:"coordinates,omitempty"`
}

// BackendEndpoint is how the control plane reaches one cell's backend.
type BackendEndpoint struct {
	// Address is the backend's gRPC host:port.
	Address string `json:"address"`

	// TLS secures the connection with mutual TLS. It is required unless
	// Address is a loopback address.
	TLS *ClientTLSConfig `json:"tls,omitempty"`
}

// ClientTLSConfig names PEM files for a mutual TLS client.
type ClientTLSConfig struct {
	// CAFile holds the CAs the backend's certificate must chain to.
	CAFile string `json:"caFile"`
	// CertFile and KeyFile are the client's certificate and key.
	CertFile string `json:"certFile"`
	KeyFile  string `json:"keyFile"`
	// ServerName overrides the name checked in the backend's certificate.
	// Defaults to the host in Address.
	ServerName string `json:"serverName,omitempty"`
}

// Limits the LookingGlassLocation schema puts on display data. A value
// outside them fails the write.
const (
	MaxLocationNameLength = 63
	MaxDisplayNameLength  = 128
	MaxCityCodeLength     = 16
	MaxRegionLength       = 63
)

// The schema's coordinate patterns.
var (
	LatitudePattern  = regexp.MustCompile(`^-?([0-8]?[0-9](\.[0-9]+)?|90(\.0+)?)$`)
	LongitudePattern = regexp.MustCompile(`^-?((1[0-7][0-9]|[0-9]?[0-9])(\.[0-9]+)?|180(\.0+)?)$`)
)

// ValidateLocationName reports why name cannot name a LookingGlassLocation
// that sessions can use, or nil.
func ValidateLocationName(name string) error {
	if len(name) > MaxLocationNameLength {
		return fmt.Errorf("must be at most %d characters", MaxLocationNameLength)
	}
	if msgs := validation.IsDNS1123Subdomain(name); len(msgs) > 0 {
		return errors.New(strings.Join(msgs, "; "))
	}
	return nil
}

func (s StaticLocation) validate() []error {
	var errs []error
	if err := ValidateLocationName(s.Name); err != nil {
		errs = append(errs, fmt.Errorf("name: %w", err))
	}
	if utf8.RuneCountInString(s.DisplayName) > MaxDisplayNameLength {
		errs = append(errs, fmt.Errorf("displayName must be at most %d characters", MaxDisplayNameLength))
	}
	if t := s.Topology; t != nil {
		if utf8.RuneCountInString(t.CityCode) > MaxCityCodeLength {
			errs = append(errs, fmt.Errorf("topology.cityCode must be at most %d characters", MaxCityCodeLength))
		}
		if utf8.RuneCountInString(t.Region) > MaxRegionLength {
			errs = append(errs, fmt.Errorf("topology.region must be at most %d characters", MaxRegionLength))
		}
	}
	if c := s.Coordinates; c != nil {
		if !LatitudePattern.MatchString(c.Latitude) {
			errs = append(errs, errors.New("coordinates.latitude must be decimal degrees from -90 to 90"))
		}
		if !LongitudePattern.MatchString(c.Longitude) {
			errs = append(errs, errors.New("coordinates.longitude must be decimal degrees from -180 to 180"))
		}
	}
	return errs
}

func (l LocationsConfig) validate() []error {
	var errs []error
	switch l.Provider {
	case LocationProviderMilo:
		if len(l.Static) > 0 {
			errs = append(errs, errors.New("locations.static is only valid with provider static"))
		}
	case LocationProviderStatic:
		seen := map[string]bool{}
		for i, s := range l.Static {
			if s.Name == "" {
				errs = append(errs, fmt.Errorf("locations.static[%d].name is required", i))
			} else {
				for _, err := range s.validate() {
					errs = append(errs, fmt.Errorf("locations.static[%d].%w", i, err))
				}
			}
			if seen[s.Name] {
				errs = append(errs, fmt.Errorf("locations.static[%d]: duplicate location %q", i, s.Name))
			}
			seen[s.Name] = true
		}
	default:
		errs = append(errs, fmt.Errorf("locations.provider must be %s or %s, not %q",
			LocationProviderMilo, LocationProviderStatic, l.Provider))
	}
	for cell, b := range l.Backends {
		if cell == "" {
			errs = append(errs, errors.New("locations.backends: cell name must not be empty"))
		}
		if err := b.validate(); err != nil {
			errs = append(errs, fmt.Errorf("locations.backends[%q]: %w", cell, err))
		}
	}
	return errs
}

func (b BackendEndpoint) validate() error {
	if _, _, err := net.SplitHostPort(b.Address); err != nil {
		return fmt.Errorf("address must be host:port: %w", err)
	}
	if b.TLS == nil {
		if !isLoopback(b.Address) {
			return errors.New("tls is required unless address is a loopback address")
		}
		return nil
	}
	if b.TLS.CAFile == "" || b.TLS.CertFile == "" || b.TLS.KeyFile == "" {
		return errors.New("tls.caFile, tls.certFile and tls.keyFile are required")
	}
	return nil
}
