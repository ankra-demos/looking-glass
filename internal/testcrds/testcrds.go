// Package testcrds finds CRDs that envtest installs from dependencies.
package testcrds

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// MiloLocations returns the directory holding the Milo locations CRDs, from
// the version of go.miloapis.com/locations that go.mod requires.
func MiloLocations() (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "go", "list", "-m", "-f", "{{.Dir}}", "go.miloapis.com/locations").Output()
	if err != nil {
		return "", fmt.Errorf("locating go.miloapis.com/locations: %w", err)
	}
	dir := strings.TrimSpace(string(out))
	if dir == "" {
		return "", errors.New("go.miloapis.com/locations is not downloaded; run go mod download")
	}
	return filepath.Join(dir, "config", "base", "crd", "bases"), nil
}
