// Package manager builds and runs the Looking Glass controller manager.
package manager

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/go-logr/logr"
	clusterv1alpha1 "github.com/karmada-io/api/cluster/v1alpha1"
	milov1alpha1 "go.miloapis.com/locations/api/v1alpha1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	lookingglassv1alpha "go.datum.net/looking-glass/api/v1alpha"
	"go.datum.net/looking-glass/internal/admission"
	"go.datum.net/looking-glass/internal/config"
	"go.datum.net/looking-glass/internal/location"
	"go.datum.net/looking-glass/internal/placement"
	"go.datum.net/looking-glass/internal/session"
)

// readyzCacheSyncTimeout bounds how long a readiness probe waits for the
// informer caches before reporting not ready.
const readyzCacheSyncTimeout = time.Second

// skipControllerNameValidation lets tests start several managers, each with
// the same controllers, in one process. Controller names are otherwise
// unique per process.
var skipControllerNameValidation bool

// controllerCacheSyncTimeout, when set, bounds how long a controller waits
// for its watches to sync. Tests shorten it so a watch that can never sync
// fails within the test.
var controllerCacheSyncTimeout time.Duration

// NewScheme returns the scheme holding every type the manager reads or writes.
func NewScheme() (*runtime.Scheme, error) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("registering client-go types: %w", err)
	}
	if err := lookingglassv1alpha.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("registering Looking Glass types: %w", err)
	}
	if err := milov1alpha1.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("registering Milo location types: %w", err)
	}
	return scheme, nil
}

// Options translates the configuration file into controller-runtime options.
func Options(cfg *config.Manager, scheme *runtime.Scheme) ctrl.Options {
	shutdown := cfg.GracefulShutdownTimeout.Duration
	opts := ctrl.Options{
		Scheme: scheme,
		Metrics: metricsserver.Options{
			BindAddress: cfg.Metrics.BindAddress,
		},
		HealthProbeBindAddress:        cfg.Health.BindAddress,
		LeaderElection:                cfg.LeaderElection.Enabled,
		LeaderElectionID:              cfg.LeaderElection.ID,
		LeaderElectionNamespace:       cfg.LeaderElection.Namespace,
		LeaderElectionReleaseOnCancel: true,
		GracefulShutdownTimeout:       &shutdown,
	}
	if skipControllerNameValidation {
		skip := true
		opts.Controller.SkipNameValidation = &skip
	}
	if controllerCacheSyncTimeout > 0 {
		opts.Controller.CacheSyncTimeout = controllerCacheSyncTimeout
	}
	if cfg.Webhook.Enabled {
		opts.WebhookServer = webhook.NewServer(webhook.Options{
			Host:    cfg.Webhook.Host,
			Port:    cfg.Webhook.Port,
			CertDir: cfg.Webhook.CertDir,
		})
	}
	return opts
}

// NewSessionAdmission builds session admission from the configuration.
// Every project is served from the manager's own API server until the
// manager discovers project control planes (#46).
func NewSessionAdmission(restConfig *rest.Config, scheme *runtime.Scheme, cfg *config.Manager) (*admission.SessionAdmission, error) {
	deny, err := admission.ParsePrefixes(cfg.Admission.DestinationPolicy.Deny)
	if err != nil {
		return nil, fmt.Errorf("parsing destination deny list: %w", err)
	}
	allow, err := admission.ParsePrefixes(cfg.Admission.DestinationPolicy.Allow)
	if err != nil {
		return nil, fmt.Errorf("parsing destination allow list: %w", err)
	}
	// An uncached client: admission reads a location at most once per
	// request, and must see the capabilities the controller last wrote.
	cl, err := client.New(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("creating admission client: %w", err)
	}
	rl := cfg.Admission.CreateRateLimit
	return &admission.SessionAdmission{
		Projects:     admission.SingleClusterResolver{Client: cl},
		RateLimiter:  admission.NewProjectRateLimiter(rl.QPS, rl.Burst),
		Destinations: admission.DestinationPolicy{Deny: deny, Allow: allow},
	}, nil
}

// NewPlacer builds the configured placement source. For federation it also
// returns the federation hub cluster, which the caller adds to the manager so
// its cache starts and stops with it.
func NewPlacer(cfg config.PlacementConfig) (placement.Placer, cluster.Cluster, error) {
	if cfg.Federation == nil {
		return placement.StaticPlacer{Cells: cfg.Static}, nil, nil
	}
	restConfig, err := clientcmd.BuildConfigFromFlags("", cfg.Federation.Kubeconfig)
	if err != nil {
		return nil, nil, fmt.Errorf("loading federation kubeconfig: %w", err)
	}
	scheme := runtime.NewScheme()
	if err := clusterv1alpha1.Install(scheme); err != nil {
		return nil, nil, fmt.Errorf("registering Karmada cluster types: %w", err)
	}
	hub, err := cluster.New(restConfig, func(o *cluster.Options) { o.Scheme = scheme })
	if err != nil {
		return nil, nil, fmt.Errorf("creating federation hub client: %w", err)
	}
	return placement.ClusterPlacer{
		Reader:        hub.GetClient(),
		LocationLabel: cfg.Federation.LocationLabel,
		OptInLabel:    cfg.Federation.OptInLabel,
	}, hub, nil
}

// addControllers registers the session and location controllers when
// placement is configured. Every project is served from the manager's own
// API server until the manager discovers project control planes (#46).
func addControllers(mgr ctrl.Manager, cfg *config.Manager) error {
	if !cfg.Placement.Enabled() {
		mgr.GetLogger().Info("no placement source configured; session and location reconciliation are disabled")
		return nil
	}
	placer, hub, err := NewPlacer(cfg.Placement)
	if err != nil {
		return err
	}
	if hub != nil {
		if err := mgr.Add(hub); err != nil {
			return fmt.Errorf("adding federation hub: %w", err)
		}
	}
	r := &session.Reconciler{Client: mgr.GetClient(), Placer: placer}
	if err := r.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("registering session controller: %w", err)
	}
	warnUnreachableCells(mgr.GetLogger(), cfg)
	return addLocationController(mgr, cfg.Locations, placer)
}

// addLocationController registers the location controller, which reads cell
// capabilities from the configured backends.
func addLocationController(mgr ctrl.Manager, cfg config.LocationsConfig, placer placement.Placer) error {
	logger := mgr.GetLogger()
	if cfg.Provider == config.LocationProviderMilo {
		// Without Milo's Location API the controller could never start its
		// watch, and that would stop admission and sessions too. Run without
		// locations instead, and say why.
		_, err := mgr.GetRESTMapper().RESTMapping(
			schema.GroupKind{Group: milov1alpha1.GroupVersion.Group, Kind: "Location"}, milov1alpha1.GroupVersion.Version)
		if meta.IsNoMatchError(err) {
			logger.Error(err, "the milo location provider needs Milo's Location API, which this API server does not serve; "+
				"location reconciliation is disabled, so admission refuses every session")
			return nil
		}
		if err != nil {
			return fmt.Errorf("looking up Milo's Location API: %w", err)
		}
	}
	provider, err := location.NewProvider(cfg, mgr.GetClient())
	if err != nil {
		return err
	}
	caps, err := location.NewGRPCSource(cfg.Backends)
	if err != nil {
		return fmt.Errorf("building backend clients: %w", err)
	}
	if err := mgr.Add(caps); err != nil {
		_ = caps.Close()
		return fmt.Errorf("adding backend clients: %w", err)
	}
	r := &location.Reconciler{Client: mgr.GetClient(), Provider: provider, Placer: placer, Capabilities: caps}
	if err := r.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("registering location controller: %w", err)
	}
	logger.Info("location controller registered", "provider", cfg.Provider, "backends", len(cfg.Backends))
	return nil
}

// warnUnreachableCells logs each statically placed cell that has no backend,
// since its locations can never become available.
func warnUnreachableCells(logger logr.Logger, cfg *config.Manager) {
	for loc, cell := range cfg.Placement.Static {
		if _, ok := cfg.Locations.Backends[cell]; !ok {
			logger.Info("WARNING: no backend is configured for a placed cell; its location stays unavailable",
				"location", loc, "cell", cell)
		}
	}
}

// New builds a manager with liveness and readiness checks, session admission
// and the session and location controllers registered.
func New(restConfig *rest.Config, cfg *config.Manager) (ctrl.Manager, error) {
	scheme, err := NewScheme()
	if err != nil {
		return nil, err
	}
	mgr, err := ctrl.NewManager(restConfig, Options(cfg, scheme))
	if err != nil {
		return nil, fmt.Errorf("creating manager: %w", err)
	}
	if err := mgr.AddHealthzCheck("ping", healthz.Ping); err != nil {
		return nil, fmt.Errorf("adding liveness check: %w", err)
	}
	if cfg.Webhook.Enabled {
		adm, err := NewSessionAdmission(restConfig, scheme, cfg)
		if err != nil {
			return nil, err
		}
		if err := adm.SetupWithManager(mgr); err != nil {
			return nil, fmt.Errorf("registering session admission: %w", err)
		}
		if err := mgr.AddReadyzCheck("webhook", mgr.GetWebhookServer().StartedChecker()); err != nil {
			return nil, fmt.Errorf("adding webhook readiness check: %w", err)
		}
	}
	if err := addControllers(mgr, cfg); err != nil {
		return nil, err
	}
	// Readiness waits for the cache to start and its informers to sync. It
	// only reflects API server reachability once controllers register
	// informers.
	if err := mgr.AddReadyzCheck("informers", func(req *http.Request) error {
		ctx, cancel := context.WithTimeout(req.Context(), readyzCacheSyncTimeout)
		defer cancel()
		if !mgr.GetCache().WaitForCacheSync(ctx) {
			return errors.New("informer caches are not synced")
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("adding readiness check: %w", err)
	}
	return mgr, nil
}

// Run builds the manager and blocks until ctx is cancelled and every runnable
// has stopped or the graceful shutdown timeout has elapsed.
func Run(ctx context.Context, restConfig *rest.Config, cfg *config.Manager) error {
	mgr, err := New(restConfig, cfg)
	if err != nil {
		return err
	}
	if err := mgr.Start(ctx); err != nil {
		return fmt.Errorf("running manager: %w", err)
	}
	return nil
}
