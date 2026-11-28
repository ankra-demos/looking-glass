package location

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	backendv1 "go.datum.net/looking-glass/api/lookingglass/backend/v1"
	lookingglassv1alpha "go.datum.net/looking-glass/api/v1alpha"
	"go.datum.net/looking-glass/internal/admission"
	"go.datum.net/looking-glass/internal/placement"
	"go.datum.net/looking-glass/internal/session"
)

const (
	// ManagedByLabel marks the LookingGlassLocations this controller owns. It
	// deletes only objects that carry it.
	ManagedByLabel = "lookingglass.datumapis.com/managed-by"
	// ManagedByValue is ManagedByLabel's value.
	ManagedByValue = "location-controller"

	// RefreshInterval is how often a location's capabilities are read. The
	// cell caches them for up to 30 s, and admission refuses them after
	// admission.CapabilityMaxAge, so this keeps several refreshes inside that
	// window.
	RefreshInterval = 30 * time.Second

	// maxConcurrentReconciles lets a slow or unreachable cell's locations
	// wait on their backend calls without delaying every other location's
	// refresh.
	maxConcurrentReconciles = 8
)

// Reconciler keeps one LookingGlassLocation per location the provider
// offers, filled with the display data the provider gives and the
// capabilities of the cell that placement names.
type Reconciler struct {
	Client       client.Client
	Provider     Provider
	Placer       placement.Placer
	Capabilities CapabilitiesSource
	Clock        clock.PassiveClock
}

// SetupWithManager registers the reconciler with mgr.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Clock == nil {
		r.Clock = clock.RealClock{}
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("lookingglasslocation").
		// Status writes do not change the generation, so the controller's
		// own writes do not retrigger it; creation and deletion still do.
		For(&lookingglassv1alpha.LookingGlassLocation{},
			builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		WatchesRawSource(r.Provider.Source(mgr)).
		WithOptions(controller.Options{MaxConcurrentReconciles: maxConcurrentReconciles}).
		Complete(r)
}

// Reconcile implements reconcile.Reconciler. The request names a location.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	name := req.Name
	loc, err := r.Provider.Get(ctx, name)
	if err != nil {
		return ctrl.Result{}, err
	}

	var obj lookingglassv1alpha.LookingGlassLocation
	exists := true
	if err := r.Client.Get(ctx, client.ObjectKey{Name: name}, &obj); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, fmt.Errorf("reading LookingGlassLocation: %w", err)
		}
		exists = false
	}

	if loc == nil {
		if exists && obj.DeletionTimestamp == nil && obj.Labels[ManagedByLabel] == ManagedByValue {
			uid := obj.UID
			if err := r.Client.Delete(ctx, &obj, client.Preconditions{UID: &uid}); client.IgnoreNotFound(err) != nil {
				return ctrl.Result{}, fmt.Errorf("deleting LookingGlassLocation: %w", err)
			}
			log.FromContext(ctx).Info("location removed", "location", name)
		}
		return ctrl.Result{}, nil
	}

	switch {
	case !exists:
		obj = lookingglassv1alpha.LookingGlassLocation{ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: map[string]string{ManagedByLabel: ManagedByValue},
		}}
		if err := r.Client.Create(ctx, &obj); err != nil {
			return ctrl.Result{}, fmt.Errorf("creating LookingGlassLocation: %w", err)
		}
		log.FromContext(ctx).Info("location added", "location", name)
	case obj.DeletionTimestamp != nil:
		// Recreated on the delete event once the object is gone.
		return ctrl.Result{}, nil
	case obj.Labels[ManagedByLabel] != ManagedByValue:
		// Someone else created it. Leave it alone rather than adopt it, so
		// the controller never deletes an object it did not create.
		log.FromContext(ctx).Error(nil, "LookingGlassLocation exists without the managed-by label; not managing it",
			"location", name, "label", ManagedByLabel+"="+ManagedByValue)
		return ctrl.Result{}, nil
	}

	now := r.Clock.Now()
	status := r.status(ctx, loc, &obj.Status, now)
	if !equality.Semantic.DeepEqual(status, obj.Status) {
		obj.Status = status
		if err := r.Client.Status().Update(ctx, &obj); err != nil {
			return ctrl.Result{}, fmt.Errorf("updating LookingGlassLocation status: %w", err)
		}
	}
	return ctrl.Result{RequeueAfter: requeueAfter(&status, now)}, nil
}

// status computes a location's status from the provider's data, its cell's
// capabilities, and the previous status, which it keeps when the cell cannot
// be read so that the capabilities age out rather than vanish.
func (r *Reconciler) status(ctx context.Context, loc *Location, prev *lookingglassv1alpha.LookingGlassLocationStatus, now time.Time) lookingglassv1alpha.LookingGlassLocationStatus {
	st := *prev.DeepCopy()
	st.DisplayName = loc.DisplayName
	st.Topology = loc.Topology
	st.Coordinates = loc.Coordinates

	logger := log.FromContext(ctx).WithValues("location", loc.Name)
	cell, err := r.Placer.CellFor(ctx, loc.Name)
	switch {
	case errors.Is(err, placement.ErrNotPlaceable):
		logger.Info("no cell serves the location", "reason", err.Error())
		unavailable(&st, now)
		return st
	case err != nil:
		// A placement source that cannot be read says nothing about the
		// location, so keep the last capabilities until they are stale.
		logger.Error(err, "reading placement source; keeping the last capabilities until they are stale")
		st.Available = st.Available && fresh(st.ObservedAt, now)
		return st
	}

	caps, err := r.Capabilities.Capabilities(ctx, cell)
	switch {
	case err == nil && caps.GetCell() != cell:
		// The backend at this address serves another cell, so nothing it
		// reports describes this location.
		logger.Error(nil, "backend answered for another cell", "cell", cell, "answeredFor", caps.GetCell())
		unavailable(&st, now)
	case err != nil && definitiveRefusal(err):
		logger.Info("backend refused the capabilities request", "cell", cell, "error", err.Error())
		unavailable(&st, now)
	case err != nil:
		logger.Info("cell capabilities unreadable; keeping the last ones until they are stale",
			"cell", cell, "error", err.Error())
		st.Available = st.Available && fresh(st.ObservedAt, now)
	default:
		ApplyCapabilities(&st, loc.Name, caps, now)
	}
	return st
}

// definitiveRefusal reports whether the backend refused the request for a
// reason that will not pass on its own: it runs another API major
// (VersionUnsupported), refuses the cell named in the request
// (Unauthorized), or is disabled (ServiceDisabled). Transport failures are
// not definitive.
func definitiveRefusal(err error) bool {
	reason, ok := backendv1.RefusalReason(err)
	if !ok {
		return false
	}
	switch reason {
	case backendv1.ReasonVersionUnsupported, backendv1.ReasonUnauthorized, backendv1.ReasonServiceDisabled:
		return true
	default:
		return false
	}
}

// unavailable marks the location unavailable and drops capabilities that no
// longer describe it.
func unavailable(st *lookingglassv1alpha.LookingGlassLocationStatus, now time.Time) {
	observedAt := metav1.NewTime(now.Truncate(time.Second))
	st.Available, st.VantagePoints, st.Limits, st.ObservedAt = false, nil, nil, &observedAt
}

// ApplyCapabilities writes a cell's capabilities for location into st and
// decides availability by the contract's rules.
func ApplyCapabilities(st *lookingglassv1alpha.LookingGlassLocationStatus, location string, caps *backendv1.GetCapabilitiesResponse, now time.Time) {
	observed := now
	if g := caps.GetGeneratedAt(); g != nil && g.IsValid() && g.AsTime().Before(now) {
		observed = g.AsTime()
	}
	// The API server keeps seconds only; truncating here keeps a re-read
	// object equal to what was written.
	observedAt := metav1.NewTime(observed.Truncate(time.Second))
	st.ObservedAt = &observedAt

	if caps.GetApiMajor() != backendv1.APIMajor {
		// The rest of the response cannot be read under another major.
		st.Available, st.VantagePoints, st.Limits = false, nil, nil
		return
	}
	idx := slices.IndexFunc(caps.GetLocations(), func(l *backendv1.LocationCapabilities) bool {
		return l.GetLocation() == location
	})
	var lc *backendv1.LocationCapabilities
	if idx >= 0 {
		lc = caps.GetLocations()[idx]
	}
	st.VantagePoints = vantagePoints(lc)
	st.Limits = limits(caps.GetLimits())
	st.Available = caps.GetEnabled() && lc.GetEligibleRouters() > 0 && fresh(st.ObservedAt, now)
}

func vantagePoints(lc *backendv1.LocationCapabilities) []lookingglassv1alpha.VantagePointCapabilities {
	var diags []lookingglassv1alpha.DiagnosticCapability
	for _, op := range lc.GetOperations() {
		t, ok := diagnosticTypes[op.GetType()]
		if !ok || slices.ContainsFunc(diags, func(d lookingglassv1alpha.DiagnosticCapability) bool { return d.Type == t }) {
			continue
		}
		d := lookingglassv1alpha.DiagnosticCapability{Type: t}
		for _, f := range op.GetAddressFamilies() {
			if af, ok := addressFamilies[f]; ok && !slices.Contains(d.AddressFamilies, af) {
				d.AddressFamilies = append(d.AddressFamilies, af)
			}
		}
		diags = append(diags, d)
	}
	if len(diags) == 0 {
		return nil
	}
	return []lookingglassv1alpha.VantagePointCapabilities{{
		Type:        lookingglassv1alpha.VantagePointRouter,
		Diagnostics: diags,
	}}
}

func limits(l *backendv1.Limits) *lookingglassv1alpha.LocationLimits {
	return &lookingglassv1alpha.LocationLimits{
		ConnectWindow:    &metav1.Duration{Duration: session.ConnectionWindow},
		ExecutionTimeout: &metav1.Duration{Duration: session.ExecutionTimeout},
		MaxRouters:       int32(min(l.GetMaxRouters(), math.MaxInt32)),
	}
}

var diagnosticTypes = map[backendv1.DiagnosticType]lookingglassv1alpha.DiagnosticType{
	backendv1.DiagnosticType_DIAGNOSTIC_TYPE_ROUTE_LOOKUP: lookingglassv1alpha.DiagnosticRouteLookup,
	backendv1.DiagnosticType_DIAGNOSTIC_TYPE_BGP_SUMMARY:  lookingglassv1alpha.DiagnosticBGPSummary,
	backendv1.DiagnosticType_DIAGNOSTIC_TYPE_PING:         lookingglassv1alpha.DiagnosticPing,
	backendv1.DiagnosticType_DIAGNOSTIC_TYPE_TRACEROUTE:   lookingglassv1alpha.DiagnosticTraceroute,
}

var addressFamilies = map[backendv1.AddressFamily]lookingglassv1alpha.AddressFamily{
	backendv1.AddressFamily_ADDRESS_FAMILY_IPV4: lookingglassv1alpha.AddressFamilyIPv4,
	backendv1.AddressFamily_ADDRESS_FAMILY_IPV6: lookingglassv1alpha.AddressFamilyIPv6,
}

// fresh reports whether capabilities observed at t are young enough for
// admission to accept.
func fresh(t *metav1.Time, now time.Time) bool {
	return t != nil && now.Sub(t.Time) <= admission.CapabilityMaxAge
}

// requeueAfter refreshes on the regular interval, or sooner when the
// capabilities would go stale first.
func requeueAfter(st *lookingglassv1alpha.LookingGlassLocationStatus, now time.Time) time.Duration {
	next := RefreshInterval
	if st.Available && st.ObservedAt != nil {
		// One second past the limit, so the reconcile sees them stale.
		if untilStale := st.ObservedAt.Add(admission.CapabilityMaxAge + time.Second).Sub(now); untilStale < next {
			next = max(untilStale, time.Second)
		}
	}
	return next
}
