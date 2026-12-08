package resourcematcher

import (
	"errors"
	"fmt"

	margoNonStdAPI "github.com/margo/sandbox/non-standard/generatedCode/wfm/nbi"
	constraintsCommon "github.com/margo/sandbox/shared-lib/constraints/common"
	"github.com/margo/sandbox/shared-lib/constraints/engine/capacity"
	margoStdAPI "github.com/margo/sandbox/standard/generatedCode/wfm/sbi"
)

var (
	// ErrInvalidCapacity indicates a malformed or invalid capacity requirement or stored value.
	ErrInvalidCapacity = errors.New("invalid capacity requirement")
	// ErrInsufficientCapacity indicates the target device does not support or lacks sufficient capacity.
	ErrInsufficientCapacity = errors.New("insufficient device capacity")
)

// Request holds a deployment's normalized capacity requirements.
type Request struct {
	Requirements margoStdAPI.CapacityRequirements
}

type scopedDeviceConstraints struct {
	scope       string
	constraints *margoNonStdAPI.DeviceConstraints
}

type resourceHandler interface {
	parse(sources []scopedDeviceConstraints, req *Request) error
	allocatedCapacity(req Request, dst *constraintsCommon.AllocatedCapacity)
	merge(dst *Request, src Request)
	hasRequirements(req Request) bool
}

func resolveScopedDeviceConstraints(profile *margoNonStdAPI.DeploymentExecutionProfile) (*scopedDeviceConstraints, []scopedDeviceConstraints, error) {
	sources := make([]scopedDeviceConstraints, 0, len(profile.Components))
	for _, comp := range profile.Components {
		depComp, err := comp.AsDeploymentProfileComponent()
		if err != nil {
			return nil, nil, fmt.Errorf("%w: failed to parse deployment profile component: %w", ErrInvalidCapacity, err)
		}
		if depComp.DeviceConstraints == nil {
			continue
		}
		sources = append(sources, scopedDeviceConstraints{
			scope:       fmt.Sprintf("component %q", depComp.Name),
			constraints: depComp.DeviceConstraints,
		})
	}

	var profileSource *scopedDeviceConstraints
	if profile.DeviceConstraints != nil {
		profileSource = &scopedDeviceConstraints{
			scope:       "deployment profile",
			constraints: profile.DeviceConstraints,
		}
	}

	return profileSource, sources, nil
}

// ResourceMatcher delegates deployment resource parsing, merging, allocation accounting,
// and capacity checking across its registered resource handlers.
type ResourceMatcher struct {
	handlers []resourceHandler
}

// NewResourceMatcher returns a ResourceMatcher configured with the CPU and L3 cache handlers.
func NewResourceMatcher() *ResourceMatcher {
	return &ResourceMatcher{
		handlers: []resourceHandler{
			cpuHandler{},
			l3CacheHandler{},
		},
	}
}

// ParseRequest decodes a deployment profile once and resolves capacity requirements
// across all registered resource handlers.
//
// Precedence is resolved per resource type: if any component declares requirements
// for a given resource (e.g., CPU or cache), those component-level requirements are
// used; otherwise, the profile-level DeviceConstraints are checked as a fallback.
func (m *ResourceMatcher) ParseRequest(profile *margoNonStdAPI.DeploymentExecutionProfile) (Request, error) {
	if profile == nil {
		return Request{}, nil
	}

	profileSource, componentSources, err := resolveScopedDeviceConstraints(profile)
	if err != nil {
		return Request{}, err
	}
	if profileSource == nil && len(componentSources) == 0 {
		return Request{}, nil
	}

	var req Request
	for _, handler := range m.handlers {
		if len(componentSources) > 0 {
			if err := handler.parse(componentSources, &req); err != nil {
				return Request{}, err
			}
		}
		if !handler.hasRequirements(req) && profileSource != nil {
			if err := handler.parse([]scopedDeviceConstraints{*profileSource}, &req); err != nil {
				return Request{}, err
			}
		}
	}

	return req, nil
}

// AreRequirementsEmpty reports whether req declares no requirements across any registered handler.
func (m *ResourceMatcher) AreRequirementsEmpty(req Request) bool {
	for _, handler := range m.handlers {
		if handler.hasRequirements(req) {
			return false
		}
	}
	return true
}

// Merge appends the normalized capacity requirements from src into dst across all registered handlers.
func (m *ResourceMatcher) Merge(dst *Request, src Request) {
	for _, handler := range m.handlers {
		handler.merge(dst, src)
	}
}

// AllocatedCapacity derives the exclusively reserved capacity from req across all registered handlers.
func (m *ResourceMatcher) AllocatedCapacity(req Request) constraintsCommon.AllocatedCapacity {
	var allocated constraintsCommon.AllocatedCapacity
	for _, handler := range m.handlers {
		handler.allocatedCapacity(req, &allocated)
	}
	return allocated
}

// CheckCapacity verifies that the target device supports and has sufficient remaining
// capacity for req, accounting for capacity already reserved by active deployments.
func (m *ResourceMatcher) CheckCapacity(device *margoStdAPI.DeviceCapabilitiesManifest, req Request,
	reserved constraintsCommon.AllocatedCapacity,
) error {
	if m.AreRequirementsEmpty(req) {
		return nil
	}
	if device == nil {
		return fmt.Errorf("%w: device capabilities are missing", ErrInsufficientCapacity)
	}

	ok, reason, err := capacity.New(*device).CheckEligibilityWithUsage(&req.Requirements, reserved)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidCapacity, err)
	}
	if !ok {
		return fmt.Errorf("%w: %s", ErrInsufficientCapacity, reason)
	}

	return nil
}
