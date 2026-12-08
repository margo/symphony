package resourcematcher

import (
	"fmt"
	"strings"

	margoNonStdAPI "github.com/margo/sandbox/non-standard/generatedCode/wfm/nbi"
	constraintsCommon "github.com/margo/sandbox/shared-lib/constraints/common"
	"github.com/margo/sandbox/shared-lib/quantity"
	margoStdAPI "github.com/margo/sandbox/standard/generatedCode/wfm/sbi"
)

type l3CacheHandler struct{}

var _ resourceHandler = l3CacheHandler{}

func getCacheRequirements(constraints *margoNonStdAPI.DeviceConstraints) []margoNonStdAPI.DeploymentCacheRequirement {
	if constraints == nil || constraints.CapacityRequirements == nil || constraints.CapacityRequirements.Cache == nil {
		return nil
	}
	return *constraints.CapacityRequirements.Cache
}

func parseCacheRequirement(cacheReq margoNonStdAPI.DeploymentCacheRequirement, scope string) (margoStdAPI.DeploymentCacheRequirement, error) {
	size := strings.TrimSpace(cacheReq.Size)
	if size == "" {
		return margoStdAPI.DeploymentCacheRequirement{}, fmt.Errorf("%w: missing cache size for %s", ErrInvalidCapacity, scope)
	}
	if cacheReq.Level != margoNonStdAPI.L3 {
		return margoStdAPI.DeploymentCacheRequirement{}, fmt.Errorf("%w: %s requests unsupported cache level %q (only l3 is supported)",
			ErrInvalidCapacity, scope, cacheReq.Level,
		)
	}

	if _, err := parseBinarySizeBytes(size); err != nil {
		return margoStdAPI.DeploymentCacheRequirement{}, fmt.Errorf("%w: invalid cache size for %s: %w", ErrInvalidCapacity, scope, err)
	}

	alloc := margoNonStdAPI.DeploymentCacheRequirementAllocation(strings.ToLower(strings.TrimSpace(string(cacheReq.Allocation))))
	switch alloc {
	case margoNonStdAPI.DeploymentCacheRequirementAllocationShared,
		margoNonStdAPI.DeploymentCacheRequirementAllocationExclusive:
	default:
		return margoStdAPI.DeploymentCacheRequirement{}, fmt.Errorf("%w: %s requests unsupported cache allocation %q (expected shared or exclusive)",
			ErrInvalidCapacity, scope, cacheReq.Allocation,
		)
	}

	return margoStdAPI.DeploymentCacheRequirement{
		Allocation: margoStdAPI.DeploymentCacheRequirementAllocation(alloc),
		Level:      margoStdAPI.DeploymentCacheRequirementLevel(cacheReq.Level),
		Size:       &size,
	}, nil
}

func (l3CacheHandler) parse(sources []scopedDeviceConstraints, req *Request) error {
	var reqs []margoStdAPI.DeploymentCacheRequirement

	for _, src := range sources {
		for _, cacheReq := range getCacheRequirements(src.constraints) {
			parsed, err := parseCacheRequirement(cacheReq, src.scope)
			if err != nil {
				return err
			}
			reqs = append(reqs, parsed)
		}
	}

	if len(reqs) > 0 {
		req.Requirements.Cache = &reqs
	}
	return nil
}

func (l3CacheHandler) allocatedCapacity(req Request, dst *constraintsCommon.AllocatedCapacity) {
	if req.Requirements.Cache == nil {
		return
	}
	for _, cache := range *req.Requirements.Cache {
		if cache.Level == margoStdAPI.DeploymentCacheRequirementLevelL3 &&
			cache.Allocation == margoStdAPI.DeploymentCacheRequirementAllocationExclusive &&
			cache.Size != nil {
			if q, err := quantity.Parse(*cache.Size); err == nil {
				dst.ExclusiveL3CacheBytes += q.Bytes()
			}
		}
	}
}

func (l3CacheHandler) merge(dst *Request, src Request) {
	if src.Requirements.Cache == nil || len(*src.Requirements.Cache) == 0 {
		return
	}
	var merged []margoStdAPI.DeploymentCacheRequirement
	if dst.Requirements.Cache != nil {
		merged = *dst.Requirements.Cache
	}
	merged = append(merged, *src.Requirements.Cache...)
	dst.Requirements.Cache = &merged
}

func (l3CacheHandler) hasRequirements(req Request) bool {
	return req.Requirements.Cache != nil && len(*req.Requirements.Cache) > 0
}

func parseBinarySizeBytes(raw string) (int64, error) {
	q, err := quantity.Parse(raw)
	if err != nil {
		return 0, err
	}
	if q.Bytes() <= 0 {
		return 0, fmt.Errorf("size must be > 0 in %q", raw)
	}
	return q.Bytes(), nil
}
