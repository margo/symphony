package resourcematcher

import (
	"encoding/json"
	"testing"

	margoNonStdAPI "github.com/margo/sandbox/non-standard/generatedCode/wfm/nbi"
	"github.com/margo/sandbox/shared-lib/quantity"
	margoStdAPI "github.com/margo/sandbox/standard/generatedCode/wfm/sbi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func strPtr(s string) *string {
	return &s
}

func createTestDeviceWithCache(totalL3Size string, allocTypes []margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheAllocationTypes) *margoStdAPI.DeviceCapabilitiesManifest {
	var caps margoStdAPI.DeviceCapabilitiesManifest
	caps.Properties.Id = "test-device-1"
	caps.Properties.Cache = &[]struct {
		AllocationTypes []margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheAllocationTypes `json:"allocationTypes"`
		Level           margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheLevel             `json:"level"`
		Size            string                                                                 `json:"size"`
	}{
		{
			Level:           margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheLevelL3,
			AllocationTypes: allocTypes,
			Size:            totalL3Size,
		},
	}

	return &caps
}

func createTestDeploymentWithCache(profileCache *string, compCache *string, allocation margoNonStdAPI.DeploymentCacheRequirementAllocation) margoNonStdAPI.ApplicationDeploymentManifestResp {
	dep := margoNonStdAPI.ApplicationDeploymentManifestResp{
		Spec: margoNonStdAPI.ApplicationDeploymentSpec{
			DeploymentProfile: margoNonStdAPI.DeploymentExecutionProfile{
				Type: margoNonStdAPI.DeploymentExecutionProfileTypeCompose,
			},
		},
	}

	if profileCache != nil {
		dep.Spec.DeploymentProfile.DeviceConstraints = &margoNonStdAPI.DeviceConstraints{
			CapacityRequirements: &margoNonStdAPI.CapacityRequirements{
				Cache: &[]margoNonStdAPI.DeploymentCacheRequirement{
					{
						Level:      margoNonStdAPI.L3,
						Allocation: allocation,
						Size:       *profileCache,
					},
				},
			},
		}
	}

	if compCache != nil {
		comp := margoNonStdAPI.DeploymentProfileComponent{
			Name: "comp-1",
			DeviceConstraints: &margoNonStdAPI.DeviceConstraints{
				CapacityRequirements: &margoNonStdAPI.CapacityRequirements{
					Cache: &[]margoNonStdAPI.DeploymentCacheRequirement{
						{
							Level:      margoNonStdAPI.L3,
							Allocation: allocation,
							Size:       *compCache,
						},
					},
				},
			},
		}
		raw, _ := json.Marshal(comp)
		var item margoNonStdAPI.DeploymentExecutionProfile_Components_Item
		_ = json.Unmarshal(raw, &item)
		dep.Spec.DeploymentProfile.Components = []margoNonStdAPI.DeploymentExecutionProfile_Components_Item{item}
	}

	return dep
}

func sumExclusiveL3CacheBytes(req Request) int64 {
	if req.Requirements.Cache == nil {
		return 0
	}
	var total int64
	for _, cache := range *req.Requirements.Cache {
		if cache.Level == margoStdAPI.DeploymentCacheRequirementLevelL3 &&
			cache.Allocation == margoStdAPI.DeploymentCacheRequirementAllocationExclusive &&
			cache.Size != nil {
			if q, err := quantity.Parse(*cache.Size); err == nil {
				total += q.Bytes()
			}
		}
	}
	return total
}

func reservedExclusiveL3Cache(size string) Request {
	return Request{
		Requirements: margoStdAPI.CapacityRequirements{
			Cache: &[]margoStdAPI.DeploymentCacheRequirement{
				{
					Level:      margoStdAPI.DeploymentCacheRequirementLevelL3,
					Allocation: margoStdAPI.DeploymentCacheRequirementAllocationExclusive,
					Size:       &size,
				},
			},
		},
	}
}

func checkL3CacheCapacity(
	device *margoStdAPI.DeviceCapabilitiesManifest,
	reserved Request,
	profile *margoNonStdAPI.DeploymentExecutionProfile,
) (int64, error) {
	matcher := NewResourceMatcher()
	req, err := matcher.ParseRequest(profile)
	if err != nil {
		return 0, err
	}
	if err := matcher.CheckCapacity(device, req, reserved); err != nil {
		return 0, err
	}
	return sumExclusiveL3CacheBytes(req), nil
}

func TestHasDeviceCacheCapacityAndSupport_ComponentOverridesProfile(t *testing.T) {
	device := createTestDeviceWithCache("16Mi", []margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheAllocationTypes{
		margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheAllocationTypesExclusive,
		margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheAllocationTypesShared,
	})

	// Profile requests 32Mi (which exceeds device 16Mi), but Component overrides with 8Mi (which fits)
	dep := createTestDeploymentWithCache(strPtr("32Mi"), strPtr("8Mi"), margoNonStdAPI.DeploymentCacheRequirementAllocationExclusive)

	exclusiveBytes, err := checkL3CacheCapacity(device, Request{}, &dep.Spec.DeploymentProfile)
	require.NoError(t, err)
	assert.Equal(t, int64(8*1024*1024), exclusiveBytes)
}

func TestHasDeviceCacheCapacityAndSupport_FallsBackToProfile(t *testing.T) {
	device := createTestDeviceWithCache("16Mi", []margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheAllocationTypes{
		margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheAllocationTypesExclusive,
	})

	// No component cache constraints: falls back to profile-level 8Mi exclusive
	dep := createTestDeploymentWithCache(strPtr("8Mi"), nil, margoNonStdAPI.DeploymentCacheRequirementAllocationExclusive)
	exclusiveBytes, err := checkL3CacheCapacity(device, Request{}, &dep.Spec.DeploymentProfile)
	require.NoError(t, err)
	assert.Equal(t, int64(8*1024*1024), exclusiveBytes)

	// Profile-level 32Mi exceeds 16Mi device capacity
	oversized := createTestDeploymentWithCache(strPtr("32Mi"), nil, margoNonStdAPI.DeploymentCacheRequirementAllocationExclusive)
	_, err = checkL3CacheCapacity(device, Request{}, &oversized.Spec.DeploymentProfile)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrInsufficientCapacity)

	// Component declares only CPU constraints while profile declares exclusive L3 cache:
	// cache must still fall back to profile-level DeviceConstraints.
	mixed := createTestDeploymentWithCache(strPtr("8Mi"), nil, margoNonStdAPI.DeploymentCacheRequirementAllocationExclusive)
	compWithCPUOnly := margoNonStdAPI.DeploymentProfileComponent{
		Name:              "comp-cpu-only",
		DeviceConstraints: createCPUConstraints(isolatedCPUReq(1.0)),
	}
	var item margoNonStdAPI.DeploymentExecutionProfile_Components_Item
	require.NoError(t, item.FromDeploymentProfileComponent(compWithCPUOnly))
	mixed.Spec.DeploymentProfile.Components = []margoNonStdAPI.DeploymentExecutionProfile_Components_Item{item}

	deviceWithBoth := createTestDeviceWithCache("16Mi", []margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheAllocationTypes{
		margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheAllocationTypesExclusive,
	})
	deviceWithBoth.Properties.Cpus = createTestDeviceWithCPUs(4.0, 4.0).Properties.Cpus

	matcher := NewResourceMatcher()
	req, err := matcher.ParseRequest(&mixed.Spec.DeploymentProfile)
	require.NoError(t, err)
	require.NoError(t, matcher.CheckCapacity(deviceWithBoth, req, Request{}))
	assert.Equal(t, float32(1.0), sumIsolatedCPUCores(req))
	assert.Equal(t, int64(8*1024*1024), sumExclusiveL3CacheBytes(req))
}

func TestHasDeviceCacheCapacityAndSupport_UnsupportedAllocationType(t *testing.T) {
	// Device only supports shared cache
	device := createTestDeviceWithCache("16Mi", []margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheAllocationTypes{
		margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheAllocationTypesShared,
	})

	// Deployment requests exclusive cache
	dep := createTestDeploymentWithCache(nil, strPtr("8Mi"), margoNonStdAPI.DeploymentCacheRequirementAllocationExclusive)

	_, err := checkL3CacheCapacity(device, Request{}, &dep.Spec.DeploymentProfile)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrInsufficientCapacity)
}

func TestHasDeviceCacheCapacityAndSupport_CapacityLimits(t *testing.T) {
	device := createTestDeviceWithCache("16Mi", []margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheAllocationTypes{
		margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheAllocationTypesExclusive,
	})

	// Existing active deployment already claims 10Mi exclusive
	reserved := reservedExclusiveL3Cache("10Mi")

	// New deployment asks for 8Mi -> Total would be 18Mi > 16Mi
	newDep := createTestDeploymentWithCache(nil, strPtr("8Mi"), margoNonStdAPI.DeploymentCacheRequirementAllocationExclusive)
	_, err := checkL3CacheCapacity(device, reserved, &newDep.Spec.DeploymentProfile)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrInsufficientCapacity)

	// New deployment asks for 6Mi -> Total is 16Mi <= 16Mi, fits exactly
	fittingDep := createTestDeploymentWithCache(nil, strPtr("6Mi"), margoNonStdAPI.DeploymentCacheRequirementAllocationExclusive)
	exclusiveBytes, err := checkL3CacheCapacity(device, reserved, &fittingDep.Spec.DeploymentProfile)
	require.NoError(t, err)
	assert.Equal(t, int64(6*1024*1024), exclusiveBytes)
}

func TestParseBinarySizeBytes(t *testing.T) {
	tests := []struct {
		input    string
		expected int64
		hasError bool
	}{
		{"9216Ki", 9216 * 1024, false},
		{"16Mi", 16 * 1024 * 1024, false},
		{"1Gi", 1024 * 1024 * 1024, false},
		{"9216KiB", 0, true},
		{"16MiB", 0, true},
		{"1000KB", 0, true},
		{"1000B", 0, true},
		{"0Mi", 0, true},
		{"", 0, true},
		{"invalid", 0, true},
		{"-5Mi", 0, true},
		{"NaNB", 0, true},
		{"InfB", 0, true},
	}

	for _, tt := range tests {
		val, err := parseBinarySizeBytes(tt.input)
		if tt.hasError {
			assert.Error(t, err, "input: %s", tt.input)
		} else {
			assert.NoError(t, err, "input: %s", tt.input)
			assert.Equal(t, tt.expected, val, "input: %s", tt.input)
		}
	}
}

func TestHasDeviceCacheCapacityAndSupport_MissingOrZeroComponentCacheSize(t *testing.T) {
	device := createTestDeviceWithCache("16Mi", []margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheAllocationTypes{
		margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheAllocationTypesExclusive,
	})

	t.Run("component cache requirement with empty size returns error instead of falling back to profile", func(t *testing.T) {
		dep := createTestDeploymentWithCache(strPtr("8Mi"), nil, margoNonStdAPI.DeploymentCacheRequirementAllocationExclusive)
		comp := margoNonStdAPI.DeploymentProfileComponent{
			Name: "comp-empty-size",
			DeviceConstraints: &margoNonStdAPI.DeviceConstraints{
				CapacityRequirements: &margoNonStdAPI.CapacityRequirements{
					Cache: &[]margoNonStdAPI.DeploymentCacheRequirement{
						{
							Level:      margoNonStdAPI.L3,
							Allocation: margoNonStdAPI.DeploymentCacheRequirementAllocationExclusive,
							Size:       "",
						},
					},
				},
			},
		}
		var item margoNonStdAPI.DeploymentExecutionProfile_Components_Item
		require.NoError(t, item.FromDeploymentProfileComponent(comp))
		dep.Spec.DeploymentProfile.Components = []margoNonStdAPI.DeploymentExecutionProfile_Components_Item{item}

		_, err := checkL3CacheCapacity(device, Request{}, &dep.Spec.DeploymentProfile)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "missing cache size for component \"comp-empty-size\"")
	})

	t.Run("component cache requirement with zero size returns error instead of falling back to profile", func(t *testing.T) {
		dep := createTestDeploymentWithCache(strPtr("8Mi"), strPtr("0Mi"), margoNonStdAPI.DeploymentCacheRequirementAllocationExclusive)

		_, err := checkL3CacheCapacity(device, Request{}, &dep.Spec.DeploymentProfile)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid cache size for component \"comp-1\"")
	})
}
