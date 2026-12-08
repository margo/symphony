package resourcematcher

import (
	"math"
	"testing"

	margoNonStdAPI "github.com/margo/sandbox/non-standard/generatedCode/wfm/nbi"
	constraintsCommon "github.com/margo/sandbox/shared-lib/constraints/common"
	"github.com/margo/sandbox/shared-lib/pointers"
	margoStdAPI "github.com/margo/sandbox/standard/generatedCode/wfm/sbi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func createTestDeviceWithCPUs(isolatedCores float32, sharedCores float32) *margoStdAPI.DeviceCapabilitiesManifest {
	var caps margoStdAPI.DeviceCapabilitiesManifest
	caps.Properties.Id = "test-device-cpu"
	caps.Properties.Cpus = &[]struct {
		Architecture *margoStdAPI.DeviceCapabilitiesManifestPropertiesCpusArchitecture `json:"architecture,omitempty"`
		Class        *margoStdAPI.DeviceCapabilitiesManifestPropertiesCpusClass        `json:"class,omitempty"`
		Cores        float32                                                           `json:"cores"`
		Frequency    *struct {
			BaseMHz *float32 `json:"baseMHz,omitempty"`
			MaxMHz  *float32 `json:"maxMHz,omitempty"`
		} `json:"frequency,omitempty"`
		Type *margoStdAPI.DeviceCapabilitiesManifestPropertiesCpusType `json:"type,omitempty"`
	}{
		{
			Cores: isolatedCores,
			Type:  pointers.Ptr(margoStdAPI.DeviceCapabilitiesManifestPropertiesCpusTypeIsolated),
		},
		{
			Cores: sharedCores,
			Type:  pointers.Ptr(margoStdAPI.DeviceCapabilitiesManifestPropertiesCpusTypeShared),
		},
	}

	return &caps
}

func createCPUConstraints(reqs ...margoNonStdAPI.DeploymentCpuRequirement) *margoNonStdAPI.DeviceConstraints {
	reqsCopy := append([]margoNonStdAPI.DeploymentCpuRequirement(nil), reqs...)
	return &margoNonStdAPI.DeviceConstraints{
		CapacityRequirements: &margoNonStdAPI.CapacityRequirements{
			Cpu: &reqsCopy,
		},
	}
}

func isolatedCPUReq(cores float32) margoNonStdAPI.DeploymentCpuRequirement {
	return margoNonStdAPI.DeploymentCpuRequirement{
		Type:  pointers.Ptr(margoNonStdAPI.DeploymentCpuRequirementTypeIsolated),
		Cores: cores,
	}
}

func sharedCPUReq(cores float32) margoNonStdAPI.DeploymentCpuRequirement {
	return margoNonStdAPI.DeploymentCpuRequirement{
		Type:  pointers.Ptr(margoNonStdAPI.DeploymentCpuRequirementTypeShared),
		Cores: cores,
	}
}

func createTestProfileWithCPU(t *testing.T, profileCores *float32, compCores *float32) margoNonStdAPI.DeploymentExecutionProfile {
	t.Helper()

	profile := margoNonStdAPI.DeploymentExecutionProfile{
		Type: margoNonStdAPI.DeploymentExecutionProfileTypeCompose,
	}

	if profileCores != nil {
		profile.DeviceConstraints = createCPUConstraints(isolatedCPUReq(*profileCores))
	}

	if compCores != nil {
		comp := margoNonStdAPI.DeploymentProfileComponent{
			Name:              "comp-cpu",
			DeviceConstraints: createCPUConstraints(isolatedCPUReq(*compCores)),
		}
		var item margoNonStdAPI.DeploymentExecutionProfile_Components_Item
		require.NoError(t, item.FromDeploymentProfileComponent(comp))
		profile.Components = []margoNonStdAPI.DeploymentExecutionProfile_Components_Item{item}
	}

	return profile
}

func checkCPUCapacity(
	device *margoStdAPI.DeviceCapabilitiesManifest,
	reserved constraintsCommon.AllocatedCapacity,
	profile *margoNonStdAPI.DeploymentExecutionProfile,
) (float32, error) {
	matcher := NewResourceMatcher()
	req, err := matcher.ParseRequest(profile)
	if err != nil {
		return 0, err
	}
	if err := matcher.CheckCapacity(device, req, reserved); err != nil {
		return 0, err
	}
	return matcher.AllocatedCapacity(req).IsolatedCPUCores, nil
}

func TestValidateRequestedCpuCapacity_ComponentAndProfileResolution(t *testing.T) {
	device := createTestDeviceWithCPUs(4.0, 4.0)

	t.Run("component isolated CPU overrides profile isolated CPU", func(t *testing.T) {
		// Profile requests 8.0 cores (exceeds device's 4.0 isolated), but component requests 2.0 (fits)
		profile := createTestProfileWithCPU(t, pointers.Ptr(float32(8.0)), pointers.Ptr(float32(2.0)))

		requested, err := checkCPUCapacity(device, constraintsCommon.AllocatedCapacity{}, &profile)
		require.NoError(t, err)
		assert.Equal(t, float32(2.0), requested)
	})

	t.Run("component shared CPU overrides profile isolated CPU", func(t *testing.T) {
		// Profile requests 8.0 isolated cores, but component overrides CPU requirements with 2.0 shared cores
		profile := margoNonStdAPI.DeploymentExecutionProfile{
			Type:              margoNonStdAPI.DeploymentExecutionProfileTypeCompose,
			DeviceConstraints: createCPUConstraints(isolatedCPUReq(8.0)),
		}
		comp := margoNonStdAPI.DeploymentProfileComponent{
			Name:              "comp-shared-only",
			DeviceConstraints: createCPUConstraints(sharedCPUReq(2.0)),
		}
		var item margoNonStdAPI.DeploymentExecutionProfile_Components_Item
		require.NoError(t, item.FromDeploymentProfileComponent(comp))
		profile.Components = []margoNonStdAPI.DeploymentExecutionProfile_Components_Item{item}

		requested, err := checkCPUCapacity(device, constraintsCommon.AllocatedCapacity{}, &profile)
		require.NoError(t, err)
		assert.Equal(t, float32(0), requested)
	})

	t.Run("falls back to profile CPU when components specify no CPU requirements", func(t *testing.T) {
		profile := createTestProfileWithCPU(t, pointers.Ptr(float32(3.0)), nil)
		compWithoutCPU := margoNonStdAPI.DeploymentProfileComponent{Name: "comp-no-cpu"}
		var item margoNonStdAPI.DeploymentExecutionProfile_Components_Item
		require.NoError(t, item.FromDeploymentProfileComponent(compWithoutCPU))
		profile.Components = []margoNonStdAPI.DeploymentExecutionProfile_Components_Item{item}

		requested, err := checkCPUCapacity(device, constraintsCommon.AllocatedCapacity{}, &profile)
		require.NoError(t, err)
		assert.Equal(t, float32(3.0), requested)
	})

	t.Run("profile fallback sums multiple isolated and shared entries and rejects over-capacity", func(t *testing.T) {
		profile := margoNonStdAPI.DeploymentExecutionProfile{
			Type: margoNonStdAPI.DeploymentExecutionProfileTypeCompose,
			DeviceConstraints: createCPUConstraints(
				isolatedCPUReq(1.0),
				isolatedCPUReq(10.0),
				sharedCPUReq(1.0),
			),
		}
		compWithoutConstraints := margoNonStdAPI.DeploymentProfileComponent{Name: "caterpillar"}
		var item margoNonStdAPI.DeploymentExecutionProfile_Components_Item
		require.NoError(t, item.FromDeploymentProfileComponent(compWithoutConstraints))
		profile.Components = []margoNonStdAPI.DeploymentExecutionProfile_Components_Item{item}

		_, err := checkCPUCapacity(device, constraintsCommon.AllocatedCapacity{}, &profile)
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrInsufficientCapacity)

		largeDevice := createTestDeviceWithCPUs(12.0, 4.0)
		requested, err := checkCPUCapacity(largeDevice, constraintsCommon.AllocatedCapacity{}, &profile)
		require.NoError(t, err)
		assert.Equal(t, float32(11.0), requested)
	})

	t.Run("falls back to profile CPU when components declare only cache or non-CPU DeviceConstraints", func(t *testing.T) {
		profile := margoNonStdAPI.DeploymentExecutionProfile{
			Type: margoNonStdAPI.DeploymentExecutionProfileTypeHelm,
			DeviceConstraints: createCPUConstraints(
				isolatedCPUReq(1.0),
				isolatedCPUReq(1.0),
				sharedCPUReq(1.0),
			),
		}
		compWithCacheOnly := margoNonStdAPI.DeploymentProfileComponent{
			Name: "caterpillar",
			DeviceConstraints: &margoNonStdAPI.DeviceConstraints{
				CapacityRequirements: &margoNonStdAPI.CapacityRequirements{
					Cache: &[]margoNonStdAPI.DeploymentCacheRequirement{
						{
							Level:      margoNonStdAPI.L3,
							Allocation: margoNonStdAPI.DeploymentCacheRequirementAllocationExclusive,
							Size:       "8Mi",
						},
					},
				},
			},
		}
		var item margoNonStdAPI.DeploymentExecutionProfile_Components_Item
		require.NoError(t, item.FromDeploymentProfileComponent(compWithCacheOnly))
		profile.Components = []margoNonStdAPI.DeploymentExecutionProfile_Components_Item{item}

		matcher := NewResourceMatcher()
		req, err := matcher.ParseRequest(&profile)
		require.NoError(t, err)

		allocated := matcher.AllocatedCapacity(req)
		assert.Equal(t, float32(2.0), allocated.IsolatedCPUCores)
		assert.Equal(t, int64(8*1024*1024), allocated.ExclusiveL3CacheBytes)

		// Device with only 1 isolated core must reject the profile-level 2 isolated cores
		smallDevice := createTestDeviceWithCPUs(1.0, 4.0)
		smallDevice.Properties.Cache = createTestDeviceWithCache("16Mi", []margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheAllocationTypes{
			margoStdAPI.DeviceCapabilitiesManifestPropertiesCacheAllocationTypesExclusive,
		}).Properties.Cache
		err = matcher.CheckCapacity(smallDevice, req, constraintsCommon.AllocatedCapacity{})
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrInsufficientCapacity)
	})

	t.Run("sums ceiled isolated CPU across multiple components", func(t *testing.T) {
		comp1 := margoNonStdAPI.DeploymentProfileComponent{
			Name:              "comp-1",
			DeviceConstraints: createCPUConstraints(isolatedCPUReq(1.5)), // ceils to 2.0
		}
		comp2 := margoNonStdAPI.DeploymentProfileComponent{
			Name:              "comp-2",
			DeviceConstraints: createCPUConstraints(isolatedCPUReq(2.0)),
		}
		var item1, item2 margoNonStdAPI.DeploymentExecutionProfile_Components_Item
		require.NoError(t, item1.FromDeploymentProfileComponent(comp1))
		require.NoError(t, item2.FromDeploymentProfileComponent(comp2))

		profile := margoNonStdAPI.DeploymentExecutionProfile{
			Type:       margoNonStdAPI.DeploymentExecutionProfileTypeCompose,
			Components: []margoNonStdAPI.DeploymentExecutionProfile_Components_Item{item1, item2},
		}

		requested, err := checkCPUCapacity(device, constraintsCommon.AllocatedCapacity{}, &profile)
		require.NoError(t, err)
		assert.Equal(t, float32(4.0), requested)
	})
}

func TestValidateRequestedCpuCapacity_CapacityLimitsAndEpsilon(t *testing.T) {
	t.Run("capacity exceeded returns zero and error", func(t *testing.T) {
		device := createTestDeviceWithCPUs(4.0, 0.0)
		reserved := constraintsCommon.AllocatedCapacity{IsolatedCPUCores: 3.0}

		// Needs 2.0 cores -> 3.0 allocated + 2.0 = 5.0 > 4.0 -> should fail and return 0
		oversizedProfile := createTestProfileWithCPU(t, nil, pointers.Ptr(float32(2.0)))
		req, err := checkCPUCapacity(device, reserved, &oversizedProfile)
		require.Error(t, err)
		assert.Equal(t, float32(0), req)
		assert.Contains(t, err.Error(), "insufficient isolated cpu cores")
	})

	t.Run("exact remaining capacity fits", func(t *testing.T) {
		device := createTestDeviceWithCPUs(4.0, 0.0)
		reserved := constraintsCommon.AllocatedCapacity{IsolatedCPUCores: 3.0}

		fittingProfile := createTestProfileWithCPU(t, nil, pointers.Ptr(float32(1.0)))
		req, err := checkCPUCapacity(device, reserved, &fittingProfile)
		require.NoError(t, err)
		assert.Equal(t, float32(1.0), req)
	})

	t.Run("fractional isolated request ceils to whole core", func(t *testing.T) {
		device := createTestDeviceWithCPUs(1.0, 0.0)

		profile := createTestProfileWithCPU(t, nil, pointers.Ptr(float32(0.1)))
		req, err := checkCPUCapacity(device, constraintsCommon.AllocatedCapacity{}, &profile)
		require.NoError(t, err)
		assert.Equal(t, float32(1.0), req)
	})
}

func TestValidateRequestedCpuCapacity_InactiveDeploymentsAndEdgeCases(t *testing.T) {
	t.Run("only active deployment allocations are counted", func(t *testing.T) {
		device := createTestDeviceWithCPUs(4.0, 0.0)
		// Inactive records are filtered by the database caller before passing allocations here.
		profile := createTestProfileWithCPU(t, nil, pointers.Ptr(float32(4.0)))
		req, err := checkCPUCapacity(device, constraintsCommon.AllocatedCapacity{}, &profile)
		require.NoError(t, err)
		assert.Equal(t, float32(4.0), req)

		reserved := constraintsCommon.AllocatedCapacity{IsolatedCPUCores: 4.0}
		_, err = checkCPUCapacity(device, reserved, &profile)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "insufficient isolated cpu cores")
	})

	t.Run("zero requested isolated cores succeeds even if device is nil or over-committed", func(t *testing.T) {
		overcommitted := constraintsCommon.AllocatedCapacity{IsolatedCPUCores: 8.0}
		device := createTestDeviceWithCPUs(4.0, 0.0)
		emptyProfile := createTestProfileWithCPU(t, nil, nil)

		req, err := checkCPUCapacity(device, overcommitted, &emptyProfile)
		require.NoError(t, err)
		assert.Equal(t, float32(0), req)

		req, err = checkCPUCapacity(nil, constraintsCommon.AllocatedCapacity{}, nil)
		require.NoError(t, err)
		assert.Equal(t, float32(0), req)
	})

	t.Run("nil device fails cleanly when isolated cores are requested", func(t *testing.T) {
		profile := createTestProfileWithCPU(t, nil, pointers.Ptr(float32(1.0)))
		req, err := checkCPUCapacity(nil, constraintsCommon.AllocatedCapacity{}, &profile)
		require.Error(t, err)
		assert.Equal(t, float32(0), req)
		assert.ErrorIs(t, err, ErrInsufficientCapacity)
	})

	t.Run("nil cpu type is preserved and does not allocate isolated cores", func(t *testing.T) {
		device := createTestDeviceWithCPUs(0.0, 4.0)
		profile := margoNonStdAPI.DeploymentExecutionProfile{
			Type: margoNonStdAPI.DeploymentExecutionProfileTypeCompose,
			DeviceConstraints: createCPUConstraints(margoNonStdAPI.DeploymentCpuRequirement{
				Cores: 2.0,
			}),
		}

		matcher := NewResourceMatcher()
		req, err := matcher.ParseRequest(&profile)
		require.NoError(t, err)
		require.NotNil(t, req.Requirements.Cpu)
		require.Len(t, *req.Requirements.Cpu, 1)
		assert.Nil(t, (*req.Requirements.Cpu)[0].Type)
		assert.Equal(t, float32(2.0), (*req.Requirements.Cpu)[0].Cores)

		require.NoError(t, matcher.CheckCapacity(device, req, constraintsCommon.AllocatedCapacity{}))
		assert.Equal(t, float32(0), matcher.AllocatedCapacity(req).IsolatedCPUCores)
	})

	t.Run("rejects zero, negative, NaN, and Inf core counts regardless of type", func(t *testing.T) {
		device := createTestDeviceWithCPUs(4.0, 4.0)

		// Component-level negative core count
		negativeCompProfile := createTestProfileWithCPU(t, nil, pointers.Ptr(float32(-1.0)))
		_, err := checkCPUCapacity(device, constraintsCommon.AllocatedCapacity{}, &negativeCompProfile)
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrInvalidCapacity)
		assert.Contains(t, err.Error(), "core count must be > 0")

		// Zero core count rejected for isolated, shared, and omitted cpu type
		for _, zeroReq := range []margoNonStdAPI.DeploymentCpuRequirement{
			isolatedCPUReq(0),
			sharedCPUReq(0),
			{Cores: 0},
		} {
			profile := margoNonStdAPI.DeploymentExecutionProfile{
				Type:              margoNonStdAPI.DeploymentExecutionProfileTypeCompose,
				DeviceConstraints: createCPUConstraints(zeroReq),
			}
			_, err := checkCPUCapacity(device, constraintsCommon.AllocatedCapacity{}, &profile)
			require.Error(t, err)
			assert.ErrorIs(t, err, ErrInvalidCapacity)
			assert.Contains(t, err.Error(), "core count must be > 0")
		}

		// NaN and Inf core counts (cannot be JSON-marshaled into DeploymentExecutionProfile_Components_Item)
		for _, invalidCores := range []float32{0, -1.0, float32(math.NaN()), float32(math.Inf(1))} {
			var req Request
			err := (cpuHandler{}).parse([]scopedDeviceConstraints{{
				scope:       `component "comp-invalid"`,
				constraints: createCPUConstraints(isolatedCPUReq(invalidCores)),
			}}, &req)
			require.Error(t, err)
			assert.ErrorIs(t, err, ErrInvalidCapacity)
		}

		// Negative reserved isolated cores
		badReserved := constraintsCommon.AllocatedCapacity{IsolatedCPUCores: -2.0}
		validProfile := createTestProfileWithCPU(t, nil, pointers.Ptr(float32(1.0)))
		_, err = checkCPUCapacity(device, badReserved, &validProfile)
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrInvalidCapacity)
		assert.Contains(t, err.Error(), "invalid allocated isolated cpu cores")
	})
}
