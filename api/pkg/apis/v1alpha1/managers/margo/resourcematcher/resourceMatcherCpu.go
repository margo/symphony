package resourcematcher

import (
	"fmt"
	"math"

	margoNonStdAPI "github.com/margo/sandbox/non-standard/generatedCode/wfm/nbi"
	constraintsCommon "github.com/margo/sandbox/shared-lib/constraints/common"
	margoStdAPI "github.com/margo/sandbox/standard/generatedCode/wfm/sbi"
)

type cpuHandler struct{}

var _ resourceHandler = cpuHandler{}

func getCpuRequirements(constraints *margoNonStdAPI.DeviceConstraints) []margoNonStdAPI.DeploymentCpuRequirement {
	if constraints == nil || constraints.CapacityRequirements == nil || constraints.CapacityRequirements.Cpu == nil {
		return nil
	}
	return *constraints.CapacityRequirements.Cpu
}

func parseCpuRequirement(cpu margoNonStdAPI.DeploymentCpuRequirement, scope string) (margoStdAPI.DeploymentCpuRequirement, error) {
	if err := validateCoreCount(cpu.Cores); err != nil {
		return margoStdAPI.DeploymentCpuRequirement{}, fmt.Errorf("%w: invalid cpu requirement for %s: %w", ErrInvalidCapacity, scope, err)
	}

	dst := margoStdAPI.DeploymentCpuRequirement{
		Cores: cpu.Cores,
		Name:  cpu.Name,
	}

	if cpu.Type != nil {
		sbiType := margoStdAPI.DeploymentCpuRequirementType(*cpu.Type)
		switch sbiType {
		case margoStdAPI.DeploymentCpuRequirementTypeIsolated:
			dst.Cores = float32(math.Ceil(float64(cpu.Cores)))
		case margoStdAPI.DeploymentCpuRequirementTypeShared:
		default:
			return margoStdAPI.DeploymentCpuRequirement{}, fmt.Errorf("%w: unsupported cpu type %q for %s", ErrInvalidCapacity, sbiType, scope)
		}
		dst.Type = &sbiType
	}
	if cpu.Class != nil {
		c := margoStdAPI.DeploymentCpuRequirementClass(*cpu.Class)
		dst.Class = &c
	}
	if cpu.Architectures != nil {
		archs := make([]margoStdAPI.DeploymentCpuRequirementArchitectures, len(*cpu.Architectures))
		for i, a := range *cpu.Architectures {
			archs[i] = margoStdAPI.DeploymentCpuRequirementArchitectures(a)
		}
		dst.Architectures = &archs
	}

	return dst, nil
}

// parse validates and normalizes CPU requirements from the resolved constraint sources.
// Fractional isolated core requests are rounded up to whole cores via ceil.
func (cpuHandler) parse(sources []scopedDeviceConstraints, req *Request) error {
	var reqs []margoStdAPI.DeploymentCpuRequirement

	for _, src := range sources {
		for _, cpu := range getCpuRequirements(src.constraints) {
			parsed, err := parseCpuRequirement(cpu, src.scope)
			if err != nil {
				return err
			}
			reqs = append(reqs, parsed)
		}
	}

	if len(reqs) > 0 {
		req.Requirements.Cpu = &reqs
	}
	return nil
}

func (cpuHandler) allocatedCapacity(req Request, dst *constraintsCommon.AllocatedCapacity) {
	if req.Requirements.Cpu == nil {
		return
	}
	for _, cpu := range *req.Requirements.Cpu {
		if cpu.Type != nil && *cpu.Type == margoStdAPI.DeploymentCpuRequirementTypeIsolated {
			dst.IsolatedCPUCores += cpu.Cores
		}
	}
}

func (cpuHandler) merge(dst *Request, src Request) {
	if src.Requirements.Cpu == nil || len(*src.Requirements.Cpu) == 0 {
		return
	}
	var merged []margoStdAPI.DeploymentCpuRequirement
	if dst.Requirements.Cpu != nil {
		merged = *dst.Requirements.Cpu
	}
	merged = append(merged, *src.Requirements.Cpu...)
	dst.Requirements.Cpu = &merged
}

func (cpuHandler) hasRequirements(req Request) bool {
	return req.Requirements.Cpu != nil && len(*req.Requirements.Cpu) > 0
}

// validateCoreCount ensures a core count is finite and positive (> 0).
func validateCoreCount(cores float32) error {
	val := float64(cores)
	if math.IsNaN(val) || math.IsInf(val, 0) {
		return fmt.Errorf("core count must be a finite number, got %v", cores)
	}
	if cores <= 0 {
		return fmt.Errorf("core count must be > 0, got %v", cores)
	}

	return nil
}
