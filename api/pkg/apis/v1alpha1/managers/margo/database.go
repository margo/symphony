package margo

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/eclipse-symphony/symphony/api/pkg/apis/v1alpha1/model"
	"github.com/eclipse-symphony/symphony/coa/pkg/apis/v1alpha2"
	"github.com/eclipse-symphony/symphony/coa/pkg/apis/v1alpha2/contexts"
	"github.com/eclipse-symphony/symphony/coa/pkg/apis/v1alpha2/providers/states"
	"github.com/eclipse-symphony/symphony/coa/pkg/logger"
	margoNonStdAPI "github.com/margo/sandbox/non-standard/generatedCode/wfm/nbi"
	"github.com/margo/sandbox/standard/generatedCode/wfm/sbi"
	margoStdAPI "github.com/margo/sandbox/standard/generatedCode/wfm/sbi"
)

type (
	PublishGroupName string
	PublishFeed      string
)

var (
	margoDbLogger                                          = logger.NewLogger("coa.runtime")
	packageManagerPublisherGroup          PublishGroupName = "package-manager"
	deploymentManagerPublisherGroup       PublishGroupName = "deployment-manager"
	deviceManagerPublisherGroup           PublishGroupName = "device-manager"
	deploymentBundleManagerPublisherGroup PublishGroupName = "deployment-bundle-manager"
	upsertPackageFeed                     PublishFeed      = "upsertPackage"
	upsertDeploymentFeed                  PublishFeed      = "upsertDeployment"
	upsertDeviceFeed                      PublishFeed      = "upsertDevice"
	upsertDeploymentBundleFeed            PublishFeed      = "upsertDeploymentBundle"
	deletePackageFeed                     PublishFeed      = "deletePackage"
	deleteDeploymentFeed                  PublishFeed      = "deleteDeployment"
	deleteDeviceFeed                      PublishFeed      = "deleteDevice"
	deleteDeploymentBundleFeed            PublishFeed      = "deleteDeploymentBundle"
	changeDeploymentCurrentState          PublishFeed      = "changeDeploymentCurrentState"
	changeDeploymentDesiredState          PublishFeed      = "changeDeploymentDesiredState"
)

// AppPackageDatabaseRow represents a complete application package record in the database.
// It contains the package manifest, application description, and associated resources.
type AppPackageDatabaseRow struct {
	// PackageRequest contains the complete package manifest response including metadata and status
	PackageRequest margoNonStdAPI.ApplicationPackageManifestResp

	// AppDescription contains the parsed application description from the package source
	AppDescription *margoNonStdAPI.AppDescription

	// AppResources contains all resource files extracted from the package source
	AppResources map[string][]byte
}

type AppDeploymentState struct {
	sbi.AppDeploymentManifest
	Status  sbi.DeploymentStatusManifest `json:"status,omitempty"`
	RawYAML []byte                       `json:"rawYaml,omitempty"` // Exact bytes used to compute digest
}

// DeploymentDatabaseRow represents a complete deployment record in the database.
// It tracks both the deployment request and the current/desired states for device synchronization.
type DeploymentDatabaseRow struct {
	// DeploymentRequest contains the complete deployment manifest including metadata and specifications
	// Note: device id is embedded inside the current and desired deployment objects
	DeploymentRequest margoNonStdAPI.ApplicationDeploymentManifestResp

	// CurrentState represents the actual state of the deployment as reported by the device
	CurrentState AppDeploymentState

	// DesiredState represents the target state that the deployment should achieve
	DesiredState AppDeploymentState

	// LastStatusUpdate tracks when this deployment record was last modified
	LastStatusUpdate time.Time
}

// WorkloadTargetRow represents a workloadTarget record in the database.
// It contains workload target profile.
type WorkloadTargetDatabaseRow struct {
	// This is workload target id.
	WorkloadTargetId string

	// TargetSpiffeId is the unique identifier for the device, MIAF compliant SPIFFE ID
	TargetSpiffeId string

	// status of the onboarding
	OnboardingStatus margoNonStdAPI.DeviceOnboardStatus

	// Profile contains the device's reported characteristics and keys
	Profile *margoStdAPI.Profile

	// LastStateSync tracks when the device last synchronized its state with the orchestrator
	LastStateSync time.Time

	// entry time
	CreatedAt time.Time

	// entry time
	UpdatedAt time.Time
}

type DeploymentBundleRow struct {
	WorkloadTargetID string                               `json:"workloadTargetId"`
	Manifest         margoStdAPI.UnsignedAppStateManifest `json:"manifest"`
	ArchivePath      string                               `json:"archivePath"`
	UpdatedAt        time.Time                            `json:"updatedAt"`
}

// DeviceIdentityRow represents the mapping of a SPIFFE ID to gateway-compliant target IDs.
// e.g. "spiffe://trustdomain/margo/wfm/wfmid/client/wfmclient" --> []string{"gateway1", "gateway1/device1"}
type WorkloadTargetIdentityRow struct {
	SpiffeId  string   `json:"spiffeId"`
	TargetIds []string `json:"targetIds"`
}

type AppPackageDatabase interface {
	UpsertAppPackage(ctx context.Context, pkg AppPackageDatabaseRow) error
	GetAppPackage(ctx context.Context, packageId string) (*AppPackageDatabaseRow, error)
	DeleteAppPackage(ctx context.Context, packageId string) error
	ListAppPackages(ctx context.Context) ([]AppPackageDatabaseRow, error)
	AppPackageExists(ctx context.Context, packageId string) (bool, error)
}

type DeploymentDatabase interface {
	UpsertDeployment(ctx context.Context, deployment DeploymentDatabaseRow, publishEvent bool) error
	GetDeployment(ctx context.Context, deploymentId string) (*DeploymentDatabaseRow, error)
	DeleteDeployment(ctx context.Context, deploymentId string, publishEvent bool) error
	ListDeployments(ctx context.Context) ([]DeploymentDatabaseRow, error)
	DeploymentExists(ctx context.Context, deploymentId string) (bool, error)
	UpdateDeploymentStatus(ctx context.Context, deploymentId string, status margoNonStdAPI.ApplicationDeploymentOperationStatus, publishEvent bool) error
	UpdateDeploymentOperation(ctx context.Context, deploymentId string, operation margoNonStdAPI.ApplicationDeploymentOperation, publishEvent bool) error
	UpsertDeploymentDesiredState(ctx context.Context, deploymentId string, desired AppDeploymentState, publishEvent bool) error
	UpsertDeploymentCurrentState(ctx context.Context, deploymentId string, current AppDeploymentState, publishEvent bool) error
	GetDeploymentsByWorkloadTarget(ctx context.Context, workloadTargetID string) ([]DeploymentDatabaseRow, error)
	GetDeploymentsByPackage(ctx context.Context, packageId string) ([]DeploymentDatabaseRow, error)
}

type WorkloadTargetDatabase interface {
	UpsertWorkloadTarget(ctx context.Context, workloadTarget WorkloadTargetDatabaseRow) error
	GetWorkloadTarget(ctx context.Context, workloadTargetId string) (*WorkloadTargetDatabaseRow, error)
	DeleteWorkloadTarget(ctx context.Context, workloadTargetId string) error
	ListWorkloadTargets(ctx context.Context) ([]WorkloadTargetDatabaseRow, error)
	WorkloadTargetExists(ctx context.Context, workloadTargetId string) (bool, error)
	UpdateWorkloadTargetProfile(ctx context.Context, workloadTargetId string, profile *margoStdAPI.Profile) error
	UpdateWorkloadTargetLastSync(ctx context.Context, workloadTargetId string, syncTime time.Time) error
}

type DeploymentBundleDatabase interface {
	UpsertDeploymentBundle(ctx context.Context, bundleRow DeploymentBundleRow, publishEvent bool) error
	GetDeploymentBundle(ctx context.Context, workloadtargetID string) (*DeploymentBundleRow, error)
	DeleteDeploymentBundle(ctx context.Context, workloadtargetID string, publishEvent bool) error
	DebugListAllBundles(ctx context.Context)
}

type WorkloadTargetIdentityDatabase interface {
	UpsertWorkloadTargetIdentity(ctx context.Context, targetSpiffeId string, workloadTargetId string) error
	GetWorkloadTargetIdentity(ctx context.Context, spiffeId string) (*WorkloadTargetIdentityRow, error)
	ListWorkloadTargetIdentities(ctx context.Context) ([]WorkloadTargetIdentityRow, error)
}

// MargoDatabase provides a centralized database interface for all Margo entities.
// It abstracts the underlying state provider and provides type-safe operations
// for application packages, deployments, and workloadTargets.
type MargoDatabase struct {
	// StateProvider is the underlying storage
	StateProvider states.IStateProvider
	// --- this actually breaks the single responsibility, but we embedded it to do pub-sub easily
	// todo the pub-sub about the database operations, we thought this would be easiest place to embed it into
	MgrContext      *contexts.ManagerContext
	PubSubGroupName string

	// Metadata definitions for different entity types used by the state provider
	// think of them as the name of the database tables
	appPkgMetadata     map[string]interface{}
	deploymentMetadata map[string]interface{}
	deviceMetadata     map[string]interface{}
	bundleMetadata     map[string]interface{}
	// This will map target's spiffeId with workloadTargetId in a gateway compliant manner.
	deviceIdentityMetadata map[string]interface{} // "spiffe://trustdomain/margo/wfm/wfmid/client/wfmclient" --> []{"gateway1", "gateway1/device1"}
}

func NewMargoDatabase(mgrCtx *contexts.ManagerContext, pubsubGroupName PublishGroupName, stateProvider states.IStateProvider) *MargoDatabase {
	return &MargoDatabase{
		StateProvider:   stateProvider,
		MgrContext:      mgrCtx,
		PubSubGroupName: string(pubsubGroupName),
		appPkgMetadata: map[string]interface{}{
			"version":      "v1",
			"producerName": model.MargoGroup,
			"resource":     "packages",
			"namespace":    "margo",
			"kind":         "ApplicationPackage",
		},
		deploymentMetadata: map[string]interface{}{
			"version":      "v1",
			"producerName": model.MargoGroup,
			"resource":     "deployments",
			"namespace":    "margo",
			"kind":         "ApplicationDeployment",
		},
		deviceMetadata: map[string]interface{}{
			"version":      "v1",
			"producerName": model.MargoGroup,
			"resource":     "devices",
			"namespace":    "margo",
			"kind":         "Device",
		},
		bundleMetadata: map[string]interface{}{
			"version":      "v1",
			"producerName": model.MargoGroup,
			"resource":     "deploymentBundle",
			"namespace":    "margo",
			"kind":         "Bundle",
		},
		deviceIdentityMetadata: map[string]interface{}{
			"version":      "v1",
			"producerName": model.MargoGroup,
			"resource":     "deviceIdentities",
			"namespace":    "margo",
			"kind":         "DeviceIdentity",
		},
	}
}

func (db *MargoDatabase) UpsertAppPackage(ctx context.Context, pkg AppPackageDatabaseRow) error {
	packageId := *pkg.PackageRequest.Id
	_, err := db.StateProvider.Upsert(ctx, states.UpsertRequest{
		Options:  states.UpsertOption{},
		Metadata: db.appPkgMetadata,
		Value: states.StateEntry{
			ID:   packageId,
			Body: pkg,
		},
	})
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "UpsertAppPackage: Failed to upsert app package '%s': %v", packageId, err)
		return fmt.Errorf("failed to upsert app package '%s': %w", packageId, err)
	}
	db.MgrContext.Logger.InfofCtx(ctx, "UpsertAppPackage: app package '%s' stored successfully", packageId)

	db.MgrContext.Publish(string(upsertPackageFeed), v1alpha2.Event{
		Metadata: map[string]string{
			"producerName": db.PubSubGroupName,
		},
		Body: pkg,
	})
	return nil
}

func (db *MargoDatabase) GetAppPackage(ctx context.Context, packageId string) (*AppPackageDatabaseRow, error) {
	entry, err := db.StateProvider.Get(ctx, states.GetRequest{
		Metadata: db.appPkgMetadata,
		ID:       packageId,
	})
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "GetAppPackage: Failed to get app package '%s': %v", packageId, err)
		return nil, fmt.Errorf("failed to get app package '%s': %w", packageId, err)
	}

	var appPkg AppPackageDatabaseRow
	jData, _ := json.Marshal(entry.Body)
	err = json.Unmarshal(jData, &appPkg)
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "GetAppPackage: Failed to unmarshal app package '%s': %v", packageId, err)
		return nil, fmt.Errorf("failed to unmarshal app package '%s': %w", packageId, err)
	}

	db.MgrContext.Logger.InfofCtx(ctx, "GetAppPackage: app package '%s' retrieved successfully", packageId)
	return &appPkg, nil
}

func (db *MargoDatabase) DeleteAppPackage(ctx context.Context, packageId string) error {
	existingPkg, err := db.GetAppPackage(ctx, packageId)
	if err != nil {
		return fmt.Errorf("app package doesn't exist, hence can't perform deletion")
	}

	err = db.StateProvider.Delete(ctx, states.DeleteRequest{
		Metadata: db.appPkgMetadata,
		ID:       packageId,
	})
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "DeleteAppPackage: Failed to delete app package '%s': %v", packageId, err)
		return fmt.Errorf("failed to delete app package '%s': %w", packageId, err)
	}

	db.MgrContext.Logger.InfofCtx(ctx, "DeleteAppPackage: app package '%s' deleted successfully", packageId)

	db.MgrContext.Publish(string(deletePackageFeed), v1alpha2.Event{
		Metadata: map[string]string{
			"producerName": db.PubSubGroupName,
		},
		Body: existingPkg,
	})
	return nil
}

func (db *MargoDatabase) ListAppPackages(ctx context.Context) ([]AppPackageDatabaseRow, error) {
	var packages []AppPackageDatabaseRow
	entries, _, err := db.StateProvider.List(ctx, states.ListRequest{
		Metadata: db.appPkgMetadata,
	})
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "ListAppPackages: Failed to list app packages: %v", err)
		return nil, fmt.Errorf("failed to list app packages: %w", err)
	}

	for _, entry := range entries {
		var appPkg AppPackageDatabaseRow
		jData, _ := json.Marshal(entry.Body)
		err = json.Unmarshal(jData, &appPkg)
		if err == nil {
			packages = append(packages, appPkg)
		} else {
			db.MgrContext.Logger.WarnfCtx(ctx, "ListAppPackages: Failed to unmarshal entry: %v", err)
		}
	}

	db.MgrContext.Logger.InfofCtx(ctx, "ListAppPackages: Listed %d app packages successfully", len(packages))
	return packages, nil
}

func (db *MargoDatabase) AppPackageExists(ctx context.Context, packageId string) (bool, error) {
	_, err := db.StateProvider.Get(ctx, states.GetRequest{
		Metadata: db.appPkgMetadata,
		ID:       packageId,
	})
	if err != nil {
		// If error is "not found", return false, nil
		// Otherwise return false with the error
		db.MgrContext.Logger.DebugfCtx(ctx, "AppPackageExists: App package '%s' check resulted in: %v", packageId, err)
		return false, nil // Assuming not found errors are expected
	}

	db.MgrContext.Logger.DebugfCtx(ctx, "AppPackageExists: App package '%s' exists", packageId)
	return true, nil
}

func (db *MargoDatabase) UpsertDeployment(ctx context.Context, deployment DeploymentDatabaseRow, publishEvent bool) error {
	deploymentId := *deployment.DeploymentRequest.Id
	_, err := db.StateProvider.Upsert(ctx, states.UpsertRequest{
		Options:  states.UpsertOption{},
		Metadata: db.deploymentMetadata,
		Value: states.StateEntry{
			ID:   deploymentId,
			Body: deployment,
		},
	})
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "UpsertDeployment: Failed to upsert deployment '%s': %v", deploymentId, err)
		return fmt.Errorf("failed to upsert deployment '%s': %w", deploymentId, err)
	}
	db.MgrContext.Logger.InfofCtx(ctx, "UpsertDeployment: deployment '%s' stored successfully", deploymentId)

	if publishEvent {
		db.MgrContext.Publish(string(upsertDeploymentFeed), v1alpha2.Event{
			Metadata: map[string]string{
				"producerName": db.PubSubGroupName,
			},
			Body: deployment,
		})
	}
	return nil
}

func (db *MargoDatabase) GetDeployment(ctx context.Context, deploymentId string) (*DeploymentDatabaseRow, error) {
	entry, err := db.StateProvider.Get(ctx, states.GetRequest{
		Metadata: db.deploymentMetadata,
		ID:       deploymentId,
	})
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "GetDeployment: Failed to get deployment '%s': %v", deploymentId, err)
		return nil, fmt.Errorf("failed to get deployment '%s': %w", deploymentId, err)
	}

	var deployment DeploymentDatabaseRow
	jData, _ := json.Marshal(entry.Body)
	err = json.Unmarshal(jData, &deployment)
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "GetDeployment: Failed to unmarshal deployment '%s': %v", deploymentId, err)
		return nil, fmt.Errorf("failed to unmarshal deployment '%s': %w", deploymentId, err)
	}

	db.MgrContext.Logger.InfofCtx(ctx, "GetDeployment: deployment '%s' retrieved successfully", deploymentId)
	return &deployment, nil
}

func (db *MargoDatabase) DeleteDeployment(ctx context.Context, deploymentId string, publishEvent bool) error {
	existingDeployment, err := db.GetDeployment(ctx, deploymentId)
	if err != nil {
		return fmt.Errorf("deployment doesn't exist, hence can't perform deletion")
	}
	deploymentCopy := *existingDeployment

	err = db.StateProvider.Delete(ctx, states.DeleteRequest{
		Metadata: db.deploymentMetadata,
		ID:       deploymentId,
	})
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "DeleteDeployment: Failed to delete deployment '%s': %v", deploymentId, err)
		return fmt.Errorf("failed to delete deployment '%s': %w", deploymentId, err)
	}

	db.MgrContext.Logger.InfofCtx(ctx, "DeleteDeployment: deployment '%s' deleted successfully", deploymentId)

	if publishEvent {
		db.MgrContext.Publish(string(deleteDeploymentFeed), v1alpha2.Event{
			Metadata: map[string]string{
				"producerName": db.PubSubGroupName,
			},
			Body: deploymentCopy,
		})
	}

	return nil
}

func (db *MargoDatabase) ListDeployments(ctx context.Context) ([]DeploymentDatabaseRow, error) {
	var deployments []DeploymentDatabaseRow
	entries, _, err := db.StateProvider.List(ctx, states.ListRequest{
		Metadata: db.deploymentMetadata,
	})
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "ListDeployments: Failed to list deployments: %v", err)
		return nil, fmt.Errorf("failed to list deployments: %w", err)
	}

	for _, entry := range entries {
		var deployment DeploymentDatabaseRow
		jData, _ := json.Marshal(entry.Body)
		err = json.Unmarshal(jData, &deployment)
		if err == nil {
			deployments = append(deployments, deployment)
		} else {
			db.MgrContext.Logger.WarnfCtx(ctx, "ListDeployments: Failed to unmarshal entry: %v", err)
		}
	}

	db.MgrContext.Logger.InfofCtx(ctx, "ListDeployments: Listed %d deployments successfully", len(deployments))
	return deployments, nil
}

func (db *MargoDatabase) DeploymentExists(ctx context.Context, deploymentId string) (bool, error) {
	_, err := db.StateProvider.Get(ctx, states.GetRequest{
		Metadata: db.deploymentMetadata,
		ID:       deploymentId,
	})
	if err != nil {
		// If error is "not found", return false, nil
		// Otherwise return false with the error
		db.MgrContext.Logger.DebugfCtx(ctx, "DeploymentExists: Deployment '%s' check resulted in: %v", deploymentId, err)
		return false, nil // Assuming not found errors are expected
	}

	db.MgrContext.Logger.DebugfCtx(ctx, "DeploymentExists: Deployment '%s' exists", deploymentId)
	return true, nil
}

func (db *MargoDatabase) UpdateDeploymentStatus(ctx context.Context, deploymentId string, status margoNonStdAPI.ApplicationDeploymentOperationStatus, publishEvent bool) error {
	// Get existing deployment
	deployment, err := db.GetDeployment(ctx, deploymentId)
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "UpdateDeploymentStatus: Failed to get deployment '%s': %v", deploymentId, err)
		return fmt.Errorf("failed to get deployment '%s' for status update: %w", deploymentId, err)
	}

	// Update the status
	deployment.DeploymentRequest.RecentOperation.Status = status
	now := time.Now().UTC()
	deployment.DeploymentRequest.Status.LastUpdateTime = &now
	deployment.LastStatusUpdate = now

	// Save updated deployment
	err = db.UpsertDeployment(ctx, *deployment, publishEvent)
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "UpdateDeploymentStatus: Failed to update deployment status for '%s': %v", deploymentId, err)
		return fmt.Errorf("failed to update deployment status for '%s': %w", deploymentId, err)
	}

	db.MgrContext.Logger.InfofCtx(ctx, "UpdateDeploymentStatus: deployment '%s' status updated to '%s' successfully", deploymentId, status)
	return nil
}

func (db *MargoDatabase) UpdateDeploymentOperation(ctx context.Context, deploymentId string, operation margoNonStdAPI.ApplicationDeploymentOperation, publishEvent bool) error {
	// Get existing deployment
	deployment, err := db.GetDeployment(ctx, deploymentId)
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "UpdateDeploymentOperation: Failed to get deployment '%s': %v", deploymentId, err)
		return fmt.Errorf("failed to get deployment '%s' for operation update: %w", deploymentId, err)
	}

	// Update the operation
	deployment.DeploymentRequest.RecentOperation.Op = operation
	now := time.Now().UTC()
	deployment.DeploymentRequest.Status.LastUpdateTime = &now
	deployment.LastStatusUpdate = now

	// Save updated deployment
	err = db.UpsertDeployment(ctx, *deployment, publishEvent)
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "UpdateDeploymentOperation: Failed to update deployment operation for '%s': %v", deploymentId, err)
		return fmt.Errorf("failed to update deployment operation for '%s': %w", deploymentId, err)
	}

	db.MgrContext.Logger.InfofCtx(ctx, "UpdateDeploymentOperation: deployment '%s' operation updated to '%s' successfully", deploymentId, operation)
	return nil
}

func (db *MargoDatabase) UpsertDeploymentDesiredState(ctx context.Context, deploymentId string, desired AppDeploymentState, publishEvent bool) error {
	// Get existing deployment or create new one if it doesn't exist
	deployment, err := db.GetDeployment(ctx, deploymentId)
	if err != nil {
		// If deployment doesn't exist, create a new DeploymentDatabaseRow
		db.MgrContext.Logger.InfofCtx(ctx, "UpsertDeploymentDesiredState: Deployment '%s' not found, creating new entry", deploymentId)
		deployment = &DeploymentDatabaseRow{
			LastStatusUpdate: time.Now().UTC(),
		}
	}

	// Update the desired state
	deployment.DesiredState = desired
	deployment.LastStatusUpdate = time.Now().UTC()

	// Save updated deployment
	err = db.UpsertDeployment(ctx, *deployment, publishEvent)
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "UpsertDeploymentDesiredState: Failed to upsert deployment desired state for '%s': %v", deploymentId, err)
		return fmt.Errorf("failed to upsert deployment desired state for '%s': %w", deploymentId, err)
	}

	db.MgrContext.Logger.InfofCtx(ctx, "UpsertDeploymentDesiredState: deployment '%s' desired state updated successfully", deploymentId)
	return nil
}

func (db *MargoDatabase) UpsertDeploymentCurrentState(ctx context.Context, deploymentId string, current AppDeploymentState, publishEvent bool) error {
	// Get existing deployment or create new one if it doesn't exist
	deployment, err := db.GetDeployment(ctx, deploymentId)
	if err != nil {
		// If deployment doesn't exist, create a new DeploymentDatabaseRow
		db.MgrContext.Logger.InfofCtx(ctx, "UpsertDeploymentCurrentState: Deployment '%s' not found, creating new entry", deploymentId)
		deployment = &DeploymentDatabaseRow{
			LastStatusUpdate: time.Now().UTC(),
		}
	}

	// Update the current state
	deployment.CurrentState = current
	deployment.LastStatusUpdate = time.Now().UTC()

	// Save updated deployment
	err = db.UpsertDeployment(ctx, *deployment, publishEvent)
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "UpsertDeploymentCurrentState: Failed to upsert deployment current state for '%s': %v", deploymentId, err)
		return fmt.Errorf("failed to upsert deployment current state for '%s': %w", deploymentId, err)
	}

	db.MgrContext.Logger.InfofCtx(ctx, "UpsertDeploymentCurrentState: deployment '%s' current state updated successfully", deploymentId)
	return nil
}

func (db *MargoDatabase) GetDeploymentsByWorkloadTarget(ctx context.Context, workloadTargetID string) ([]DeploymentDatabaseRow, error) {
	// Get all deployments first
	allDeployments, err := db.ListDeployments(ctx)
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "GetDeploymentsByWorkloadTarget: Failed to list deployments for workloadTarget filtering: %v", err)
		return nil, fmt.Errorf("failed to list deployments for device '%s': %w", workloadTargetID, err)
	}

	db.MgrContext.Logger.InfofCtx(ctx, "GetDeploymentsByWorkloadTarget: Checking %d total deployments for workloadTarget: '%s'", len(allDeployments), workloadTargetID)

	var deviceDeployments []DeploymentDatabaseRow
	for _, deployment := range allDeployments {
		if deployment.DeploymentRequest.Spec.DeviceRef != nil && deployment.DeploymentRequest.Spec.DeviceRef.Id != nil {
			db.MgrContext.Logger.InfofCtx(ctx, "GetDeploymentsByWorkloadTarget: Found deployment %s assigned to workloadTarget %s",
				*deployment.DeploymentRequest.Id, *deployment.DeploymentRequest.Spec.DeviceRef.Id)

			if *deployment.DeploymentRequest.Spec.DeviceRef.Id == workloadTargetID {
				deviceDeployments = append(deviceDeployments, deployment)
				db.MgrContext.Logger.InfofCtx(ctx, "GetDeploymentsByWorkloadTarget: MATCH - Adding deployment %s to workloadTarget %s",
					*deployment.DeploymentRequest.Id, workloadTargetID)
			}
		} else {
			db.MgrContext.Logger.WarnfCtx(ctx, "GetDeploymentsByWorkloadTarget: Deployment %s has no workloadTarget reference",
				*deployment.DeploymentRequest.Id)
		}
	}

	db.MgrContext.Logger.InfofCtx(ctx, "GetDeploymentsByWorkloadTarget: Found %d deployments for workloadTarget '%s'", len(deviceDeployments), workloadTargetID)
	return deviceDeployments, nil
}

func (db *MargoDatabase) GetDeploymentsByPackage(ctx context.Context, packageId string) ([]DeploymentDatabaseRow, error) {
	// Get all deployments first
	allDeployments, err := db.ListDeployments(ctx)
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "GetDeploymentsByPackage: Failed to list deployments for package filtering: %v", err)
		return nil, fmt.Errorf("failed to list deployments for package '%s': %w", packageId, err)
	}

	var packageDeployments []DeploymentDatabaseRow
	for _, deployment := range allDeployments {
		// Check if deployment references the specified package
		if deployment.DeploymentRequest.Spec.AppPackageRef.Id == packageId {
			packageDeployments = append(packageDeployments, deployment)
		}
	}

	db.MgrContext.Logger.InfofCtx(ctx, "GetDeploymentsByPackage: Found %d deployments for package '%s'", len(packageDeployments), packageId)
	return packageDeployments, nil
}

func (db *MargoDatabase) UpsertWorkloadTarget(ctx context.Context, workloadTarget WorkloadTargetDatabaseRow) error {
	workloadTarget.UpdatedAt = time.Now().UTC()

	workloadTargetId := workloadTarget.WorkloadTargetId

	// Add pre-upsert logging
	db.MgrContext.Logger.InfofCtx(ctx, "UpsertWorkloadTarget: about to store workload target '%s' with status '%s'", workloadTargetId, workloadTarget.OnboardingStatus)

	_, err := db.StateProvider.Upsert(ctx, states.UpsertRequest{
		Options:  states.UpsertOption{},
		Metadata: db.deviceMetadata,
		Value: states.StateEntry{
			ID:   workloadTargetId,
			Body: workloadTarget,
		},
	})
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "UpsertWorkloadTarget: Failed to upsert workload target '%s': %v", workloadTargetId, err)
		return fmt.Errorf("failed to upsert workload target '%s': %w", workloadTargetId, err)
	}

	// Add verification immediately after storage
	_, verifyErr := db.StateProvider.Get(ctx, states.GetRequest{
		Metadata: db.deviceMetadata,
		ID:       workloadTargetId,
	})
	if verifyErr != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "UpsertWorkloadTarget: CRITICAL - workloadTargetId '%s' not found immediately after storage: %v", workloadTargetId, verifyErr)
	} else {
		db.MgrContext.Logger.InfofCtx(ctx, "UpsertWorkloadTarget: VERIFIED - workloadTargetId '%s' successfully stored and retrievable", workloadTargetId)
	}

	db.MgrContext.Logger.InfofCtx(ctx, "UpsertWorkloadTarget: workloadTargetId '%s' stored successfully", workloadTargetId)
	return nil
}

func (db *MargoDatabase) GetWorkloadTarget(ctx context.Context, workloadTargetId string) (*WorkloadTargetDatabaseRow, error) {
	entry, err := db.StateProvider.Get(ctx, states.GetRequest{
		Metadata: db.deviceMetadata,
		ID:       workloadTargetId,
	})
	if err != nil {
		// sending not found error separately to track it.
		if verr, ok := err.(v1alpha2.COAError); ok {
			if verr.State == v1alpha2.NotFound {
				// do not modify the error to enable tracking
				return nil, err
			}
		}

		db.MgrContext.Logger.ErrorfCtx(ctx, "GetWorkloadTarget: failed to get workloadTarget '%s': %v", workloadTargetId, err)
		return nil, fmt.Errorf("failed to get workload target '%s': %w", workloadTargetId, err)
	}

	var device WorkloadTargetDatabaseRow
	jData, _ := json.Marshal(entry.Body)
	err = json.Unmarshal(jData, &device)
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "GetWorkloadTarget: failed to unmarshal workload target '%s': %v", workloadTargetId, err)
		return nil, fmt.Errorf("failed to unmarshal workload target '%s': %w", workloadTargetId, err)
	}

	db.MgrContext.Logger.InfofCtx(ctx, "GetWorkloadTarget: device '%s' retrieved successfully", workloadTargetId)
	return &device, nil
}

func (db *MargoDatabase) DeleteWorkloadTarget(ctx context.Context, workloadTargetId string) error {
	err := db.StateProvider.Delete(ctx, states.DeleteRequest{
		Metadata: db.deviceMetadata,
		ID:       workloadTargetId,
	})
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "DeleteWorkloadTarget: Failed to delete workloadTarget '%s': %v", workloadTargetId, err)
		return fmt.Errorf("failed to delete workloadTarget '%s': %w", workloadTargetId, err)
	}

	db.MgrContext.Logger.InfofCtx(ctx, "DeleteWorkloadTarget: workloadTarget: '%s' deleted successfully", workloadTargetId)
	return nil
}

// Add this debug method to your MargoDatabase
func (db *MargoDatabase) DebugListAllDevices(ctx context.Context) {
	entries, _, err := db.StateProvider.List(ctx, states.ListRequest{
		Metadata: db.deviceMetadata,
	})
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "DEBUG: Failed to list devices: %v", err)
		return
	}

	db.MgrContext.Logger.InfofCtx(ctx, "DEBUG: Found %d device entries in database", len(entries))
	for i, entry := range entries {
		var device WorkloadTargetDatabaseRow
		jData, _ := json.Marshal(entry.Body)
		if err := json.Unmarshal(jData, &device); err == nil {
			db.MgrContext.Logger.InfofCtx(ctx, "DEBUG: Device %d - ID: %s, Status: %s, Created: %s",
				i, entry.ID, device.OnboardingStatus, device.CreatedAt.Format(time.RFC3339))
		} else {
			db.MgrContext.Logger.InfofCtx(ctx, "DEBUG: Device %d - ID: %s (unmarshal failed)", i, entry.ID)
		}
	}
}

func (db *MargoDatabase) ListWorkloadTargets(ctx context.Context) ([]WorkloadTargetDatabaseRow, error) {
	var workloadTargets []WorkloadTargetDatabaseRow
	entries, _, err := db.StateProvider.List(ctx, states.ListRequest{
		Metadata: db.deviceMetadata,
	})
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "ListWorkloadTargets: Failed to list workloadTargets: %v", err)
		return nil, fmt.Errorf("failed to list workloadTargets: %w", err)
	}

	for _, entry := range entries {
		var workloadTarget WorkloadTargetDatabaseRow
		jData, _ := json.Marshal(entry.Body)
		err = json.Unmarshal(jData, &workloadTarget)
		if err == nil {
			workloadTargets = append(workloadTargets, workloadTarget)
		} else {
			db.MgrContext.Logger.WarnfCtx(ctx, "ListWorkloadTargets: failed to unmarshal entry: %v", err)
		}
	}

	db.MgrContext.Logger.InfofCtx(ctx, "ListWorkloadTargets: listed %d workloadTargets successfully", len(workloadTargets))
	return workloadTargets, nil
}

func (db *MargoDatabase) WorkloadTargetExists(ctx context.Context, workloadTargetId string) (bool, error) {
	_, err := db.StateProvider.Get(ctx, states.GetRequest{
		Metadata: db.deviceMetadata,
		ID:       workloadTargetId,
	})
	if err != nil {
		// If error is "not found", return false, nil
		// Otherwise return false with the error
		db.MgrContext.Logger.DebugfCtx(ctx, "WorkloadTargetExists: workloadTarget '%s' check resulted in: %v", workloadTargetId, err)
		return false, nil // Assuming not found errors are expected
	}

	db.MgrContext.Logger.DebugfCtx(ctx, "WorkloadTargetExists: workloadTarget '%s' exists", workloadTargetId)
	return true, nil
}

func (db *MargoDatabase) UpdateWorkloadTargetProfile(ctx context.Context, workloadTargetId string, profile *margoStdAPI.Profile) error {
	// Get existing workloadTarget
	workloadTarget, err := db.GetWorkloadTarget(ctx, workloadTargetId)
	if err != nil {
		// sending not found error separately to track it.
		if verr, ok := err.(v1alpha2.COAError); ok {
			if verr.State == v1alpha2.NotFound {
				// do not modify the error to enable tracking
				return err
			}
		}
		db.MgrContext.Logger.ErrorfCtx(ctx, "UpdateWorkloadTargetProfile: failed to get workload target by workloadTargetId: '%s': %v", workloadTargetId, err)
		return fmt.Errorf("failed to get workload target '%s' for profile update: %w", workloadTargetId, err)
	}

	// Update workload target profile
	workloadTarget.Profile = profile
	workloadTarget.UpdatedAt = time.Now().UTC()

	// Save updated device
	err = db.UpsertWorkloadTarget(ctx, *workloadTarget)
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "UpdateWorkloadTargetProfile: failed to update workload target profile for '%s': %v", workloadTargetId, err)
		return fmt.Errorf("failed to update workload target profile for '%s': %w", workloadTargetId, err)
	}

	db.MgrContext.Logger.InfofCtx(ctx, "UpdateWorkloadTargetProfile: workloadTarget: '%s' profile updated successfully", workloadTargetId)
	return nil
}

func (db *MargoDatabase) UpdateWorkloadTargetLastSync(ctx context.Context, workloadTargetId string, syncTime time.Time) error {
	// Get existing device
	workloadTarget, err := db.GetWorkloadTarget(ctx, workloadTargetId)
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "UpdateWorkloadTargetLastSync: failed to get workload target '%s': %v", workloadTargetId, err)
		return fmt.Errorf("failed to get workloadTarget: '%s' for sync time update: %w", workloadTargetId, err)
	}

	// Update the last sync time
	workloadTarget.LastStateSync = syncTime
	workloadTarget.UpdatedAt = time.Now().UTC()

	// Save updated device
	err = db.UpsertWorkloadTarget(ctx, *workloadTarget)
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "UpdateWorkloadTargetLastSync: failed to update workload target last sync time for '%s': %v", workloadTargetId, err)
		return fmt.Errorf("failed to update workload target last sync time for '%s': %w", workloadTargetId, err)
	}

	db.MgrContext.Logger.InfofCtx(ctx, "UpdateWorkloadTargetLastSync: workloadTarget '%s' last sync time updated to '%s' successfully", workloadTargetId, syncTime.Format(time.RFC3339))
	return nil
}

func (db *MargoDatabase) UpsertDeploymentBundle(ctx context.Context, bundleRow DeploymentBundleRow, publishEvent bool) error {
	workloadTargetId := bundleRow.WorkloadTargetID
	bundleRow.UpdatedAt = time.Now().UTC()

	// Validate input
	if workloadTargetId == "" {
		return fmt.Errorf("workloadTargetID cannot be empty")
	}

	manifestVersionInt := uint64(bundleRow.Manifest.ManifestVersion)
	db.MgrContext.Logger.InfofCtx(ctx,
		"UpsertDeploymentBundle: Storing bundle for workloadTarget %s with version %d, deployments: %d",
		workloadTargetId, manifestVersionInt, len(bundleRow.Manifest.Deployments))

	if manifestVersionInt == 0 {
		return fmt.Errorf("invalid manifest version: %v", bundleRow.Manifest.ManifestVersion)
	}

	// Force delete with verification
	db.MgrContext.Logger.InfofCtx(ctx, "UpsertDeploymentBundle: Force deleting old bundle for workloadTarget %s", workloadTargetId)

	// Try to delete up to 3 times
	deleteSuccess := false
	for attempt := 1; attempt <= 3; attempt++ {
		deleteErr := db.StateProvider.Delete(ctx, states.DeleteRequest{
			Metadata: db.bundleMetadata,
			ID:       workloadTargetId,
		})

		if deleteErr != nil {
			if strings.Contains(deleteErr.Error(), "not found") || strings.Contains(deleteErr.Error(), "Not Found") {
				db.MgrContext.Logger.InfofCtx(ctx, "UpsertDeploymentBundle: No old bundle to delete (attempt %d)", attempt)
				deleteSuccess = true
				break
			} else {
				db.MgrContext.Logger.WarnfCtx(ctx, "UpsertDeploymentBundle: Delete attempt %d failed: %v", attempt, deleteErr)
				time.Sleep(100 * time.Millisecond)
				continue
			}
		} else {
			db.MgrContext.Logger.InfofCtx(ctx, "UpsertDeploymentBundle: Deleted old bundle successfully (attempt %d)", attempt)
			deleteSuccess = true
			break
		}
	}

	if !deleteSuccess {
		db.MgrContext.Logger.WarnfCtx(ctx, "UpsertDeploymentBundle: Failed to delete old bundle after 3 attempts, continuing anyway")
	}

	//  Wait longer for MemoryStateProvider to complete delete
	time.Sleep(500 * time.Millisecond)

	// : Check that old entry is actually gone
	db.MgrContext.Logger.InfofCtx(ctx, "UpsertDeploymentBundle: Verifying old bundle is deleted for workloadTarget %s", workloadTargetId)
	_, verifyErr := db.StateProvider.Get(ctx, states.GetRequest{
		Metadata: db.bundleMetadata,
		ID:       workloadTargetId,
	})

	if verifyErr == nil { // Entry still exists if no error
		db.MgrContext.Logger.WarnfCtx(ctx, "UpsertDeploymentBundle: WARNING - Old bundle still exists after delete! Forcing another delete...")

		// Force delete again
		db.StateProvider.Delete(ctx, states.DeleteRequest{
			Metadata: db.bundleMetadata,
			ID:       workloadTargetId,
		})

		time.Sleep(500 * time.Millisecond)
	} else {
		db.MgrContext.Logger.InfofCtx(ctx, "UpsertDeploymentBundle: Verified - old bundle is deleted")
	}

	// Now insert the new bundle
	db.MgrContext.Logger.InfofCtx(ctx, "UpsertDeploymentBundle: Inserting new bundle for workloadTarget %s", workloadTargetId)

	_, err := db.StateProvider.Upsert(ctx, states.UpsertRequest{
		Options:  states.UpsertOption{},
		Metadata: db.bundleMetadata,
		Value: states.StateEntry{
			ID:   bundleRow.WorkloadTargetID,
			Body: bundleRow,
		},
	})
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx,
			"UpsertDeploymentBundle: Failed to store bundle: %v", err)
		return fmt.Errorf("failed to upsert deployment bundle '%s': %w", workloadTargetId, err)
	}

	//  Verify the bundle was stored correctly
	db.MgrContext.Logger.InfofCtx(ctx, "UpsertDeploymentBundle: Verifying bundle storage for workloadTarget %s", workloadTargetId)

	verifyBundle, verifyErr := db.GetDeploymentBundle(ctx, workloadTargetId)
	if verifyErr != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx,
			"UpsertDeploymentBundle: CRITICAL - Bundle not found after storage: %v", verifyErr)
		return fmt.Errorf("bundle verification failed: %w", verifyErr)
	}

	// Verify version
	verifyVersionInt := uint64(verifyBundle.Manifest.ManifestVersion)
	if verifyVersionInt != manifestVersionInt {
		db.MgrContext.Logger.ErrorfCtx(ctx,
			"UpsertDeploymentBundle: CRITICAL - Version mismatch: expected %d, got %d",
			manifestVersionInt, verifyVersionInt)
		return fmt.Errorf("bundle version mismatch after storage")
	}

	// Verify deployment count
	if len(verifyBundle.Manifest.Deployments) != len(bundleRow.Manifest.Deployments) {
		db.MgrContext.Logger.ErrorfCtx(ctx,
			"UpsertDeploymentBundle: CRITICAL - Deployment count mismatch: expected %d, got %d",
			len(bundleRow.Manifest.Deployments), len(verifyBundle.Manifest.Deployments))
		return fmt.Errorf("bundle deployment count mismatch")
	}

	//  Verify timestamp is recent (not stale)
	timeSinceUpdate := time.Since(verifyBundle.UpdatedAt)
	if timeSinceUpdate > 10*time.Second {
		db.MgrContext.Logger.ErrorfCtx(ctx,
			"UpsertDeploymentBundle: CRITICAL - Bundle timestamp is STALE: %v old (expected < 10s)",
			timeSinceUpdate)
		return fmt.Errorf("bundle timestamp is stale: %v old", timeSinceUpdate)
	}

	db.MgrContext.Logger.InfofCtx(ctx,
		"UpsertDeploymentBundle:  VERIFIED - Bundle correct: %d deployments, version %d, age %v",
		len(verifyBundle.Manifest.Deployments), verifyVersionInt, timeSinceUpdate)

	if publishEvent {
		db.MgrContext.Publish(string(upsertDeploymentBundleFeed), v1alpha2.Event{
			Metadata: map[string]string{
				"producerName": db.PubSubGroupName,
			},
			Body: bundleRow,
		})
	}

	db.MgrContext.Logger.InfofCtx(ctx, "UpsertDeploymentBundle: Bundle '%s' stored successfully", workloadTargetId)
	return nil
}

// Debug method to MargoDatabase
func (db *MargoDatabase) DebugListAllBundles(ctx context.Context) {
	entries, _, err := db.StateProvider.List(ctx, states.ListRequest{
		Metadata: db.bundleMetadata,
	})
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "DEBUG: Failed to list bundles: %v", err)
		return
	}

	db.MgrContext.Logger.InfofCtx(ctx, "DEBUG: Found %d bundle entries", len(entries))
	for i, entry := range entries {
		var bundle DeploymentBundleRow
		jData, _ := json.Marshal(entry.Body)
		if err := json.Unmarshal(jData, &bundle); err == nil {
			bundleVersionInt := uint64(bundle.Manifest.ManifestVersion)
			db.MgrContext.Logger.InfofCtx(ctx, "DEBUG: Bundle %d - DeviceID: %s, Version: %d, Deployments: %d, Bundle nil: %t",
				i, entry.ID, bundleVersionInt, len(bundle.Manifest.Deployments), bundle.Manifest.Bundle == nil)
		} else {
			db.MgrContext.Logger.InfofCtx(ctx, "DEBUG: Bundle %d - DeviceID: %s (unmarshal failed)", i, entry.ID)
		}
	}
}

func (db *MargoDatabase) GetDeploymentBundle(ctx context.Context, workloadtargetID string) (*DeploymentBundleRow, error) {
	entry, err := db.StateProvider.Get(ctx, states.GetRequest{
		Metadata: db.bundleMetadata,
		ID:       workloadtargetID,
	})
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "GetDeploymentBundle: failed to get deployment bundle for '%s': %v", workloadtargetID, err)
		return nil, fmt.Errorf("failed to get deployment bundle for '%s': %w", workloadtargetID, err)
	}

	var bundle DeploymentBundleRow
	jData, _ := json.Marshal(entry.Body)
	err = json.Unmarshal(jData, &bundle)
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "GetDeploymentBundle: Failed to unmarshal deployment bundle for '%s': %v", workloadtargetID, err)
		return nil, fmt.Errorf("failed to unmarshal deployment bundle for '%s': %w", workloadtargetID, err)
	}

	db.MgrContext.Logger.InfofCtx(ctx, "GetDeploymentBundle: deployment bundle for '%s' retrieved successfully", workloadtargetID)
	return &bundle, nil
}

func (db *MargoDatabase) DeleteDeploymentBundle(ctx context.Context, workloadtargetID string, publishEvent bool) error {
	// Get existing bundle for cleanup
	existingBundle, err := db.GetDeploymentBundle(ctx, workloadtargetID)
	if err != nil {
		// Return nil if bundle doesn't exist (not an error)
		if strings.Contains(err.Error(), "not found") || strings.Contains(err.Error(), "Not Found") {
			db.MgrContext.Logger.InfofCtx(ctx, "DeleteDeploymentBundle: No bundle to delete for workloadTarget '%s'", workloadtargetID)
			return nil
		}
		db.MgrContext.Logger.WarnfCtx(ctx, "DeleteDeploymentBundle: Failed to get bundle for workloadTarget '%s': %v", workloadtargetID, err)
		return err
	}

	// Delete from database
	err = db.StateProvider.Delete(ctx, states.DeleteRequest{
		Metadata: db.bundleMetadata,
		ID:       workloadtargetID,
	})
	if err != nil {
		//  Ignore "not found" errors on deletion
		if strings.Contains(err.Error(), "not found") || strings.Contains(err.Error(), "Not Found") {
			db.MgrContext.Logger.InfofCtx(ctx, "DeleteDeploymentBundle: Bundle already deleted for workloadTarget: '%s'", workloadtargetID)
			return nil
		}
		db.MgrContext.Logger.ErrorfCtx(ctx, "DeleteDeploymentBundle: Failed to delete bundle for workloadTarget '%s': %v", workloadtargetID, err)
		return fmt.Errorf("failed to delete deployment bundle for device '%s': %w", workloadtargetID, err)
	}

	// Cleanup archive file if it exists
	if existingBundle != nil && existingBundle.ArchivePath != "" {
		if err := os.Remove(existingBundle.ArchivePath); err != nil && !os.IsNotExist(err) {
			db.MgrContext.Logger.WarnfCtx(ctx, "DeleteDeploymentBundle: Failed to delete archive file '%s': %v", existingBundle.ArchivePath, err)
		} else {
			db.MgrContext.Logger.InfofCtx(ctx, "DeleteDeploymentBundle: Deleted archive file '%s'", existingBundle.ArchivePath)
		}
	}

	db.MgrContext.Logger.InfofCtx(ctx, "DeleteDeploymentBundle: Bundle deleted successfully for workloadTarget '%s'", workloadtargetID)

	// Publish event if requested
	if publishEvent && existingBundle != nil {
		db.MgrContext.Publish(string(deleteDeploymentBundleFeed), v1alpha2.Event{
			Metadata: map[string]string{
				"producerName": db.PubSubGroupName,
			},
			Body: *existingBundle,
		})
	}

	return nil
}

func (db *MargoDatabase) UpsertWorkloadTargetIdentity(ctx context.Context, targetSpiffeId string, workloadTargetId string) error {
	if targetSpiffeId == "" {
		return fmt.Errorf("spiffeId cannot be empty")
	}

	if workloadTargetId == "" {
		return fmt.Errorf("workloadTargetId cannot be empty")
	}
	targetIds := make([]string, 0)

	entry, err := db.StateProvider.Get(ctx, states.GetRequest{
		Metadata: db.deviceIdentityMetadata,
		ID:       targetSpiffeId,
	})

	// record already exists, update the row
	if err == nil {
		var row WorkloadTargetIdentityRow
		jData, _ := json.Marshal(entry.Body)
		err = json.Unmarshal(jData, &row)
		if err != nil {
			db.MgrContext.Logger.ErrorfCtx(ctx, "UpsertWorkloadTargetIdentity: failed to unmarshal device identity '%s': %v", targetSpiffeId, err)
			return fmt.Errorf("failed to unmarshal device identity '%s': %w", targetSpiffeId, err)
		}

		// If device already exists, simple return. no update required.
		if slices.Contains(row.TargetIds, workloadTargetId) {
			return nil
		}

		targetIds = row.TargetIds
	}

	// append new workloadTargetId
	targetIds = append(targetIds, workloadTargetId)

	row := WorkloadTargetIdentityRow{
		SpiffeId:  targetSpiffeId,
		TargetIds: targetIds,
	}

	// insert in database
	_, err = db.StateProvider.Upsert(ctx, states.UpsertRequest{
		Options:  states.UpsertOption{},
		Metadata: db.deviceIdentityMetadata,
		Value: states.StateEntry{
			ID:   targetSpiffeId,
			Body: row,
		},
	})
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "UpsertWorkloadTargetIdentity: failed to upsert workloadTarget identity '%s': %v", targetSpiffeId, err)
		return fmt.Errorf("failed to upsert device identity '%s': %w", targetSpiffeId, err)
	}

	db.MgrContext.Logger.InfofCtx(ctx, "UpsertWorkloadTargetIdentity: workloadTarget identity '%s' stored successfully with %d target(s)", targetSpiffeId, len(targetIds))
	return nil
}

func (db *MargoDatabase) GetWorkloadTargetIdentity(ctx context.Context, spiffeId string) (*WorkloadTargetIdentityRow, error) {
	entry, err := db.StateProvider.Get(ctx, states.GetRequest{
		Metadata: db.deviceIdentityMetadata,
		ID:       spiffeId,
	})
	if err != nil {
		if verr, ok := err.(v1alpha2.COAError); ok {
			if verr.State == v1alpha2.NotFound {
				return nil, err
			}
		}
		db.MgrContext.Logger.ErrorfCtx(ctx, "GetWorkloadTargetIdentity: Failed to get workloadTarget identity '%s': %v", spiffeId, err)
		return nil, fmt.Errorf("failed to get workloadTarget identity '%s': %w", spiffeId, err)
	}

	var row WorkloadTargetIdentityRow
	jData, _ := json.Marshal(entry.Body)
	err = json.Unmarshal(jData, &row)
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "GetWorkloadTargetIdentity: Failed to unmarshal workloadTarget identity '%s': %v", spiffeId, err)
		return nil, fmt.Errorf("failed to unmarshal device identity '%s': %w", spiffeId, err)
	}

	db.MgrContext.Logger.InfofCtx(ctx, "GetWorkloadTargetIdentity: workloadTarget identity '%s' retrieved successfully", spiffeId)
	return &row, nil
}

func (db *MargoDatabase) ListWorkloadTargetIdentities(ctx context.Context) ([]WorkloadTargetIdentityRow, error) {
	var identities []WorkloadTargetIdentityRow
	entries, _, err := db.StateProvider.List(ctx, states.ListRequest{
		Metadata: db.deviceIdentityMetadata,
	})
	if err != nil {
		db.MgrContext.Logger.ErrorfCtx(ctx, "ListWorkloadTargetIdentities: Failed to list workloadTarget identities: %v", err)
		return nil, fmt.Errorf("failed to list workloadTarget identities: %w", err)
	}

	for _, entry := range entries {
		var row WorkloadTargetIdentityRow
		jData, _ := json.Marshal(entry.Body)
		err = json.Unmarshal(jData, &row)
		if err == nil {
			identities = append(identities, row)
		} else {
			db.MgrContext.Logger.WarnfCtx(ctx, "ListWorkloadTargetIdentities: Failed to unmarshal entry: %v", err)
		}
	}

	db.MgrContext.Logger.InfofCtx(ctx, "ListWorkloadTargetIdentities: Listed %d workloadTarget identities successfully", len(identities))
	return identities, nil
}

// * Delete functionality is not defined, hence commenting it for now.
// func (db *MargoDatabase) DeleteDeviceIdentity(ctx context.Context, spiffeId string) error {
// 	err := db.StateProvider.Delete(ctx, states.DeleteRequest{
// 		Metadata: db.deviceIdentityMetadata,
// 		ID:       spiffeId,
// 	})
// 	if err != nil {
// 		db.MgrContext.Logger.ErrorfCtx(ctx, "DeleteDeviceIdentity: Failed to delete device identity '%s': %v", spiffeId, err)
// 		return fmt.Errorf("failed to delete device identity '%s': %w", spiffeId, err)
// 	}

// 	db.MgrContext.Logger.InfofCtx(ctx, "DeleteDeviceIdentity: device identity '%s' deleted successfully", spiffeId)
// 	return nil
// }
