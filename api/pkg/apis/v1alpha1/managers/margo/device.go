package margo

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/eclipse-symphony/symphony/api/pkg/apis/v1alpha1/providers/keycloak"
	"github.com/eclipse-symphony/symphony/api/pkg/apis/v1alpha1/validation"
	"github.com/eclipse-symphony/symphony/coa/pkg/apis/v1alpha2"
	"github.com/eclipse-symphony/symphony/coa/pkg/apis/v1alpha2/contexts"
	"github.com/eclipse-symphony/symphony/coa/pkg/apis/v1alpha2/managers"
	"github.com/eclipse-symphony/symphony/coa/pkg/apis/v1alpha2/providers"
	"github.com/eclipse-symphony/symphony/coa/pkg/apis/v1alpha2/providers/states"
	"github.com/eclipse-symphony/symphony/coa/pkg/logger"
	margoNonStdAPI "github.com/margo/sandbox/non-standard/generatedCode/wfm/nbi"
	p "github.com/margo/sandbox/shared-lib/pointers"
	"github.com/margo/sandbox/standard/generatedCode/wfm/sbi"
	margoStdAPI "github.com/margo/sandbox/standard/generatedCode/wfm/sbi"
)

var deviceLogger = logger.NewLogger("coa.runtime")

type PackageData struct {
	CurrentState margoNonStdAPI.ApplicationPackageListResp
}

type DeploymentData struct {
	deviceClientId          string
	DeploymentRequest       margoNonStdAPI.ApplicationDeploymentManifestResp
	CurrentState            AppDeploymentState
	DesiredState            AppDeploymentState
	CorrespondingAppPackage margoNonStdAPI.ApplicationPackageListResp
}

type TokenData struct {
	AccessToken  string
	RefreshToken string
	ExpiresIn    int
	TokenType    string
}

type DeviceManager struct {
	managers.Manager
	Database         *MargoDatabase
	StateProvider    states.IStateProvider
	KeycloakProvider *keycloak.KeycloakProvider
	MargoValidator   validation.MargoValidator
	needValidate     bool
}

func (s *DeviceManager) Init(pCtx *contexts.VendorContext, config managers.ManagerConfig, providers map[string]providers.IProvider) error {
	err := s.Manager.Init(pCtx, config, providers)
	if err != nil {
		return err
	}

	stateprovider, err := managers.GetPersistentStateProvider(config, providers)
	if err != nil {
		return err
	}
	s.Database = NewMargoDatabase(s.Context, deviceManagerPublisherGroup, stateprovider)

	for _, provider := range providers {
		switch p := provider.(type) {
		case *keycloak.KeycloakProvider:
			s.KeycloakProvider = p
		}
	}

	s.needValidate = managers.NeedObjectValidate(config, providers)
	if s.needValidate {
		// Turn off validation of differnt types: https://github.com/eclipse-symphony/symphony/issues/445
		s.MargoValidator = validation.NewMargoValidator()
	}

	// subscribe to events
	pCtx.Subscribe(string(upsertDeploymentFeed), v1alpha2.EventHandler{
		Handler: func(topic string, event v1alpha2.Event) error {
			producerName, exists := event.Metadata["producerName"]
			if !exists {
				// not of our concern
				return nil
			}
			if producerName != string(deploymentManagerPublisherGroup) {
				// we want updates from this producer only
				return nil
			}
			return s.upsertObjectInCache(topic, event)
		},
		Group: "events-from-deployment-manager",
	})

	pCtx.Subscribe(string(deleteDeploymentFeed), v1alpha2.EventHandler{
		Handler: func(topic string, event v1alpha2.Event) error {
			producerName, exists := event.Metadata["producerName"]
			if !exists {
				// not of our concern
				return nil
			}
			if producerName != string(deploymentManagerPublisherGroup) {
				// we want updates from this producer only
				return nil
			}
			return s.deleteObjectFromCache(topic, event)
		},
		Group: "events-from-deployment-manager",
	})

	pCtx.Subscribe(string(upsertPackageFeed), v1alpha2.EventHandler{
		Handler: func(topic string, event v1alpha2.Event) error {
			producerName, exists := event.Metadata["producerName"]
			if !exists {
				// not of our concern
				return nil
			}
			if producerName != string(packageManagerPublisherGroup) {
				// we want updates from this producer only
				return nil
			}
			return s.upsertObjectInCache(topic, event)
		},
		Group: "events-from-package-manager",
	})

	pCtx.Subscribe(string(deletePackageFeed), v1alpha2.EventHandler{
		Handler: func(topic string, event v1alpha2.Event) error {
			producerName, exists := event.Metadata["producerName"]
			if !exists {
				// not of our concern
				return nil
			}
			if producerName != string(deploymentManagerPublisherGroup) &&
				producerName != string(packageManagerPublisherGroup) {
				// we want updates from this producer only
				return nil
			}
			return s.deleteObjectFromCache(topic, event)
		},
		Group: "events-from-package-manager",
	})

	pCtx.Subscribe(string(upsertDeploymentBundleFeed), v1alpha2.EventHandler{
		Handler: func(topic string, event v1alpha2.Event) error {
			producerName, exists := event.Metadata["producerName"]
			if !exists {
				// not of our concern
				return nil
			}
			if producerName != string(deploymentBundleManagerPublisherGroup) {
				// we want updates from this producer only
				return nil
			}
			return s.upsertObjectInCache(topic, event)
		},
		Group: "events-from-deployment-bundle-manager",
	})

	pCtx.Subscribe(string(deleteDeploymentBundleFeed), v1alpha2.EventHandler{
		Handler: func(topic string, event v1alpha2.Event) error {
			producerName, exists := event.Metadata["producerName"]
			if !exists {
				// not of our concern
				return nil
			}
			if producerName != string(deploymentBundleManagerPublisherGroup) {
				// we want updates from this producer only
				return nil
			}
			return s.deleteObjectFromCache(topic, event)
		},
		Group: "events-from-deployment-bundle-manager",
	})

	return nil
}

// upsertObjectInCache handles the "newDeployment" event.
func (s *DeviceManager) upsertObjectInCache(topic string, event v1alpha2.Event) error {
	deviceLogger.InfofCtx(context.Background(), "upsertObjectInCache: Received event on topic '%s'", topic)

	var err error
	switch event.Body.(type) {
	case AppPackageDatabaseRow:
		err = s.Database.UpsertAppPackage(context.Background(), event.Body.(AppPackageDatabaseRow))
	case DeploymentDatabaseRow:
		err = s.Database.UpsertDeployment(context.Background(), event.Body.(DeploymentDatabaseRow), false)
	case WorkloadTargetDatabaseRow:
		err = s.Database.UpsertWorkloadTarget(context.Background(), event.Body.(WorkloadTargetDatabaseRow))
	case DeploymentBundleRow:
		err = s.Database.UpsertDeploymentBundle(context.Background(), event.Body.(DeploymentBundleRow), false)
	default:
		deviceLogger.ErrorfCtx(context.Background(), "upsertObjectInCache: Invalid event body: known object is missing or not of the correct type")
		return fmt.Errorf("invalid event body: deployment is missing or not of the correct type")
	}

	if err != nil {
		deviceLogger.ErrorfCtx(context.Background(), "upsertObjectInCache: Failed to cache object %v", err)
		return fmt.Errorf("failed to cache object %w", err)
	}

	deviceLogger.InfofCtx(context.Background(), "upsertObjectInCache: Successfully upsert object in cache")
	return nil
}

// deleteObjectFromCache handles the "newDeployment" event.
func (s *DeviceManager) deleteObjectFromCache(topic string, event v1alpha2.Event) error {
	deviceLogger.InfofCtx(context.Background(), "deleteObjectFromCache: Received event on topic '%s'", topic)

	var err error
	switch event.Body.(type) {
	case AppPackageDatabaseRow:
		err = s.Database.DeleteAppPackage(context.Background(), *event.Body.(AppPackageDatabaseRow).PackageRequest.Id)
	case DeploymentDatabaseRow:
		err = s.Database.DeleteDeployment(context.Background(), *event.Body.(DeploymentDatabaseRow).DeploymentRequest.Id, false)
	case WorkloadTargetDatabaseRow:
		err = s.Database.DeleteWorkloadTarget(context.Background(), event.Body.(WorkloadTargetDatabaseRow).WorkloadTargetId)
	case DeploymentBundleRow:
		//err = s.Database.DeleteDeploymentBundle(context.Background(), event.Body.(DeploymentBundleRow).DeviceClientId, false)
	default:
		deviceLogger.ErrorfCtx(context.Background(), "deleteObjectFromCache: Invalid event body: known object is missing or not of the correct type")
		return fmt.Errorf("invalid event body: deployment is missing or not of the correct type")
	}

	if err != nil {
		deviceLogger.ErrorfCtx(context.Background(), "deleteObjectFromCache: Failed to remove cached object %v", err)
		return fmt.Errorf("failed to cache object %w", err)
	}

	deviceLogger.InfofCtx(context.Background(), "deleteObjectFromCache: Successfully removed object from cache")
	return nil
}

// Called when device reports status update for the deployments
func (s *DeviceManager) OnDeploymentStatus(ctx context.Context, deviceClientId, targetID, deploymentId string, state string, adoptedManifestVersion uint64) error {
	if deviceClientId == "" || deploymentId == "" || state == "" || targetID == "" {
		return fmt.Errorf("deviceClientId, deploymentId, targetID, and status are required")
	}

	deviceLogger.InfofCtx(ctx, "OnDeploymentStatus: Received status update - device: %s, targetID: %s, deployment: %s, state: %s, adoptedManifestVersion: %d",
		deviceClientId, targetID, deploymentId, state, adoptedManifestVersion)

	// Get deployment
	dbRow, err := s.Database.GetDeployment(ctx, deploymentId)
	if err != nil {
		return fmt.Errorf("deployment not found: %w", err)
	}

	// Special handling for REMOVED state
	if state == string(sbi.DeploymentStatusManifestStatusStateRemoved) {
		deviceLogger.InfofCtx(ctx, "OnDeploymentStatus: Device confirmed removal of deployment %s", deploymentId)
		// Delete the deployment from database
		if err := s.Database.DeleteDeployment(ctx, deploymentId, true); err != nil {
			return fmt.Errorf("failed to delete deployment from database: %w", err)
		}

		deviceLogger.InfofCtx(ctx, "OnDeploymentStatus: Successfully deleted deployment %s after device confirmation", deploymentId)
		// Note: Bundle regeneration is triggered by DeleteDeployment event subscription
		return nil
	}

	// Normal state updates (not REMOVED)
	existingState := dbRow.CurrentState
	existingState.Status.Status.State = margoStdAPI.DeploymentStatusManifestStatusState(state)
	// STORE the reported adoptedManifestVersion so the WFM can compare against targetVersion
	existingState.Status.AdoptedManifestVersion = sbi.ManifestVersion(adoptedManifestVersion)

	if err := s.Database.UpsertDeploymentCurrentState(ctx, deploymentId, existingState, true); err != nil {
		return fmt.Errorf("failed to update current state: %w", err)
	}

	// Update the deployment request status for CLI display
	var nbiState margoNonStdAPI.ApplicationDeploymentStatusState
	switch margoStdAPI.DeploymentStatusManifestStatusState(state) {
	case margoStdAPI.DeploymentStatusManifestStatusStateInstalled:
		nbiState = margoNonStdAPI.ApplicationDeploymentStatusStateINSTALLED
	case margoStdAPI.DeploymentStatusManifestStatusStateInstalling:
		nbiState = margoNonStdAPI.ApplicationDeploymentStatusStateINSTALLING
	case margoStdAPI.DeploymentStatusManifestStatusStateFailed:
		nbiState = margoNonStdAPI.ApplicationDeploymentStatusStateFAILED
	case margoStdAPI.DeploymentStatusManifestStatusStateRemoving:
		nbiState = margoNonStdAPI.ApplicationDeploymentStatusStateREMOVING
	case margoStdAPI.DeploymentStatusManifestStatusStatePending:
		nbiState = margoNonStdAPI.ApplicationDeploymentStatusStatePENDING
	default:
		nbiState = margoNonStdAPI.ApplicationDeploymentStatusStatePENDING
	}

	dbRow.DeploymentRequest.Status.State = &nbiState
	now := time.Now().UTC()
	dbRow.DeploymentRequest.Status.LastUpdateTime = &now

	if err := s.Database.UpsertDeployment(ctx, *dbRow, true); err != nil {
		return fmt.Errorf("failed to update deployment: %w", err)
	}

	deviceLogger.InfofCtx(ctx, "OnDeploymentStatus: Successfully updated deployment %s to state %s, adoptedManifestVersion %d",
		deploymentId, nbiState, adoptedManifestVersion)
	return nil
}

func (dm *DeviceManager) GetToken(ctx context.Context, clientId, clientSecret string, userClaims map[string]interface{}) (*TokenData, error) {
	// dm.AuthProvider.ValidateToken(ctx, )
	result, err := dm.KeycloakProvider.GetTokenWithClaims(
		ctx,
		clientId,
		clientSecret,
		userClaims,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to authenticate with auth provider: %w", err)
	}

	return &TokenData{
		AccessToken:  result.AccessToken,
		RefreshToken: result.RefreshToken,
		ExpiresIn:    result.ExpiresIn,
		TokenType:    result.TokenType,
	}, nil
}

func (dm *DeviceManager) OnboardWorkloadTarget(ctx context.Context, targetSpiffeId, workloadTargetID string, profile margoStdAPI.Profile) error {
	if err := dm.Database.UpsertWorkloadTarget(ctx, WorkloadTargetDatabaseRow{
		WorkloadTargetId: workloadTargetID,
		TargetSpiffeId:   targetSpiffeId,
		OnboardingStatus: margoNonStdAPI.DeviceOnboardStatusONBOARDED,
		Profile:          &profile,
		LastStateSync:    time.Now().UTC(),
		CreatedAt:        time.Now().UTC(),
		UpdatedAt:        time.Now().UTC(),
	}); err != nil {
		return fmt.Errorf("OnboardWorkloadTarget: failed to upsert workloadTarget: %w", err)
	}

	// Log successful onboarding
	deviceLogger.InfofCtx(context.Background(), "successfully onboarded workload target for workloadTargetId", workloadTargetID)

	return nil
}

func (dm *DeviceManager) ListWorkloadTargets(ctx context.Context) (margoNonStdAPI.DeviceListResp, error) {
	devices := margoNonStdAPI.DeviceListResp{
		Items:    []margoNonStdAPI.DeviceManifestResp{},
		Metadata: &margoNonStdAPI.PaginationMetadata{},
	}

	rows, err := dm.Database.ListWorkloadTargets(ctx)
	if err != nil {
		return devices, err
	}

	for _, row := range rows {
		devices.Items = append(devices.Items, margoNonStdAPI.DeviceManifestResp{
			Metadata: margoNonStdAPI.Metadata{
				CreationTimestamp: &row.CreatedAt,
			},
			Id:             &row.WorkloadTargetId,
			SpiffeIdentity: &row.TargetSpiffeId,
			Spec: margoNonStdAPI.DeviceSpec{
				// convert SBI profile to nbi profile
				Profile: margoNonStdAPI.DeviceProfile{
					Characteristics: convertMargoSbiCharacteristicsToNbiCharacteristics(row.Profile.Characteristics),
				},
			},
			// setting unknown eligibility here, as it is not checked while fetching. after fetching, it should be checked for eligibility
			Eligible: p.Ptr(margoNonStdAPI.Unknown),
			State: margoNonStdAPI.DeviceState{
				Onboard: margoNonStdAPI.DeviceOnboardStatusONBOARDED,
			},
		})
	}
	deviceLogger.DebugfCtx(ctx, "Devices count: %d", len(devices.Items))
	return devices, nil
}

func convertMargoSbiCharacteristicsToNbiCharacteristics(sbiCharacteristics []margoStdAPI.Characteristic) []margoNonStdAPI.DeviceCharacteristic {
	if sbiCharacteristics == nil {
		return nil
	}

	nbiCharacteristics := make([]margoNonStdAPI.DeviceCharacteristic, len(sbiCharacteristics))
	for i, sbiChar := range sbiCharacteristics {
		nbiCharacteristics[i] = margoNonStdAPI.DeviceCharacteristic{
			Key:        sbiChar.Key,
			Properties: sbiChar.Properties,
		}
	}
	return nbiCharacteristics
}

// ShouldReplaceBundle determines whether a device client should receive a new deployment bundle
// by comparing the client's cached ETag against the server-computed ETag of the current bundle.
//
// If no bundle exists for the device, an initial empty bundle (ManifestVersion 1, no deployments)
// is created and persisted before being returned.
//
// Parameters:
//   - ctx           : Context for logging and database operations.
//   - deviceClientId: Unique identifier of the device client requesting the bundle check.
//   - clientETag    : Optional ETag previously received by the client (nil or empty string
//     indicates a first-time sync with no cached state).
//
// Returns:
//   - bool                              : true if the client should fetch/apply the bundle
//     (new, updated, or first-time); false if the client's
//     bundle is already up-to-date (ETags match).
//   - string                            : File system path to the bundle archive. Empty string
//     when no archive exists (e.g., initial empty bundle).
//   - *margoStdAPI.UnsignedAppStateManifest: Pointer to the current deployment manifest.
//     nil only on error paths.
//   - string                            : Server-computed ETag (SHA-256 digest of the manifest
//     JSON, formatted as "sha256:<hex>"). The client should
//     store this for subsequent requests.
//   - error                             : Non-nil if bundle retrieval, creation, or ETag
//     computation fails.
//
// Behavior summary:
//   - No existing bundle → creates initial bundle, returns (true, "", manifest, etag, nil)
//   - ETags match        → returns (false, archivePath, manifest, etag, nil)  [304-equivalent]
//   - ETags differ or
//     no client ETag     → returns (true,  archivePath, manifest, etag, nil)  [200-equivalent]
func (s *DeviceManager) ShouldReplaceBundle(ctx context.Context, workloadTargetID string, clientETag *string) (bool, string, *margoStdAPI.UnsignedAppStateManifest, string, error) {
	lock := &bundleLocks[bundleLockIndex(workloadTargetID)].generation
	lock.Lock()
	defer lock.Unlock()

	deviceLogger.InfofCtx(ctx, "ShouldReplaceBundle: Processing request for workloadTarget: %s", workloadTargetID)

	// Log client's ETag if provided
	if clientETag != nil && *clientETag != "" {
		deviceLogger.InfofCtx(ctx, "ShouldReplaceBundle: Client provided ETag: %s", *clientETag)
	} else {
		deviceLogger.InfofCtx(ctx, "ShouldReplaceBundle: No client ETag provided (first sync)")
	}

	// Call GetBundle to retrieve bundle information
	bundleArchivePath, bundleManifest, err := s.GetBundle(ctx, workloadTargetID, nil)
	// Log the return values from GetBundle
	if err != nil {
		if !bundleNotFound(err) {
			return false, "", nil, "", fmt.Errorf("failed to read deployment bundle: %w", err)
		}
		deviceLogger.InfofCtx(ctx, "ShouldReplaceBundle: GetBundle returned error: %v", err)
		deviceLogger.InfofCtx(ctx, "ShouldReplaceBundle: No bundle found for workloadTarget %s, creating initial empty bundle", workloadTargetID)

		// Create initial empty bundle (version 1) per WFM-SBI.yaml spec
		initialBundle := DeploymentBundleRow{
			WorkloadTargetID: workloadTargetID,
			Manifest: margoStdAPI.UnsignedAppStateManifest{
				ManifestVersion: margoStdAPI.ManifestVersion(1.0),
				Bundle:          nil,
				Deployments:     []margoStdAPI.DeploymentManifestRef{},
			},
			ArchivePath: "",
		}

		// Store the initial bundle
		if createErr := s.Database.UpsertDeploymentBundle(ctx, initialBundle, false); createErr != nil {
			deviceLogger.ErrorfCtx(ctx, "ShouldReplaceBundle: Failed to create initial bundle for workloadTarget %s: %v", workloadTargetID, createErr)
			return false, "", nil, "", fmt.Errorf("failed to create initial bundle: %w", createErr)
		}

		deviceLogger.InfofCtx(ctx, "ShouldReplaceBundle: Created initial empty bundle (version 1) for workloadTarget %s", workloadTargetID)

		// Return the initial bundle (client needs to fetch it)

		manifestJSON, err := json.Marshal(initialBundle.Manifest)
		if err != nil {
			deviceLogger.ErrorfCtx(ctx, "ShouldReplaceBundle: Failed to marshal manifest for digest: %v", err)
			return false, "", nil, "", fmt.Errorf("failed to compute manifest digest: %w", err)
		}

		hash := sha256.Sum256(manifestJSON)
		serverETag := fmt.Sprintf("\"sha256:%x\"", hash)

		return true, "", &initialBundle.Manifest, serverETag, nil

	}

	// Validate manifest
	if bundleManifest == nil {
		deviceLogger.ErrorfCtx(ctx, "ShouldReplaceBundle: GetBundle returned nil manifest for workload target: %s", workloadTargetID)
		return false, "", nil, "", fmt.Errorf("bundle manifest is nil for workload target %s", workloadTargetID)
	}

	bundleVersionInt := uint64(bundleManifest.ManifestVersion)

	deviceLogger.InfofCtx(ctx, "ShouldReplaceBundle: Retrieved bundle - Version: %d, Deployments: %d, Bundle nil: %t",
		bundleVersionInt, len(bundleManifest.Deployments), bundleManifest.Bundle == nil)

	// SPEC-COMPLIANT: Compute server-side ETag
	var serverETag string

	// Empty bundle: Compute SHA-256 digest of the manifest JSON (per spec)
	manifestJSON, err := json.Marshal(bundleManifest)
	if err != nil {
		deviceLogger.ErrorfCtx(ctx, "ShouldReplaceBundle: Failed to marshal manifest for digest: %v", err)
		return false, "", nil, "", fmt.Errorf("failed to compute manifest digest: %w", err)
	}

	hash := sha256.Sum256(manifestJSON)
	serverETag = fmt.Sprintf("\"sha256:%x\"", hash)

	deviceLogger.InfofCtx(ctx, "ShouldReplaceBundle: Computed ETag for bundle: %s", serverETag)

	// Compare client ETag with server ETag
	if clientETag != nil && *clientETag != "" {
		// Normalize ETags for comparison (remove quotes)
		clientETagClean := strings.Trim(*clientETag, "\"")
		serverETagClean := strings.Trim(serverETag, "\"")

		if clientETagClean == serverETagClean {
			deviceLogger.InfofCtx(ctx, "ShouldReplaceBundle: ✅ ETags match - Client: %s, Server: %s", *clientETag, serverETag)

			deviceLogger.InfofCtx(ctx, "ShouldReplaceBundle: RETURN - shouldReplace=false (304 Not Modified), version=%d, deployments=%d",
				bundleVersionInt, len(bundleManifest.Deployments))
			return false, bundleArchivePath, bundleManifest, serverETag, nil
		}

		deviceLogger.InfofCtx(ctx, "ShouldReplaceBundle: ❌ ETags differ - Client: %s, Server: %s", *clientETag, serverETag)

	}

	// ETags don't match or client didn't send one - return new manifest
	deviceLogger.InfofCtx(ctx, "ShouldReplaceBundle: Returning new/updated manifest - ETag: %s, Version: %d, Deployments: %d",
		serverETag, bundleVersionInt, len(bundleManifest.Deployments))
	deviceLogger.InfofCtx(ctx, "ShouldReplaceBundle: RETURN - shouldReplace=true, archivePath='%s', version=%d, deployments=%d",
		bundleArchivePath, bundleVersionInt, len(bundleManifest.Deployments))

	return true, bundleArchivePath, bundleManifest, serverETag, nil
}

func (s *DeviceManager) GetBundle(ctx context.Context, workloadTargetID string, digest *string) (bundleArchivePath string, bundleManifest *margoStdAPI.UnsignedAppStateManifest, err error) {
	bundle, err := s.Database.GetDeploymentBundle(ctx, workloadTargetID)
	if err != nil {
		return "", nil, err
	}

	// Check if bundle is nil
	if bundle == nil {
		return "", nil, fmt.Errorf("bundle is nil for workloadTarget %s", workloadTargetID)
	}

	// SPEC: Empty bundles (no deployments) have Bundle = nil
	// This is VALID and expected
	if len(bundle.Manifest.Deployments) == 0 {
		if bundle.Manifest.Bundle != nil {
			deviceLogger.WarnfCtx(ctx, "GetBundle: SPEC VIOLATION - Empty deployments but Bundle is not null for device %s", workloadTargetID)
		}
		// Return empty bundle (Bundle field is nil, which is correct)
		deviceLogger.InfofCtx(ctx, "GetBundle: Returning empty bundle for device %s, version: %d",
			workloadTargetID, uint64(bundle.Manifest.ManifestVersion))
		return bundle.ArchivePath, &bundle.Manifest, nil
	}

	// SPEC: Bundles with deployments MUST have Bundle field populated
	if bundle.Manifest.Bundle == nil {
		deviceLogger.ErrorfCtx(ctx, "GetBundle: SPEC VIOLATION - Has deployments but Bundle is nil for device %s", workloadTargetID)
		return "", nil, fmt.Errorf("invalid bundle structure: has deployments but Bundle field is nil for device %s", workloadTargetID)
	}

	if bundle.Manifest.Bundle.Digest == nil {
		deviceLogger.ErrorfCtx(ctx, "GetBundle: Bundle digest is nil for workloadTarget %s", workloadTargetID)
		return "", nil, fmt.Errorf("bundle digest is nil for workloadTarget %s", workloadTargetID)
	}

	// Check digest match if provided
	if digest != nil && *bundle.Manifest.Bundle.Digest != *digest {
		deviceLogger.InfofCtx(ctx, "GetBundle: Digest mismatch for workloadTarget %s - requested: %s, found: %s",
			workloadTargetID, *digest, *bundle.Manifest.Bundle.Digest)
		return "", nil, nil
	}

	bundleVersionInt := uint64(bundle.Manifest.ManifestVersion)
	deviceLogger.InfofCtx(ctx, "GetBundle: Found bundle with digest %s, version: %d, deployments: %d, sizeBytes: %d",
		*bundle.Manifest.Bundle.Digest, bundleVersionInt, len(bundle.Manifest.Deployments), *bundle.Manifest.Bundle.SizeBytes)
	return bundle.ArchivePath, &bundle.Manifest, nil
}

// Shutdown is required by the symphony's manager plugin interface
func (s *DeviceManager) Shutdown(ctx context.Context) error {
	return nil
}

// ConvertNBIAppDeploymentToSBIAppDeployment converts AppDeployment to AppState.
func ConvertNBIAppDeploymentToSBIAppDeployment(appDeployment *margoNonStdAPI.ApplicationDeploymentManifestResp) (*AppDeploymentState, error) {
	var appDeploymentOnSBI AppDeploymentState
	{
		by, err := json.Marshal(appDeployment)
		if err != nil {
			return nil, err
		}
		json.Unmarshal(by, &appDeploymentOnSBI)
	}

	return &appDeploymentOnSBI, nil
}

func (s *DeviceManager) SaveWorkloadTargetProfile(ctx context.Context, workloadTargetId string, profile margoStdAPI.Profile) error {
	deviceLogger.InfofCtx(ctx, "SaveWorkloadTargetProfile: Saving profile for workload target '%s'", workloadTargetId)

	if workloadTargetId == "" {
		return fmt.Errorf("workloadTargetId is required")
	}

	// Check if device already exists
	err := s.Database.UpdateWorkloadTargetProfile(ctx, workloadTargetId, &profile)
	if err != nil {
		return fmt.Errorf("failed to save workload target profile: %w", err)
	}

	deviceLogger.InfofCtx(ctx, "SaveWorkloadTargetProfile: successfully saved profile for workload target '%s'", workloadTargetId)
	return nil
}

func (s *DeviceManager) UpdateWorkloadTargetProfile(ctx context.Context, targetSpiffeId string, workloadTargetId string, profile margoStdAPI.Profile) error {
	err := s.Database.UpsertWorkloadTargetIdentity(ctx, targetSpiffeId, workloadTargetId)
	if err != nil {
		return err
	}

	err = s.Database.UpdateWorkloadTargetProfile(ctx, workloadTargetId, &profile)
	if err == nil {
		return nil
	}

	verr, ok := err.(v1alpha2.COAError)
	if !ok {
		return err
	}

	if verr.State != v1alpha2.NotFound {
		return err
	}

	// NOT FOUND ERROR HERE -- enroll it.
	return s.OnboardWorkloadTarget(ctx, targetSpiffeId, workloadTargetId, profile)
}

func (s *DeviceManager) GetWorkloadTargetProfile(ctx context.Context, workloadTargetId string) (*margoStdAPI.Profile, error) {
	workloadTarget, err := s.Database.GetWorkloadTarget(ctx, workloadTargetId)
	if err != nil {
		return nil, fmt.Errorf("failed to get workloadTarget profile: %w", err)
	}
	return workloadTarget.Profile, nil
}

func (s *DeviceManager) GetWorkloadTargetUsingId(ctx context.Context, workloadTargetId string) (*WorkloadTargetDatabaseRow, error) {
	workloadTarget, err := s.Database.GetWorkloadTarget(ctx, workloadTargetId)
	if err != nil {
		deviceLogger.ErrorfCtx(ctx, "GetWorkloadTargetUsingId: Failed to get workloadTarget %s: %v", workloadTarget, err)
		return nil, err
	}

	if workloadTarget == nil {
		deviceLogger.ErrorfCtx(ctx, "GetWorkloadTargetUsingId: workloadTarget %s not found", workloadTarget)
		return nil, fmt.Errorf("workloadTarget %s not found", workloadTargetId)
	}

	return workloadTarget, nil
}
