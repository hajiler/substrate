// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controlapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/apivalidation"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/volume"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apimachinery/pkg/util/wait"
)

// externalVolumeStore keeps the ExternalVolume that records each of an actor's
// volumes, and the actors' refs to it.
type externalVolumeStore interface {
	CreateExternalVolume(ctx context.Context, volume *ateapi.ExternalVolume) (*ateapi.ExternalVolume, error)
	GetExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef) (*ateapi.ExternalVolume, error)
	UpdateExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition, mutate func(toUpdate *ateapi.ExternalVolume) error) (*ateapi.ExternalVolume, error)
	DeleteExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition) (*ateapi.ExternalVolume, error)
	ListVolumeRefs(ctx context.Context, volumeRef resources.ExternalVolumeRef) ([]store.ActorVolumeRef, error)
	DeleteActorVolumeRefs(ctx context.Context, actorRef resources.ActorRef, actorUID string) error
}

// volumeAttachStore tracks, per actor, the node an external volume is attached
// to, and takes the lease held around attach and detach calls.
type volumeAttachStore interface {
	leaseHolder
	HasDetachingVolumeRefOnNode(ctx context.Context, volumeRef resources.ExternalVolumeRef, node string) (bool, error)
	BeginVolumeAttach(ctx context.Context, volumeRef resources.ExternalVolumeRef, actorUID, node string) (bool, error)
	FinishVolumeAttach(ctx context.Context, volumeRef resources.ExternalVolumeRef, actorUID, node string) error
	BeginVolumeDetach(ctx context.Context, volumeRef resources.ExternalVolumeRef, actorUID string) (string, bool, error)
	ClearDetachingVolumeRefs(ctx context.Context, volumeRef resources.ExternalVolumeRef, node string) error
}

// externalVolumeGetter reads ExternalVolumes.
type externalVolumeGetter interface {
	GetExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef) (*ateapi.ExternalVolume, error)
}

// actorVolume is one of an actor's external volumes with the CSI volume its
// ExternalVolume records. csi is nil until the volume is provisioned. ref is
// zero until the actor references the ExternalVolume.
type actorVolume struct {
	name string
	ref  resources.ExternalVolumeRef
	csi  *ateapi.CsiVolumeStatus
	mode ateapi.AccessMode
}

// templateHasExternalVolumes reports whether template has any external
// volume.
func templateHasExternalVolumes(template *ateapi.ActorTemplate) bool {
	for _, vol := range template.GetVolumes() {
		if vol.GetExternal() != nil {
			return true
		}
	}
	return false
}

// isGoldenActor reports whether actor is the golden actor of template, which
// is named after the template's UID.
func isGoldenActor(actor *ateapi.Actor, template *ateapi.ActorTemplate) bool {
	return template.GetMetadata().GetUid() != "" &&
		actor.GetMetadata().GetName() == template.GetMetadata().GetUid() &&
		actor.GetMetadata().GetAtespace() == template.GetMetadata().GetAtespace()
}

// externalVolumeClassGetter reads ExternalVolumeClass and CsiDriver resources
// by name. Both ServiceImpl (which reports missing resources as NotFound API
// errors) and store.Interface (which returns store.ErrNotFound) implement it.
type externalVolumeClassGetter interface {
	GetExternalVolumeClass(ctx context.Context, name string) (*ateapi.ExternalVolumeClass, error)
	GetCSIDriver(ctx context.Context, name string) (*ateapi.CsiDriver, error)
}

// volumeClass holds the resolved ExternalVolumeClass fields for an external
// volume template.
type volumeClass struct {
	name         string
	driver       string
	params       map[string]string
	mountOptions []string
}

// errMissingExternalVolumeClass marks a FailedPrecondition from a stored
// template whose external volume template has no external_volume_class (such
// as a v1.0 preview template that used the removed storage_class_name field).
var errMissingExternalVolumeClass = errors.New("missing external_volume_class")

// resolveVolumeClass resolves the ExternalVolumeClass of an external volume
// template. A missing class is a FailedPrecondition (the template is valid,
// while the class does not exist yet or was deleted), as is a stored template
// without external_volume_class so the caller knows to recreate the template.
func resolveVolumeClass(ctx context.Context, classes externalVolumeClassGetter, tmpl *ateapi.ExternalVolumeTemplate) (volumeClass, error) {
	ref := tmpl.GetExternalVolumeClass()
	if ref == nil {
		return volumeClass{}, apierror.FailedPrecondition("external volume template is %w; recreate the template with external_volume_class", errMissingExternalVolumeClass)
	}
	name := ref.GetName()
	class, err := classes.GetExternalVolumeClass(ctx, name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) || apierror.Code(err) == codes.NotFound {
			return volumeClass{}, apierror.FailedPrecondition("ExternalVolumeClass %q not found", name).WithCause(err)
		}
		return volumeClass{}, fmt.Errorf("failed to get ExternalVolumeClass %q: %w", name, err)
	}
	csiCfg := class.GetCsi()
	if csiCfg == nil {
		return volumeClass{}, apierror.FailedPrecondition("ExternalVolumeClass %q does not configure a CSI driver", name)
	}
	driverRef := csiCfg.GetCsiDriver().GetName()
	if driverRef == "" {
		return volumeClass{}, apierror.FailedPrecondition("ExternalVolumeClass %q does not reference a CsiDriver", name)
	}
	csiDriver, err := classes.GetCSIDriver(ctx, driverRef)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) || apierror.Code(err) == codes.NotFound {
			return volumeClass{}, apierror.FailedPrecondition("CsiDriver %q referenced by ExternalVolumeClass %q not found", driverRef, name).WithCause(err)
		}
		return volumeClass{}, fmt.Errorf("failed to get CsiDriver %q for ExternalVolumeClass %q: %w", driverRef, name, err)
	}
	return volumeClass{
		name:         name,
		driver:       csiDriver.GetDriverName(),
		params:       csiCfg.GetParameters(),
		mountOptions: csiCfg.GetMountOptions(),
	}, nil
}

// initialExternalVolumes constructs the actor's volume objects before volume
// creation. A volume provisioned from a template references no ExternalVolume
// until the actor first resumes. A golden actor gets no entry for an
// ExternalVolume the template references, and mounts an empty directory in its
// place.
func initialExternalVolumes(ctx context.Context, classes externalVolumeClassGetter, template *ateapi.ActorTemplate, golden bool) ([]*ateapi.ActorExternalVolume, error) {
	if template == nil {
		return nil, apierror.InvalidArgument("template is required")
	}
	var volumes []*ateapi.ActorExternalVolume
	for _, vol := range template.GetVolumes() {
		if ext := vol.GetExternal().GetTemplate(); ext != nil {
			if _, err := resolveVolumeClass(ctx, classes, ext); err != nil {
				return nil, err
			}
			volumes = append(volumes, &ateapi.ActorExternalVolume{Name: vol.GetName()})
		}
		if ref := vol.GetExternal().GetExternalVolume(); ref != nil && !golden {
			volumes = append(volumes, &ateapi.ActorExternalVolume{Name: vol.GetName(), ExternalVolume: proto.CloneOf(ref)})
		}
	}
	return volumes, nil
}

// checkVolumeShared returns PermissionDenied unless the volume is in atespace
// or its reference policy shares it with atespace.
func checkVolumeShared(ctx context.Context, grants interface {
	ExternalVolumeSharedWith(ctx context.Context, volumeRef resources.ExternalVolumeRef, atespace string) (bool, error)
}, volumeRef resources.ExternalVolumeRef, atespace string) error {
	shared, err := grants.ExternalVolumeSharedWith(ctx, volumeRef, atespace)
	if err != nil {
		return fmt.Errorf("while reading the reference policy of ExternalVolume %s: %w", volumeRef, err)
	}
	if !shared {
		return apierror.PermissionDenied("ExternalVolume %s is not shared with atespace %q", volumeRef, atespace)
	}
	return nil
}

// resolveActorVolumes reads the ExternalVolume of each of the actor's external
// volumes. A volume whose ExternalVolume is not referenced yet, or is gone,
// resolves to no CSI volume.
func resolveActorVolumes(ctx context.Context, volumeStore externalVolumeGetter, actor *ateapi.Actor) ([]actorVolume, error) {
	vols := actor.GetStatus().GetExternalVolumes()
	if len(vols) == 0 {
		return nil, nil
	}
	resolved := make([]actorVolume, 0, len(vols))
	for _, vol := range vols {
		v := actorVolume{name: vol.GetName()}
		if ref := vol.GetExternalVolume(); ref != nil {
			v.ref = resources.ExternalVolumeRefFromObjectRef(ref)
			record, err := volumeStore.GetExternalVolume(ctx, v.ref)
			if err != nil && !errors.Is(err, store.ErrNotFound) {
				return nil, fmt.Errorf("while reading ExternalVolume %s/%s: %w", ref.GetAtespace(), ref.GetName(), err)
			}
			v.csi = record.GetStatus().GetCsi()
			v.mode = record.GetStatus().GetAccessMode()
		}
		resolved = append(resolved, v)
	}
	return resolved, nil
}

// recordActorVolumes creates an ExternalVolume, with no CSI volume yet, for
// each of the actor's volumes that references none, and returns the volumes
// with the references set. A record an earlier attempt left behind is reused,
// so a resume retried after a crash between the record's write and the
// actor's converges.
func recordActorVolumes(ctx context.Context, volumeStore externalVolumeStore, actor *ateapi.Actor) ([]*ateapi.ActorExternalVolume, error) {
	volumes := slices.Clone(actor.GetStatus().GetExternalVolumes())
	for i, vol := range volumes {
		if vol.GetExternalVolume() != nil {
			continue
		}
		volumeRef := provisionedExternalVolumeRef(actor, vol.GetName())
		record := &ateapi.ExternalVolume{
			Metadata: &ateapi.ResourceMetadata{Atespace: volumeRef.Atespace, Name: volumeRef.Name},
			Status: &ateapi.ExternalVolumeStatus{
				ManagementMode: ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_MANAGED,
				OwnerActor:     &ateapi.ObjectRef{Atespace: actor.GetMetadata().GetAtespace(), Name: actor.GetMetadata().GetName()},
				OwnerActorUid:  actor.GetMetadata().GetUid(),
			},
		}
		_, err := volumeStore.CreateExternalVolume(ctx, record)
		if errors.Is(err, store.ErrAlreadyExists) {
			// Only a record this actor left behind is reused. That one has no
			// CSI volume, because the actor references its record before the
			// volume is provisioned.
			var stored *ateapi.ExternalVolume
			if stored, err = volumeStore.GetExternalVolume(ctx, volumeRef); err == nil && stored.GetStatus().GetCsi() != nil {
				return nil, apierror.FailedPrecondition("ExternalVolume %s already records a volume", volumeRef)
			}
		}
		if err != nil {
			return nil, apierror.Internal("while recording ExternalVolume %s: %v", volumeRef, err)
		}
		recorded := proto.CloneOf(vol)
		recorded.ExternalVolume = volumeRef.ToObjectRef()
		volumes[i] = recorded
	}
	return volumes, nil
}

// deleteUnprovisionedRecords deletes, best effort, the ExternalVolumes that
// recordActorVolumes created or reused for actor: the ones under the derived
// names of the volumes actor does not reference yet. A record that holds a CSI
// volume is left alone.
func deleteUnprovisionedRecords(ctx context.Context, volumeStore externalVolumeStore, actor *ateapi.Actor) {
	for _, vol := range actor.GetStatus().GetExternalVolumes() {
		if vol.GetExternalVolume() != nil {
			continue
		}
		volumeRef := provisionedExternalVolumeRef(actor, vol.GetName())
		record, err := volumeStore.GetExternalVolume(ctx, volumeRef)
		if err == nil && record.GetStatus().GetCsi() == nil {
			_, err = volumeStore.DeleteExternalVolume(ctx, volumeRef, store.PreconditionFrom(record))
		}
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			slog.WarnContext(ctx, "Could not delete the ExternalVolume recorded for a deleted actor", slog.String("external_volume", volumeRef.String()), slog.Any("error", err))
		}
	}
}

// provisionActorVolumes provisions each of the actor's external volumes whose
// ExternalVolume has no CSI volume yet, using the volume plugin of the
// template volume's ExternalVolumeClass, and records the result on the
// ExternalVolume. Every volume must reference its ExternalVolume. It returns
// the actor's volumes, or an error if any creation fails.
//
// CreateVolume is idempotent on the volume's name, so a retry after a failure
// to record the result gets the same volume back.
func provisionActorVolumes(ctx context.Context, registry VolumePluginRegistry, classes externalVolumeClassGetter, volumeStore externalVolumeStore, actor *ateapi.Actor, template *ateapi.ActorTemplate) ([]actorVolume, error) {
	vols := actor.GetStatus().GetExternalVolumes()
	resolved := make([]actorVolume, 0, len(vols))
	for _, vol := range vols {
		volName := vol.GetName()
		var specVol *ateapi.Volume
		for _, tVol := range template.GetVolumes() {
			if tVol.GetName() == volName {
				specVol = tVol
				break
			}
		}
		if specVol == nil || specVol.GetExternal() == nil {
			return nil, apierror.NotFound("volume %q not found in template", volName)
		}

		volumeRef := resources.ExternalVolumeRefFromObjectRef(vol.GetExternalVolume())
		record, err := volumeStore.GetExternalVolume(ctx, volumeRef)
		if specVol.GetExternal().GetTemplate() == nil {
			// The template references the volume, so another actor
			// provisions it.
			if errors.Is(err, store.ErrNotFound) || (err == nil && record.GetStatus().GetCsi() == nil) {
				return nil, apierror.FailedPrecondition("ExternalVolume %s is not provisioned", volumeRef)
			}
		}
		if err != nil {
			return nil, apierror.Internal("while reading ExternalVolume %s: %v", volumeRef, err)
		}
		if csi := record.GetStatus().GetCsi(); csi != nil {
			resolved = append(resolved, actorVolume{name: volName, ref: volumeRef, csi: csi, mode: record.GetStatus().GetAccessMode()})
			continue
		}

		class, err := resolveVolumeClass(ctx, classes, specVol.GetExternal().GetTemplate())
		if err != nil {
			return nil, err
		}
		plugin, release, err := registry.GetPlugin(ctx, class.driver)
		if err != nil {
			return nil, apierror.FailedPrecondition("failed to get volume plugin for driver %q (ExternalVolumeClass %q): %v", class.driver, class.name, err)
		}
		resp, err := callCreateVolume(ctx, plugin, release, volume.CreateVolumeRequest{
			Name:          actorVolumeID(actor.GetMetadata().GetUid(), volName),
			CapacityBytes: specVol.GetExternal().GetTemplate().GetCapacityBytes(),
			Parameters:    class.params,
			MountOptions:  class.mountOptions,
		})
		if err != nil {
			return nil, apierror.Internal("failed to create volume %q: %v", volName, err)
		}

		csi := &ateapi.CsiVolumeStatus{
			VolumeId:      resp.VolumeID,
			DriverName:    class.driver,
			VolumeContext: resp.VolumeContext,
			MountOptions:  class.mountOptions,
		}
		// The volume class and the CSI driver fill the CSI volume in, so one
		// that fails validation is a server-side fault.
		if errs := apivalidation.ValidateCSIVolume(ctx, field.NewPath("external_volume", "status", "csi"), csi); len(errs) > 0 {
			return nil, resources.ToInternalError(errs)
		}
		_, err = volumeStore.UpdateExternalVolume(ctx, volumeRef, store.PreconditionFrom(record), func(toUpdate *ateapi.ExternalVolume) error {
			if toUpdate.Status == nil {
				toUpdate.Status = &ateapi.ExternalVolumeStatus{}
			}
			toUpdate.Status.Csi = csi
			return nil
		})
		if err != nil {
			return nil, apierror.Internal("while recording the volume on ExternalVolume %s: %v", volumeRef, err)
		}
		resolved = append(resolved, actorVolume{name: volName, ref: volumeRef, csi: csi})
	}
	return resolved, nil
}

// provisionedExternalVolumeRef references the ExternalVolume that records the
// template volume volumeName provisioned for actor.
func provisionedExternalVolumeRef(actor *ateapi.Actor, volumeName string) resources.ExternalVolumeRef {
	return resources.ExternalVolumeRef{
		Atespace: actor.GetMetadata().GetAtespace(),
		Name:     provisionedExternalVolumeName(actor.GetMetadata().GetUid(), volumeName),
	}
}

// provisionedExternalVolumeName is the name of the ExternalVolume that records
// the template volume volumeName provisioned for the actor with actorUID. The
// UID keeps it unique across actors, including a namesake created after the
// actor is deleted, and the hash keeps the name within a DNS label whatever
// the volume name's length.
func provisionedExternalVolumeName(actorUID, volumeName string) string {
	sum := sha256.Sum256([]byte(actorUID + "/" + volumeName))
	suffix := hex.EncodeToString(sum[:8])
	const maxLen = 63 // k8s-short-name
	prefix := volumeName
	if maxPrefix := maxLen - 1 - len(suffix); len(prefix) > maxPrefix {
		prefix = strings.TrimRight(prefix[:maxPrefix], "-")
	}
	return prefix + "-" + suffix
}

// deleteActorVolumes deletes the actor's refs to its external volumes, then
// each managed volume no other actor references, followed by the
// ExternalVolume that records it. An unmanaged volume is left alone. A volume
// whose record is already gone, or was never written, has nothing left to
// delete.
//
// template is nil when the actor's template is gone.
//
// TODO(#1637): an actor created between the ref check and the storage delete
// can reference a managed volume as it is deleted.
func deleteActorVolumes(ctx context.Context, registry VolumePluginRegistry, classes externalVolumeClassGetter, volumeStore externalVolumeStore, actor *ateapi.Actor, template *ateapi.ActorTemplate) error {
	actorUID := actor.GetMetadata().GetUid()
	if actorUID == "" {
		return errors.New("actorUID is required")
	}
	if err := volumeStore.DeleteActorVolumeRefs(ctx, resources.ActorRefFromActor(actor), actorUID); err != nil {
		return fmt.Errorf("failed to delete the actor's external volume refs: %w", err)
	}
	var errs []error
	for _, vol := range actor.GetStatus().GetExternalVolumes() {
		// The record outlives a failed actor write, so it is looked up by its
		// derived name when the actor does not reference it.
		volumeRef := provisionedExternalVolumeRef(actor, vol.GetName())
		if vol.GetExternalVolume() != nil {
			volumeRef = resources.ExternalVolumeRefFromObjectRef(vol.GetExternalVolume())
		}
		record, err := volumeStore.GetExternalVolume(ctx, volumeRef)
		if errors.Is(err, store.ErrNotFound) {
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to read ExternalVolume %s: %w", volumeRef, err))
			continue
		}
		if record.GetStatus().GetManagementMode() == ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_UNMANAGED {
			continue
		}
		refs, err := volumeStore.ListVolumeRefs(ctx, volumeRef)
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to list the refs of ExternalVolume %s: %w", volumeRef, err))
			continue
		}
		if len(refs) > 0 {
			continue
		}

		driver, volID := record.GetStatus().GetCsi().GetDriverName(), record.GetStatus().GetCsi().GetVolumeId()
		if record.GetStatus().GetCsi() == nil && vol.GetExternalVolume() != nil {
			// CreateVolume may have run without its result being recorded.
			// The volume's ID is then unknown, so try the name it was
			// requested under, which some drivers use as the ID.
			driver, err = templateVolumeProvisioner(ctx, classes, template, vol.GetName())
			if err != nil {
				// Keep the record, so a retry can still try the storage.
				errs = append(errs, fmt.Errorf("failed to resolve the driver of unrecorded volume %q: %w", vol.GetName(), err))
				continue
			}
			volID = actorVolumeID(actorUID, vol.GetName())
		}
		if driver != "" {
			// TODO: Standardize volume plugin lookup and error handling across control plane
			// and worker plane (e.g. via a shared helper).
			plugin, release, err := registry.GetPlugin(ctx, driver)
			if err != nil {
				errs = append(errs, fmt.Errorf("failed to get volume plugin for %q: %w", driver, err))
				continue
			}
			if err := callDeleteVolume(ctx, plugin, release, volID); err != nil {
				if status.Code(err) != codes.NotFound {
					errs = append(errs, fmt.Errorf("failed to delete volume %q: %w", volID, err))
					continue
				}
				slog.WarnContext(ctx, "Volume not found during delete, assuming already deleted", slog.String("volume_id", volID))
			}
		}
		// The precondition keeps a record changed or recreated since the read
		// from being deleted.
		if _, err := volumeStore.DeleteExternalVolume(ctx, volumeRef, store.PreconditionFrom(record)); err != nil && !errors.Is(err, store.ErrNotFound) {
			errs = append(errs, fmt.Errorf("failed to delete ExternalVolume %s: %w", volumeRef, err))
		}
	}
	return errors.Join(errs...)
}

// templateVolumeProvisioner returns the CSI driver name of the volume class
// that the template's external volume volumeName names. It returns "" when the
// template is gone, does not have the volume, or names a class or CsiDriver
// that no longer exists, and an error when the class cannot be looked up.
func templateVolumeProvisioner(ctx context.Context, classes externalVolumeClassGetter, template *ateapi.ActorTemplate, volumeName string) (string, error) {
	for _, tVol := range template.GetVolumes() {
		if tVol.GetName() != volumeName || tVol.GetExternal().GetTemplate() == nil {
			continue
		}
		class, err := resolveVolumeClass(ctx, classes, tVol.GetExternal().GetTemplate())
		if apierror.Code(err) == codes.FailedPrecondition {
			return "", nil
		}
		if err != nil {
			return "", err
		}
		return class.driver, nil
	}
	return "", nil
}

// getMountedActorVolumes filters the actor's volumes and returns only those that are declared and mounted in the ActorTemplate.
func getMountedActorVolumes(ctx context.Context, volumes []actorVolume, template *ateapi.ActorTemplate) []actorVolume {
	var mounted []actorVolume
	for _, vol := range volumes {
		// Find the corresponding volume in the ActorTemplate to check if it's mounted
		var matchedTemplateVol *ateapi.Volume
		for _, tVol := range template.GetVolumes() {
			if vol.name == tVol.GetName() {
				matchedTemplateVol = tVol
				break
			}
		}

		if matchedTemplateVol == nil {
			slog.WarnContext(ctx, "Volume not found in template, skipping", slog.String("volume_name", vol.name))
			continue
		}

		if !isVolumeMounted(matchedTemplateVol.GetName(), template) {
			slog.InfoContext(ctx, "Volume not mounted in template, skipping", slog.String("volume_name", vol.name))
			continue
		}
		mounted = append(mounted, vol)
	}
	return mounted
}

func actorVolumeID(actorUID string, volumeName string) string {
	return fmt.Sprintf("substrate-%s-%s", actorUID, volumeName)
}

// volumeNodeLeaseKey names the lease held around the attach and detach calls
// of a volume on a node.
func volumeNodeLeaseKey(volumeRef resources.ExternalVolumeRef, node string) string {
	return "lease:external-volume:" + volumeRef.Atespace + ":" + volumeRef.Name + ":" + node
}

// volumeNodeLeaseWait bounds how long an attach or detach waits for another
// actor's attach or detach of the same volume on the same node.
const volumeNodeLeaseWait = 30 * time.Second

// acquireVolumeNodeLease takes the lease held around the attach and detach
// calls of volumeRef on node, waiting for a concurrent holder to finish.
func acquireVolumeNodeLease(ctx context.Context, holder leaseHolder, volumeRef resources.ExternalVolumeRef, node string) (context.Context, *store.Lease, error) {
	var leaseCtx context.Context
	var lease *store.Lease
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, volumeNodeLeaseWait, true, func(context.Context) (bool, error) {
		// The lease context outlives the poll, so it derives from ctx.
		var err error
		leaseCtx, lease, err = acquireLease(ctx, holder, volumeNodeLeaseKey(volumeRef, node), "ExternalVolume")
		if apierror.Code(err) == codes.Aborted {
			return false, nil
		}
		return err == nil, err
	})
	if wait.Interrupted(err) {
		return nil, nil, apierror.Aborted("another operation is attaching or detaching ExternalVolume %s on node %q", volumeRef, node)
	}
	return leaseCtx, lease, err
}

// attachesVolumes reports whether the driver attaches volumes to nodes. A
// driver whose plugin or capabilities cannot be read is assumed to.
func attachesVolumes(ctx context.Context, registry VolumePluginRegistry, driver string) bool {
	plugin, release, err := registry.GetPlugin(ctx, driver)
	if err != nil {
		return true
	}
	defer release()
	caps, err := plugin.ControllerCapabilities(ctx)
	return err != nil || caps.PublishUnpublishVolume
}

// attachActorVolume attaches vol to node for the actor and returns the
// driver's attachment metadata. If another actor already has the volume
// attached on the node, the call to the driver only reads that metadata back.
// Otherwise it runs under the volume's lease on the node, after any detach an
// earlier holder left unfinished. A driver that does not attach volumes has
// nothing to record.
func attachActorVolume(ctx context.Context, registry VolumePluginRegistry, refs volumeAttachStore, actor *ateapi.Actor, vol actorVolume, node string) (map[string]string, error) {
	if !attachesVolumes(ctx, registry, vol.csi.GetDriverName()) {
		return nil, nil
	}
	actorUID := actor.GetMetadata().GetUid()
	shared, err := refs.BeginVolumeAttach(ctx, vol.ref, actorUID, node)
	if errors.Is(err, store.ErrFailedPrecondition) {
		// An earlier resume attached the volume to another node.
		if err = detachActorVolume(ctx, registry, refs, actor, vol); err == nil {
			shared, err = refs.BeginVolumeAttach(ctx, vol.ref, actorUID, node)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("failed to record the attachment of volume %q to node %q: %w", vol.csi.GetVolumeId(), node, err)
	}
	if !shared {
		leaseCtx, lease, err := acquireVolumeNodeLease(ctx, refs, vol.ref, node)
		if err != nil {
			return nil, err
		}
		defer lease.Close()
		ctx = leaseCtx
		if err := finishVolumeDetach(ctx, registry, refs, vol, node); err != nil {
			return nil, err
		}
	}
	plugin, release, err := registry.GetPlugin(ctx, vol.csi.GetDriverName())
	if err != nil {
		return nil, fmt.Errorf("failed to get volume plugin for %q: %w", vol.csi.GetDriverName(), err)
	}
	resp, err := callAttachVolume(ctx, plugin, release, volume.AttachVolumeRequest{
		VolumeID:     vol.csi.GetVolumeId(),
		Node:         node,
		MountOptions: vol.csi.GetMountOptions(),
		AccessMode:   pluginAccessMode(vol.mode),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to attach volume %q to node %q: %w", vol.csi.GetVolumeId(), node, err)
	}
	if !shared {
		if err := refs.FinishVolumeAttach(ctx, vol.ref, actorUID, node); err != nil {
			return nil, fmt.Errorf("failed to record the attachment of volume %q to node %q: %w", vol.csi.GetVolumeId(), node, err)
		}
	}
	return resp.PublishContext, nil
}

// pluginAccessMode maps an ExternalVolume's access mode to the volume
// plugin's. Unset is read-write-once.
func pluginAccessMode(mode ateapi.AccessMode) volume.AccessMode {
	switch mode {
	case ateapi.AccessMode_ACCESS_MODE_READ_ONLY_MANY:
		return volume.ReadOnlyMany
	case ateapi.AccessMode_ACCESS_MODE_READ_WRITE_MANY:
		return volume.ReadWriteMany
	}
	return volume.ReadWriteOnce
}

// finishVolumeDetach detaches vol from node if a ref is detaching it there,
// and clears those refs. An attach that held the lease in between may already
// have done so. The caller holds the volume's lease on the node.
func finishVolumeDetach(ctx context.Context, registry VolumePluginRegistry, refs volumeAttachStore, vol actorVolume, node string) error {
	detaching, err := refs.HasDetachingVolumeRefOnNode(ctx, vol.ref, node)
	if err != nil {
		return fmt.Errorf("failed to read the refs of ExternalVolume %s on node %q: %w", vol.ref, node, err)
	}
	if !detaching {
		return nil
	}
	if err := unpublishVolume(ctx, registry, vol, node); err != nil {
		return err
	}
	if err := refs.ClearDetachingVolumeRefs(ctx, vol.ref, node); err != nil {
		return fmt.Errorf("failed to record the detachment of volume %q from node %q: %w", vol.csi.GetVolumeId(), node, err)
	}
	return nil
}

// unpublishVolume detaches vol from node. A volume the driver no longer knows
// counts as detached.
func unpublishVolume(ctx context.Context, registry VolumePluginRegistry, vol actorVolume, node string) error {
	volID := vol.csi.GetVolumeId()
	slog.InfoContext(ctx, "Detaching volume from node", slog.String("volume_id", volID), slog.String("node", node))
	plugin, release, err := registry.GetPlugin(ctx, vol.csi.GetDriverName())
	if err != nil {
		return fmt.Errorf("failed to get volume plugin for %q: %w", vol.csi.GetDriverName(), err)
	}
	if err := callDetachVolume(ctx, plugin, release, volID, node); err != nil {
		if status.Code(err) != codes.NotFound {
			return fmt.Errorf("failed to detach volume %q from node %q: %w", volID, node, err)
		}
		slog.WarnContext(ctx, "Volume not found during detach, assuming already detached", slog.String("volume_id", volID), slog.String("node", node))
	}
	return nil
}

// detachActorVolume detaches vol from the node the actor's ref names, unless
// another actor still has it attached there. It does nothing when the ref
// names no node, or when the driver does not attach volumes.
//
// An actor resumed before refs existed has none. Its volume is detached from
// the actor's assigned node, as it was attached for that actor alone.
func detachActorVolume(ctx context.Context, registry VolumePluginRegistry, refs volumeAttachStore, actor *ateapi.Actor, vol actorVolume) error {
	if !attachesVolumes(ctx, registry, vol.csi.GetDriverName()) {
		return nil
	}
	node, last, err := refs.BeginVolumeDetach(ctx, vol.ref, actor.GetMetadata().GetUid())
	if errors.Is(err, store.ErrNotFound) {
		if node := actor.GetStatus().GetAssignedNode(); node != "" {
			return unpublishVolume(ctx, registry, vol, node)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to record the detachment of volume %q: %w", vol.csi.GetVolumeId(), err)
	}
	if node == "" || !last {
		return nil
	}
	leaseCtx, lease, err := acquireVolumeNodeLease(ctx, refs, vol.ref, node)
	if err != nil {
		return err
	}
	defer lease.Close()
	return finishVolumeDetach(leaseCtx, registry, refs, vol, node)
}

// detachActorVolumes detaches the actor's external volumes from the nodes its
// refs name. Only a mounted volume is ever attached.
func detachActorVolumes(ctx context.Context, registry VolumePluginRegistry, refs volumeAttachStore, actor *ateapi.Actor, volumes []actorVolume, template *ateapi.ActorTemplate) error {
	// If the template is available, only detach volumes that are actively mounted
	// in the template's containers. If the template is missing/deleted, fall back to
	// attempting detachment for all external volumes recorded on the actor so we do
	// not orphan attached disks on the worker node.
	volumesToDetach := volumes
	if template != nil {
		volumesToDetach = getMountedActorVolumes(ctx, volumes, template)
	}
	// Collect errors for all volumes to detach, but continue processing so we attempt to detach all volumes.
	var errs []error
	for _, vol := range volumesToDetach {
		// A volume has a CSI volume only once it is provisioned. Skip volumes
		// that were never created (e.g. creation failed).
		if vol.csi == nil {
			slog.WarnContext(ctx, "Volume is not provisioned, skipping detach", slog.String("volume_name", vol.name), slog.String("actor_id", actor.GetMetadata().GetName()))
			continue
		}
		if err := detachActorVolume(ctx, registry, refs, actor, vol); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func callCreateVolume(ctx context.Context, plugin volume.VolumePluginControlPlane, release func(), req volume.CreateVolumeRequest) (volume.CreateVolumeResponse, error) {
	defer release()
	return plugin.CreateVolume(ctx, req)
}

func callDeleteVolume(ctx context.Context, plugin volume.VolumePluginControlPlane, release func(), volID string) error {
	defer release()
	return plugin.DeleteVolume(ctx, volID)
}

func callDetachVolume(ctx context.Context, plugin volume.VolumePluginControlPlane, release func(), volID, node string) error {
	defer release()
	return plugin.DetachVolume(ctx, volID, node)
}

func callAttachVolume(ctx context.Context, plugin volume.VolumePluginControlPlane, release func(), req volume.AttachVolumeRequest) (volume.AttachVolumeResponse, error) {
	defer release()
	return plugin.AttachVolume(ctx, req)
}
