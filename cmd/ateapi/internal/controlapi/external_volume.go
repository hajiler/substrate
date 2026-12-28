// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controlapi

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/apivalidation"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func (s *RPCService) GetExternalVolume(ctx context.Context, req *ateapi.GetExternalVolumeRequest) (*ateapi.ExternalVolume, error) {
	if errs := apivalidation.ValidateGetExternalVolumeRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}

	volumeRef := resources.ExternalVolumeRefFromObjectRef(req.GetExternalVolume())
	volume, err := s.impl.GetExternalVolume(ctx, volumeRef)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, apierror.NotFound("ExternalVolume %s not found", volumeRef).WithCause(err)
		}
		return nil, fmt.Errorf("while getting external volume from DB: %w", err)
	}
	return volume, nil
}

func (s *ServiceImpl) GetExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef) (*ateapi.ExternalVolume, error) {
	return s.store.GetExternalVolume(ctx, volumeRef)
}

// substrateVolumeIDPrefix starts the ID of every volume Substrate provisions.
// See actorVolumeID.
const substrateVolumeIDPrefix = "substrate"

func (s *RPCService) ImportExternalVolume(ctx context.Context, req *ateapi.ImportExternalVolumeRequest) (*ateapi.ExternalVolume, error) {
	scrubResourceMetadataForCreate(req.GetMetadata())
	if errs := apivalidation.ValidateImportExternalVolumeRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	ref := req.GetVolumeRef()
	csiPath := field.NewPath("volume_ref", "csi")
	if strings.HasPrefix(ref.GetCsi().GetVolumeId(), substrateVolumeIDPrefix) {
		return nil, resources.ToAPIError(field.ErrorList{field.Invalid(csiPath.Child("volume_id"), ref.GetCsi().GetVolumeId(), "volumes that Substrate provisioned cannot be imported")})
	}
	driverName := ref.GetCsi().GetDriverRef().GetName()
	driver, err := s.impl.GetCSIDriver(ctx, driverName)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) || apierror.Code(err) == codes.NotFound {
			return nil, apierror.FailedPrecondition("CsiDriver %q not found", driverName).WithCause(err)
		}
		return nil, fmt.Errorf("while getting CsiDriver %q: %w", driverName, err)
	}
	csi := &ateapi.CsiVolumeStatus{
		VolumeId:      ref.GetCsi().GetVolumeId(),
		DriverName:    driver.GetDriverName(),
		VolumeContext: ref.GetCsi().GetVolumeContext(),
		MountOptions:  ref.GetMountOptions(),
	}
	if errs := apivalidation.ValidateCSIVolume(ctx, csiPath, csi); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	accessMode := ref.GetAccessMode()
	if accessMode == ateapi.AccessMode_ACCESS_MODE_UNSPECIFIED {
		accessMode = ateapi.AccessMode_ACCESS_MODE_READ_WRITE_ONCE
	}
	volumeRef := resources.ExternalVolumeRef{Atespace: req.GetMetadata().GetAtespace(), Name: req.GetMetadata().GetName()}
	volume, err := s.impl.CreateExternalVolume(ctx, &ateapi.ExternalVolume{
		Metadata: req.GetMetadata(),
		Status: &ateapi.ExternalVolumeStatus{
			Csi:            csi,
			ManagementMode: ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_UNMANAGED,
			AccessMode:     accessMode,
		},
	})
	switch {
	case err == nil:
		return volume, nil
	case errors.Is(err, store.ErrAlreadyExists):
		return nil, apierror.AlreadyExists("ExternalVolume %s already exists", volumeRef).WithCause(err)
	case errors.Is(err, store.ErrVolumeAlreadyImported):
		return nil, apierror.AlreadyExists("volume %q of driver %q is already imported", csi.GetVolumeId(), csi.GetDriverName()).WithCause(err)
	case errors.Is(err, store.ErrFailedPrecondition):
		return nil, apierror.FailedPrecondition("Atespace %s not found", volumeRef.Atespace).WithCause(err)
	default:
		return nil, fmt.Errorf("while recording external volume: %w", err)
	}
}

// DeleteExternalVolume deletes the storage of a managed volume before its
// record, so a failed storage delete can be retried.
func (s *RPCService) DeleteExternalVolume(ctx context.Context, req *ateapi.DeleteExternalVolumeRequest) (*ateapi.ExternalVolume, error) {
	if errs := apivalidation.ValidateDeleteExternalVolumeRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	volumeRef := resources.ExternalVolumeRefFromObjectRef(req.GetExternalVolume())
	precondition := toPreconditions(req.GetOptions())
	volume, err := s.impl.GetExternalVolume(ctx, volumeRef)
	if err == nil {
		err = precondition.Check(volume.GetMetadata())
	}
	if err == nil {
		var refs []store.ActorVolumeRef
		if refs, err = s.impl.ListVolumeRefs(ctx, volumeRef); err == nil && len(refs) > 0 {
			return nil, apierror.FailedPrecondition("ExternalVolume %s is referenced by %d actors, the first being %s", volumeRef, len(refs), refs[0].Actor)
		}
	}
	csi := volume.GetStatus().GetCsi()
	if err == nil && csi != nil && volume.GetStatus().GetManagementMode() == ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_MANAGED {
		plugin, release, pluginErr := s.GetPlugin(ctx, csi.GetDriverName())
		if pluginErr != nil {
			return nil, apierror.FailedPrecondition("failed to get volume plugin for driver %q: %v", csi.GetDriverName(), pluginErr)
		}
		if delErr := callDeleteVolume(ctx, plugin, release, csi.GetVolumeId()); delErr != nil && status.Code(delErr) != codes.NotFound {
			return nil, apierror.Internal("failed to delete volume %q: %v", csi.GetVolumeId(), delErr)
		}
	}
	if err == nil {
		// The version guard keeps a record changed since the read.
		volume, err = s.impl.DeleteExternalVolume(ctx, volumeRef, store.PreconditionFrom(volume))
	}
	switch {
	case err == nil:
		return volume, nil
	case errors.Is(err, store.ErrNotFound):
		return nil, apierror.NotFound("ExternalVolume %s not found", volumeRef).WithCause(err)
	case errors.Is(err, store.ErrUIDConflict):
		return nil, apierror.Aborted("ExternalVolume %s does not have uid %s", volumeRef, precondition.UID).WithCause(err)
	case errors.Is(err, store.ErrVersionConflict):
		return nil, apierror.Aborted("concurrent update conflict, please retry").WithCause(err)
	case errors.Is(err, store.ErrFailedPrecondition):
		return nil, apierror.FailedPrecondition("ExternalVolume %s is referenced by an actor", volumeRef).WithCause(err)
	default:
		return nil, fmt.Errorf("while deleting external volume: %w", err)
	}
}

func (s *RPCService) ListExternalVolumes(ctx context.Context, req *ateapi.ListExternalVolumesRequest) (*ateapi.ListExternalVolumesResponse, error) {
	if errs := apivalidation.ValidateListExternalVolumesRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}

	page, err := s.impl.ListExternalVolumes(ctx, req.GetAtespace(), toStoreListOptions(req.GetOptions()))
	if err != nil {
		return nil, mapListError(fmt.Errorf("while listing external volumes in db: %w", err))
	}
	return &ateapi.ListExternalVolumesResponse{
		ExternalVolumes: page.Items,
		NextPageToken:   page.NextPageToken,
	}, nil
}

func (s *ServiceImpl) ListExternalVolumes(ctx context.Context, atespace string, opts store.ListOptions) (store.ListResponse[*ateapi.ExternalVolume], error) {
	return s.store.ListExternalVolumes(ctx, atespace, opts)
}

func (s *ServiceImpl) CreateExternalVolume(ctx context.Context, volume *ateapi.ExternalVolume) (*ateapi.ExternalVolume, error) {
	return s.store.CreateExternalVolume(ctx, volume)
}

func (s *ServiceImpl) UpdateExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition, mutate func(toUpdate *ateapi.ExternalVolume) error) (*ateapi.ExternalVolume, error) {
	return s.store.UpdateExternalVolume(ctx, volumeRef, precondition, mutate)
}

func (s *ServiceImpl) DeleteExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition) (*ateapi.ExternalVolume, error) {
	return s.store.DeleteExternalVolume(ctx, volumeRef, precondition)
}

func (s *ServiceImpl) CreateActorVolumeRef(ctx context.Context, volumeRef resources.ExternalVolumeRef, actorRef resources.ActorRef, actorUID string) error {
	return s.store.CreateActorVolumeRef(ctx, volumeRef, actorRef, actorUID)
}

func (s *ServiceImpl) ListVolumeRefs(ctx context.Context, volumeRef resources.ExternalVolumeRef) ([]store.ActorVolumeRef, error) {
	return s.store.ListVolumeRefs(ctx, volumeRef)
}

func (s *ServiceImpl) ClaimActorVolumeRef(ctx context.Context, volumeRef resources.ExternalVolumeRef, actorUID string, exclusive bool) error {
	return s.store.ClaimActorVolumeRef(ctx, volumeRef, actorUID, exclusive)
}

func (s *ServiceImpl) ReleaseActorVolumeRefs(ctx context.Context, actorRef resources.ActorRef, actorUID string) error {
	return s.store.ReleaseActorVolumeRefs(ctx, actorRef, actorUID)
}

func (s *ServiceImpl) DeleteActorVolumeRefs(ctx context.Context, actorRef resources.ActorRef, actorUID string) error {
	return s.store.DeleteActorVolumeRefs(ctx, actorRef, actorUID)
}

func (s *ServiceImpl) BeginVolumeAttach(ctx context.Context, volumeRef resources.ExternalVolumeRef, actorUID, node string) (bool, error) {
	return s.store.BeginVolumeAttach(ctx, volumeRef, actorUID, node)
}

func (s *ServiceImpl) FinishVolumeAttach(ctx context.Context, volumeRef resources.ExternalVolumeRef, actorUID, node string) error {
	return s.store.FinishVolumeAttach(ctx, volumeRef, actorUID, node)
}

func (s *ServiceImpl) BeginVolumeDetach(ctx context.Context, volumeRef resources.ExternalVolumeRef, actorUID string) (string, bool, error) {
	return s.store.BeginVolumeDetach(ctx, volumeRef, actorUID)
}

func (s *ServiceImpl) HasDetachingVolumeRefOnNode(ctx context.Context, volumeRef resources.ExternalVolumeRef, node string) (bool, error) {
	return s.store.HasDetachingVolumeRefOnNode(ctx, volumeRef, node)
}

func (s *ServiceImpl) ClearDetachingVolumeRefs(ctx context.Context, volumeRef resources.ExternalVolumeRef, node string) error {
	return s.store.ClearDetachingVolumeRefs(ctx, volumeRef, node)
}
