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

package functionaltest

import (
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/functionaltest/harness"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/proto/ateletpb"
)

// Imports a READ_WRITE_ONCE volume that a producer and a consumer template
// reference. While the producer runs, resuming the consumer and deleting the
// volume fail with FAILED_PRECONDITION. After the producer suspends, the
// consumer resumes with the volume attached to its node. Deleting both actors
// leaves the volume, which can then be deleted without touching its storage.
func TestSharedExternalVolume_ReadWriteOnce(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	as := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	volume := h.ImportVolume(as, "ctx", "ctx-42", ateapi.AccessMode_ACCESS_MODE_READ_WRITE_ONCE)
	producerTmpl := h.NewTemplate(as, pool, h.WithSharedVolume("shared", "/mnt/context", volume))
	consumerTmpl := h.NewTemplate(as, pool, h.WithSharedVolume("shared", "/mnt/context", volume))
	if diff := cmp.Diff([]harness.Volume{{ID: "ctx-42", Name: "ctx-42"}}, h.Volumes.List(), cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("volumes after the golden actors ran (-want +got):\n%s", diff)
	}

	producer := harness.ActorRef(h.RunningActor(as, producerTmpl))
	consumer := harness.ActorRef(h.NewActor(as, consumerTmpl))
	if _, err := h.Control.ResumeActor(t.Context(), &ateapi.ResumeActorRequest{Actor: consumer}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ResumeActor(consumer) while the producer runs = %v, want FailedPrecondition", err)
	}
	if _, err := h.Control.DeleteExternalVolume(t.Context(), &ateapi.DeleteExternalVolumeRequest{ExternalVolume: volume}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("DeleteExternalVolume while actors reference it = %v, want FailedPrecondition", err)
	}

	if _, err := h.Control.SuspendActor(t.Context(), &ateapi.SuspendActorRequest{Actor: producer}); err != nil {
		t.Fatalf("SuspendActor(producer): %v", err)
	}
	if got := h.Volumes.List()[0].AttachedTo; len(got) != 0 {
		t.Errorf("volume attached to %v after the producer suspended, want no node", got)
	}
	if _, err := h.ResumeActorWithRetries(t.Context(), &ateapi.ResumeActorRequest{Actor: consumer}); err != nil {
		t.Fatalf("ResumeActor(consumer) after the producer suspended: %v", err)
	}
	if got := h.Volumes.List()[0].AttachedTo; len(got) != 1 {
		t.Errorf("volume attached to %v while the consumer runs, want one node", got)
	}

	for _, ref := range []*ateapi.ObjectRef{producer, consumer} {
		if _, err := h.Control.DeleteActor(t.Context(), &ateapi.DeleteActorRequest{Actor: ref}); err != nil {
			t.Fatalf("DeleteActor(%s): %v", ref.GetName(), err)
		}
	}
	if _, err := h.Control.DeleteExternalVolume(t.Context(), &ateapi.DeleteExternalVolumeRequest{ExternalVolume: volume}); err != nil {
		t.Fatalf("DeleteExternalVolume after the actors are deleted: %v", err)
	}
	if diff := cmp.Diff([]harness.Volume{{ID: "ctx-42", Name: "ctx-42"}}, h.Volumes.List(), cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("volumes after deleting the imported ExternalVolume (-want +got):\n%s", diff)
	}
}

// Resumes an actor that references a READ_WRITE_ONCE volume while the only
// worker is taken. The resume fails, and the actor does not keep the volume:
// once the worker is free, another actor resumes with it.
func TestSharedExternalVolume_FailedResumeReleasesVolume(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	as := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	volume := h.ImportVolume(as, "ctx", "ctx-42", ateapi.AccessMode_ACCESS_MODE_READ_WRITE_ONCE)
	tmpl := h.NewTemplate(as, pool, h.WithSharedVolume("shared", "/mnt/context", volume))
	blocker := harness.ActorRef(h.RunningActor(as, h.NewTemplate(as, pool)))

	loser := harness.ActorRef(h.NewActor(as, tmpl))
	if _, err := h.Control.ResumeActor(t.Context(), &ateapi.ResumeActorRequest{Actor: loser}); err == nil {
		t.Fatalf("ResumeActor with no free worker succeeded, want an error")
	}
	if got := h.GetActor(loser).GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("actor after a resume with no free worker is %v, want SUSPENDED", got)
	}
	if _, err := h.Control.SuspendActor(t.Context(), &ateapi.SuspendActorRequest{Actor: blocker}); err != nil {
		t.Fatalf("SuspendActor(blocker): %v", err)
	}
	if _, err := h.ResumeActorWithRetries(t.Context(), &ateapi.ResumeActorRequest{Actor: harness.ActorRef(h.NewActor(as, tmpl))}); err != nil {
		t.Errorf("ResumeActor of another actor after the failed resume: %v", err)
	}
}

// Runs two actors of one template on one node against a READ_WRITE_MANY
// volume. The volume stays attached to the node when the first suspends and
// is detached when the second does.
func TestSharedExternalVolume_ReadWriteMany(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	as := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	h.AddWorker(pool, h.Node("a"))
	volume := h.ImportVolume(as, "repo", "repo-v1", ateapi.AccessMode_ACCESS_MODE_READ_WRITE_MANY)
	tmpl := h.NewTemplate(as, pool, h.WithSharedVolume("repo", "/repo", volume))

	first := harness.ActorRef(h.RunningActor(as, tmpl))
	second := harness.ActorRef(h.RunningActor(as, tmpl))
	for i, ref := range []*ateapi.ObjectRef{first, second} {
		if _, err := h.Control.SuspendActor(t.Context(), &ateapi.SuspendActorRequest{Actor: ref}); err != nil {
			t.Fatalf("SuspendActor(%s): %v", ref.GetName(), err)
		}
		if got, want := len(h.Volumes.List()[0].AttachedTo), 1-i; got != want {
			t.Errorf("volume attached to %d nodes after %d actors suspended, want %d", got, i+1, want)
		}
	}
}

// The volume's access mode reaches the CSI driver's publish call and the
// workload spec atelet restores from. A READ_ONLY_MANY volume is published
// read-only.
func TestSharedExternalVolume_AccessModeReachesDriver(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name         string
		mode         ateapi.AccessMode
		wantCSI      csi.VolumeCapability_AccessMode_Mode
		wantReadonly bool
		wantAtelet   ateletpb.VolumeAccessMode
	}{
		{
			name:         "read-only-many",
			mode:         ateapi.AccessMode_ACCESS_MODE_READ_ONLY_MANY,
			wantCSI:      csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY,
			wantReadonly: true,
			wantAtelet:   ateletpb.VolumeAccessMode_VOLUME_ACCESS_MODE_READ_ONLY_MANY,
		},
		{
			name:       "read-write-many",
			mode:       ateapi.AccessMode_ACCESS_MODE_READ_WRITE_MANY,
			wantCSI:    csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
			wantAtelet: ateletpb.VolumeAccessMode_VOLUME_ACCESS_MODE_READ_WRITE_MANY,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
			as := h.CreateAtespace("team-a")
			pool := h.CreateWorkerPool("pool1", nil)
			node := h.Node("a")
			h.AddWorker(pool, node)
			volume := h.ImportVolume(as, "repo", "repo-v1", tt.mode)
			tmpl := h.NewTemplate(as, pool, h.WithSharedVolume("repo", "/repo", volume))

			volumeCalls := h.Volumes.RecordCalls()
			ateletCalls := node.Atelet.RecordCalls()
			h.RunningActor(as, tmpl)

			publish := onlyCall[*csi.ControllerPublishVolumeRequest](t, volumeCalls)
			if got := publish.GetVolumeCapability().GetAccessMode().GetMode(); got != tt.wantCSI {
				t.Errorf("ControllerPublishVolume access mode = %v, want %v", got, tt.wantCSI)
			}
			if got := publish.GetReadonly(); got != tt.wantReadonly {
				t.Errorf("ControllerPublishVolume readonly = %v, want %v", got, tt.wantReadonly)
			}
			restore := onlyCall[*ateletpb.RestoreRequest](t, ateletCalls)
			var got []ateletpb.VolumeAccessMode
			for _, vol := range restore.GetSpec().GetVolumes() {
				if ext := vol.GetExternal(); ext != nil {
					got = append(got, ext.GetAccessMode())
				}
			}
			if diff := cmp.Diff([]ateletpb.VolumeAccessMode{tt.wantAtelet}, got); diff != "" {
				t.Errorf("access modes in the Restore workload spec (-want +got):\n%s", diff)
			}
		})
	}
}

// Imports a volume, then verifies that a second import of the same volume ID
// fails with ALREADY_EXISTS in any atespace, that an ID Substrate could have
// provisioned fails with INVALID_ARGUMENT, and that an actor in another
// atespace cannot be created from a template that references the volume
// (PERMISSION_DENIED).
func TestImportExternalVolume(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	as := h.CreateAtespace("team-a")
	other := h.CreateAtespace("team-b")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	volume := h.ImportVolume(as, "ctx", "ctx-42", ateapi.AccessMode_ACCESS_MODE_UNSPECIFIED)

	got, err := h.Control.GetExternalVolume(t.Context(), &ateapi.GetExternalVolumeRequest{ExternalVolume: volume})
	if err != nil {
		t.Fatalf("GetExternalVolume: %v", err)
	}
	volStatus := got.GetStatus()
	if volStatus.GetManagementMode() != ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_UNMANAGED ||
		volStatus.GetAccessMode() != ateapi.AccessMode_ACCESS_MODE_READ_WRITE_ONCE ||
		volStatus.GetCsi().GetDriverName() != h.Volumes.Driver() || volStatus.GetCsi().GetVolumeId() != "ctx-42" {
		t.Errorf("imported ExternalVolume status = %v, want an unmanaged READ_WRITE_ONCE volume ctx-42 of driver %s", volStatus, h.Volumes.Driver())
	}

	importReq := func(atespace, name, volumeID string) *ateapi.ImportExternalVolumeRequest {
		return &ateapi.ImportExternalVolumeRequest{
			Metadata: &ateapi.ResourceMetadata{Atespace: atespace, Name: name},
			VolumeRef: &ateapi.ExternalVolumeRef{Csi: &ateapi.CsiVolumeImportRef{
				DriverRef: &ateapi.ObjectRef{Name: h.Volumes.VolumeClass()},
				VolumeId:  volumeID,
			}},
		}
	}
	if _, err := h.Control.ImportExternalVolume(t.Context(), importReq(other, "again", "ctx-42")); status.Code(err) != codes.AlreadyExists {
		t.Errorf("ImportExternalVolume of an imported volume ID = %v, want AlreadyExists", err)
	}
	if _, err := h.Control.ImportExternalVolume(t.Context(), importReq(as, "managed", "substrate-1234-data")); status.Code(err) != codes.InvalidArgument {
		t.Errorf("ImportExternalVolume of a Substrate volume ID = %v, want InvalidArgument", err)
	}

	tmpl := h.NewTemplate(other, pool, h.WithSharedVolume("shared", "/mnt/context", volume))
	_, err = h.Control.CreateActor(t.Context(), &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: other, Name: "borrower"},
		ActorTemplate: &ateapi.ObjectRef{Atespace: other, Name: tmpl.GetMetadata().GetName()},
	}})
	if status.Code(err) != codes.PermissionDenied {
		t.Errorf("CreateActor referencing an unshared volume of another atespace = %v, want PermissionDenied", err)
	}
}
