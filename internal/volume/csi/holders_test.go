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

package csi

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"go.ate.dev/substrate/internal/volume"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// holdersFixture is a staging driver whose publishes are tracked as the
// node's mount points.
type holdersFixture struct {
	plugin *Plugin
	driver *mockCSIDriver

	mu       sync.Mutex
	mounted  map[string]bool
	staged   int
	unstaged int
}

func newHoldersFixture(t *testing.T) *holdersFixture {
	t.Helper()
	f := &holdersFixture{mounted: make(map[string]bool)}
	f.driver = &mockCSIDriver{
		nodeStageVolumeFunc: func(context.Context, *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.staged++
			return &csi.NodeStageVolumeResponse{}, nil
		},
		nodePublishVolumeFunc: func(_ context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.mounted[req.GetTargetPath()] = true
			return &csi.NodePublishVolumeResponse{}, nil
		},
		nodeUnstageVolumeFunc: func(context.Context, *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.unstaged++
			return &csi.NodeUnstageVolumeResponse{}, nil
		},
	}
	endpoint, cleanup := startMockCSIDriver(t, f.driver)
	t.Cleanup(cleanup)
	client, err := NewCSIClient(endpoint, nil)
	if err != nil {
		t.Fatalf("failed to create CSI client: %v", err)
	}
	t.Cleanup(func() { client.Close() })

	root := t.TempDir()
	f.plugin = NewPlugin(client, mockDriverName)
	f.plugin.stagingDirPrefix = filepath.Join(root, "staging")
	f.plugin.holdersDirPrefix = filepath.Join(root, "holders")
	f.plugin.isMountPoint = func(path string) (bool, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.mounted[path], nil
	}
	f.plugin.InitNodeCapabilities(t.Context())
	return f
}

func (f *holdersFixture) unstageCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.unstaged
}

func (f *holdersFixture) setMounted(path string, mounted bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mounted[path] = mounted
}

func TestPlugin_UnstagesAfterLastHolder(t *testing.T) {
	const volumeID = "projects/p/zones/z/disks/shared"
	tests := []struct {
		name string
		// unpublish replaces the driver's NodeUnpublishVolume for actor-1.
		unpublishErr error
		// staleSecond drops actor-2's mount before actor-1 unmounts, as after
		// a node reboot.
		staleSecond bool
		// wantUnstaged is the unstage count after actor-1, then actor-2, unmount.
		wantUnstaged [2]int
	}{
		{name: "second holder keeps the volume staged", wantUnstaged: [2]int{0, 1}},
		{name: "NotFound on unpublish still drops the holder", unpublishErr: status.Error(codes.NotFound, "gone"), wantUnstaged: [2]int{0, 1}},
		{name: "stale holder does not keep the volume staged", staleSecond: true, wantUnstaged: [2]int{1, 2}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newHoldersFixture(t)
			ctx := t.Context()
			targets := map[string]string{
				"actor-1": filepath.Join(t.TempDir(), "actor-1"),
				"actor-2": filepath.Join(t.TempDir(), "actor-2"),
			}
			for _, actor := range []string{"actor-1", "actor-2"} {
				if err := f.plugin.MountVolume(ctx, volume.MountVolumeRequest{VolumeID: volumeID, TargetPath: targets[actor], ActorUID: actor}); err != nil {
					t.Fatalf("MountVolume(%s) error = %v", actor, err)
				}
			}
			marker := filepath.Join(f.plugin.holdersDir(volumeID), "actor-2")
			if got, err := os.ReadFile(marker); err != nil || string(got) != targets["actor-2"] {
				t.Fatalf("marker %q = %q, %v, want %q", marker, got, err, targets["actor-2"])
			}

			f.driver.nodeUnpublishVolumeFunc = func(_ context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
				f.setMounted(req.GetTargetPath(), false)
				if req.GetTargetPath() == targets["actor-1"] && tc.unpublishErr != nil {
					return nil, tc.unpublishErr
				}
				return &csi.NodeUnpublishVolumeResponse{}, nil
			}
			if tc.staleSecond {
				f.setMounted(targets["actor-2"], false)
			}
			for i, actor := range []string{"actor-1", "actor-2"} {
				if err := f.plugin.UnmountVolume(ctx, volume.UnmountVolumeRequest{VolumeID: volumeID, TargetPath: targets[actor], ActorUID: actor}); err != nil {
					t.Fatalf("UnmountVolume(%s) error = %v", actor, err)
				}
				if got := f.unstageCount(); got != tc.wantUnstaged[i] {
					t.Errorf("after %s unmounts: unstaged %d times, want %d", actor, got, tc.wantUnstaged[i])
				}
			}
			if _, err := os.Stat(f.plugin.holdersDir(volumeID)); !os.IsNotExist(err) {
				t.Errorf("holders directory was not removed, err: %v", err)
			}
		})
	}
}

// A marker written by a mount that has not published yet survives another
// actor's unmount.
func TestPlugin_InFlightMountKeepsHolder(t *testing.T) {
	const volumeID = "vol"
	f := newHoldersFixture(t)
	ctx := t.Context()
	first := filepath.Join(t.TempDir(), "actor-1")
	second := filepath.Join(t.TempDir(), "actor-2")
	if err := f.plugin.MountVolume(ctx, volume.MountVolumeRequest{VolumeID: volumeID, TargetPath: first, ActorUID: "actor-1"}); err != nil {
		t.Fatal(err)
	}
	// actor-2's publish runs actor-1's unmount before it mounts anything.
	f.driver.nodePublishVolumeFunc = func(_ context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
		f.setMounted(first, false)
		if err := f.plugin.UnmountVolume(ctx, volume.UnmountVolumeRequest{VolumeID: volumeID, TargetPath: first, ActorUID: "actor-1"}); err != nil {
			t.Errorf("UnmountVolume(actor-1) error = %v", err)
		}
		f.setMounted(req.GetTargetPath(), true)
		return &csi.NodePublishVolumeResponse{}, nil
	}
	if err := f.plugin.MountVolume(ctx, volume.MountVolumeRequest{VolumeID: volumeID, TargetPath: second, ActorUID: "actor-2"}); err != nil {
		t.Fatal(err)
	}
	if got := f.unstageCount(); got != 0 {
		t.Errorf("unstaged %d times while actor-2 was mounting, want 0", got)
	}
}

func TestUnescapeMountinfo(t *testing.T) {
	if got, want := unescapeMountinfo(`/mnt/a\040b\134c`), `/mnt/a b\c`; got != want {
		t.Errorf("unescapeMountinfo() = %q, want %q", got, want)
	}
}
