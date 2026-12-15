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
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

// keyedMutex is a set of mutexes by key. Entries are never removed.
type keyedMutex struct {
	locks sync.Map
}

// lock takes the mutex for key and returns its unlock.
func (k *keyedMutex) lock(key string) func() {
	mu, _ := k.locks.LoadOrStore(key, &sync.Mutex{})
	mu.(*sync.Mutex).Lock()
	return mu.(*sync.Mutex).Unlock
}

// holdersDir is the directory of holder markers for volumeID: one file per
// actor that has the volume mounted on this node, named by the actor's UID and
// holding its publish target path.
func (p *Plugin) holdersDir(volumeID string) string {
	sum := sha256.Sum256([]byte(volumeID))
	return filepath.Join(p.holdersDirPrefix, p.driverName, hex.EncodeToString(sum[:]))
}

// setMounting adds delta to the number of mounts in flight on targetPath.
func (p *Plugin) setMounting(targetPath string, delta int) {
	p.mountingMu.Lock()
	defer p.mountingMu.Unlock()
	if p.mounting[targetPath] += delta; p.mounting[targetPath] <= 0 {
		delete(p.mounting, targetPath)
	}
}

func (p *Plugin) isMounting(targetPath string) bool {
	p.mountingMu.Lock()
	defer p.mountingMu.Unlock()
	return p.mounting[targetPath] > 0
}

// addHolder writes actorUID's marker for volumeID. The caller holds the
// volume's lock.
func (p *Plugin) addHolder(volumeID, actorUID, targetPath string) error {
	if p.holdersDirPrefix == "" {
		return errors.New("CSI plugin has no holders directory")
	}
	if actorUID == "" || filepath.Base(actorUID) != actorUID || actorUID == "." || actorUID == ".." {
		return fmt.Errorf("invalid actor UID %q", actorUID)
	}
	dir := p.holdersDir(volumeID)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("failed to create holders directory %q: %w", dir, err)
	}
	if err := os.WriteFile(filepath.Join(dir, actorUID), []byte(targetPath), 0o600); err != nil {
		return fmt.Errorf("failed to record actor %q as a holder of volume %q: %w", actorUID, volumeID, err)
	}
	return nil
}

// removeHolder removes actorUID's marker for volumeID and the markers of
// other actors whose target is no longer mounted, and reports whether any
// holder remains. The caller holds the volume's lock.
func (p *Plugin) removeHolder(ctx context.Context, volumeID, actorUID string) (bool, error) {
	if p.holdersDirPrefix == "" {
		return false, errors.New("CSI plugin has no holders directory")
	}
	dir := p.holdersDir(volumeID)
	if actorUID != "" && filepath.Base(actorUID) == actorUID {
		if err := os.Remove(filepath.Join(dir, actorUID)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return false, fmt.Errorf("failed to remove actor %q as a holder of volume %q: %w", actorUID, volumeID, err)
		}
	}
	remaining, err := p.pruneHolders(ctx, dir)
	if err != nil {
		return false, fmt.Errorf("failed to list holders of volume %q: %w", volumeID, err)
	}
	return remaining > 0, nil
}

// pruneHolders removes the markers in dir whose target path is not a mount
// point and has no mount in flight, then dir itself if it is empty. It
// returns the number of markers left. A marker that cannot be checked is kept.
func (p *Plugin) pruneHolders(ctx context.Context, dir string) (int, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	remaining := 0
	for _, entry := range entries {
		marker := filepath.Join(dir, entry.Name())
		target, err := os.ReadFile(marker)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err == nil && !p.isMounting(string(target)) {
			var mounted bool
			if mounted, err = p.isMountPoint(string(target)); err == nil && !mounted {
				slog.InfoContext(ctx, "Removing stale volume holder marker", slog.String("marker", marker), slog.String("target_path", string(target)))
				if err = os.Remove(marker); err == nil || errors.Is(err, fs.ErrNotExist) {
					continue
				}
			}
		}
		if err != nil {
			slog.WarnContext(ctx, "Could not check volume holder marker, keeping it", slog.String("marker", marker), slog.Any("error", err))
		}
		remaining++
	}
	if remaining == 0 {
		if err := os.Remove(dir); err != nil && !errors.Is(err, fs.ErrNotExist) {
			slog.WarnContext(ctx, "failed to remove holders directory", slog.String("path", dir), slog.Any("error", err))
		}
	}
	return remaining, nil
}

// pruneAllHolders prunes the markers of every volume of this driver. It does
// not unstage a volume left without holders: markers do not record the volume
// ID. The next unmount of that volume does.
func (p *Plugin) pruneAllHolders(ctx context.Context) error {
	driverDir := filepath.Join(p.holdersDirPrefix, p.driverName)
	entries, err := os.ReadDir(driverDir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to list holders directory %q: %w", driverDir, err)
	}
	for _, entry := range entries {
		dir := filepath.Join(driverDir, entry.Name())
		if _, err := p.pruneHolders(ctx, dir); err != nil {
			return fmt.Errorf("failed to prune holders directory %q: %w", dir, err)
		}
	}
	return nil
}

// isMountPoint reports whether path is a mount point in this process's mount
// namespace, from /proc/self/mountinfo.
func isMountPoint(path string) (bool, error) {
	f, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return false, err
	}
	defer f.Close() //nolint:errcheck // read-only
	path = filepath.Clean(path)
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		// The mount point is the fifth field, with octal escapes.
		fields := strings.Fields(scanner.Text())
		if len(fields) >= 5 && unescapeMountinfo(fields[4]) == path {
			return true, nil
		}
	}
	return false, scanner.Err()
}

// unescapeMountinfo decodes the \ooo octal escapes mountinfo uses for
// whitespace and backslashes in paths.
func unescapeMountinfo(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			if v, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(v))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
