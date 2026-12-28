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

package atepg

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/resources"
)

// insertActorVolumeRefs inserts an inactive ref for each volume the actor's
// status references.
func insertActorVolumeRefs(ctx context.Context, q querier, actor *ateapi.Actor) error {
	actorRef := resources.ActorRefFromActor(actor)
	for _, vol := range actor.GetStatus().GetExternalVolumes() {
		if vol.GetExternalVolume() == nil {
			continue
		}
		volumeRef := resources.ExternalVolumeRefFromObjectRef(vol.GetExternalVolume())
		if err := insertActorVolumeRef(ctx, q, volumeRef, actorRef, actor.GetMetadata().GetUid()); err != nil {
			return err
		}
	}
	return nil
}

// insertActorVolumeRef inserts the ref. The foreign key check locks the volume
// row against a concurrent delete.
func insertActorVolumeRef(ctx context.Context, q querier, volumeRef resources.ExternalVolumeRef, actorRef resources.ActorRef, actorUID string) error {
	_, err := q.Exec(ctx, `
		INSERT INTO external_volume_refs (volume_atespace, volume_name, actor_atespace, actor_name, actor_uid)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT DO NOTHING`, volumeRef.Atespace, volumeRef.Name, actorRef.Atespace, actorRef.Name, actorUID)
	if isForeignKeyViolation(err) {
		switch pgErrConstraint(err) {
		case "external_volume_refs_volume_fk":
			return fmt.Errorf("%w: external volume %s does not exist", store.ErrFailedPrecondition, volumeRef)
		case "external_volume_refs_actor_fk":
			return fmt.Errorf("%w: actor %s does not exist", store.ErrFailedPrecondition, actorRef)
		}
	}
	if err != nil {
		return fmt.Errorf("inserting ref of actor %s to external volume %s: %w", actorRef, volumeRef, err)
	}
	return nil
}

func (p *Persistence) CreateActorVolumeRef(ctx context.Context, volumeRef resources.ExternalVolumeRef, actorRef resources.ActorRef, actorUID string) error {
	return insertActorVolumeRef(ctx, p.pool, volumeRef, actorRef, actorUID)
}

func (p *Persistence) ListVolumeRefs(ctx context.Context, volumeRef resources.ExternalVolumeRef) ([]store.ActorVolumeRef, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT actor_atespace, actor_name, actor_uid, active, COALESCE(node_name, ''), COALESCE(attach_state, '')
		FROM external_volume_refs
		WHERE volume_atespace = $1 AND volume_name = $2
		ORDER BY actor_uid`, volumeRef.Atespace, volumeRef.Name)
	if err != nil {
		return nil, fmt.Errorf("listing refs of external volume %s: %w", volumeRef, err)
	}
	defer rows.Close()
	var refs []store.ActorVolumeRef
	for rows.Next() {
		ref := store.ActorVolumeRef{Volume: volumeRef}
		if err := rows.Scan(&ref.Actor.Atespace, &ref.Actor.Name, &ref.ActorUID, &ref.Active, &ref.NodeName, &ref.AttachState); err != nil {
			return nil, fmt.Errorf("scanning ref of external volume %s: %w", volumeRef, err)
		}
		refs = append(refs, ref)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("listing refs of external volume %s: %w", volumeRef, err)
	}
	return refs, nil
}

func (p *Persistence) ExternalVolumeSharedWith(ctx context.Context, volumeRef resources.ExternalVolumeRef, atespace string) (bool, error) {
	if atespace == volumeRef.Atespace {
		return true, nil
	}
	var shared bool
	err := p.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM external_volume_atespace_grants
			WHERE atespace = $3 AND volume_atespace = $1 AND volume_name = $2
		) OR EXISTS (
			SELECT 1 FROM external_volume_all_atespace_grants
			WHERE volume_atespace = $1 AND volume_name = $2
		)`, volumeRef.Atespace, volumeRef.Name, atespace).Scan(&shared)
	if err != nil {
		return false, fmt.Errorf("reading grants of external volume %s: %w", volumeRef, err)
	}
	return shared, nil
}

func (p *Persistence) ClaimActorVolumeRef(ctx context.Context, volumeRef resources.ExternalVolumeRef, actorUID string, exclusive bool) error {
	if !exclusive {
		tag, err := p.pool.Exec(ctx, claimActorVolumeRefStmt, volumeRef.Atespace, volumeRef.Name, actorUID)
		if err != nil {
			return fmt.Errorf("claiming external volume %s: %w", volumeRef, err)
		}
		if tag.RowsAffected() == 0 {
			return store.ErrNotFound
		}
		return nil
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("beginning claim of external volume %s: %w", volumeRef, err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once committed

	// The row lock serializes exclusive claims of the volume.
	var name string
	err = tx.QueryRow(ctx, `
		SELECT name FROM external_volumes
		WHERE atespace = $1 AND name = $2 FOR UPDATE`, volumeRef.Atespace, volumeRef.Name).Scan(&name)
	if errors.Is(err, pgx.ErrNoRows) {
		return store.ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("locking external volume %s: %w", volumeRef, err)
	}
	var held bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM external_volume_refs
			WHERE volume_atespace = $1 AND volume_name = $2 AND active AND actor_uid <> $3
		)`, volumeRef.Atespace, volumeRef.Name, actorUID).Scan(&held); err != nil {
		return fmt.Errorf("reading active refs of external volume %s: %w", volumeRef, err)
	}
	if held {
		return fmt.Errorf("%w: another actor holds external volume %s", store.ErrFailedPrecondition, volumeRef)
	}
	tag, err := tx.Exec(ctx, claimActorVolumeRefStmt, volumeRef.Atespace, volumeRef.Name, actorUID)
	if err != nil {
		return fmt.Errorf("claiming external volume %s: %w", volumeRef, err)
	}
	if tag.RowsAffected() == 0 {
		return store.ErrNotFound
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("committing claim of external volume %s: %w", volumeRef, err)
	}
	return nil
}

const (
	claimActorVolumeRefStmt = `
		UPDATE external_volume_refs SET active = true
		WHERE volume_atespace = $1 AND volume_name = $2 AND actor_uid = $3`
	releaseActorVolumeRefsStmt = `
		UPDATE external_volume_refs SET active = false
		WHERE actor_atespace = $1 AND actor_name = $2 AND actor_uid = $3`
	deleteActorVolumeRefsStmt = `
		DELETE FROM external_volume_refs
		WHERE actor_atespace = $1 AND actor_name = $2 AND actor_uid = $3`
)

func (p *Persistence) ReleaseActorVolumeRefs(ctx context.Context, actorRef resources.ActorRef, actorUID string) error {
	return p.changeUnattachedActorVolumeRefs(ctx, actorRef, actorUID, releaseActorVolumeRefsStmt)
}

func (p *Persistence) DeleteActorVolumeRefs(ctx context.Context, actorRef resources.ActorRef, actorUID string) error {
	return p.changeUnattachedActorVolumeRefs(ctx, actorRef, actorUID, deleteActorVolumeRefsStmt)
}

func (p *Persistence) changeUnattachedActorVolumeRefs(ctx context.Context, actorRef resources.ActorRef, actorUID, stmt string) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("beginning change to external volume refs of actor %s: %w", actorRef, err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once committed

	if err := changeUnattachedActorVolumeRefsTx(ctx, tx, actorRef, actorUID, stmt); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("committing change to external volume refs of actor %s: %w", actorRef, err)
	}
	return nil
}

// changeUnattachedActorVolumeRefsTx runs stmt on the actor's refs, unless one
// still names a node.
func changeUnattachedActorVolumeRefsTx(ctx context.Context, tx pgx.Tx, actorRef resources.ActorRef, actorUID, stmt string) error {
	rows, err := tx.Query(ctx, `
		SELECT node_name FROM external_volume_refs
		WHERE actor_atespace = $1 AND actor_name = $2 AND actor_uid = $3
		FOR UPDATE`, actorRef.Atespace, actorRef.Name, actorUID)
	if err != nil {
		return fmt.Errorf("locking external volume refs of actor %s: %w", actorRef, err)
	}
	nodes, err := pgx.CollectRows(rows, pgx.RowTo[*string])
	if err != nil {
		return fmt.Errorf("reading external volume refs of actor %s: %w", actorRef, err)
	}
	for _, node := range nodes {
		if node != nil {
			return fmt.Errorf("%w: an external volume of actor %s is still attached to node %s", store.ErrFailedPrecondition, actorRef, *node)
		}
	}
	if _, err := tx.Exec(ctx, stmt, actorRef.Atespace, actorRef.Name, actorUID); err != nil {
		return fmt.Errorf("changing external volume refs of actor %s: %w", actorRef, err)
	}
	return nil
}

// lockActorVolumeAttachment locks the actor's ref and reads its node and
// attach state. Every attach state change locks the ref before the volume's
// volume_node_attachments row.
func lockActorVolumeAttachment(ctx context.Context, tx pgx.Tx, volumeRef resources.ExternalVolumeRef, actorUID string) (node string, state store.VolumeAttachState, err error) {
	err = tx.QueryRow(ctx, `
		SELECT COALESCE(node_name, ''), COALESCE(attach_state, '') FROM external_volume_refs
		WHERE volume_atespace = $1 AND volume_name = $2 AND actor_uid = $3
		FOR UPDATE`, volumeRef.Atespace, volumeRef.Name, actorUID).Scan(&node, &state)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", store.ErrNotFound
	}
	if err != nil {
		return "", "", fmt.Errorf("reading ref of actor %s to external volume %s: %w", actorUID, volumeRef, err)
	}
	return node, state, nil
}

func setActorVolumeAttachment(ctx context.Context, tx pgx.Tx, volumeRef resources.ExternalVolumeRef, actorUID string, node *string, state *store.VolumeAttachState) error {
	if _, err := tx.Exec(ctx, `
		UPDATE external_volume_refs SET node_name = $4, attach_state = $5
		WHERE volume_atespace = $1 AND volume_name = $2 AND actor_uid = $3`, volumeRef.Atespace, volumeRef.Name, actorUID, node, state); err != nil {
		return fmt.Errorf("updating ref of actor %s to external volume %s: %w", actorUID, volumeRef, err)
	}
	return nil
}

func (p *Persistence) BeginVolumeAttach(ctx context.Context, volumeRef resources.ExternalVolumeRef, actorUID, node string) (bool, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("beginning attach of external volume %s: %w", volumeRef, err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once committed

	current, state, err := lockActorVolumeAttachment(ctx, tx, volumeRef, actorUID)
	if err != nil {
		return false, err
	}
	if current != "" && current != node {
		return false, fmt.Errorf("%w: external volume %s is still attached to node %s for the actor", store.ErrFailedPrecondition, volumeRef, current)
	}
	if current == node && state == store.VolumeAttached {
		return true, nil
	}
	// The volume's state on the node, counting this ref once. A ref that is
	// already attaching was counted by the call that made it so.
	var nodeState store.VolumeAttachState
	if current == node && state == store.VolumeAttaching {
		err = tx.QueryRow(ctx, `
			SELECT state FROM volume_node_attachments
			WHERE volume_atespace = $1 AND volume_name = $2 AND node_name = $3`,
			volumeRef.Atespace, volumeRef.Name, node).Scan(&nodeState)
	} else {
		err = tx.QueryRow(ctx, `
			INSERT INTO volume_node_attachments AS a (volume_atespace, volume_name, node_name, state, ref_count)
			VALUES ($1, $2, $3, $4, 1)
			ON CONFLICT (volume_atespace, volume_name, node_name) DO UPDATE
			SET ref_count = a.ref_count + 1,
			    state = CASE WHEN a.state = $5 THEN $4 ELSE a.state END
			RETURNING state`,
			volumeRef.Atespace, volumeRef.Name, node, store.VolumeAttaching, store.VolumeDetaching).Scan(&nodeState)
	}
	if err != nil {
		return false, fmt.Errorf("counting the attachment of external volume %s to node %s: %w", volumeRef, node, err)
	}
	shared := nodeState == store.VolumeAttached
	next := store.VolumeAttaching
	if shared {
		next = store.VolumeAttached
	}
	if err := setActorVolumeAttachment(ctx, tx, volumeRef, actorUID, &node, &next); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("committing attach of external volume %s: %w", volumeRef, err)
	}
	return shared, nil
}

func (p *Persistence) FinishVolumeAttach(ctx context.Context, volumeRef resources.ExternalVolumeRef, actorUID, node string) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("beginning attach of external volume %s: %w", volumeRef, err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once committed

	tag, err := tx.Exec(ctx, `
		UPDATE external_volume_refs SET attach_state = $5
		WHERE volume_atespace = $1 AND volume_name = $2 AND actor_uid = $3
		  AND node_name = $4 AND attach_state = $6`,
		volumeRef.Atespace, volumeRef.Name, actorUID, node, store.VolumeAttached, store.VolumeAttaching)
	if err != nil {
		return fmt.Errorf("marking external volume %s attached to node %s: %w", volumeRef, node, err)
	}
	if tag.RowsAffected() > 0 {
		if _, err := tx.Exec(ctx, `
			UPDATE volume_node_attachments SET state = $4
			WHERE volume_atespace = $1 AND volume_name = $2 AND node_name = $3 AND state = $5`,
			volumeRef.Atespace, volumeRef.Name, node, store.VolumeAttached, store.VolumeAttaching); err != nil {
			return fmt.Errorf("marking external volume %s attached to node %s: %w", volumeRef, node, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("committing attach of external volume %s: %w", volumeRef, err)
	}
	return nil
}

func (p *Persistence) BeginVolumeDetach(ctx context.Context, volumeRef resources.ExternalVolumeRef, actorUID string) (string, bool, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return "", false, fmt.Errorf("beginning detach of external volume %s: %w", volumeRef, err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once committed

	node, state, err := lockActorVolumeAttachment(ctx, tx, volumeRef, actorUID)
	if err != nil {
		return "", false, err
	}
	if node == "" {
		return "", false, nil
	}
	if state == store.VolumeDetaching {
		return node, true, nil
	}
	var refCount int
	if err := tx.QueryRow(ctx, `
		UPDATE volume_node_attachments
		SET ref_count = GREATEST(ref_count - 1, 0),
		    state = CASE WHEN ref_count <= 1 THEN $4 ELSE state END
		WHERE volume_atespace = $1 AND volume_name = $2 AND node_name = $3
		RETURNING ref_count`,
		volumeRef.Atespace, volumeRef.Name, node, store.VolumeDetaching).Scan(&refCount); err != nil {
		return "", false, fmt.Errorf("counting the detachment of external volume %s from node %s: %w", volumeRef, node, err)
	}
	last := refCount == 0
	if last {
		detaching := store.VolumeDetaching
		err = setActorVolumeAttachment(ctx, tx, volumeRef, actorUID, &node, &detaching)
	} else {
		err = setActorVolumeAttachment(ctx, tx, volumeRef, actorUID, nil, nil)
	}
	if err != nil {
		return "", false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return "", false, fmt.Errorf("committing detach of external volume %s: %w", volumeRef, err)
	}
	return node, last, nil
}

func (p *Persistence) HasDetachingVolumeRefOnNode(ctx context.Context, volumeRef resources.ExternalVolumeRef, node string) (bool, error) {
	var found bool
	err := p.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM external_volume_refs
			WHERE volume_atespace = $1 AND volume_name = $2 AND node_name = $3 AND attach_state = $4
		)`, volumeRef.Atespace, volumeRef.Name, node, store.VolumeDetaching).Scan(&found)
	if err != nil {
		return false, fmt.Errorf("reading refs of external volume %s on node %s: %w", volumeRef, node, err)
	}
	return found, nil
}

func (p *Persistence) ClearDetachingVolumeRefs(ctx context.Context, volumeRef resources.ExternalVolumeRef, node string) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("beginning detach of external volume %s: %w", volumeRef, err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once committed

	if _, err := tx.Exec(ctx, `
		UPDATE external_volume_refs SET node_name = NULL, attach_state = NULL
		WHERE volume_atespace = $1 AND volume_name = $2 AND node_name = $3 AND attach_state = $4`,
		volumeRef.Atespace, volumeRef.Name, node, store.VolumeDetaching); err != nil {
		return fmt.Errorf("clearing detached refs of external volume %s on node %s: %w", volumeRef, node, err)
	}
	// An attach that began since the detach counts a ref and keeps the row.
	if _, err := tx.Exec(ctx, `
		DELETE FROM volume_node_attachments
		WHERE volume_atespace = $1 AND volume_name = $2 AND node_name = $3
		  AND ref_count = 0 AND state = $4`,
		volumeRef.Atespace, volumeRef.Name, node, store.VolumeDetaching); err != nil {
		return fmt.Errorf("clearing the attachment of external volume %s to node %s: %w", volumeRef, node, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("committing detach of external volume %s: %w", volumeRef, err)
	}
	return nil
}
