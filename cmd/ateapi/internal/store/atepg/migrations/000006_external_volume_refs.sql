-- Copyright 2026 The Agent Substrate Authors
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- +goose Up

-- One row per actor that references an ExternalVolume.
CREATE TABLE external_volume_refs (
    volume_atespace  text NOT NULL,
    volume_name      text NOT NULL,
    actor_atespace   text NOT NULL,
    actor_name       text NOT NULL,
    actor_uid        text NOT NULL,
    -- True from resume until the actor is suspended again, including while it
    -- is crashed.
    active           boolean NOT NULL DEFAULT false,
    -- Node where the volume is attaching, attached or detaching for this
    -- actor.
    node_name        text,
    -- 'attaching', 'attached' or 'detaching'. NULL when node_name is NULL.
    attach_state     text,
    PRIMARY KEY (volume_atespace, volume_name, actor_uid),
    CONSTRAINT external_volume_refs_volume_fk
        FOREIGN KEY (volume_atespace, volume_name)
        REFERENCES external_volumes(atespace, name) ON DELETE RESTRICT,
    CONSTRAINT external_volume_refs_actor_fk
        FOREIGN KEY (actor_atespace, actor_name)
        REFERENCES actors(atespace, name) ON DELETE RESTRICT
);

CREATE INDEX external_volume_refs_node_idx
    ON external_volume_refs (volume_atespace, volume_name, node_name)
    WHERE node_name IS NOT NULL;

CREATE INDEX external_volume_refs_actor_idx
    ON external_volume_refs (actor_atespace, actor_name);

-- One row per unmanaged ExternalVolume, keyed by the storage volume it
-- records, so a storage volume is imported once across atespaces. Managed
-- volumes have no row.
CREATE TABLE imported_external_volumes (
    driver_name      text NOT NULL,
    volume_id        text NOT NULL,
    volume_atespace  text NOT NULL,
    volume_name      text NOT NULL,
    PRIMARY KEY (driver_name, volume_id),
    CONSTRAINT imported_external_volumes_volume_fk
        FOREIGN KEY (volume_atespace, volume_name)
        REFERENCES external_volumes(atespace, name) ON DELETE CASCADE
);

CREATE INDEX imported_external_volumes_volume_idx
    ON imported_external_volumes (volume_atespace, volume_name);
