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

-- One row per node an ExternalVolume is attaching, attached or detaching on.
CREATE TABLE volume_node_attachments (
    volume_atespace  text NOT NULL,
    volume_name      text NOT NULL,
    node_name        text NOT NULL,
    -- 'attaching' until the first attach on the node finishes, then
    -- 'attached'. 'detaching' once ref_count is 0, until the volume is
    -- detached and the row deleted.
    state            text NOT NULL,
    -- Number of external_volume_refs rows attaching or attached on the node.
    ref_count        integer NOT NULL,
    PRIMARY KEY (volume_atespace, volume_name, node_name),
    CONSTRAINT volume_node_attachments_volume_fk
        FOREIGN KEY (volume_atespace, volume_name)
        REFERENCES external_volumes(atespace, name) ON DELETE CASCADE
);

INSERT INTO volume_node_attachments (volume_atespace, volume_name, node_name, state, ref_count)
SELECT volume_atespace, volume_name, node_name,
       CASE WHEN bool_or(attach_state = 'attached') THEN 'attached'
            WHEN bool_or(attach_state = 'attaching') THEN 'attaching'
            ELSE 'detaching' END,
       count(*) FILTER (WHERE attach_state <> 'detaching')
FROM external_volume_refs
WHERE node_name IS NOT NULL
GROUP BY volume_atespace, volume_name, node_name;
