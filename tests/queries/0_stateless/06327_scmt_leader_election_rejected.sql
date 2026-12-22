-- Tags: no-ordinary-database, no-fasttest
-- `leader_election` coordinates the nodes that share the directories of a `MergeTree` table. The nodes of a `SharedCatalogMergeTree`
-- table coordinate through the shared catalog, and the engine rejects the setting, as `ReplicatedMergeTree` does.

DROP TABLE IF EXISTS scmt_leader_election;

CREATE TABLE scmt_leader_election (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2', leader_election = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE scmt_leader_election (k UInt64) ENGINE = SharedCatalogReplacingMergeTree ORDER BY k SETTINGS disk = 'local_disk_2', leader_election = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE scmt_leader_election (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2', leader_election = 0;
INSERT INTO scmt_leader_election VALUES (1);
ALTER TABLE scmt_leader_election MODIFY SETTING leader_election = 1; -- { serverError READONLY_SETTING }
SELECT * FROM scmt_leader_election;

DROP TABLE scmt_leader_election;
