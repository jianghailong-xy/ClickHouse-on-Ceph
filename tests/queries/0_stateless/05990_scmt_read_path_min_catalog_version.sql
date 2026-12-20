-- Tags: no-ordinary-database, no-fasttest, no-scmt
-- no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
-- no-scmt: creates an explicit plain `MergeTree` control table to contrast against `SharedCatalogMergeTree`.
--
-- P1.13: the read path of `SharedCatalogMergeTree` (design section 5.10). `scmtCatalogPosition` returns the catalog
-- position the node has applied, which an insert raises before it is acknowledged; a query with
-- `scmt_min_catalog_version` reads at that position or later, and fails with the retryable `TIMEOUT_EXCEEDED` if the
-- node does not apply it in `scmt_min_catalog_version_timeout_ms`. The cross-node case is in
-- `05991_scmt_read_path_pin_and_missing_blob`.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0;

DROP TABLE IF EXISTS scmt_rp;
DROP TABLE IF EXISTS scmt_rp_positions;
DROP TABLE IF EXISTS scmt_rp_plain;

CREATE TABLE scmt_rp (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';
CREATE TABLE scmt_rp_positions (step String, position UInt64) ENGINE = Memory;

INSERT INTO scmt_rp_positions SELECT 'created', scmtCatalogPosition(currentDatabase(), 'scmt_rp');
INSERT INTO scmt_rp SELECT number FROM numbers(10);
INSERT INTO scmt_rp_positions SELECT 'first insert', scmtCatalogPosition(currentDatabase(), 'scmt_rp');
INSERT INTO scmt_rp SELECT 100 + number FROM numbers(5);
INSERT INTO scmt_rp_positions SELECT 'second insert', scmtCatalogPosition(currentDatabase(), 'scmt_rp');

SELECT '-- every insert raises the applied position';
SELECT (SELECT position FROM scmt_rp_positions WHERE step = 'created') < (SELECT position FROM scmt_rp_positions WHERE step = 'first insert'),
    (SELECT position FROM scmt_rp_positions WHERE step = 'first insert') < (SELECT position FROM scmt_rp_positions WHERE step = 'second insert');

SELECT '-- a position the node has applied: the query reads at once';
SELECT count(), sum(k) FROM scmt_rp SETTINGS scmt_min_catalog_version = 1;
SELECT count(), sum(k) FROM scmt_rp SETTINGS scmt_min_catalog_version = 0;

SELECT '-- a position nobody committed: the query waits and fails with a retryable error';
SELECT count() FROM scmt_rp SETTINGS scmt_min_catalog_version = 1000000, scmt_min_catalog_version_timeout_ms = 200; -- { serverError TIMEOUT_EXCEEDED }

SELECT '-- the position of other tables';
CREATE TABLE scmt_rp_plain (k UInt64) ENGINE = MergeTree ORDER BY k;
SELECT scmtCatalogPosition(currentDatabase(), 'scmt_rp_plain'); -- { serverError BAD_ARGUMENTS }
SELECT scmtCatalogPosition(currentDatabase(), 'scmt_rp_missing'); -- { serverError UNKNOWN_TABLE }
-- The setting has no effect on other engines.
SELECT count() FROM scmt_rp_plain SETTINGS scmt_min_catalog_version = 1000000, scmt_min_catalog_version_timeout_ms = 200;

DROP TABLE scmt_rp;
DROP TABLE scmt_rp_positions;
DROP TABLE scmt_rp_plain;
