-- Tags: no-ordinary-database, no-fasttest
-- `replicated_deduplication_window = 0` disables insert deduplication in SharedCatalogMergeTreeSink
-- just as in ReplicatedMergeTreeSink, while the default positive window keeps deduplication enabled.

SET async_insert = 0, insert_deduplicate = 1, deduplicate_insert = 'backward_compatible_choice', deduplicate_insert_select = 'enable_when_possible', insert_keeper_fault_injection_probability = 0;

DROP TABLE IF EXISTS scmt_dedup_w0;
DROP TABLE IF EXISTS scmt_dedup_def;

CREATE TABLE scmt_dedup_w0 (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS replicated_deduplication_window = 0;
INSERT INTO scmt_dedup_w0 SELECT number FROM numbers(5) ORDER BY ALL;
INSERT INTO scmt_dedup_w0 SELECT number FROM numbers(5) ORDER BY ALL;
SELECT 'w0', count(), sum(k) FROM scmt_dedup_w0;

CREATE TABLE scmt_dedup_def (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k;
INSERT INTO scmt_dedup_def SELECT number FROM numbers(5) ORDER BY ALL;
INSERT INTO scmt_dedup_def SELECT number FROM numbers(5) ORDER BY ALL;
SELECT 'default', count(), sum(k) FROM scmt_dedup_def;

DROP TABLE scmt_dedup_w0 SYNC;
DROP TABLE scmt_dedup_def SYNC;
