-- Tags: no-ordinary-database, no-fasttest
-- no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
-- no-fasttest: needs Keeper.
--
-- `SharedCatalogMergeTree` does not merge the rows with the same sorting key, so the inner tags table of a `TimeSeries` table may
-- have it with any sorting key, as with `MergeTree`. `SharedCatalogReplacingMergeTree` merges them, and needs a key with the
-- columns that tell the rows apart.

SET allow_experimental_time_series_table = 1;
SET insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0;

-- The other inner tables take the engine family of the declared one, so they need the disk too.
CREATE TABLE ts_replacing ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0
SAMPLES INNER ENGINE = SharedCatalogAggregatingMergeTree SETTINGS disk = 'local_disk_2'
TAGS INNER ENGINE = SharedCatalogReplacingMergeTree ORDER BY metric_name SETTINGS disk = 'local_disk_2'
METRICS INNER ENGINE = SharedCatalogReplacingMergeTree SETTINGS disk = 'local_disk_2'; -- { serverError INCORRECT_QUERY }

CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0
SAMPLES INNER ENGINE = SharedCatalogAggregatingMergeTree SETTINGS disk = 'local_disk_2'
TAGS INNER ENGINE = SharedCatalogMergeTree ORDER BY metric_name SETTINGS disk = 'local_disk_2'
METRICS INNER ENGINE = SharedCatalogReplacingMergeTree SETTINGS disk = 'local_disk_2';
INSERT INTO ts (metric_name, tags, samples) VALUES ('m', map('env', 'prod'), [(toDateTime64(100, 3), 1.)]);
SELECT metric_name, tags FROM timeSeriesTags(ts);
DROP TABLE ts SYNC;
