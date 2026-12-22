-- Tags: no-ordinary-database, no-fasttest
-- no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
-- no-fasttest: needs Keeper and `local_disk_2`.
--
-- An `ALTER` is planned again on the state of the catalog. The codec of a subcolumn was then set for the whole column.

SET enable_subcolumn_codecs = 1;

DROP TABLE IF EXISTS scmt_subcolumn_codec SYNC;
CREATE TABLE scmt_subcolumn_codec (id UInt64, t Tuple(a UInt64, b Float64, c Tuple(d UInt64, e String)))
ENGINE = SharedCatalogMergeTree ORDER BY id SETTINGS disk = 'local_disk_2';

ALTER TABLE scmt_subcolumn_codec MODIFY COLUMN t.a CODEC(T64, LZ4);
ALTER TABLE scmt_subcolumn_codec MODIFY COLUMN t.b CODEC(Gorilla, LZ4), MODIFY COLUMN `t.c.d` CODEC(Delta, LZ4);
SELECT extract(create_table_query, '(`t` .*)\\) ENGINE') FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_subcolumn_codec';
ALTER TABLE scmt_subcolumn_codec MODIFY COLUMN t.a REMOVE CODEC;
SELECT extract(create_table_query, '(`t` .*)\\) ENGINE') FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_subcolumn_codec';

DROP TABLE scmt_subcolumn_codec SYNC;
