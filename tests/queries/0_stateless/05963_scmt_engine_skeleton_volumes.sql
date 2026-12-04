-- Tags: no-fasttest
-- Tag: no-fasttest -- the policy `local_remote` with two volumes needs S3
-- P1.1: a storage policy with several volumes is rejected by `SharedCatalogMergeTree`.

CREATE TABLE scmt_volumes (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS storage_policy = 'local_remote'; -- { serverError SUPPORT_IS_DISABLED }
