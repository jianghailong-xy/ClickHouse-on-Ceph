-- P1.3: catalog schema library. The debug system table serializes and parses back one sample of every catalog log
-- group type, a part node, and a part record; it reports sequence number names (padded and long, never string
-- order) and Keeper paths of the frozen layout. Every row must round-trip.

SELECT category, name, bytes, round_trip_ok, detail
FROM system.scmt_catalog_format_check
ORDER BY category, name;

-- No row may report a failed round trip.
SELECT count()
FROM system.scmt_catalog_format_check
WHERE NOT round_trip_ok;
