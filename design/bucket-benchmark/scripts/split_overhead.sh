#!/usr/bin/env bash
# `P4.1`: where the time of a split query goes: one node, a quarter of the rows with and without the view, and 4 shards. Prints the second of
# two runs, from the query log. Needs the servers and tables of bench.py.
CH=${CH:-/work/p41/bin/clickhouse}
P=9101
ERR=$(mktemp)
c(){ $CH client --port $P "$@"; }
F="sipHash64(UserID) < 4611686018427387904"
t(){ # label, args...
 l=$1; shift; o=""
 for i in 1 2; do id=dx_$RANDOM$RANDOM; c --query_id $id "$@" --format Null >/dev/null 2>"$ERR" || head -c 300 "$ERR"; ids="$id"; done
 c -q "SYSTEM FLUSH LOGS query_log" 
 echo "$l: $(c -q "SELECT query_duration_ms, 'ms cpu', intDiv(ProfileEvents['OSCPUVirtualTimeMicroseconds'],1000), 'rows', read_rows, 'sent', formatReadableSize(ProfileEvents['NetworkSendBytes']), 'recv', formatReadableSize(ProfileEvents['NetworkReceiveBytes']) FROM system.query_log WHERE query_id='$ids' AND type='QueryFinish' FORMAT TSV" | tr '\t' ' ')"
}
for K in "WatchID, ClientIP" "UserID"; do
Q="SELECT $K, COUNT(*) AS c, sum(IsRefresh) FROM"; T="GROUP BY $K ORDER BY c DESC LIMIT 10"
echo "== $K"
t "one node, whole table" -q "$Q logical.hits $T"
t "one node, a quarter by WHERE" -q "$Q logical.hits WHERE $F $T"
t "one node, a quarter by view" -q "$Q v4_logical.hits $T"
t "a quarter by view, to mergeable state" --stage with_mergeable_state -q "$Q v4_logical.hits $T"
t "a quarter by WHERE, to mergeable state" --stage with_mergeable_state -q "$Q logical.hits WHERE $F $T"
t "4 shards" -q "$Q d4_logical.hits $T"
t "4 shards, buckets" -q "$Q d4_buckets.hits $T"
done
c -q "EXPLAIN SELECT AVG(UserID) FROM logical.hits"
c -q "SELECT name,value FROM system.settings WHERE name IN ('use_query_condition_cache','distributed_aggregation_memory_efficient','network_compression_method','max_threads','use_query_cache')"
