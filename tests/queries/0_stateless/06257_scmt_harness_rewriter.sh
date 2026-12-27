#!/usr/bin/env bash
# P1.23: unit checks for `SharedEngineReplacer._replace_merge_tree_engine_text` and
# fail-closed `load_scmt_allowlist` validation in `tests/clickhouse-test`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_WORK=$(mktemp -d "${CLICKHOUSE_TMP:-$CUR_DIR}/scmt_harness_XXXXXX")
trap 'rm -rf "$TMP_WORK"' EXIT

python3 - "$CUR_DIR/../../clickhouse-test" "$TMP_WORK" << 'EOF'
import os
import runpy
import sys
from types import SimpleNamespace

clickhouse_test_path = sys.argv[1]
work_dir = sys.argv[2]

mod = runpy.run_path(clickhouse_test_path, run_name="clickhouse_test_under_test")
SharedEngineReplacer = mod["SharedEngineReplacer"]
load_scmt_allowlist = mod["load_scmt_allowlist"]
ConfigException = mod["ConfigException"]

# Build keywords dynamically so `--replace-merge-tree-engine` does not rewrite test inputs.
ENG = "ENG" + "INE"
MT = "Merge" + "Tree"
REP = "Repl" + "icated"
DTE = "default_table_" + "engine"
SCMT = "SharedCatalog" + MT

args = SimpleNamespace(
    replace_merge_tree_engine=SCMT,
    replace_replicated_with_shared=False,
    replace_non_replicated_with_shared=False,
    replace_log_memory_with_mergetree=False,
    cloud=False,
)
replacer = SharedEngineReplacer(args, None, False, False, False, False)

# 1. Multiline ENGINE = MergeTree(), nested parens, Replicated* stripping, GraphiteMergeTree
sql_in = (
    f"-- {ENG} = {MT} should stay untouched in comments\n"
    f"CREATE TABLE t1 (k UInt64)\n"
    f"{ENG} =\n"
    f"    {MT}()\n"
    f"ORDER BY k;\n\n"
    f"/* Multi-line block comment: {ENG} = Replacing{MT}(v) */\n"
    f"CREATE TABLE t2 (k UInt64, v UInt64)\n"
    f"{ENG} = {REP}Replacing{MT}(\n"
    f"    '/clickhouse/tables/{{database}}/t2',\n"
    f"    '{{replica}}',\n"
    f"    v\n"
    f")\n"
    f"ORDER BY k;\n\n"
    f"CREATE TABLE t3 (k UInt64, a UInt64, b UInt64)\n"
    f"{ENG} = {REP}Summing{MT}('/p', 'r', (a, b))\n"
    f"ORDER BY k;\n\n"
    f"CREATE TABLE t4 (k UInt64, v UInt64, t DateTime)\n"
    f"{ENG} = Graphite{MT}('graphite_rollup')\n"
    f"ORDER BY k;\n\n"
    f"SELECT '{ENG} = {MT}' AS s;\n"
    f"SET {DTE} = '{MT}';\n"
    f"SET {DTE} = '{REP}Replacing{MT}';\n"
)

sql_out = replacer._replace_merge_tree_engine_text(sql_in, is_sql_like=True, is_reference=False)
assert f"-- {ENG} = {MT} should stay untouched in comments" in sql_out
assert f"/* Multi-line block comment: {ENG} = Replacing{MT}(v) */" in sql_out
assert f"SELECT '{ENG} = {MT}' AS s;" in sql_out
assert f"{ENG} =\n    {SCMT}\nORDER BY k;" in sql_out
assert f"{ENG} = SharedCatalogReplacing{MT}(v)\nORDER BY k;" in sql_out
assert f"{ENG} = SharedCatalogSumming{MT}((a, b))\nORDER BY k;" in sql_out
assert f"{ENG} = SharedCatalogGraphite{MT}('graphite_rollup')\nORDER BY k;" in sql_out
assert f"SET {DTE} = '{SCMT}';" in sql_out
assert f"SET {DTE} = 'SharedCatalogReplacing{MT}';" in sql_out

# 1a. The deprecated positional arguments become the clauses they stand for (`P5.7`)
for legacy, clauses in (
    (f"{MT}(d, (k, d), 8192)", f"{SCMT} PARTITION BY toYYYYMM(d) ORDER BY (k, d) SETTINGS index_granularity = 8192"),
    (f"{MT}(d, intHash32(k), (k, intHash32(k)), 1)",
     f"{SCMT} PARTITION BY toYYYYMM(d) ORDER BY (k, intHash32(k)) SAMPLE BY intHash32(k) SETTINGS index_granularity = 1"),
    (f"{MT}(d, intHash32(k) AS s, (k AS x, s), 1)",
     f"{SCMT} PARTITION BY toYYYYMM(d) ORDER BY (k AS x, s) SAMPLE BY (intHash32(k) AS s) SETTINGS index_granularity = 1"),
    (f"{REP}Summing{MT}('/p', 'r', d, k, 8192, (a, b))",
     f"SharedCatalogSumming{MT}((a, b)) PARTITION BY toYYYYMM(d) ORDER BY k SETTINGS index_granularity = 8192"),
    (f"{MT}(d, k, 8192) SETTINGS min_bytes_for_wide_part = 0",
     f"{SCMT} PARTITION BY toYYYYMM(d) ORDER BY k SETTINGS index_granularity = 8192, min_bytes_for_wide_part = 0"),
    (f"VersionedCollapsing{MT}(sign, ver) ORDER BY k", f"SharedCatalogVersionedCollapsing{MT}(sign, ver) ORDER BY k"),
):
    rewritten = replacer._replace_merge_tree_engine_text(f"CREATE TABLE t (k UInt64) {ENG} = {legacy};", is_sql_like=True, is_reference=False)
    assert rewritten == f"CREATE TABLE t (k UInt64) {ENG} = {clauses};", rewritten

# 2. Shell script rewriting (including --default_table_engine and GRANT TABLE ENGINE ON)
sh_in = (
    f"# comment {ENG} = {MT}\n"
    f"$CLICKHOUSE_CLIENT -q \"CREATE TABLE t (k UInt64) {ENG} = {MT}() ORDER BY k\"\n"
    f"$CLICKHOUSE_CLIENT --{DTE}='Replacing{MT}' -q \"CREATE TABLE t2 (k UInt64) ORDER BY k\"\n"
    f"$CLICKHOUSE_CLIENT -q \"GRANT TABLE {ENG} ON {MT}, TABLE {ENG} ON {REP}Aggregating{MT} TO u\"\n"
)
sh_out = replacer._replace_merge_tree_engine_text(sh_in, is_sql_like=False, is_reference=False)
assert f"# comment {ENG} = {MT}" in sh_out
assert f"{ENG} = {SCMT} ORDER BY k" in sh_out
assert f"--{DTE}='SharedCatalogReplacing{MT}'" in sh_out
assert f"GRANT TABLE {ENG} ON {SCMT}, TABLE {ENG} ON SharedCatalogAggregating{MT} TO u" in sh_out

# 3. Reference file rewriting: TSV SHOW CREATE `\nENGINE =` and GRANT rewritten, prose/comments/SELECT untouched
ref_in = (
    f"CREATE TABLE default.t\\n(\\n    `k` UInt64\\n)\\n{ENG} = {MT}\\nORDER BY k\\nSETTINGS index_granularity = 8192\n"
    f"-- {DTE} = {MT}\n"
    f"GRANT TABLE {ENG} ON {MT} TO u\n"
    f"SELECT 'x', {ENG} = {MT}\n"
    f"Test case 0: expected engine={MT} in description\n"
)
ref_out = replacer._replace_merge_tree_engine_text(ref_in, is_sql_like=False, is_reference=True)
assert f"\\n{ENG} = {SCMT}\\nORDER BY k" in ref_out
assert f"-- {DTE} = {MT}" in ref_out
assert f"GRANT TABLE {ENG} ON {SCMT} TO u" in ref_out
assert f"SELECT 'x', {ENG} = {MT}" in ref_out
assert f"Test case 0: expected engine={MT} in description" in ref_out

# 4. End-to-end context manager on disk preserves non-UTF8 bytes
bad_utf8_sql = os.path.join(work_dir, "bad_utf8.sql")
with open(bad_utf8_sql, "wb") as f:
    f.write(b"-- \xff\nCREATE TABLE t (k UInt64)\n" + f"{ENG} = {MT}()\n".encode("ascii") + b"ORDER BY k;\n")
with SharedEngineReplacer(args, bad_utf8_sql, False, False, False, False) as file_replacer:
    with open(file_replacer.get_path(), "rb") as rf:
        rewritten_bytes = rf.read()
    assert b"\xff" in rewritten_bytes
    assert SCMT.encode("ascii") in rewritten_bytes

# 5. Recursive `.lib` rewriting for sourced helpers and cleanup on __exit__
nested_lib = os.path.join(work_dir, "nested_helper.lib")
outer_lib = os.path.join(work_dir, "outer_helper.lib")
caller_sh = os.path.join(work_dir, "caller_test.sh")
with open(nested_lib, "w", encoding="utf-8") as f:
    f.write(f'function mk() {{ $CLICKHOUSE_CLIENT -q "CREATE TABLE t (k UInt64) {ENG} = {MT} ORDER BY k"; }}\n')
with open(outer_lib, "w", encoding="utf-8") as f:
    f.write('. "$CUR_DIR"/nested_helper.lib\n')
with open(caller_sh, "w", encoding="utf-8") as f:
    f.write('#!/usr/bin/env bash\n. "$CUR_DIR"/outer_helper.lib\nmk\n')
with SharedEngineReplacer(args, caller_sh, False, False, False, False) as sh_replacer:
    rewritten_sh = open(sh_replacer.get_path(), encoding="utf-8").read()
    assert "outer_helper.shared_engine_replacer_tmp." in rewritten_sh
    assert len(sh_replacer.temp_lib_paths) == 2
    for tmp_lp in sh_replacer.temp_lib_paths:
        assert os.path.exists(tmp_lp)
    outer_tmp = next(p for p in sh_replacer.temp_lib_paths if "outer_helper" in p)
    nested_tmp = next(p for p in sh_replacer.temp_lib_paths if "nested_helper" in p)
    assert "nested_helper.shared_engine_replacer_tmp." in open(outer_tmp, encoding="utf-8").read()
    assert f"{ENG} = {SCMT}" in open(nested_tmp, encoding="utf-8").read()
for tmp_lp in sh_replacer.temp_lib_paths:
    assert not os.path.exists(tmp_lp)

# 6. CLICKHOUSE_LOCAL-only script detection (including transitive .lib checks) & no-DDL SQL detection
CH_LOC = "CLICKHOUSE_" + "LOCAL"
CH_CLI = "CLICKHOUSE_" + "CLIENT"

local_lib = os.path.join(work_dir, "local_only_helper.lib")
local_sh = os.path.join(work_dir, "local_only_test.sh")
with open(local_lib, "w", encoding="utf-8") as f:
    f.write(f'run_loc() {{ ${CH_LOC} -q "CREATE TABLE t (x Int) {ENG} = {MT} ORDER BY x"; }}\n')
with open(local_sh, "w", encoding="utf-8") as f:
    f.write('#!/usr/bin/env bash\n. "$CUR_DIR"/local_only_helper.lib\nrun_loc\n')
assert SharedEngineReplacer._is_clickhouse_local_only_script(local_sh) is True

srv_lib = os.path.join(work_dir, "srv_helper.lib")
mixed_sh = os.path.join(work_dir, "mixed_test.sh")
with open(srv_lib, "w", encoding="utf-8") as f:
    f.write(f'run_srv() {{ ${CH_CLI} -q "CREATE TABLE t (x Int) {ENG} = {MT} ORDER BY x"; }}\n')
with open(mixed_sh, "w", encoding="utf-8") as f:
    f.write(f'#!/usr/bin/env bash\n. "$CUR_DIR"/srv_helper.lib\n${CH_LOC} -q "SELECT 1"\nrun_srv\n')
assert SharedEngineReplacer._is_clickhouse_local_only_script(mixed_sh) is False

direct_mixed_sh = os.path.join(work_dir, "direct_mixed.sh")
with open(direct_mixed_sh, "w", encoding="utf-8") as f:
    f.write(f'#!/usr/bin/env bash\n${CH_LOC} -q "SELECT 1"\n${CH_CLI} -q "SELECT 2"\n')
assert SharedEngineReplacer._is_clickhouse_local_only_script(direct_mixed_sh) is False

# An `.expect` test that starts only `clickhouse-local` has no server either.
local_expect = os.path.join(work_dir, "local_only_test.expect")
with open(local_expect, "w", encoding="utf-8") as f:
    f.write(f'spawn clickhouse-local --query "CREATE TABLE t (n UInt64) {ENG}={MT} ORDER BY n"\n')
assert SharedEngineReplacer._is_clickhouse_local_only_script(local_expect) is True
with open(local_expect, "a", encoding="utf-8") as f:
    f.write("spawn bash -c \"$CLICKHOUSE_CLIENT_BINARY\"\n")
assert SharedEngineReplacer._is_clickhouse_local_only_script(local_expect) is False

no_ddl_sql = os.path.join(work_dir, "no_ddl.sql")
with open(no_ddl_sql, "w", encoding="utf-8") as f:
    f.write(
        f"-- CREATE TABLE c1 (x UInt8) {ENG} = {MT} ORDER BY x\n"
        f"/* nested /* CREATE TABLE c2 */ comment */\n"
        f"SELECT formatQueryFromJSON(parseQueryToJSON('CREATE TABLE t (`x` UInt8) {ENG} = {MT} ORDER BY x'));\n"
        f'SELECT "create" FROM system.one;\n'
    )
assert SharedEngineReplacer._has_unquoted_sql_ddl_text(open(no_ddl_sql, encoding="utf-8").read()) is False
assert SharedEngineReplacer._is_clickhouse_local_only_script(no_ddl_sql) is False
with SharedEngineReplacer(args, no_ddl_sql, False, False, False, False) as no_ddl_replacer:
    assert no_ddl_replacer.was_rewritten is False

assert SharedEngineReplacer._has_unquoted_sql_ddl_text("/* CREATE */ CREATE TABLE t (x UInt8);") is True
assert SharedEngineReplacer._has_unquoted_sql_ddl_text("ATTACH TABLE t;") is True
assert SharedEngineReplacer._has_unquoted_sql_ddl_text("CREATE TABLE t (x UInt8) ENGINE = Memory;") is False
assert SharedEngineReplacer._has_unquoted_sql_ddl_text("CREATE FUNCTION f LANGUAGE WASM ABI ROW_DIRECT FROM 'm' ARGUMENTS (n UInt32) RETURNS UInt32;") is False

lit_sql = os.path.join(work_dir, "lit_select.sql")
lit_ref = os.path.join(work_dir, "lit_select.reference")
with open(lit_sql, "w", encoding="utf-8") as f:
    f.write(f"SELECT 'create table t (k UInt64) engine={MT} order by k;';\n")
with open(lit_ref, "w", encoding="utf-8") as f:
    f.write(
        f"create table t (k UInt64) engine={MT} order by k;\n"
        f"CREATE TABLE u (k UInt64) {ENG} = {MT} ORDER BY k\n"
    )
preserved_lines = SharedEngineReplacer._extract_sql_string_literals(open(lit_sql, encoding="utf-8").read())
assert f"create table t (k UInt64) engine={MT} order by k;" in preserved_lines
with SharedEngineReplacer(
    args, lit_ref, False, False, True, False, preserved_reference_lines=preserved_lines
) as lit_ref_replacer:
    rewritten_lit_ref = open(lit_ref_replacer.get_path(), encoding="utf-8").read().splitlines()
    assert rewritten_lit_ref[0] == f"create table t (k UInt64) engine={MT} order by k;"
    assert rewritten_lit_ref[1] == f"CREATE TABLE u (k UInt64) {ENG} = {SCMT} ORDER BY k"

# 7. Allow-list parser validation
queries_dir = os.path.join(work_dir, "queries")
os.makedirs(queries_dir)

valid_file = os.path.join(work_dir, "valid.txt")
with open(valid_file, "w", encoding="utf-8") as f:
    f.write(
        "# Header\n\n"
        "00001_test_a  # [P5.7 | mutations] ALTER UPDATE not implemented\n"
        "00002_test_b  # [non-goal | ordinary-db] Explicit Ordinary database\n"
    )
names, entries, phases, features = load_scmt_allowlist(queries_dir, "../valid.txt")
assert names == ["00001_test_a", "00002_test_b"]
assert phases == {"P5.7": 1, "non-goal": 1}
assert features == {("P5.7", "mutations"): 1, ("non-goal", "ordinary-db"): 1}
assert entries["00001_test_a"][0] == "P5.7"

bad_cases = [
    ("malformed", "00001_test_a  # missing brackets\n"),
    ("bad_phase", "00001_test_a  # [P9.9 | foo] invalid phase\n"),
    ("empty_reason", "00001_test_a  # [P5.7 | mutations]    \n"),
    ("duplicate", "00001_test_a  # [P5.7 | mutations] one\n00001_test_a  # [P5.7 | mutations] two\n"),
]
for idx, (label, content) in enumerate(bad_cases):
    fname = f"bad_{idx}_{label}.txt"
    with open(os.path.join(work_dir, fname), "w", encoding="utf-8") as f:
        f.write(content)
    try:
        load_scmt_allowlist(queries_dir, f"../{fname}")
        raise AssertionError(f"Expected ConfigException for {label}")
    except ConfigException:
        pass

# 7. Extended P1.23 patterns: default_temporary_table_engine, quoted arrays, standalone calls, .data/.sql/.python helpers, dedup gate
DTTE = "default_temporary_table_" + "engine"
dtte_sql = replacer._replace_merge_tree_engine_text(
    f"SET {DTTE} = '{MT}';\nCREATE TEMPORARY TABLE t3 AS t;",
    is_sql_like=True,
    is_reference=False,
)
assert f"SET {DTTE} = '{SCMT}';" in dtte_sql

arr_and_fn_sh = (
    f'declare -a ENGINES=("Memory" "{MT} order by n")\n'
    f"test_func {MT}\n"
    f"test_func Aggregating{MT}\n"
    f"echo {MT}\n"
)
arr_and_fn_out = replacer._replace_merge_tree_engine_text(arr_and_fn_sh, is_sql_like=False, is_reference=False)
assert f'"{SCMT} order by n"' in arr_and_fn_out
assert f"test_func {SCMT}" in arr_and_fn_out
assert f"test_func SharedCatalogAggregating{MT}" in arr_and_fn_out
assert f"echo {MT}" in arr_and_fn_out
arr_ref_out = replacer._replace_merge_tree_engine_text(f'"{MT} order by n"\ntest_func {MT}\n', is_sql_like=False, is_reference=True)
assert f'"{MT} order by n"' in arr_ref_out and f"test_func {MT}" in arr_ref_out

helper_data = os.path.join(work_dir, "helper_sample.data")
helper_sql = os.path.join(work_dir, "helper_sample.sql")
helper_py = os.path.join(work_dir, "helper_sample.python")
caller_sh = os.path.join(work_dir, "caller_sample.sh")
with open(helper_data, "w", encoding="utf-8") as f:
    f.write(f"CREATE TABLE d1 (k UInt64) {ENG} = {MT}() ORDER BY k;\n")
with open(helper_sql, "w", encoding="utf-8") as f:
    f.write(f"CREATE TABLE s1 (k UInt64) {ENG} = {MT} ORDER BY k;\n")
with open(helper_py, "w", encoding="utf-8") as f:
    f.write(f'q = "CREATE TABLE p1 (k UInt64) {ENG} {MT}() ORDER BY k"\n')
with open(caller_sh, "w", encoding="utf-8") as f:
    f.write(
        "#!/usr/bin/env bash\n"
        ". helper_sample.data\n"
        "cat helper_sample.sql\n"
        "python3 helper_sample.python\n"
    )

with SharedEngineReplacer(args, caller_sh, False, False, False, False) as sh_rep:
    with open(sh_rep.get_path(), "r", encoding="utf-8") as cf:
        caller_rewritten = cf.read()
    assert sh_rep.was_rewritten
    assert len(sh_rep.temp_lib_paths) == 3
    for helper_tmp in sh_rep.temp_lib_paths:
        assert os.path.basename(helper_tmp) in caller_rewritten
        with open(helper_tmp, "r", encoding="utf-8") as hf:
            assert SCMT in hf.read()
for helper_tmp in sh_rep.temp_lib_paths:
    assert not os.path.exists(helper_tmp)

plain_mt_sql = os.path.join(work_dir, "plain_mt_dedup.sql")
with open(plain_mt_sql, "w", encoding="utf-8") as f:
    f.write(f"CREATE TABLE pd1 (k UInt64) {ENG} = {MT}() ORDER BY k;\nINSERT INTO pd1 VALUES (1);\n")
assert SharedEngineReplacer.needs_scmt_dedup_disabled(args, plain_mt_sql)

for marker_name, marker_body in [
    ("rep", f"CREATE TABLE pr1 (k UInt64) {ENG} = {REP}{MT}('/p', 'r') ORDER BY k;\n"),
    ("scmt", f"CREATE TABLE ps1 (k UInt64) {ENG} = {SCMT} ORDER BY k;\n"),
    ("dedup", f"SET insert_deduplicate = 1;\nCREATE TABLE pdd (k UInt64) {ENG} = {MT}() ORDER BY k;\n"),
    ("readonly", f"SET readonly = 1;\nCREATE TABLE pro (k UInt64) {ENG} = {MT}() ORDER BY k;\n"),
    ("settings", f"CREATE TABLE pst (k UInt64) {ENG} = {MT}() ORDER BY k;\nSELECT name FROM system.settings;\n"),
]:
    mp = os.path.join(work_dir, f"no_dedup_dis_{marker_name}.sql")
    with open(mp, "w", encoding="utf-8") as f:
        f.write(marker_body)
    assert not SharedEngineReplacer.needs_scmt_dedup_disabled(args, mp), marker_name

# A tag or a comment about `Replicated` databases, `OPTIMIZE ... DEDUPLICATE`, and a name are not about insert deduplication.
for marker_name, marker_body in [
    ("tag", "-- Tags: no-replicated-database\n"),
    ("comment", "-- A `Replicated` database is not needed.\n"),
    ("optimize", "OPTIMIZE TABLE pno FINAL DEDUPLICATE;\n"),
    ("name", "DROP TABLE IF EXISTS t_deduplicate;\n"),
]:
    mp = os.path.join(work_dir, f"dedup_dis_{marker_name}.sql")
    with open(mp, "w", encoding="utf-8") as f:
        f.write(f"{marker_body}CREATE TABLE pno (k UInt64) {ENG} = {MT}() ORDER BY k;\n")
    assert SharedEngineReplacer.needs_scmt_dedup_disabled(args, mp), marker_name

print("scmt_harness_rewriter_ok")
EOF
