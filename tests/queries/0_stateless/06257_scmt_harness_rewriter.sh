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

# 2. Shell script rewriting (including --default_table_engine)
sh_in = (
    f"# comment {ENG} = {MT}\n"
    f"$CLICKHOUSE_CLIENT -q \"CREATE TABLE t (k UInt64) {ENG} = {MT}() ORDER BY k\"\n"
    f"$CLICKHOUSE_CLIENT --{DTE}='Replacing{MT}' -q \"CREATE TABLE t2 (k UInt64) ORDER BY k\"\n"
)
sh_out = replacer._replace_merge_tree_engine_text(sh_in, is_sql_like=False, is_reference=False)
assert f"# comment {ENG} = {MT}" in sh_out
assert f"{ENG} = {SCMT} ORDER BY k" in sh_out
assert f"--{DTE}='SharedCatalogReplacing{MT}'" in sh_out

# 3. Reference file rewriting: TSV SHOW CREATE `\nENGINE =` rewritten, prose and SELECT untouched
ref_in = (
    f"CREATE TABLE default.t\\n(\\n    `k` UInt64\\n)\\n{ENG} = {MT}\\nORDER BY k\\nSETTINGS index_granularity = 8192\n"
    f"SELECT 'x', {ENG} = {MT}\n"
    f"Test case 0: expected engine={MT} in description\n"
)
ref_out = replacer._replace_merge_tree_engine_text(ref_in, is_sql_like=False, is_reference=True)
assert f"\\n{ENG} = {SCMT}\\nORDER BY k" in ref_out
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

# 5. Allow-list parser validation
queries_dir = os.path.join(work_dir, "queries")
os.makedirs(queries_dir)

valid_file = os.path.join(work_dir, "valid.txt")
with open(valid_file, "w", encoding="utf-8") as f:
    f.write(
        "# Header\n\n"
        "00001_test_a  # [P2.6 | mutations] ALTER UPDATE not implemented\n"
        "00002_test_b  # [non-goal | ordinary-db] Explicit Ordinary database\n"
    )
names, entries, phases, features = load_scmt_allowlist(queries_dir, "../valid.txt")
assert names == ["00001_test_a", "00002_test_b"]
assert phases == {"P2.6": 1, "non-goal": 1}
assert features == {("P2.6", "mutations"): 1, ("non-goal", "ordinary-db"): 1}
assert entries["00001_test_a"][0] == "P2.6"

bad_cases = [
    ("malformed", "00001_test_a  # missing brackets\n"),
    ("bad_phase", "00001_test_a  # [P9.9 | foo] invalid phase\n"),
    ("empty_reason", "00001_test_a  # [P2.6 | mutations]    \n"),
    ("duplicate", "00001_test_a  # [P2.6 | mutations] one\n00001_test_a  # [P2.6 | mutations] two\n"),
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

print("scmt_harness_rewriter_ok")
EOF
