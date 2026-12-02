#!/usr/bin/env python3
"""Generates the TLC configurations of the P0.2 model (MC_<name>.tla, MC_<name>.cfg) and configs.tsv.

The table below is the single source of the configurations; README.md describes them. Run it after editing the table;
the generated files are committed, so run.sh needs only Java.
"""
import os

HERE = os.path.dirname(os.path.abspath(__file__))

# Requests (see README.md, "Requests").
INS = lambda q, *subs: '[t |-> "insert", parts |-> << [q |-> "%s", subs |-> {%s}] >>]' % (q, ", ".join('"%s"' % s for s in subs))
INS2 = lambda q1, s1, q2, s2: ('[t |-> "insert", parts |-> << [q |-> "%s", subs |-> {"%s"}], [q |-> "%s", subs |-> {"%s"}] >>]'
                               % (q1, s1, q2, s2))
MERGE = '[t |-> "merge"]'
DROP = lambda *qs: '[t |-> "dropRange", Q |-> {%s}, tw |-> FALSE]' % ", ".join('"%s"' % q for q in qs)
TRUNCATE = '[t |-> "dropRange", Q |-> {}, tw |-> TRUE]'
DROPPART = '[t |-> "dropPart"]'
DETACH = lambda whole: '[t |-> "detach", whole |-> %s]' % ("TRUE" if whole else "FALSE")
DROPDET = '[t |-> "dropDetached"]'
ATTACH = '[t |-> "attach"]'
MUT = lambda *qs: '[t |-> "mutation", F |-> {%s}]' % ", ".join('"%s"' % q for q in qs)
KILL = '[t |-> "kill"]'
ALTER = lambda kind: '[t |-> "alter", kind |-> "%s"]' % kind
UPD = lambda *qs: '[t |-> "update", Q |-> {%s}]' % ", ".join('"%s"' % q for q in qs)

ALL = ["TypeOK", "InvLogWellFormed", "InvNoSkippedGroup", "InvKeeperCoupled", "InvExactlyOnce", "InvNoViolation",
       "InvBlockNumbers", "InvPatchOrder", "InvRows", "InvLayout", "InvDedup", "InvR1R2", "InvLogBound"]

# name: dict(parts, clients, bugs, lost, retries, maxlog, expect, invariants, about)
# expect: "pass" (no violation), or the name of the invariant TLC must report as violated.
C = {}

def cfg(name, parts, clients, about, bugs=(), lost=1, retries=1, maxlog=30, expect="pass", invariants=ALL):
    C[name] = dict(parts=parts, clients=clients, bugs=list(bugs), lost=lost, retries=retries, maxlog=maxlog,
                   expect=expect, invariants=list(invariants), about=about)

# --- The protocol: every invariant, no violation expected. ---
cfg("ingest", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "i3": INS("q1", "e"), "m1": MERGE, "m2": MERGE},
    "three inserts and two concurrent merge executors in one partition, two lost responses: block numbers 2 * seq, "
    "consumption with version 0, exactly-once commits", lost=2)
cfg("drop", ["q1", "q2"], {"i1": INS("q1", "a"), "i2": INS2("q1", "b", "q2", "c"), "m1": MERGE, "m2": MERGE,
                           "d1": DROP("q1"), "p1": DROPPART},
    "a two-partition insert block, two merge executors, DROP PARTITION, DROP PART, two lost responses: range fences "
    "from the applied state", lost=2, retries=2)
cfg("truncate", ["q1", "q2"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "i3": INS("q2", "c"), "m1": MERGE,
                               "t1": TRUNCATE, "d1": DROP("q2")},
    "TRUNCATE (table_fence) and DROP PARTITION against merges and inserts in two partitions, two lost responses",
    lost=2)
cfg("mutation", ["q1", "q2"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "i3": INS("q2", "c"), "mu1": MUT("q1"),
                               "m1": MERGE, "m2": MERGE},
    "a mutation of one partition, merges and MUTATE results, two lost responses: mutation versions 2 * s, the merge "
    "predicate, data versions", lost=2, retries=2)
cfg("alter", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "al1": ALTER("conv"), "al2": ALTER("meta"),
                      "mu1": MUT("q1"), "m1": MERGE},
    "a layout-changing ALTER with conversion and a metadata-only ALTER against inserts, a mutation and merges: "
    "layout_version, mutation_fence, the metadata check of M-MUTATION")
cfg("kill", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "mu1": MUT("q1"), "k1": KILL, "m1": MERGE,
                     "m2": MERGE},
    "KILL MUTATION racing MUTATE results and merges, two lost responses", lost=2)
cfg("patch", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "u1": UPD("q1"), "mu1": MUT("q1"), "m1": MERGE,
                      "p1": DROPPART},
    "a lightweight update against a mutation between P and Q, inserts, merges applying patches, the removal of "
    "obsolete patch parts: patch fences, mutation_fence, 2P + 1", retries=2)
cfg("updates", ["q1", "q2"], {"i1": INS2("q1", "a", "q2", "c"), "i2": INS("q1", "b"), "u1": UPD("q1"),
                              "u2": UPD("q1", "q2"), "m1": MERGE, "d1": DROP("q2")},
    "two lightweight updates racing on a partition, a range drop of a touched partition, two lost responses: patch "
    "fence lifecycle, patch versions increasing in commit order", lost=2, retries=2)
cfg("detach", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "u1": UPD("q1"), "dt": DETACH(False),
                       "dw": DETACH(True), "at": ATTACH},
    "DETACH PART and DETACH PARTITION / ATTACH against a lightweight update: I-PATCH, the patch fence bump of DETACH")
cfg("detached", ["q1"], {"i1": INS("q1", "a"), "dt": DETACH(False), "at": ATTACH, "dd": DROPDET, "m1": MERGE,
                         "i2": INS("q1", "b")},
    "ATTACH racing DROP DETACHED, merges of re-attached parts, two lost responses", lost=2)
cfg("layout", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "dt": DETACH(False), "al1": ALTER("conv"),
                       "at": ATTACH, "m1": MERGE},
    "ATTACH of a part detached before a conversion, merges and MUTATE across a conversion, two lost responses: the "
    "attach layout rule, I-LAYOUT", lost=2)
cfg("mixed", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "m1": MERGE, "mu1": MUT("q1"), "u1": UPD("q1"),
                      "d1": DROP("q1")},
    "inserts, a merge executor, a mutation, a lightweight update, and DROP PARTITION in one partition", retries=2)
cfg("dedup", ["q1"], {"x": INS("q1", "a", "b"), "y": INS("q1", "a"), "z": INS("q1", "b"), "d": DROP("q1")},
    "an asynchronous insert whose sub-inserts are duplicated by two other inserts, DROP PARTITION and "
    "M-DEDUP-CLEAR, two lost responses", lost=2)

# --- Regression scenarios of review round 1 (protocol specification 15): the pre-fix form must be rejected. ---
cfg("f1", ["q1"], {"mu1": MUT("q1"), "al1": ALTER("meta")},
    "F1 pre-fix: M-MUTATION of draft 1 checks the metadata before its guard; a re-issue commits it twice",
    bugs=["F1"], expect="InvExactlyOnce")
cfg("f2", ["q1"], {"x": INS("q1", "a", "b"), "y": INS("q1", "a"), "d": DROP("q1")},
    "F2 pre-fix: the deduplicated async insert is rewritten into a new blobset, the old one stays writing; its lost "
    "multi applies after DROP PARTITION", bugs=["F2"], expect="InvExactlyOnce")
cfg("f3", ["q1"], {"i1": INS("q1", "a"), "u1": UPD("q1"), "dt": DETACH(False), "at": ATTACH},
    "F3 pre-fix: M-DETACH of draft 1 neither validates unapplied patches nor bumps the patch fence; an update is lost",
    bugs=["F3"], lost=0, expect="InvRows")

# --- Mutants: one check removed each; the model must find the consequence (non-vacuity). ---
cfg("mut_no_fence_check", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "m1": MERGE, "d1": DROP("q1")},
    "merges without FENCE-CHECK resurrect a dropped partition", bugs=["NO_FENCE_CHECK"], lost=0,
    expect="InvNoSkippedGroup")
cfg("mut_fence_from_keeper", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "m1": MERGE, "d1": DROP("q1")},
    "a merge planned on a lagging basis reads the fence version from Keeper (forbidden by I-BASIS)",
    bugs=["FENCE_FROM_KEEPER"], lost=0, expect="InvNoSkippedGroup")
cfg("mut_merge_any_version", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "m1": MERGE, "dt": DETACH(False)},
    "merges remove source records with any version: a detached part is consumed", bugs=["MERGE_ANY_VERSION"], lost=0,
    expect="InvNoSkippedGroup")
cfg("mut_no_layout_check", ["q1"], {"i1": INS("q1", "a"), "al1": ALTER("conv")},
    "inserts without LAYOUT-CHECK: a part written under the old layout misses the conversion",
    bugs=["NO_LAYOUT_CHECK"], lost=0, expect="InvLayout")
cfg("mut_no_mfence_check", ["q1"], {"i1": INS("q1", "a"), "u1": UPD("q1"), "mu1": MUT("q1"), "m1": MERGE},
    "lightweight updates without the mutation_fence check: an update is lost behind a MUTATE result",
    bugs=["NO_MFENCE_CHECK"], lost=0, expect="InvRows")
cfg("mut_no_merge_predicate", ["q1"], {"i1": INS("q1", "a"), "mu1": MUT("q1"), "i2": INS("q1", "b"), "m1": MERGE},
    "merges across a pending mutation version apply it to rows inserted after it",
    bugs=["NO_MERGE_PREDICATE"], lost=0, expect="InvRows")
cfg("mut_dedup_clear_all", ["q1"], {"y": INS("q1", "a"), "x": INS("q1", "a"), "d": DROP("q1")},
    "M-DEDUP-CLEAR also removes hashes created after the drop's header: the same block is inserted twice",
    bugs=["DEDUP_CLEAR_ALL"], lost=0, expect="InvDedup")
cfg("mut_no_attach_layout_rule", ["q1"], {"i1": INS("q1", "a"), "dt": DETACH(False), "al1": ALTER("conv"),
                                           "at": ATTACH},
    "ATTACH of a part detached before a conversion is not refused", bugs=["NO_ATTACH_LAYOUT_RULE"], lost=0,
    expect="InvLayout")

# --- Reachability witnesses: the situation must be reachable in the configuration it reuses. ---
def witness(name, base, invariant, about):
    b = C[base]
    cfg(name, b["parts"], b["clients"], "reachability in configuration %s: %s" % (base, about), bugs=b["bugs"],
        lost=b["lost"], retries=b["retries"], maxlog=b["maxlog"], expect=invariant, invariants=[invariant])

witness("w_merge_race", "ingest", "WitMergeRace", "two merges race for a part")
witness("w_merge_fenced", "drop", "WitMergeFenced", "a merge planned before DROP PARTITION fails its fence check")
witness("w_lost_applied", "drop", "WitLostApplied", "a commit with a lost response is resolved as applied")
witness("w_lost_not_applied", "drop", "WitLostNotApplied", "a commit with a lost response is resolved as not applied")
witness("w_truncate_fenced", "truncate", "WitMergeFenced", "a merge planned before TRUNCATE fails its fence check")
witness("w_mutate", "mutation", "WitMutateCommitted", "a MUTATE result is committed")
witness("w_insert_layout", "alter", "WitInsertLayoutConflict", "an insert fails LAYOUT-CHECK after the ALTER")
witness("w_killed_mutated", "kill", "WitKilledButMutated", "a MUTATE result of a killed mutation stays")
witness("w_update_recomputed", "patch", "WitUpdateRecomputed", "a lightweight update is recomputed at a new P")
witness("w_patch_materialized", "patch", "WitPatchMaterialized", "a merge or MUTATE materializes a patch")
witness("w_obsolete_patch", "patch", "WitObsoletePatchDropped", "an obsolete patch part is dropped")
witness("w_updates_recomputed", "updates", "WitUpdateRecomputed", "racing lightweight updates are recomputed")
witness("w_detach_refused", "detach", "WitDetachRefused", "DETACH is refused while a patch is unapplied")
witness("w_detach_retried", "detach", "WitDetachRetried", "DETACH fails the patch fence and is retried")
witness("w_attach_applied", "detached", "WitAttachApplied", "a detached part is attached again")
witness("w_attach_refused", "layout", "WitAttachRefused", "ATTACH is refused below the last conversion layout")
witness("w_dedup_rewrite", "dedup", "WitDedupRewrite", "an insert filters duplicated sub-inserts and commits the rest")
witness("w_dedup_lost", "dedup", "WitLostApplied", "a deduplicating insert with lost responses is resolved")

MC = '''---- MODULE MC_{name} ----
\\* Configuration "{name}" of the P0.2 model, generated by gen_configs.py: {about}.
EXTENDS SCMT
MCPartitions == {{{parts}}}
MCClients == {{{clients}}}
MCW == [c \\in MCClients |->
{cases}]
MCBugs == {{{bugs}}}
====
'''

CFG = '''\\* Configuration "{name}", generated by gen_configs.py.  Expected result: {expect}.
CONSTANTS
  Partitions <- MCPartitions
  Clients <- MCClients
  W <- MCW
  Bugs <- MCBugs
  MaxLost = {lost}
  MaxRetries = {retries}
  MaxLog = {maxlog}
INIT Init
NEXT Next
CONSTRAINT StateConstraint
INVARIANTS
{invariants}
'''

def q(x):
    return '"%s"' % x

def main():
    tsv = ["name\texpect\tabout"]
    for name, c in C.items():
        names = list(c["clients"])
        cases = "\n".join('%sc = "%s" -> %s' % ("    CASE " if i == 0 else "      [] ", n, c["clients"][n])
                          for i, n in enumerate(names))
        with open(os.path.join(HERE, "MC_%s.tla" % name), "w") as f:
            f.write(MC.format(name=name, about=c["about"], parts=", ".join(map(q, c["parts"])),
                              clients=", ".join(map(q, names)), cases=cases, bugs=", ".join(map(q, c["bugs"]))))
        with open(os.path.join(HERE, "MC_%s.cfg" % name), "w") as f:
            f.write(CFG.format(name=name, expect=c["expect"], lost=c["lost"], retries=c["retries"], maxlog=c["maxlog"],
                               invariants="\n".join("  " + i for i in c["invariants"])))
        tsv.append("%s\t%s\t%s" % (name, c["expect"], c["about"]))
    with open(os.path.join(HERE, "configs.tsv"), "w") as f:
        f.write("\n".join(tsv) + "\n")

if __name__ == "__main__":
    main()
