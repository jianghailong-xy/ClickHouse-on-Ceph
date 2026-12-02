#!/usr/bin/env python3
"""Generates the TLC configurations of the catalog protocol model (MC_<name>.tla, MC_<name>.cfg) and configs.tsv.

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

# Multi-step operations of part 2 (see README.md, "Operations").
OPR = lambda t, q: '[t |-> "%s", q |-> "%s"]' % (t, q)

ALL = ["TypeOK", "InvLogWellFormed", "InvNoSkippedGroup", "InvKeeperCoupled", "InvExactlyOnce", "InvNoViolation",
       "InvBlockNumbers", "InvPatchOrder", "InvRows", "InvLayout", "InvDedup", "InvR1R2",
       # part 2 (P0.3)
       "InvBlobsets", "InvNoCommitAfterAbandon", "InvNoDeleteReachable", "InvNoDeleteReadable", "InvH1", "InvT1",
       "InvNoServeTruncated", "InvOps", "InvGCSound",
       "InvLogBound"]

# name: dict(parts, clients, bugs, lost, retries, maxlog, expect, invariants, about, readers, ops, on, lim)
# expect: "pass" (no violation), or the name of the invariant TLC must report as violated.
# Part 2: readers (query nodes), ops (owner -> operation), on (actors and adversaries switched on), lim (bounds
# on registrations, session losses, queries, and orphan scans); all empty or zero in the configurations of part 1.
C = {}
LIM0 = dict(reg=0, ses=0, q=0, scan=0)

def cfg(name, parts, clients, about, bugs=(), lost=1, retries=1, maxlog=30, expect="pass", invariants=ALL,
        readers=(), ops=None, on=(), lim=None):
    C[name] = dict(parts=parts, clients=clients, bugs=list(bugs), lost=lost, retries=retries, maxlog=maxlog,
                   expect=expect, invariants=list(invariants), about=about, readers=list(readers),
                   ops=dict(ops or {}), on=list(on), lim=dict(LIM0, **(lim or {})))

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

# --- Part 2 (P0.3): GC, readers, truncation, multi-step operations. Every invariant; no violation expected. ---
cfg("gc_merge", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "m1": MERGE},
    "GC steps 1-2 and M-HORIZON-ADVANCE after a merge, a lost response: M-GC-COLLECT-PART, M-GC-DELETE, "
    "M-GC-REMOVE-BLOBSET; outcome resolution of a commit whose blobset GC deleted", on=["gc"])

cfg("gc_ingest", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "i3": INS("q1", "e"), "m1": MERGE,
                          "m2": MERGE},
    "configuration ingest with GC: collection and deletion racing two merge executors and merges of merged parts",
    lost=0, on=["gc"])
cfg("gc_drop", ["q1", "q2"], {"i1": INS("q1", "a"), "i2": INS2("q1", "b", "q2", "c"), "m1": MERGE, "d1": DROP("q1")},
    "GC after DROP PARTITION and merges: records of covered parts removed with version 0, blobsets shared by two "
    "partitions", on=["gc"])
cfg("gc_mutate", ["q1"], {"i1": INS("q1", "a"), "mu1": MUT("q1"), "m1": MERGE, "i2": INS("q1", "b")},
    "GC of a part whose MUTATE result reuses its blobset: M-GC-DELETE fails with ZNOTEMPTY while referenced (R1)",
    on=["gc"])
cfg("gc_detach", ["q1"], {"i1": INS("q1", "a"), "dt": DETACH(False), "at": ATTACH, "dd": DROPDET},
    "GC of detached, re-attached, and dropped detached parts", on=["gc"])
cfg("gc_zombie", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "GC abandons the attempts of owners it declares dead while they go on: their commits fail on the guard, zombie "
    "writers write objects after the abandonment and after the removal of the blobset, the orphan scan",
    lost=0, on=["gc", "zombie", "orphan"], lim=dict(scan=1))
cfg("gc_intent", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "lost intents applied late (K12), the self-cleanup and GC abandoning them, against the writers' own attempts",
    lost=0, on=["gc", "lostIntent", "zombie"])
cfg("reader", ["q1"], {"i1": INS("q1", "a"), "p1": DROPPART},
    "a reader registering, serving a query, updating its pin, and unregistering, against M-HORIZON-ADVANCE and the "
    "collection of a dropped part: the serving gate, registrations racing the horizon (adversaries 7, 12)",
    lost=0, on=["gc", "rdUpdate", "rdUnreg"], readers=["r1"], lim=dict(reg=2, q=1))
cfg("reader_loss", ["q1"], {"i1": INS("q1", "a"), "p1": DROPPART},
    "a reader losing its session: the server closes it before or after the client notices, a late registration of "
    "the closed session (K11), the node vanishing while the reader tails the log (adversary 9)",
    lost=0, on=["gc", "rdLoss"], readers=["r1"], lim=dict(reg=2, ses=1, q=1))
cfg("trunc", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "snapshots and truncation against a reader that registers, loses its session, and reloads: registrations "
    "racing M-TRUNCATE (adversary 13), truncation detection",
    lost=0, on=["gc", "snap", "trunc", "rdLoss"], readers=["r1"], lim=dict(reg=2, ses=1))
cfg("op_attach", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "ATTACH PARTITION FROM with a zombie owner: M-OP-PIN, M-OP-REF, M-OP-COMMIT-ATTACH, M-OP-RELEASE, "
    "M-OP-FINISH, M-GC-OP-ABANDON, M-GC-OP-CLEANUP, M-GC-RELEASED", on=["gc", "opZombie"],
    ops={"o1": OPR("attach", "q1")})
cfg("op_replace", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "m1": MERGE},
    "REPLACE PARTITION FROM racing a merge of its sources: M-OP-COMMIT-REPLACE, the fence bump, copies of removed "
    "sources", lost=0, on=["gc"], ops={"o1": OPR("replace", "q1")})
cfg("op_drop", ["q1"], {"i1": INS("q1", "a"), "p1": DROPPART},
    "ATTACH PARTITION FROM against DROP PART of its source and GC: the operation's serving gate, its pin holding "
    "the dropped source", on=["gc"], ops={"o1": OPR("attach", "q1")})
cfg("op_layout", ["q1"], {"i1": INS("q1", "a"), "al1": ALTER("conv")},
    "ATTACH PARTITION FROM against an ALTER with conversion: the layout rule and LAYOUT-CHECK of the final commit",
    on=["gc"], ops={"o1": OPR("attach", "q1")})
cfg("op_trunc", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "an operation pinned while GC publishes snapshots and truncates the log (the operation's pin in the bound)",
    on=["gc", "snap", "trunc"], ops={"o1": OPR("attach", "q1")})
cfg("op_trunc_free", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "open item of protocol specification 14: the operation's pin does not hold the log back",
    on=["gc", "snap", "trunc", "truncFree"], ops={"o1": OPR("attach", "q1")})
cfg("backup", ["q1"], {"i1": INS("q1", "a"), "d1": DROP("q1")},
    "an in-place backup, its restore, and its deletion against DROP PARTITION and GC: M-OP-BACKUP-CONVERT, "
    "M-BACKUP-ACTIVATE, M-RESTORE-ATTACH, M-BACKUP-DELETE, M-BACKUP-RELEASE, M-BACKUP-FINISH",
    on=["gc", "restore", "bkdel", "opZombie"], ops={"o1": OPR("backup", "q1")})

# --- Reachability witnesses: the situation must be reachable in the configuration it reuses. ---
def witness(name, base, invariant, about):
    b = C[base]
    cfg(name, b["parts"], b["clients"], "reachability in configuration %s: %s" % (base, about), bugs=b["bugs"],
        lost=b["lost"], retries=b["retries"], maxlog=b["maxlog"], expect=invariant, invariants=[invariant],
        readers=b["readers"], ops=b["ops"], on=b["on"], lim=b["lim"])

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

# --- Part 2 mutants: one check removed each, on the configuration it reuses; the model must find the consequence. ---
def mutant(name, base, bug, invariant, about):
    b = C[base]
    cfg(name, b["parts"], b["clients"], "mutant of configuration %s: %s" % (base, about), bugs=[bug],
        lost=b["lost"], retries=b["retries"], maxlog=b["maxlog"], expect=invariant, readers=b["readers"],
        ops=b["ops"], on=b["on"], lim=b["lim"])

mutant("mut_collect_ignores_horizon", "reader", "COLLECT_IGNORES_HORIZON", "InvNoDeleteReadable",
       "GC collects parts removed after the horizon: a query of a registered reader loses its objects")
mutant("mut_gc_delete_try_remove", "gc_mutate", "GC_DELETE_TRY_REMOVE", "InvR1R2",
       "M-GC-DELETE removes refs with TRY_REMOVE (K8): a blobset still referenced by a MUTATE result is deleted")
mutant("mut_abandon_any_version", "gc_zombie", "ABANDON_ANY_VERSION", "InvGCSound",
       "M-GC-ABANDON sets the blobset with any version: GC abandons a committed blobset, and its removal of refs "
       "meets the part's reference (ZNOTEMPTY, which the specification excludes)")
mutant("mut_orphan_check_before_list", "gc_zombie", "ORPHAN_CHECK_BEFORE_LIST", "InvGCSound",
       "the orphan scan reads the blobset nodes before it lists the objects: objects of a new blobset are candidates")
mutant("mut_horizon_ignores_readers", "reader", "HORIZON_IGNORES_READERS", "InvH1",
       "M-HORIZON-ADVANCE ignores the readers' pins")
mutant("mut_horizon_any_version", "reader", "HORIZON_ANY_VERSION", "InvH1",
       "M-HORIZON-ADVANCE sets gc_horizon with any version: a registration between its listing and its write is "
       "missed")
mutant("mut_reg_no_horizon_set", "reader", "REG_NO_HORIZON_SET", "InvH1",
       "M-READER-REGISTER without the same-value set of gc_horizon")
mutant("mut_pin_applied_only", "reader", "PIN_APPLIED_ONLY", "InvH1",
       "M-READER-REGISTER pins the applied position instead of max(applied, H)")
mutant("mut_no_serving_gate", "reader", "NO_SERVING_GATE", "InvNoDeleteReadable",
       "a reader serves before it has applied its pin")
mutant("mut_update_pin_applied", "reader", "UPDATE_PIN_APPLIED", "InvNoDeleteReadable",
       "M-READER-UPDATE pins the applied position while a query runs at an older one")
mutant("mut_reg_no_snapshot_set", "trunc", "REG_NO_SNAPSHOT_SET", "InvT1",
       "M-READER-REGISTER without the same-value set of snapshot")
mutant("mut_trunc_ignores_readers", "trunc", "TRUNC_IGNORES_READERS", "InvT1",
       "M-TRUNCATE ignores the readers' applied positions")
mutant("mut_trunc_any_version", "trunc", "TRUNC_ANY_VERSION", "InvT1",
       "M-TRUNCATE sets snapshot with any version: a registration between its listing and its write is missed")
mutant("mut_trunc_ignores_snapshot", "trunc", "TRUNC_IGNORES_SNAPSHOT", "InvT1",
       "M-TRUNCATE truncates past the published snapshot")
mutant("mut_reg_no_reload", "trunc", "REG_NO_RELOAD", "InvT1",
       "M-READER-REGISTER keeps a state the truncation has passed instead of loading the snapshot")
mutant("mut_horizon_ignores_ops", "op_attach", "HORIZON_IGNORES_OPS", "InvH1",
       "M-HORIZON-ADVANCE ignores the pins of operations")
mutant("mut_op_pin_no_horizon_set", "op_attach", "OP_PIN_NO_HORIZON_SET", "InvH1",
       "M-OP-PIN without the same-value set of gc_horizon")
mutant("mut_op_pin_no_snapshot_set", "op_trunc", "OP_PIN_NO_SNAPSHOT_SET", "InvT1",
       "M-OP-PIN without the same-value set of snapshot")
mutant("mut_op_pin_applied_only", "op_drop", "OP_PIN_APPLIED_ONLY", "InvH1",
       "M-OP-PIN pins the owner's applied position instead of max(applied, H)")
mutant("mut_op_no_gate", "op_drop", "OP_NO_GATE", "InvNoDeleteReadable",
       "an operation takes its sources before it has applied its pin: it takes a dropped part whose blobset GC has "
       "deleted")
mutant("mut_op_ref_no_check", "op_attach", "OP_REF_NO_CHECK", "InvOps",
       "M-OP-REF without the check of the operation record")
mutant("mut_op_commit_any_version", "op_attach", "OP_COMMIT_ANY_VERSION", "InvOps",
       "the final commit sets the operation record with any version: a zombie owner commits after GC abandoned it")
mutant("mut_op_no_layout_check", "op_layout", "OP_NO_LAYOUT_CHECK", "InvLayout",
       "the final commit of ATTACH PARTITION FROM without LAYOUT-CHECK")
mutant("mut_op_convert_no_check", "backup", "OP_CONVERT_NO_CHECK", "InvOps",
       "M-OP-BACKUP-CONVERT without the check of the operation record")
mutant("mut_op_activate_any_version", "backup", "OP_ACTIVATE_ANY_VERSION", "InvOps",
       "M-BACKUP-ACTIVATE sets the operation record with any version: a zombie owner activates after GC abandoned it")
mutant("mut_restore_any_version", "backup", "RESTORE_ANY_VERSION", "InvOps",
       "M-RESTORE-ATTACH sets the restore record with any version: a zombie restore commits after GC abandoned it")
mutant("mut_restore_no_backup_check", "backup", "RESTORE_NO_BACKUP_CHECK", "InvOps",
       "M-RESTORE-ATTACH without the check of the backup")

# --- Part 2 reachability witnesses. ---
witness("w_deleted", "gc_merge", "WitDeleted", "GC deletes the objects of a merged part's blobset")
witness("w_resolved_gone", "gc_merge", "WitResolvedGone",
        "a lost response is resolved after GC removed the committing blobset")
witness("w_gc_abandoned", "gc_zombie", "WitGCAbandoned", "GC abandons a writing attempt whose owner goes on")
witness("w_zombie_wrote", "gc_zombie", "WitZombieWrote", "a zombie writer writes objects after the abandonment")
witness("w_orphan_deleted", "gc_zombie", "WitOrphanDeleted", "the orphan scan deletes a zombie's objects")
witness("w_self_clean", "gc_intent", "WitSelfClean", "the self-cleanup abandons a lost intent")
witness("w_hz_race", "reader", "WitHzRace", "M-HORIZON-ADVANCE fails on a registration between listing and write")
witness("w_reg_failed", "reader", "WitRegFailed", "a registration fails on a same-value set and is retried")
witness("w_gated", "reader", "WitGated", "a reader registered below the horizon passes its serving gate")
witness("w_query_held", "reader", "WitQueryHeld", "a query reads a part that GC knows to be removed")
witness("w_stale_node", "reader_loss", "WitStaleNode", "a late registration creates a node of a closed session")
witness("w_vanished", "reader_loss", "WitVanished", "a reader whose node vanished still serves")
witness("w_truncated", "trunc", "WitTruncated", "log entries are deleted")
witness("w_tr_race", "trunc", "WitTrRace", "M-TRUNCATE fails on a registration between listing and write")
witness("w_reload", "trunc", "WitReload", "a reader finds the log truncated past it and loads the snapshot")
witness("w_op_applied", "op_attach", "WitOpApplied", "ATTACH PARTITION FROM commits")
witness("w_op_zombie", "op_attach", "WitOpZombie", "GC abandons an operation whose owner goes on and stops")
witness("w_op_cleanup", "op_attach", "WitOpCleanup", "GC removes the references of an abandoned operation")
witness("w_released", "op_attach", "WitReleased", "a released record is removed by M-GC-RELEASED")
witness("w_op_source_gone", "op_replace", "WitOpSourceGone",
        "REPLACE PARTITION FROM commits copies of sources merged away after they were taken")
witness("w_op_retried", "op_layout", "WitOpRetried", "a final commit fails LAYOUT-CHECK and is retried")
witness("w_op_reload", "op_trunc", "WitOpReload", "an operation's applier finds its next entry deleted and reloads")
witness("w_trunc_past_op", "op_trunc_free", "WitTruncPastOp", "truncation passes the pin of a running operation")
witness("w_restored", "backup", "WitRestored", "a backup is restored")
witness("w_restore_failed", "backup", "WitRestoreFailed", "a restore fails on the backup check")
witness("w_backup_released", "backup", "WitBackupReleased", "a backup's references are released")

MC = '''---- MODULE MC_{name} ----
\\* Configuration "{name}" of the catalog protocol model, generated by gen_configs.py: {about}.
EXTENDS SCMT
MCPartitions == {{{parts}}}
MCClients == {{{clients}}}
MCW == [c \\in MCClients |->
{cases}]
MCBugs == {{{bugs}}}
MCReaders == {{{readers}}}
MCOps == {{{ops}}}
MCOW == [o \\in MCOps |->
{opcases}]
MCOn == {{{on}}}
MCLim == [reg |-> {reg}, ses |-> {ses}, q |-> {q}, scan |-> {scan}]
====
'''

CFG = '''\\* Configuration "{name}", generated by gen_configs.py.  Expected result: {expect}.
CONSTANTS
  Partitions <- MCPartitions
  Clients <- MCClients
  W <- MCW
  Bugs <- MCBugs
  Readers <- MCReaders
  Ops <- MCOps
  OW <- MCOW
  On <- MCOn
  Lim <- MCLim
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
        onames = list(c["ops"])
        opcases = ("\n".join('%so = "%s" -> %s' % ("    CASE " if i == 0 else "      [] ", n, c["ops"][n])
                              for i, n in enumerate(onames))
                   if onames else '    [t |-> "none", q |-> "none"]')
        with open(os.path.join(HERE, "MC_%s.tla" % name), "w") as f:
            f.write(MC.format(name=name, about=c["about"], parts=", ".join(map(q, c["parts"])),
                              clients=", ".join(map(q, names)), cases=cases, bugs=", ".join(map(q, c["bugs"])),
                              readers=", ".join(map(q, c["readers"])), ops=", ".join(map(q, onames)),
                              opcases=opcases, on=", ".join(map(q, c["on"])), **c["lim"]))
        with open(os.path.join(HERE, "MC_%s.cfg" % name), "w") as f:
            f.write(CFG.format(name=name, expect=c["expect"], lost=c["lost"], retries=c["retries"], maxlog=c["maxlog"],
                               invariants="\n".join("  " + i for i in c["invariants"])))
        tsv.append("%s\t%s\t%s" % (name, c["expect"], c["about"]))
    with open(os.path.join(HERE, "configs.tsv"), "w") as f:
        f.write("\n".join(tsv) + "\n")

if __name__ == "__main__":
    main()
