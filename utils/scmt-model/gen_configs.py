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

# Multi-step operations of part 2 (see README.md, "Operations"); part 3: source and target tables, copies.
def OPR(t, q, src=None, tgt=None):
    return '[t |-> "%s", q |-> "%s"%s%s]' % (t, q, ', src |-> "%s"' % src if src else "",
                                            ', tgt |-> "%s"' % tgt if tgt else "")

# Part 3 requests (see README.md, "Part 3"): a table other than t1, the P1 interim path of the scheduler leader
# ("by"), workers of the merge service, M-BOOTSTRAP, the table lifecycle with database log entries ("e") executed in
# order on a node ("after"), M-BUCKET-MAP.
INST = lambda tb, q, *subs: INS(q, *subs)[:-1] + ', tb |-> "%s"]' % tb
MERGE_S = '[t |-> "merge", by |-> "sched"]'
DROPPART_S = '[t |-> "dropPart", by |-> "sched"]'
WORKER = '[t |-> "worker"]'
# P2.9: the local executor (merges_executor = 'local'): a worker that commits in the scheduler's role.
WORKER_S = '[t |-> "worker", by |-> "sched"]'
# A request that starts once client c is done.
AFTER = lambda c, request: request[:-1] + ', after |-> "%s"]' % c
BOOT = '[t |-> "boot"]'
CREATE = lambda tb: '[t |-> "create", tb |-> "%s"]' % tb
REBAL = '[t |-> "rebalance"]'
# db: the request that removes the last replica of the Replicated database "owner".
def TATTACH(tb, owner, after=None, db=None, **fields):
    return '[t |-> "tattach", tb |-> "%s", owner |-> "%s"%s%s%s]' % (
        tb, owner, ', after |-> "%s"' % after if after else "", ', db |-> "%s"' % db if db else "",
        "".join(', %s |-> "%s"' % f for f in fields.items()))
DBREMOVE = lambda tb: '[t |-> "dbremove", tb |-> "%s"]' % tb
# The cleanup of the catalog after request db removed the database; it has no DDL entry, which is older than any.
def DBCLEAN(tb, db, owner="db", listed=False):
    return '[t |-> "tdrop", tb |-> "%s", e |-> 0, owner |-> "%s", after |-> "%s", db |-> "%s"%s]' % (
        tb, owner, db, db, ", list |-> TRUE" if listed else "")
# A step in the Keeper of the database that request db removes: "rec", "commit", "detach", "drop", "giveup" (see DbStep).
def DB(step, tb, db, **fields):
    return '[t |-> "db%s", tb |-> "%s", db |-> "%s"%s]' % (
        step, tb, db, "".join(', %s |-> "%s"' % f for f in fields.items()))
# Moves the attachment of database "owner" to database "to".
def TMOVE(tb, owner, to, after=None):
    return '[t |-> "tmove", tb |-> "%s", owner |-> "%s", to |-> "%s"%s]' % (
        tb, owner, to, ', after |-> "%s"' % after if after else "")
def TDROP(tb, e, after=None, owner="db"):
    return '[t |-> "tdrop", tb |-> "%s", e |-> %d, owner |-> "%s"%s]' % (
        tb, e, owner, ', after |-> "%s"' % after if after else "")
def TUNDROP(tb, e, after=None):
    return '[t |-> "tundrop", tb |-> "%s", e |-> %d%s]' % (tb, e, ', after |-> "%s"' % after if after else "")

ALL = ["TypeOK", "InvLogWellFormed", "InvNoSkippedGroup", "InvKeeperCoupled", "InvExactlyOnce", "InvNoViolation",
       "InvBlockNumbers", "InvPatchOrder", "InvPatchSpan", "InvRows", "InvLayout", "InvDedup", "InvR1R2",
       # part 2 (P0.3)
       "InvBlobsets", "InvNoCommitAfterAbandon", "InvNoDeleteReachable", "InvNoDeleteReadable", "InvH1", "InvT1",
       "InvNoServeTruncated", "InvOps", "InvGCSound",
       # part 3 (P0.4)
       "InvLeaderTerms", "InvRestoreSafe", "InvLostOnlyAfterRestore", "InvLifecycle", "InvAttachments", "InvBucketMap", "InvBoot", "InvAssign",
       "InvLogBound"]
# After a Keeper restore the restored history has lost commits by definition: a committer's "applied", an operation's
# commit, GC's own applied positions and horizon, and its record of collected parts can be newer than Keeper's state.
RESTORE_EXCLUDED = ["InvExactlyOnce", "InvOps", "InvH1", "InvKeeperCoupled", "InvGCSound"]
RESTORE = [i for i in ALL if i not in RESTORE_EXCLUDED]
# With "zombie", a committer can learn from the lost history that GC abandoned its blobset, and then read it as writing
# in the restored Keeper: it reports a violation to its user (an exception), and writes nothing.
RESTORE_ZOMBIE = [i for i in RESTORE if i != "InvNoViolation"]
# With commit records ("rec"), a commit that nobody was told about can be lost by a restore to a point where its blobset was
# writing: InvAckedKept states what is kept, the acknowledged data.
RESTORE_RECORD = ["InvAckedKept"] + [i for i in RESTORE_ZOMBIE if i != "InvRestoreSafe"] + ["InvLostCommitOnlyAfterRestore"]

# MOVE PARTITION TO TABLE.
MOVED = ["InvMoveOnce", "InvMoveRows"] + ALL

# name: dict(parts, clients, bugs, lost, retries, maxlog, expect, invariants, about, readers, ops, on, lim)
# expect: "pass" (no violation), or the name of the invariant TLC must report as violated.
# Part 2: readers (query nodes), ops (owner -> operation), on (actors and adversaries switched on), lim (bounds
# on registrations, session losses, queries, and orphan scans); all empty or zero in the configurations of part 1.
# Part 3: tables, GC-eligible and scheduler-eligible processes, further bounds (rounds, candidate creates and session
# losses per leader process, assignments, heartbeats, restarts), and a temporal property instead of invariants.
C = {}
LIM0 = dict(reg=0, ses=0, q=0, scan=0, gr=0, cand=0, lses=0, asg=0, hb=0, rst=0)

def cfg(name, parts, clients, about, bugs=(), lost=1, retries=1, maxlog=30, expect="pass", invariants=ALL,
        readers=(), ops=None, on=(), lim=None, tables=("t1",), gcs=("g1",), scheds=(), prop=None):
    C[name] = dict(parts=parts, clients=clients, bugs=list(bugs), lost=lost, retries=retries, maxlog=maxlog,
                   expect=expect, invariants=list(invariants), about=about, readers=list(readers),
                   ops=dict(ops or {}), on=list(on), lim=dict(LIM0, **(lim or {})), tables=list(tables),
                   gcs=list(gcs), scheds=list(scheds), prop=prop)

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
cfg("detach_dedup", ["q1"], {"x": INS("q1", "a"), "i": INS("q1", "b"), "y": INS("q1", "a"), "m1": MERGE,
                             "dw": DETACH(True), "at": ATTACH},
    "DETACH PARTITION and its M-DEDUP-CLEAR against repeated inserts and a merge that consumes the parts it chose, a lost "
    "response", lost=1, retries=2)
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
cfg("mut_detach_dedup_header", ["q1"], {"x": INS("q1", "a"), "i": INS("q1", "b"), "y": INS("q1", "a"), "dw": DETACH(True)},
    "M-DEDUP-CLEAR of DETACH PARTITION removes every hash created before the header: an insert between the basis and "
    "the header stays active, and its retry is inserted twice", bugs=["DETACH_CLEARS_TO_HEADER"], lost=0, expect="InvDedup")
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
cfg("op_attach_blobset", ["q1"], {"i1": INS("q1", "a"), "p1": DROPPART},
    "ATTACH PARTITION FROM against DROP PART of its source and GC, which also abandons the new blobset b' of the "
    "operation while the owner goes on: COMMIT-BLOBSET of the final commit, and the references of a new part to b' "
    "and to the blobsets of its source", on=["gc", "opZombie", "zombie"], ops={"o1": OPR("attach", "q1")})
cfg("op_replace", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "m1": MERGE},
    "REPLACE PARTITION FROM racing a merge of its sources: M-OP-COMMIT-REPLACE, the fence bump, copies of removed "
    "sources", lost=0, on=["gc"], ops={"o1": OPR("replace", "q1")})
cfg("op_drop", ["q1"], {"i1": INS("q1", "a"), "p1": DROPPART},
    "ATTACH PARTITION FROM against DROP PART of its source and GC: the operation's serving gate, its pin holding "
    "the dropped source", on=["gc"], ops={"o1": OPR("attach", "q1")})
cfg("op_layout", ["q1"], {"i1": INS("q1", "a"), "al1": ALTER("conv")},
    "ATTACH PARTITION FROM against an ALTER with conversion: the layout rule and LAYOUT-CHECK of the final commit",
    on=["gc"], ops={"o1": OPR("attach", "q1")})
cfg("op_fence", ["q1"], {"i1": INS("q1", "a"), "d1": DROP("q1")},
    "REPLACE PARTITION FROM against DROP PARTITION: FENCE-BUMP of the final commit fails and is retried on a new basis",
    on=["gc"], ops={"o1": OPR("replace", "q1")})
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
        readers=b["readers"], ops=b["ops"], on=b["on"], lim=b["lim"], tables=b["tables"], gcs=b["gcs"],
        scheds=b["scheds"])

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
witness("w_detach_rechosen", "detach_dedup", "WitDetachRechosen",
        "DETACH PARTITION detaches the result of a merge that consumed the parts of its first basis")
witness("w_attach_applied", "detached", "WitAttachApplied", "a detached part is attached again")
witness("w_attach_refused", "layout", "WitAttachRefused", "ATTACH is refused below the last conversion layout")
witness("w_dedup_rewrite", "dedup", "WitDedupRewrite", "an insert filters duplicated sub-inserts and commits the rest")
witness("w_dedup_lost", "dedup", "WitLostApplied", "a deduplicating insert with lost responses is resolved")

# --- Part 2 mutants: one check removed each, on the configuration it reuses; the model must find the consequence. ---
def mutant(name, base, bug, invariant, about):
    b = C[base]
    cfg(name, b["parts"], b["clients"], "mutant of configuration %s: %s" % (base, about), bugs=[bug],
        lost=b["lost"], retries=b["retries"], maxlog=b["maxlog"], expect=invariant, readers=b["readers"],
        ops=b["ops"], on=b["on"], lim=b["lim"], tables=b["tables"], gcs=b["gcs"], scheds=b["scheds"],
        **({} if b["invariants"] == ALL else dict(invariants=b["invariants"])))

mutant("mut_collect_ignores_horizon", "reader", "COLLECT_IGNORES_HORIZON", "InvNoDeleteReadable",
       "GC collects parts removed after the horizon: a query of a registered reader loses its objects")
mutant("mut_gc_delete_try_remove", "gc_mutate", "GC_DELETE_TRY_REMOVE", "InvR1R2",
       "M-GC-DELETE removes refs with TRY_REMOVE (K8): a blobset still referenced by a MUTATE result is deleted")
mutant("mut_abandon_any_version", "gc_zombie", "ABANDON_ANY_VERSION", "InvGCSound",
       "M-GC-ABANDON sets the blobset with any version: GC abandons a committed blobset, and its removal of refs "
       "meets the part's reference (ZNOTEMPTY, which the specification excludes)")
mutant("mut_orphan_check_before_list", "gc_zombie", "ORPHAN_CHECK_BEFORE_LIST", "InvLostOnlyAfterRestore",
       "the orphan scan reads the blobset nodes before it lists the objects: a new blobset looks like one that Keeper "
       "forgot")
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
mutant("mut_op_commit_no_source_refs", "op_attach_blobset", "OP_COMMIT_NO_SOURCE_REFS", "InvR1R2",
       "the final commit references only b', not the blobsets of the source parts, to which the new manifests refer")
mutant("mut_op_commit_no_blobset", "op_attach_blobset", "OP_COMMIT_NO_BLOBSET", "InvR1R2",
       "the final commit without COMMIT-BLOBSET(b'): GC abandons and deletes the blobset that has the new manifests")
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
witness("w_op_retried", "op_fence", "WitOpRetried", "a final commit fails FENCE-BUMP and is retried")
witness("w_op_reload", "op_trunc", "WitOpReload", "an operation's applier finds its next entry deleted and reloads")
witness("w_trunc_past_op", "op_trunc_free", "WitTruncPastOp", "truncation passes the pin of a running operation")
witness("w_restored", "backup", "WitRestored", "a backup is restored")
witness("w_restore_failed", "backup", "WitRestoreFailed", "a restore fails on the backup check")
witness("w_backup_released", "backup", "WitBackupReleased", "a backup's references are released")

# --- Part 3 (P0.4): leaders and their fences, assignments, the node registry, Keeper restores, several tables. Every
# invariant (RESTORE: those that a restore does not void, see above); expected result as stated. ---
cfg("gc_failover", ["q1"], {"i1": INS("q1", "a"), "p1": DROPPART},
    "two GC-eligible processes with leader elections, GC rounds, and session losses: a zombie GC leader (adversary "
    "14) goes on with its round (collecting, deleting, advancing the horizon) while a newer leader runs its own, a "
    "late candidate create of a closed session (K11) exists meanwhile; GC-FENCE, M-GC-GENERATION, M-GC-CLOCK, "
    "M-LEADER-CANDIDATE and its resolution",
    on=["gc", "elect", "rounds", "leadLoss"], gcs=["g1", "g2"], lim=dict(gr=1, cand=2, lses=1))
cfg("sched_interim", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "m1": MERGE_S},
    "the P1 interim path: a merge committed by the scheduler leader with SCHED-FENCE, two scheduler-eligible "
    "processes with session losses, a zombie scheduler leader and its late candidate create (K11), a lost response "
    "resolved after the re-issue failed on SCHED-FENCE (3.6, step 2: by the committing blobset)",
    on=["leadLoss"], scheds=["s1", "s2"], lim=dict(cand=2, lses=1))
cfg("sched_drop", ["q1", "q2"], {"i1": INS2("q1", "a", "q2", "b"), "p1": DROPPART_S, "p2": DROPPART_S},
    "the P1 interim path: two DROP PARTs committed by scheduler leaders with SCHED-FENCE (two role multis, so that "
    "a zombie leader's one can apply after a newer leader's), one scheduler-eligible process with a session loss, "
    "which makes it a zombie leader and then the newer leader in its next session, its late candidate create (K11), "
    "a lost response resolved after the re-issue failed on SCHED-FENCE (3.6, step 2: by the log)",
    on=["leadLoss"], scheds=["s1"], lim=dict(cand=2, lses=1))
cfg("assign", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "w1": WORKER, "w2": WORKER},
    "merge assignments: the scheduler leader assigns the same merge twice (as a lagging or zombie scheduler would), "
    "two workers claim (M-CLAIM, lost responses resolved by 3.7), commit (M-MERGE removing the assignment), lose the "
    "race for the sources, give up (M-RELEASE); the scheduler reassigns an owner it declares dead (M-REASSIGN) and "
    "cancels assignments whose sources are gone (M-CANCEL)",
    on=["zombie", "wkFail"], scheds=["s1"], lim=dict(cand=1, asg=2))
cfg("node", ["q1"], {"i1": INS("q1", "a")},
    "the node registry: heartbeats whose responses are lost and that apply late (K12), a restart of the process "
    "during an attempt (adversary 6: M-NODE-START with a new incarnation, the user retries the INSERT, deduplicated "
    "against the old attempt's late commit), GC abandoning attempts and removing the node record (M-NODE-REMOVE), "
    "the process finding itself a zombie",
    on=["gc", "zombie", "node"], lim=dict(hb=2, rst=1))
cfg("restore_a", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "Keeper restored from a backup taken before the last M-GC-GENERATION (adversary 5): GC-FENCE stops the round in "
    "progress on the generation, the regression check of the next round latches GC, nothing written after the "
    "restore point is deleted", lost=0, on=["gc", "rounds", "orphan", "snap", "kbackup", "kA"],
    lim=dict(gr=2, scan=1), invariants=RESTORE)
cfg("restore_b", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "Keeper restored from a backup taken after the last M-GC-GENERATION: a round in progress passes GC-FENCE on the "
    "restored Keeper, and the snapshot check of a new round misses the restore once commits overtake the snapshot; the "
    "orphan scan finds a blobset without a node and without a tombstone and latches GC",
    lost=0, on=["gc", "rounds", "orphan", "snap", "kbackup", "kB"], lim=dict(gr=2, scan=1), invariants=RESTORE)
cfg("restore_b_idle", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "the same without a round in progress at the restore (as when every GC process ended its round on the session "
    "loss): the regression check of the next round misses the restore once commits overtake the snapshot, and its "
    "orphan scan latches GC",
    lost=0, on=["gc", "rounds", "orphan", "snap", "kbackup", "kB", "kIdle"], lim=dict(gr=2, scan=1),
    invariants=RESTORE)
LIVE_ON = ["kbackup", "kB", "liveNodes"]
RESTORE_LIVE = ["InvNoLostState"] + RESTORE
cfg("restore_live_reader", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "a reader keeps its session and its applied log while Keeper is restored: its next tailer pass compares the last "
    "entry, stops a query from the lost state, reloads the published snapshot and registers again", lost=0,
    on=LIVE_ON, readers=["r1"], lim=dict(reg=2, q=1), invariants=RESTORE_LIVE)
cfg("restore_live_op", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "an operation owner keeps running across the restore: before it selects sources it checks the log it applied, and every "
    "later reference or commit checks the source entry atomically", lost=0,
    on=LIVE_ON, ops={"o1": OPR("attach", "q1")}, invariants=RESTORE_LIVE)
cfg("restore_live_move", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "the same for the owner of a move, whose final commit also consumes the source parts in the log that it checks", lost=0,
    on=LIVE_ON, ops={"o1": OPR("move", "q1", "t1", "t2")}, tables=["t1", "t2"],
    invariants=["InvMoveOnce", "InvMoveRows"] + RESTORE_LIVE)
cfg("restore_b_zombie", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "the same with owners declared dead and zombie writers: blobsets with and without a tombstone have objects and no "
    "node, before and after the restore; no blobset that the lost history committed was writing at the restore point",
    lost=0, on=["gc", "zombie", "rounds", "orphan", "snap", "kbackup", "kB", "kNoOpen"], lim=dict(gr=2, scan=1),
    invariants=RESTORE_ZOMBIE)
RECORD_ON = ["gc", "zombie", "rounds", "snap", "kbackup", "kB", "rec"]
cfg("restore_b_open", ["q1"], {"i1": INS("q1", "a")},
    "a blobset was writing at the restore point, after the last M-GC-GENERATION, and the lost history committed it: it is "
    "writing again in the restored Keeper, and GC declares its owner dead and abandons it; the commit record (8.11) keeps the "
    "objects of an acknowledged commit, whether it was acknowledged before or after the restore, and the orphan scan, which also "
    "lists the records, keeps them too", lost=0,
    on=RECORD_ON + ["orphan"], lim=dict(gr=2, scan=1), invariants=RESTORE_RECORD)
cfg("restore_b_open_orphan", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "the same with a second insert, which can commit before the backup, in the lost history, or after the restore, and the one "
    "round that was in progress at the restore", lost=0,
    on=RECORD_ON + ["orphan"], lim=dict(gr=1, scan=1), invariants=RESTORE_RECORD)
cfg("restore_b_open_dedup", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "a", "b")},
    "the same with an insert that is deduplicated, in whole or in part, against another one whose committer may never have "
    "written its record: it writes the record itself before it reports the duplicate", lost=0,
    on=RECORD_ON, lim=dict(gr=2), invariants=RESTORE_RECORD)
cfg("restore_b_open_merge", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "m1": MERGE},
    "the same with a merge, which writes no record: its blobset can be abandoned after the restore, and then its sources are in "
    "the restored catalog with their objects, because a round collects only what was removed before it began", lost=0,
    on=RECORD_ON, lim=dict(gr=1), invariants=RESTORE_RECORD)
# What a round remembers of a table when it goes on in a restored Keeper: the pass over the table (PASS-CHECK, PASS-MOVE,
# M-GC-PASS). "hzSteps": the list of readers and operations is a step of its own after M-GC-PASS. A dropped row is not kept, so
# InvAckedKept is not checked where a request drops a part.
PASS_ON = ["gc", "rounds", "kbackup", "kB", "rec", "hzSteps"]
RESTORE_PASS = [i for i in RESTORE if i != "InvRestoreSafe"]
# The restored node of a reader can hold an older position than the one it reported and GC listed: the log and the position
# that the reader has are checked (InvT1Log, InvNoServeTruncated), not the node.
RESTORE_TRUNC = ["InvT1Log" if i == "InvT1" else i for i in RESTORE]
cfg("restore_b_stale_horizon", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "m1": MERGE},
    "a round in progress goes on in the restored Keeper with the horizon that it advanced before the restore: the check of the "
    "pass over the table stops it before it deletes the sources of a merge above the restored gc_horizon", lost=0,
    on=RECORD_ON + ["hzSteps", "gcMem"], lim=dict(gr=1), invariants=RESTORE_RECORD)
cfg("restore_b_purge_undrop", ["q1"], {"cr": CREATE("t2"), "i1": AFTER("cr", INST("t2", "q1", "a")),
                                      "dr": AFTER("i1", TDROP("t2", 1)), "ud": TUNDROP("t2", 2, after="dr")},
    "a round remembers that it started M-TABLE-PURGE, Keeper is restored to before step 1, and UNDROP makes the table live with "
    "the same T/dropped version that the lost step 1 produced; PURGE-CHECK stops the old purge before it changes the restored table",
    lost=0, on=["gc", "rounds", "purge", "kbackup", "kB", "purgeMid", "undropAfterRestore"], lim=dict(gr=1),
    tables=["t1", "t2"], invariants=RESTORE)
cfg("restore_b_lost_removal", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "p1": DROPPART},
    "GC applied the removal of a part that the restore undoes, and new commits reach the position up to which it applied the log, "
    "before its next round: the last applied entry, read after M-GC-PASS, is another one, and GC deletes nothing", lost=0,
    on=["gc", "rounds", "kbackup", "kB", "kIdle", "rec", "gcMem"], lim=dict(gr=2), invariants=RESTORE_PASS)
cfg("restore_b_horizon_reader", ["q1"], {"i1": INS("q1", "a"), "p1": DROPPART},
    "the same with a reader that registers before and after the restore, below a horizon that the lost history set or was about "
    "to set, and brings the version of gc_horizon back to the one that GC read", lost=0,
    on=PASS_ON + ["rdUpdate"], readers=["r1"], lim=dict(gr=1, reg=2, q=1), invariants=RESTORE_PASS)
cfg("restore_b_horizon_op", ["q1"], {"i1": INS("q1", "a"), "p1": DROPPART},
    "the same with a multi-step operation that pins the table after the restore", lost=0,
    on=PASS_ON, ops={"o1": OPR("attach", "q1")}, lim=dict(gr=1), invariants=RESTORE_PASS)
cfg("restore_b_trunc", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "the same for the log: a round goes on with the truncated_below that it wrote, or with the list of readers that it made, "
    "before the restore", lost=0,
    on=["gc", "rounds", "snap", "trunc", "kbackup", "kB", "rdUpdate", "hzSteps"], readers=["r1"], lim=dict(gr=1, reg=2),
    invariants=RESTORE_TRUNC)
cfg("restore_b_open_update", ["q1"], {"i1": INS("q1", "a"), "u1": UPD("q1")},
    "the same with a lightweight update, which commits a patch part", lost=0,
    on=RECORD_ON, lim=dict(gr=2), invariants=RESTORE_RECORD)
cfg("commit_record", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "a", "b")},
    "commit records without a restore: lost responses, owners declared dead, zombie writers, and the orphan scan; GC never "
    "finds a record on an abandoned blobset", on=["gc", "zombie", "rounds", "orphan", "rec"], lim=dict(gr=1, scan=1),
    invariants=ALL + ["InvLostCommitOnlyAfterRestore"])
cfg("restore_quiet", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "Keeper restored from a backup taken after the last M-GC-GENERATION, at a point that the snapshot check "
    "detects: no round in progress, a snapshot beyond the restore point in the meta store, no request in progress",
    lost=0, on=["gc", "rounds", "orphan", "snap", "kbackup", "kB", "kQuiet"], lim=dict(gr=2, scan=1),
    invariants=RESTORE)
cfg("restore_latched", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "the runbook rule for the open item: the operator creates R/gc/latch in the restored Keeper before GC starts "
    "again, so every GC write fails GC-FENCE", lost=0,
    on=["gc", "rounds", "orphan", "snap", "kbackup", "kB", "kLatch"], lim=dict(gr=2, scan=1), invariants=RESTORE)
# With dead owners a restore can also bring back a blobset that was writing and was committed later. The tombstone does not
# protect it, so these configurations are the ones that need the checks before the scan and the runbook latch.
cfg("restore_a_zombie", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "restore_a with owners declared dead and zombie writers: GC-FENCE and the regression check of the generation also keep a "
    "blobset that was writing at the restore point and was committed after it",
    lost=0, on=["gc", "zombie", "rounds", "orphan", "snap", "kbackup", "kA"], lim=dict(gr=2, scan=1), invariants=RESTORE_ZOMBIE)
cfg("restore_quiet_zombie", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "restore_quiet with owners declared dead and zombie writers: the snapshot check also keeps such a blobset",
    lost=0, on=["gc", "zombie", "rounds", "orphan", "snap", "kbackup", "kB", "kQuiet"], lim=dict(gr=2, scan=1),
    invariants=RESTORE_ZOMBIE)
cfg("restore_latched_zombie", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b")},
    "restore_latched with owners declared dead and zombie writers: the runbook rule also closes the open item (restore_b_open)",
    lost=0, on=["gc", "zombie", "rounds", "orphan", "snap", "kbackup", "kB", "kLatch"], lim=dict(gr=2, scan=1),
    invariants=RESTORE_ZOMBIE)
cfg("readers2", ["q1"], {"i1": INS("q1", "a"), "p1": DROPPART},
    "two readers registering, serving, and losing their sessions (K11 late registrations, vanished nodes) against "
    "M-HORIZON-ADVANCE and the collection of a dropped part: a GC listing missing a registration of one reader while "
    "the other is pinned (adversary 7)", lost=0, on=["gc", "rdLoss"], readers=["r1", "r2"],
    lim=dict(reg=2, ses=1, q=1))
cfg("op_cross", ["q1"], {"i1": INS("q1", "a"), "i2": INST("t2", "q1", "b")},
    "ATTACH PARTITION FROM another table with a zombie owner: the pin and the references in the source table, the "
    "commit in the target table on its own basis, GC of both tables", on=["gc", "opZombie"],
    ops={"o1": OPR("attach", "q1", "t1", "t2")}, tables=["t1", "t2"])
# M-OP-COMMIT-MOVE (follow-up of P5.4).
MOVE_T1_T2 = dict(ops={"o1": OPR("move", "q1", "t1", "t2")}, tables=["t1", "t2"], invariants=MOVED)
cfg("move", ["q1"], {"i1": INS("q1", "a"), "i2": INST("t2", "q1", "b")},
    "MOVE PARTITION TO TABLE with a zombie owner and GC of both tables: one multi with a group in each log",
    on=["gc", "opZombie"], **MOVE_T1_T2)
cfg("move_blobset", ["q1"], {"i1": INS("q1", "a"), "p1": DROPPART},
    "a move against DROP PART of its source, while GC abandons its new blobset b' as well: COMMIT-BLOBSET of the final commit",
    on=["gc", "opZombie", "zombie"], **MOVE_T1_T2)
cfg("move_merge", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "m1": MERGE},
    "a move against a merge of its sources, an insert, and a lost answer: the removal of the source records, and the choice of "
    "the parts again after a conflict", on=["gc"], retries=2, **MOVE_T1_T2)
cfg("move_drop", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "d1": DROP("q1")},
    "a move against DROP PARTITION of the source: the range fence, because GC removes the records of dropped parts later",
    on=["gc"], retries=2, **MOVE_T1_T2)
cfg("move_target", ["q1"], {"i1": INS("q1", "a"), "d1": '[t |-> "dropRange", Q |-> {"q1"}, tw |-> FALSE, tb |-> "t2"]',
                            "al1": '[t |-> "alter", kind |-> "conv", tb |-> "t2"]'},
    "a move against DROP PARTITION and an ALTER with conversion of the target: FENCE-CHECK and LAYOUT-CHECK of the target",
    on=["gc"], retries=2, **MOVE_T1_T2)
cfg("move_update", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "u1": UPD("q1"), "m1": MERGE},
    "a move against a lightweight update of the source and the merge that applies it: the patch fence, the validation of I-PATCH",
    retries=2, **MOVE_T1_T2)
cfg("move_mutation", ["q1"], {"i1": INS("q1", "a"), "mu1": MUT("q1"), "m1": MERGE},
    "a move against a mutation of the source: a pending mutation does not follow the parts, a finished one does",
    on=["gc"], retries=2, **MOVE_T1_T2)
cfg("move_alter", ["q1"], {"i1": INS("q1", "a"), "al1": ALTER("conv"), "m1": MERGE},
    "a move against an ALTER with conversion of the source: a part that was converted, or must be, is not moved",
    on=["gc"], retries=2, **MOVE_T1_T2)
cfg("move_detach", ["q1"], {"i1": INS("q1", "a"), "p1": DROPPART, "dt": DETACH(False), "at": ATTACH},
    "a move against DROP PART, DETACH and ATTACH of its source part", on=["gc"], retries=2, **MOVE_T1_T2)
# Two inserts together with GC have more than 10 million states.
for name, clients, on, about in [
        ("move_two", {"i1": INS("q1", "a"), "i2": INS("q1", "b")}, [], "two moves of one partition to two tables: the rows go to one of them"),
        ("move_two_gc", {"i1": INS("q1", "a")}, ["gc"], "the same with GC, which removes the references of the losing move")]:
    cfg(name, ["q1"], clients, about, on=on, retries=2,
        ops={"o1": OPR("move", "q1", "t1", "t2"), "o2": OPR("move", "q1", "t1", "t3")}, tables=["t1", "t2", "t3"], invariants=MOVED)
cfg("move_back", ["q1"], {"i1": INS("q1", "a")},
    "a move to another table and one back, at the same time, with a zombie owner", on=["gc", "opZombie"], retries=2,
    ops={"o1": OPR("move", "q1", "t1", "t2"), "o2": OPR("move", "q1", "t2", "t1")}, tables=["t1", "t2"], invariants=MOVED)
cfg("move_attach", ["q1"], {"i1": INS("q1", "a")},
    "ATTACH PARTITION FROM a partition that is moved away at the same time: both use the blobsets of the source",
    on=["gc", "opZombie"],
    ops={"o1": OPR("move", "q1", "t1", "t2"), "o2": OPR("attach", "q1", "t1", "t2")}, tables=["t1", "t2"], invariants=MOVED)
cfg("move_reader", ["q1"], {"i1": INS("q1", "a"), "d1": '[t |-> "dropRange", Q |-> {"q1"}, tw |-> FALSE, tb |-> "t2"]'},
    "a reader of the source while the partition is moved and then dropped in the target: the horizon of the source keeps the files",
    lost=0, on=["gc", "rdUpdate"], readers=["r1"], lim=dict(reg=1, q=1), **MOVE_T1_T2)
cfg("op_copy", ["q1"], {"i1": INS("q1", "a")},
    "a copy across Keeper clusters with a zombie owner: M-OP-START of the copy record and M-INTENT of the copy's "
    "blobset on the target, M-ATTACH-COPY, M-OP-DONE, M-OP-RELEASE, M-OP-FINISH of both records; GC abandoning the "
    "operation, the copy record, or the copy's blobset while the owner goes on",
    on=["gc", "opZombie", "zombie"], ops={"o1": OPR("copy", "q1", "t1", "t2")}, tables=["t1", "t2"])
cfg("op_copy_replace", ["q1"], {"i1": INS("q1", "a"), "i2": INST("t2", "q1", "b")},
    "REPLACE PARTITION FROM across Keeper clusters: M-ATTACH-COPY with FENCE-BUMP and a DROP_RANGE group",
    on=["gc", "opZombie", "copyRep"], ops={"o1": OPR("copy", "q1", "t1", "t2")}, tables=["t1", "t2"])
cfg("lifecycle", ["q1"], {"cr1": CREATE("t2"), "cr2": CREATE("t2"), "i1": INST("t2", "q1", "a"),
                          "dr1": TDROP("t2", 1), "ud": TUNDROP("t2", 2, after="dr1"), "dr2": TDROP("t2", 1)},
    "the table lifecycle: two nodes executing the CREATE entry (M-TABLE-CREATE), an insert, a DROP TABLE entry "
    "executed by two nodes, one of them lagging behind the UNDROP TABLE entry that the other executed after it, "
    "M-TABLE-PURGE by GC racing the UNDROP and the insert", on=["gc", "purge"], tables=["t1", "t2"])
ATTACH_CLIENTS = {"cr": CREATE("t2"), "a1": AFTER("cr", TATTACH("t2", "db")),
                  "a2": AFTER("a1", TATTACH("t2", "other")),
                  "d1": AFTER("a1", TDROP("t2", 1, owner="db")),
                  "d2": AFTER("d1", TDROP("t2", 2, owner="other"))}
cfg("attachments", ["q1"], ATTACH_CLIENTS,
    "persistent attachments: two owners register, each drops, with registration racing the last-user drop and GC",
    on=["gc", "purge"], tables=["t1", "t2"], invariants=ALL + ["InvLastOwner"])
cfg("attach_move", ["q1"], {"cr": CREATE("t2"), "a1": AFTER("cr", TATTACH("t2", "db")),
                            "a2": AFTER("a1", TATTACH("t2", "other")),
                            "mv": AFTER("a1", TMOVE("t2", "db", "other")),
                            "d1": AFTER("a1", TDROP("t2", 1, owner="db")),
                            "d2": AFTER("a1", TDROP("t2", 2, owner="other"))},
    "RENAME TABLE moves the attachment of one database to another, which may have registered already: the move races "
    "the drop by the source, the drop by the destination, the registration of the destination, and GC",
    on=["gc", "purge"], tables=["t1", "t2"], invariants=ALL + ["InvLastOwner"])
cfg("attach_dbremove", ["q1"], {"cr": CREATE("t2"), "a2": AFTER("cr", TATTACH("t2", "other")),
                                "a1": AFTER("a2", TATTACH("t2", "db", db="rm")),
                                "rm": AFTER("cr", DBREMOVE("t2")), "c1": DBCLEAN("t2", "rm"),
                                "d2": AFTER("a2", TDROP("t2", 1, owner="other"))},
    "the last replica of a Replicated database is removed, and its catalogs are cleaned up, while a node registers the "
    "database as an owner; another database keeps the catalog live, or drops it", on=["gc", "purge"],
    tables=["t1", "t2"], invariants=ALL + ["InvLastOwner", "InvRemovedDatabase"])
cfg("attach_dbremove_undrop", ["q1"], {"cr": CREATE("t2"), "dr": AFTER("cr", TDROP("t2", 1, owner="db")),
                                       "ud": TUNDROP("t2", 2, after="dr"),
                                       "a1": AFTER("ud", TATTACH("t2", "db", db="rm")),
                                       "rm": AFTER("ud", DBREMOVE("t2")), "c1": DBCLEAN("t2", "rm")},
    "the same with a catalog that has no other owner and is live by an UNDROP entry, which the cleanup does not undo",
    on=["gc", "purge"], tables=["t1", "t2"], invariants=ALL + ["InvRemovedDatabase"])
cfg("db_catalogs", ["q1"], {"cr": CREATE("t2"), "r1": AFTER("cr", DB("rec", "t2", "rm")),
                            "a1": AFTER("r1", TATTACH("t2", "db", db="rm", rec="r1")),
                            "co": AFTER("a1", DB("commit", "t2", "rm", q="a1")),
                            "de": AFTER("co", DB("detach", "t2", "rm")),
                            "at": AFTER("de", DB("commit", "t2", "rm", q="a1")),
                            "rm": AFTER("cr", DBREMOVE("t2")), "c1": DBCLEAN("t2", "rm", listed=True)},
    "the cleanup of a removed Replicated database finds its catalogs in the Keeper of the database: a query records the "
    "catalog, registers the owner, and commits the table or fails; DETACH TABLE PERMANENTLY; ATTACH TABLE; the last replica "
    "is removed at any moment", on=["gc", "purge"], tables=["t1", "t2"],
    invariants=ALL + ["InvLastOwner", "InvRemovedDatabase"])
cfg("db_given_up", ["q1"], {"cr": CREATE("t2"), "a2": AFTER("cr", TATTACH("t2", "other")),
                            "r1": AFTER("a2", DB("rec", "t2", "rm", **{"try": "gu"})),
                            "a1": AFTER("r1", TATTACH("t2", "db", db="rm", rec="r1", **{"try": "gu"})),
                            "gu": AFTER("a2", DB("giveup", "t2", "rm")),
                            "co": AFTER("gu", DB("commit", "t2", "rm")),
                            "d1": AFTER("co", TDROP("t2", 1, owner="db")),
                            "ds": AFTER("d1", DB("drop", "t2", "rm")),
                            "rm": AFTER("ds", DBREMOVE("t2")), "c1": DBCLEAN("t2", "rm", listed=True)},
    "a query of a Replicated database goes on after another replica gave up waiting for it, while later queries commit the "
    "same table and drop it, and the database is removed; another database keeps the catalog live", on=["gc", "purge"],
    tables=["t1", "t2"], invariants=ALL + ["InvLastOwner", "InvRemovedDatabase"])
cfg("purge_shared", ["q1"], {"i1": INS("q1", "a"), "dr": TDROP("t1", 1)},
    "M-TABLE-PURGE of a table whose part ATTACH PARTITION FROM attached into another table: the operation abandoned "
    "and cleaned up (step 3), the shared blobset still referenced from the other table (step 5)",
    on=["gc", "purge"], ops={"o1": OPR("attach", "q1", "t1", "t2")}, tables=["t1", "t2"])
cfg("dedup_cleanup", ["q1"], {"x": INS("q1", "a"), "y": INS("q1", "a")},
    "M-DEDUP-CLEANUP removing hashes and an empty T/dedup/<q> at any time: the same data inserted again once its "
    "hash is gone, the removal of T/dedup/<q> failing on a new hash", on=["gc", "dclean"])
cfg("dedup_cleanup_async", ["q1"], {"x": INS("q1", "a", "b"), "y": INS("q1", "a")},
    "an asynchronous insert that is rewritten without a duplicated sub-insert, while M-DEDUP-CLEANUP removes the hash it "
    "conflicted with: the copy of its first multi whose response was lost applies late, before or after the rewritten one",
    on=["gc", "dclean"], lost=2, retries=2)
cfg("bucket_map", ["q1"], {"rb1": REBAL, "rb2": REBAL},
    "two concurrent rebalances (M-BUCKET-MAP) with lost responses: the second fails on the version", lost=2)
cfg("boot", ["q1"], {"b1": BOOT, "b2": BOOT},
    "two nodes bootstrapping one Keeper cluster (M-BOOTSTRAP) with lost responses", lost=2)
cfg("live_stale", ["q1"], {"i1": INS("q1", "a"), "p1": DROPPART},
    "liveness, with weak fairness of the server closing a re-registered session: a reader node that a late "
    "registration of a closed session created (K11) is eventually removed, so it cannot hold the GC horizon back "
    "forever", lost=0, on=["gc", "rdLoss"], readers=["r1"], lim=dict(reg=2, ses=1, q=1), prop="LStaleRemoved")

# --- P2.9: merges of patch parts, planning in steps, assignments that write no data, the local executor. ---
PM_CLIENTS = {"i1": INS("q1", "a"), "u1": AFTER("i1", UPD("q1")), "u2": AFTER("u1", UPD("q1")),
              "w1": AFTER("u1", WORKER), "w2": AFTER("u1", WORKER)}
cfg("patch_merge", ["q1"], PM_CLIENTS,
    "merges that apply patch parts, merges of patch parts, and DROP_PATCHES assignments, planned in steps by the "
    "scheduler's round and an OPTIMIZE while an update commits: the version of T/merges/queue in M-ASSIGN, the state at "
    "the tip after the listing, the patch parts and result versions of the queued assignments",
    lost=0, on=["plan", "opt", "single", "dropPatches"], scheds=["s1"], lim=dict(cand=1, asg=2))
cfg("patch_mutate", ["q1"], {"i1": INS("q1", "a"), "u1": AFTER("i1", UPD("q1")), "mu1": AFTER("u1", MUT("q1")),
                             "u2": AFTER("mu1", UPD("q1")), "k1": AFTER("u2", KILL),
                             "w1": AFTER("u2", WORKER), "w2": AFTER("u2", WORKER)},
    "updates before and after a mutation that is killed while its MUTATE assignment is queued or claimed: merges of "
    "patch parts do not span the version of the pending mutation or of the queued result; M-CANCEL of a killed "
    "mutation", lost=0, on=["plan", "single"], scheds=["s1"], lim=dict(cand=1, asg=2))
cfg("patch_sides", ["q1"], {"i1": INS("q1", "a"), "u1": AFTER("i1", UPD("q1")), "u2": AFTER("u1", UPD("q1")),
                            "i2": INS("q1", "b"),
                            "w1": AFTER("u2", WORKER), "w2": AFTER("w1", WORKER), "w3": AFTER("w1", WORKER)},
    "two parts, one of which got the updates, merged while the patch parts are being merged: parts on different sides "
    "of an update that the merge does not apply", lost=0, on=["plan", "single"], scheds=["s1"], lim=dict(cand=1, asg=3))
cfg("assign_drop", ["q1"], {"i1": INS("q1", "a"), "w1": WORKER, "w2": WORKER, "d1": DROP("q1")},
    "whole-part TTL drops through assignments without a blobset (M-CLAIM without M-INTENT, M-PART-DROP removing the "
    "assignment), racing DROP PARTITION; M-CANCEL of stale, duplicate, and exhausted assignments, M-REASSIGN, a lost "
    "response", on=["ttl", "zombie", "wkFail", "maxAtt"], scheds=["s1"], lim=dict(cand=1, asg=2))
cfg("assign_empty", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "w1": WORKER, "d1": DROP("q1")},
    "an assigned TTL merge that is left without rows: M-PART-DROP of its sources, which removes the assignment, then "
    "M-ABANDON-OWN of its blobset; DROP PARTITION, M-CANCEL, M-REASSIGN, a lost response",
    on=["ttlEmpty", "zombie", "wkFail"], scheds=["s1"], lim=dict(cand=1, asg=1))
cfg("assign_local", ["q1"], {"i1": INS("q1", "a"), "i2": INS("q1", "b"), "w1": WORKER_S},
    "the local executor: a worker that commits its assignment with SCHED-FENCE and the removal of the assignment, a "
    "session loss of the scheduler leader, a late candidate create, a lost response",
    on=["leadLoss", "ttl", "ttlEmpty"], scheds=["s1"], lim=dict(cand=2, lses=1, asg=1))

# Not a mutant: the property holds without the check, so no invariant can be expected to fail.
cfg("patch_no_applied_check", C["patch_merge"]["parts"], C["patch_merge"]["clients"],
    "patch_merge without the checks of the applied patch parts in M-MERGE (operation 4): they are defence in depth, "
    "because no other write removes a patch part that a queued merge applies", bugs=["NO_APPLIED_CHECK"],
    lost=0, on=C["patch_merge"]["on"], scheds=["s1"], lim=dict(cand=1, asg=2))

# --- Part 3 mutants: the expected invariant is checked first. ---
def mutant3(name, base, bug, invariant, about, without=()):
    """`without`: invariants that the mutant violates as well, about as early: with several workers TLC may report one of them first."""
    b = C[base]
    inv = b["invariants"] if invariant == "liveness" else [invariant] + [i for i in b["invariants"] if i != invariant and i not in without]
    cfg(name, b["parts"], b["clients"], "mutant of configuration %s: %s" % (base, about), bugs=[bug] if isinstance(bug, str) else bug,
        lost=b["lost"], retries=b["retries"], maxlog=b["maxlog"], expect=invariant, readers=b["readers"],
        ops=b["ops"], on=b["on"], lim=b["lim"], tables=b["tables"], gcs=b["gcs"], scheds=b["scheds"],
        invariants=inv, prop=b["prop"])

mutant3("mut_move_no_consume", "move_merge", "MOVE_NO_CONSUME", "InvMoveOnce",
        "M-OP-COMMIT-MOVE does not remove the records of the source parts: a merge took them, and the rows are in both tables",
        without=("InvKeeperCoupled",))
mutant3("mut_move_no_fence_check", "move_drop", "MOVE_NO_FENCE_CHECK", "InvMoveRows",
        "M-OP-COMMIT-MOVE without FENCE-CHECK of the source: rows that DROP PARTITION removed are back in the target")
mutant3("mut_move_no_patch_fence", "move_update", "MOVE_NO_PATCH_FENCE", "InvMoveRows",
        "M-OP-COMMIT-MOVE without PATCH-FENCE-BUMP of the source: an acknowledged lightweight update of a moved row is lost")
mutant3("mut_move_any_version", "move_detach", ["MOVE_ANY_VERSION", "MOVE_NO_PATCH_FENCE"], "InvMoveRows",
        "a move removes the records of its source parts with any version. Two bugs: the bump of the patch fence alone also finds "
        "a part that was detached and attached again meanwhile")
mutant3("mut_move_no_patch_validation", "move_update", "MOVE_NO_PATCH_VALIDATION", "InvMoveRows",
        "a move takes parts with an update that is not applied to them yet")
mutant3("mut_move_no_conversion_check", "move_alter", "MOVE_NO_CONVERSION_CHECK", "InvMoveRows",
        "a move takes parts that a conversion of the source has still to change")
mutant3("mut_move_no_layout_recheck", "move_alter", "MOVE_NO_LAYOUT_RECHECK", "InvMoveRows",
        "a move that chooses its parts again takes one converted by an ALTER after the comparison of the structures")
mutant3("mut_op_copy_any_version", "op_copy", "OP_COPY_ANY_VERSION", "InvOps",
        "M-ATTACH-COPY sets the copy record with any version: a zombie owner commits after GC abandoned the copy")
mutant3("mut_gc_fence_by_owner", "gc_failover", "GC_FENCE_BY_OWNER", "InvLeaderTerms",
        "GC's check of its candidate finds any candidate of its process: a zombie leader's late candidate create "
        "(K11) restores its leadership, and it starts a round after the newer leader's")
mutant3("mut_gc_fence_no_candidate", "gc_failover", "GC_FENCE_NO_CANDIDATE", "InvLeaderTerms",
        "GC's writes without the check of the leader's candidate: a zombie leader starts a round after the newer "
        "leader's")
mutant3("mut_gc_fence_no_generation", "restore_a_zombie", "GC_FENCE_NO_GENERATION", "InvRestoreSafe",
        "GC-FENCE without the check of gc_generation: the round in progress goes on in Keeper restored to a point "
        "before its M-GC-GENERATION")
mutant3("mut_regression_no_gen_check", "restore_a_zombie", "REGRESSION_NO_GEN_CHECK", "InvRestoreSafe",
        "the regression check of a new round does not compare gc_generation with the meta store")
mutant3("mut_regression_no_snap_check", "restore_quiet_zombie", "REGRESSION_NO_SNAP_CHECK", "InvRestoreSafe",
        "the regression check of a new round does not compare the snapshot positions of the meta store with the log")
mutant3("mut_fence_ignores_latch", "restore_latched_zombie", "FENCE_IGNORES_LATCH", "InvRestoreSafe",
        "GC-FENCE without the check-absent of R/gc/latch: the runbook latch does not stop the round in progress")
mutant3("mut_orphan_no_tombstone", "restore_b", "ORPHAN_NO_TOMBSTONE", "InvRestoreSafe",
        "the orphan scan takes every object without a blobset node for an orphan, without asking for the tombstone")
mutant3("mut_orphan_no_tombstone_idle", "restore_b_idle", "ORPHAN_NO_TOMBSTONE", "InvRestoreSafe",
        "the same without a round in progress at the restore")
mutant3("mut_tombstone_after_remove", "gc_zombie", "TOMBSTONE_AFTER_REMOVE", "InvLostOnlyAfterRestore",
        "GC removes the blobset node before it writes the tombstone and stops in between: the orphan scan takes the "
        "objects of a zombie for those of a blobset that Keeper forgot")
mutant3("mut_record_not_checked", "restore_b_open", "RECORD_NOT_CHECKED", "InvAckedKept",
        "GC deletes the objects of an abandoned blobset without looking for its commit record")
mutant3("mut_record_no_confirm", "restore_b_open", "RECORD_NO_CONFIRM", "InvAckedKept",
        "the writer acknowledges once the record is written: Keeper was restored between the commit and the record, and GC looked "
        "for the record before it was there")
mutant3("mut_record_confirm_missing", "restore_b_open", "CONFIRM_ACCEPTS_MISSING", "InvAckedKept",
        "the confirmation takes a blobset without a node for one that was merged and collected: GC of the restored Keeper "
        "abandoned and removed it")
mutant3("mut_record_dedup", "restore_b_open_dedup", "DEDUP_NO_RECORD", "InvAckedKept",
        "a deduplicated insert is acknowledged without the record of the insert that it repeats")
mutant3("mut_collect_same_round", "restore_b_open_merge", "COLLECT_SAME_ROUND", "InvAckedKept",
        "a round collects the sources of a merge that committed after the round began: a restore to a point inside the round, "
        "before the merge, abandons the blobset of the merge, whose sources have no objects any more")
mutant3("mut_collect_no_pass_check", "restore_b_stale_horizon", "COLLECT_NO_PASS_CHECK", "InvNoDeleteReadable",
        "M-GC-COLLECT-PART without the check of the pass: a round that goes on in the restored Keeper deletes the sources of a "
        "merge above the restored gc_horizon")
mutant3("mut_horizon_keeps_pass", "restore_b_stale_horizon", "HORIZON_KEEPS_PASS", "InvNoDeleteReadable",
        "M-HORIZON-ADVANCE does not move the pass: a restore to a point between M-GC-PASS and the advance is not noticed")
mutant3("mut_collect_checks_horizon", "restore_b_horizon_op", "COLLECT_CHECKS_HORIZON", "InvNoDeleteReadable",
        "M-GC-COLLECT-PART checks the version of gc_horizon instead of the pass: the pin of an operation after the restore "
        "brings the version back to the one that the round knows")
mutant3("mut_horizon_no_pass", "restore_b_horizon_reader", "HORIZON_NO_PASS", "InvNoDeleteReadable",
        "no M-GC-PASS before the list: GC listed the readers before the restore, a registration after it brings the version of "
        "gc_horizon back, and the horizon moves above the new pin")
mutant3("mut_trunc_no_pass", "restore_b_trunc", "TRUNC_NO_PASS", "InvNoServeTruncated",
        "the same for M-TRUNCATE: truncated_below moves above the applied position of a reader", without=["InvT1Log"])
mutant3("mut_trunc_keeps_pass", "restore_b_trunc", "TRUNC_KEEPS_PASS", "InvT1Log",
        "M-TRUNCATE does not move the pass: M-LOG-DELETE removes entries at and above the restored truncated_below")
mutant3("mut_log_delete_no_pass_check", "restore_b_trunc", "LOG_DELETE_NO_PASS_CHECK", "InvT1Log",
        "M-LOG-DELETE without the check of the pass: the same")
mutant3("mut_pass_no_log_check", "restore_b_lost_removal", "PASS_NO_LOG_CHECK", "InvR1R2",
        "GC does not read the last applied log entry after M-GC-PASS: it deletes a part that a request had removed in the lost history only")
mutant3("mut_live_reader_no_log_check", "restore_live_reader", "NODE_NO_LOG_CHECK", "InvNoLostState",
        "a running reader does not compare its last applied entry after the restore and returns rows of the lost log")
mutant3("mut_live_move_no_log_check", "restore_live_move", "NODE_NO_LOG_CHECK", "InvNoLostState",
        "the owner of a move does not check the source entry in its writes")
mutant3("mut_live_op_no_log_check", "restore_live_op", "NODE_NO_LOG_CHECK", "InvNoLostState",
        "an operation owner does not compare the log it applied and selects its sources from the lost history")
mutant3("mut_sched_fence_by_owner", "sched_drop", "SCHED_FENCE_BY_OWNER", "InvLeaderTerms",
        "SCHED-FENCE finds any candidate of the process: a DROP PART that a zombie scheduler leader planned in its "
        "old term applies late, after the process's candidate of a new session (or a late candidate create of its "
        "closed session, K11) restored its fence")
mutant3("mut_sched_fence_none", "sched_drop", "SCHED_FENCE_NONE", "InvLeaderTerms",
        "the scheduler's multis and the interim path without SCHED-FENCE")
mutant3("mut_merge_keeps_assignment", "assign", "MERGE_KEEPS_ASSIGNMENT", "InvAssign",
        "M-MERGE of a worker does not remove its assignment")
mutant3("mut_node_remove_recursive", "node", "NODE_REMOVE_RECURSIVE", "InvBlobsets",
        "M-NODE-REMOVE removes the attempts container with its entries: a writing attempt loses its entry")
mutant3("mut_purge_no_drop_check", "restore_b_purge_undrop", "PURGE_NO_DROP_CHECK", "InvR1R2",
        "M-TABLE-PURGE without PURGE-CHECK: a restore before step 1 and an UNDROP make the table live, and the old purge removes "
        "the references of its active part")
mutant3("mut_purge_checks_version_only", "restore_b_purge_undrop", "PURGE_CHECKS_VERSION_ONLY", "InvR1R2",
        "PURGE-CHECK compares only the data version: UNDROP after the restore brings it back to the version that the lost step 1 "
        "produced, so the old purge continues")
mutant3("mut_purge_any_version", "lifecycle", "PURGE_ANY_VERSION", "InvLifecycle",
        "the point of no return of M-TABLE-PURGE sets T/dropped with any version: it purges a table undropped since "
        "GC read it")
mutant3("mut_drop_ignores_entry", "lifecycle", "DROP_IGNORES_ENTRY", "InvLifecycle",
        "M-TABLE-DROP ignores the entry that set T/dropped: a lagging node drops a table that a later UNDROP made "
        "live")
mutant3("mut_drop_no_attach_version", "attachments", "DROP_NO_ATTACH_VERSION", "InvAttachments",
        "the last-user drop without the version guard of T/attachments: a registration between the read and the multi is missed")
mutant3("mut_attach_no_drop_check", "attachments", "ATTACH_NO_DROP_CHECK", "InvAttachments",
        "attachment registration without the check of T/dropped: a late registration attaches to a dropped catalog")
mutant3("mut_move_no_attach_version", "attach_move", "MOVE_NO_ATTACH_VERSION", "InvLastOwner",
        "the move without the version guard of T/attachments: the destination, read as registered, is dropped in "
        "between, and the removal of the source leaves a live catalog without an owner")
mutant3("mut_move_source_first", "attach_move", "MOVE_SOURCE_FIRST", "InvLastOwner",
        "the move removes the source in one multi and creates the destination in the next: in between the live catalog "
        "has no owner, and any drop marks it dropped")
b = C["attach_move"]
cfg("move_no_drop_check", b["parts"], b["clients"],
    "attach_move without the check of T/dropped in the move: it is defence in depth, because every drop that marks the "
    "catalog also changes the version of T/attachments", bugs=["MOVE_NO_DROP_CHECK"], on=b["on"], tables=b["tables"],
    invariants=b["invariants"])
mutant3("mut_drop_absent_no_version", "attach_dbremove", "DROP_ABSENT_NO_VERSION", "InvRemovedDatabase",
        "a drop that finds its owner absent and another owner present writes nothing: a registration that found the "
        "database before its removal applies after the cleanup")
mutant3("mut_undrop_absent_no_version", "attach_dbremove_undrop", "DROP_ABSENT_NO_VERSION", "InvRemovedDatabase",
        "the same in the cleanup of a catalog that is live by an UNDROP entry")
mutant3("mut_attach_no_db_check", "attach_dbremove", "ATTACH_NO_DB_CHECK", "InvRemovedDatabase",
        "a registration does not ask whether its database exists: a node that starts after the cleanup registers it")
mutant3("mut_attach_db_check_first", "attach_dbremove", "ATTACH_DB_CHECK_FIRST", "InvRemovedDatabase",
        "a registration asks whether its database exists before it reads the version of T/attachments: the removal and "
        "the cleanup fit in between")
mutant3("mut_register_no_record", "db_catalogs", "REGISTER_NO_RECORD", "InvRemovedDatabase",
        "a query registers the owner without a record of the catalog: if it fails, the cleanup does not find the catalog")
mutant3("mut_detach_no_record", "db_catalogs", "DETACH_NO_RECORD", "InvRemovedDatabase",
        "DETACH TABLE PERMANENTLY removes the stub without a record: the cleanup does not find the catalog")
mutant3("mut_cleanup_stubs_only", "db_catalogs", "CLEANUP_STUBS_ONLY", "InvRemovedDatabase",
        "the cleanup reads only the stubs, not the records")
mutant3("mut_attach_no_try_check", "db_given_up", "ATTACH_NO_TRY_CHECK", "InvRemovedDatabase",
        "a registration does not ask whether another replica gave up waiting for its query: it registers the owner after a "
        "later query dropped the table and its stub")
mutant3("mut_table_create_if_absent", "lifecycle", "TABLE_CREATE_IF_ABSENT", "InvLifecycle",
        "M-TABLE-CREATE with create-if-absent: a second node initializes the catalog again")
mutant3("mut_op_pin_no_log_check", "purge_shared", "OP_PIN_NO_LOG_CHECK", "InvNoDeleteReadable",
        "M-OP-PIN without the check of T_s/log: a pin applied after step 2 of M-TABLE-PURGE escapes the listing of "
        "step 3, and the purge deletes the sources of a pinned operation", without=["InvOps"])
mutant3("mut_boot_if_absent", "boot", "BOOT_IF_ABSENT", "InvBoot",
        "M-BOOTSTRAP with create-if-absent: both nodes believe they bootstrapped the cluster")
mutant3("mut_bmap_any_version", "bucket_map", "BMAP_ANY_VERSION", "InvBucketMap",
        "M-BUCKET-MAP with any version: a concurrent rebalance is lost")
mutant3("mut_no_reexpire", "live_stale", "NO_REEXPIRE", "liveness",
        "the server never closes a re-registered session: a stale reader node stays forever")

# --- P2.9 mutants and witnesses. ---
mutant3("mut_alter_no_mfence_check", "alter", "ALTER_NO_MFENCE_CHECK", "InvNoSkippedGroup",
        "a metadata-only ALTER without the check of mutation_fence: its header names a version that a mutation "
        "committed meanwhile moved")
mutant3("mut_assign_no_queue_version", "patch_merge", "NO_QUEUE_VERSION", "InvPatchSpan",
        "M-ASSIGN without the version of T/merges/queue: a round and an OPTIMIZE that do not see each other's "
        "assignment assign a merge that applies one update and a merge of its patch part with the next")
mutant3("mut_plan_state_first", "patch_merge", "PLAN_STATE_FIRST", "InvPatchSpan",
        "the planner takes its state before it lists the queue: a merge that committed in between is in neither")
mutant3("mut_plan_no_usage", "patch_merge", "PLAN_NO_USAGE", "InvPatchSpan",
        "merges of patch parts ignore the patch parts that queued merges apply and the versions of their results")
mutant3("mut_plan_no_part_versions", "patch_merge", "PLAN_NO_PART_VERSIONS", "InvPatchSpan",
        "merges of patch parts ignore the data versions of the active parts")
mutant3("mut_plan_no_result_versions", "patch_mutate", "PLAN_NO_RESULT_VERSIONS", "InvPatchSpan",
        "merges of patch parts ignore the versions of queued results: a MUTATE of a killed mutation still commits")
mutant3("mut_plan_no_pending_versions", "patch_mutate", "PLAN_NO_PENDING_VERSIONS", "InvPatchSpan",
        "merges of patch parts ignore the versions of pending mutations")
mutant3("mut_plan_across_unapplied", "patch_sides", "PLAN_ACROSS_UNAPPLIED", "InvRows",
        "a merge of parts on different sides of an update that it does not apply: the result has the version of the "
        "update, and some of its rows never get it")
witness("w_patches_merged", "patch_merge", "WitPatchesMerged", "a merge of patch parts commits")
witness("w_merged_patch_applied", "patch_sides", "WitMergedPatchApplied", "a merge applies a merged patch part")
witness("w_queue_conflict", "patch_merge", "WitQueueConflict", "a planner is about to fail on the version of the queue")
witness("w_patches_dropped", "patch_merge", "WitPatchesDropped", "a worker commits a DROP_PATCHES assignment")
witness("w_ttl_dropped", "assign_drop", "WitTTLDropped", "a worker commits a whole-part TTL drop")
witness("w_ttl_empty", "assign_empty", "WitTTLEmpty", "a TTL merge without rows commits M-PART-DROP and abandons")
witness("w_assignment_gone", "assign_drop", "WitAssignmentGone", "a commit fails on its cancelled assignment")
witness("w_local_fenced", "assign_local", "WitSchedFenced", "a commit of the local executor fails SCHED-FENCE")
witness("w_alter_mutation_fence", "alter", "WitAlterMutationFence", "a metadata-only ALTER fails on mutation_fence")

# --- Part 3 reachability witnesses. ---
witness("w_gc_failover", "gc_failover", "WitGCFailover", "two GC processes each lead a round whose writes apply")
witness("w_gc_fenced", "gc_failover", "WitGCFenced", "a write of a zombie GC leader fails GC-FENCE")
witness("w_gc_late_candidate", "gc_failover", "WitLateCandidate",
        "a late candidate create of a closed session exists while a newer leader holds the lowest candidate")
witness("w_sched_fenced", "sched_interim", "WitSchedFenced", "a commit of the interim path fails SCHED-FENCE")
witness("w_sched_resolved", "sched_interim", "WitSchedResolved",
        "a lost response of the interim path is resolved after the re-issue failed SCHED-FENCE")
witness("w_sched_drop_resolved", "sched_drop", "WitSchedResolved",
        "a lost response of an interim DROP PART is resolved after the re-issue failed SCHED-FENCE")
witness("w_sched_late_candidate", "sched_interim", "WitLateCandidate",
        "a late scheduler candidate create of a closed session exists while a newer leader holds the lowest one")
witness("w_worker_committed", "assign", "WitWorkerCommitted", "a worker commits the merge of its assignment")
witness("w_worker_lost", "assign", "WitWorkerLost", "a worker loses the race for its sources")
witness("w_claim_skipped", "assign", "WitClaimSkipped", "a worker skips an assignment claimed or changed meanwhile")
witness("w_restart_dedup", "node", "WitRestartDedup",
        "the retry after a restart is deduplicated against the old attempt's late commit")
witness("w_restart_committed", "node", "WitRestartCommitted", "the retry after a restart commits")
witness("w_node_zombie", "node", "WitNodeZombie", "the process finds itself a zombie")
witness("w_node_removed", "node", "WitNodeRemoved", "GC removes the node record")
witness("w_node_restarted", "node", "WitNodeRestarted", "M-NODE-START retries after a late heartbeat moved the version")
witness("w_restore_latched", "restore_a", "WitRestoreLatched", "a regression check latches GC after the restore")
witness("w_restore_lost_blobset", "restore_b", "WitLostBlobset",
        "the orphan scan latches GC on a blobset that the restored Keeper does not have")
witness("w_restore_orphan_deleted", "restore_b_zombie", "WitOrphanAfterRestore",
        "the orphan scan deletes the objects of a zombie after the restore")
witness("w_restore_in_round", "restore_a", "WitRestoreInRound", "Keeper is restored while a GC round is in progress")
witness("w_backup_in_round", "restore_a", "WitBackupInRound", "the restore point lies inside a GC round")
witness("w_backup_in_round_latched", "restore_latched", "WitBackupInRound",
        "the restore point lies inside a GC round (the runbook latch)")
witness("w_restore_lost_commit", "restore_b_open", "WitLostCommitLatched",
        "GC finds the commit record of an abandoned blobset after the restore and latches")
witness("w_restore_ack_after", "restore_b_open", "WitAckAfterRestore",
        "a writer whose commit is in the lost history writes its record after the restore")
witness("w_restore_quiet_latched", "restore_quiet", "WitRestoreLatched", "the snapshot check latches GC")
witness("w_two_readers", "readers2", "WitTwoReaders", "both readers serve at once")
witness("w_readers2_hz_race", "readers2", "WitHzRace", "M-HORIZON-ADVANCE fails on a registration in between")
witness("w_readers2_stale", "readers2", "WitStaleNode", "a late registration creates a node of a closed session")
witness("w_cross_committed", "op_cross", "WitCrossCommitted", "the operation commits into the other table")
witness("w_partition_moved", "move", "WitPartitionMoved", "a move commits and releases its operation")
witness("w_move_zombie", "move", "WitOpZombie", "GC abandons a move while its owner goes on")
witness("w_move_merged", "move_merge", "WitMovedMerged", "a move commits after a merge took its first choice of parts")
witness("w_move_dropped", "move_drop", "WitMoveDropped",
        "a move fails on the range fence of the source, and nothing is left to move")
witness("w_move_after_update", "move_update", "WitMovedAfterUpdate",
        "a move fails on the patch fence and commits the part to which a merge applied the update")
witness("w_partition_move_refused", "move_alter", "WitPartitionMoveRefused", "a move is refused when it chooses its parts again")
witness("w_move_mutation_lost", "move_mutation", "WitMoveMutationLost", "a move commits after a mutation of the source")
witness("w_cross_zombie", "op_cross", "WitOpZombie", "GC abandons the operation while its owner goes on")
witness("w_copy_done", "op_copy", "WitCopyDone", "the copy commits and the source operation ends")
witness("w_purged", "lifecycle", "WitPurged", "a table is purged completely")
witness("w_undrop", "lifecycle", "WitUndrop", "UNDROP TABLE applies")
witness("w_lagging_drop", "lifecycle", "WitLaggingDrop", "a lagging DROP TABLE entry is ignored")
witness("w_create_race", "lifecycle", "WitCreateRace", "the second M-TABLE-CREATE finds the catalog")
witness("w_moved", "attach_move", "WitMoved", "the attachment moves")
witness("w_move_refused", "attach_move", "WitMoveRefused", "the drop by the source wins against a move that read it")
witness("w_move_over", "attach_move", "WitMoveOver", "the attachment moves to a database that is registered already")
witness("w_attach_db_removed", "attach_dbremove", "WitAttachDbRemoved",
        "a registration fails on the version that the cleanup changed, and finds the database removed")
witness("w_clean_uncommitted", "db_catalogs", "WitCleanUncommitted", "the cleanup drops the catalog of a failed query")
witness("w_clean_detached", "db_catalogs", "WitCleanDetached", "the cleanup drops the catalog of a detached table")
witness("w_attach_given_up", "db_given_up", "WitAttachGivenUp",
        "a registration fails on the version that a later drop changed, and finds that its query was given up")
witness("w_purge_shared", "purge_shared", "WitPurgeShared", "a blobset shared with another table survives the purge")
witness("w_pin_purged", "purge_shared", "WitPinPurged", "M-OP-PIN fails on the log check of a table being purged")
witness("w_dedup_cleaned", "dedup_cleanup", "WitDedupCleaned", "the same data is inserted again after its hash is gone")
witness("w_dedup_old_copy", "dedup_cleanup_async", "WitDedupOldCopy",
        "the copy with the duplicated sub-insert applies although the part was rewritten without it")
witness("w_bmap_conflict", "bucket_map", "WitBmapConflict", "a rebalance fails on the version")
witness("w_boot_race", "boot", "WitBootRace", "the second M-BOOTSTRAP finds the cluster bootstrapped")
witness("w_live_stale_node", "live_stale", "WitStaleNode", "a late registration creates a node of a closed session")

# --- The restore commit and in-place backups (P5.5): module SCMTBackup.tla. ---
BALL = ["InvBkNoDeleteReachable", "InvBkBatchOnce", "InvBkNoCommitAfterAbandon", "InvBkRestoreBasis", "InvBkOutcome",
        "InvBkActiveKept", "InvBkTracked", "InvBkLeaderTerms", "InvBkNoViolation"]
B = {}

def bcfg(name, on, about, nb=2, terms=1, lost=1, bugs=(), expect="pass", invariants=BALL, prop=None):
    B[name] = dict(on=list(on), about=about, nb=nb, terms=terms, lost=lost, bugs=list(bugs), expect=expect,
                   invariants=list(invariants), prop=prop)

def bmutant(name, base, bug, expect, about):
    b = B[base]
    bcfg(name, b["on"], "mutant of configuration %s: %s" % (base, about), b["nb"], b["terms"], b["lost"], [bug], expect,
         b["invariants"] if b["prop"] else [expect], b["prop"])

def bwitness(name, base, wit, about):
    b = B[base]
    bcfg(name, b["on"], "reachability in configuration %s: %s" % (base, about), b["nb"], b["terms"], b["lost"], (), wit,
         [wit])

bcfg("bk_create", ["backup", "giveup", "srcdrop", "purge"],
     "an in-place backup of a table that is dropped and purged at any time, its owner abandoned, giving up, or stopping "
     "at every step, two lost answers: M-OP-PIN, M-OP-REF, M-OP-BACKUP-CONVERT, M-BACKUP-ACTIVATE, M-OP-FINISH, "
     "M-OP-ABANDON-OWN, and GC's deletion of an unfinished backup", lost=2)
bcfg("bk_restore", ["restore", "user", "srcdrop"],
     "a restore in two batches (M-OP-START, M-INTENT, M-RESTORE-ATTACH, M-OP-FINISH) against the user deleting the backup, "
     "the drop of the source, and GC abandoning the restore or a blobset of it at every step, a lost answer")
bcfg("bk_restore_basis", ["restore", "dstdrop", "alter"],
     "a restore in two batches against DROP PARTITION and a layout-changing ALTER of the target, two lost answers", lost=2)
bcfg("bk_restore_fresh", ["restore", "fresh"],
     "a restore whose owner writes a batch again with a new blobset and new part UUIDs after an unknown outcome (more than "
     "the protocol allows), two lost answers: the batch guard alone keeps a batch from being committed twice", lost=2)
bcfg("bk_delete", ["user", "srcdrop", "purge"],
     "the user deleting an active backup and stopping at every step, two GC leaders losing their fence, the source dropped "
     "and purged, two lost answers: M-BACKUP-DELETE, M-BACKUP-RELEASE, M-BACKUP-FINISH", terms=3, lost=2)
bcfg("bk_all", ["backup", "restore", "user", "srcdrop"],
     "creation, restore, and deletion of one backup together, with a GC leader losing its fence and a lost answer", nb=1,
     terms=2)
LIVE = "liveness, with fairness of the current GC leader only: once a backup is being deleted, its references and record go "\
       "away, and in the end no blobset is left that no part and no active backup refers to"
bcfg("bk_live_create", ["backup", "giveup", "srcdrop", "purge"], LIVE + " (creation)", nb=1, prop="LBkReleased")
bcfg("bk_live_restore", ["restore", "user", "srcdrop"], LIVE + " (restore)", nb=1, prop="LBkReleased")
bcfg("bk_live_delete", ["user", "srcdrop", "purge"], LIVE + " (deletion, a GC leader losing its fence)", terms=2,
     prop="LBkReleased")
STOPS = "every behaviour stops changing, so the liveness properties are not vacuous"
for b in ["create", "restore", "delete"]:
    bcfg("bk_stops_" + b, B["bk_live_" + b]["on"], STOPS + " (%s)" % b, B["bk_live_" + b]["nb"], B["bk_live_" + b]["terms"],
         prop="LBkStops")

# Pre-fix forms: bugs that this model found in the protocol of P5.5 (protocol specification 14).
bmutant("f_bk_activate", "bk_create", "ACTIVATE_BY_RECORD", "InvBkOutcome",
        "pre-fix: a lost M-BACKUP-ACTIVATE is resolved by the operation's record alone; GC abandoned the committed operation "
        "meanwhile, so the BACKUP query fails and leaves an active backup that nobody deletes")
bmutant("f_bk_pin", "bk_create", "PIN_SAME_ID", "InvBkTracked",
        "pre-fix protocol, M-OP-PIN is written again with the same operation ID after an unknown outcome and a changed "
        "gc_horizon: a late M-GC-OP-CLEANUP of the first record removes the second one, and GC cannot find the backup")
bmutant("f_bk_start", "bk_restore_basis", "START_SAME_ID", "InvBkNoCommitAfterAbandon",
        "pre-fix: a lost M-OP-START is re-issued with the same operation ID; its late copy creates the record again after GC "
        "abandoned and removed it, and the zombie restore commits a batch")
bmutant("f_bk_finish", "bk_create", "FINISH_ONLY", "InvBkNoViolation",
        "pre-fix: M-OP-FINISH right after M-BACKUP-ACTIVATE; a late copy of M-OP-REF created a converted batch again, so it "
        "fails with ZNOTEMPTY")

bmutant("mut_bk_no_backup_ref", "bk_create", "NO_BACKUP_REF", "InvBkNoDeleteReachable",
        "M-OP-BACKUP-CONVERT does not create refs/backup-<id>: GC deletes the blobsets of an active backup")
bmutant("mut_bk_no_source_ref", "bk_restore", "RESTORE_NO_SOURCE_REF", "InvBkNoDeleteReachable",
        "a restored part does not reference the blobsets of its source: GC deletes them after the backup is deleted")
bmutant("mut_bk_no_batch_guard", "bk_restore_fresh", "NO_BATCH_GUARD", "InvBkBatchOnce",
        "M-RESTORE-ATTACH without the batch guard: a batch is committed twice")
bmutant("mut_bk_restore_any_version", "bk_restore", "RESTORE_ANY_VERSION", "InvBkNoCommitAfterAbandon",
        "the batch guard sets the restore record with any version: a zombie restore commits after GC abandoned it")
bmutant("mut_bk_activate_any_version", "bk_create", "ACTIVATE_ANY_VERSION", "InvBkNoCommitAfterAbandon",
        "M-BACKUP-ACTIVATE sets the operation record with any version: a backup is activated after GC abandoned it")
bmutant("mut_bk_no_fence_check", "bk_restore_basis", "RESTORE_NO_FENCE_CHECK", "InvBkRestoreBasis",
        "M-RESTORE-ATTACH without FENCE-CHECK: restored parts appear after a DROP PARTITION committed during the restore")
bmutant("mut_bk_no_layout_check", "bk_restore_basis", "RESTORE_NO_LAYOUT_CHECK", "InvBkRestoreBasis",
        "M-RESTORE-ATTACH without LAYOUT-CHECK: restored parts appear after a layout-changing ALTER")
bmutant("mut_bk_no_resolve", "bk_restore", "NO_RESOLVE", "InvBkOutcome",
        "a lost answer of M-RESTORE-ATTACH is taken as not applied")
bmutant("mut_bk_gc_deletes_active", "bk_create", "GC_DELETES_ACTIVE", "InvBkActiveKept",
        "GC deletes the backup of an abandoned operation whatever its state: an active backup is lost")
bmutant("mut_bk_release_no_record", "bk_delete", "RELEASE_NO_RECORD", "InvBkTracked",
        "M-BACKUP-RELEASE without R/gc/released: nothing leads GC to the released blobsets")
bmutant("mut_bk_released_too_early", "bk_delete", "RELEASED_TOO_EARLY", "InvBkTracked",
        "M-GC-RELEASED before the blobsets are referenced or deleted completely")
bmutant("mut_bk_convert_no_batch", "bk_create", "CONVERT_NO_BATCH", "InvBkTracked",
        "M-OP-BACKUP-CONVERT without the batch of the backup: nothing leads its deletion to the reference")
bmutant("mut_bk_cleanup_record_first", "bk_create", "CLEANUP_RECORD_FIRST", "InvBkTracked",
        "M-GC-OP-CLEANUP removes the operation record before the writing backup is deleted: nothing leads GC to the backup")
bmutant("mut_bk_no_gc_fence", "bk_delete", "NO_GC_FENCE", "InvBkLeaderTerms",
        "GC's writes without GC-FENCE: a zombie leader writes after a newer one")
bmutant("mut_bk_no_backup_check", "bk_restore", "RESTORE_NO_BACKUP_CHECK", "InvBkNoViolation",
        "M-RESTORE-ATTACH without the check of the backup: it refers to a blobset that is deleted (ZNONODE, R3)")
bmutant("mut_bk_convert_no_check", "bk_create", "CONVERT_NO_CHECK", "InvBkNoViolation",
        "M-OP-BACKUP-CONVERT without the check of the operation record: it races GC's cleanup")
bmutant("mut_bk_no_completion", "bk_live_delete", "GC_NO_COMPLETION", "liveness",
        "GC does not continue a deletion that the user started and did not finish")
bmutant("mut_bk_live_no_record", "bk_live_delete", "RELEASE_NO_RECORD", "liveness",
        "M-BACKUP-RELEASE without R/gc/released: the blobsets of a deleted backup stay forever")

bwitness("w_bk_active", "bk_create", "WitBkActive", "a backup becomes active")
bwitness("w_bk_abandoned", "bk_create", "WitBkAbandoned", "GC deletes the backup of an abandoned operation completely")
bwitness("w_bk_committed_abandoned", "bk_create", "WitBkCommittedAbandoned",
         "GC abandons the committed operation of an active backup, which stays active")
bwitness("w_bk_restored", "bk_restore", "WitBkRestored", "a restore commits both batches")
bwitness("w_bk_restore_partial", "bk_restore", "WitBkRestorePartial",
         "a restore stops after its first batch because the backup was deleted")
bwitness("w_bk_restore_fenced", "bk_restore_basis", "WitBkRestoreFenced", "a restore fails after a DROP PARTITION")
bwitness("w_bk_completed", "bk_delete", "WitBkCompleted", "GC writes, and the deletion that the user started is completed")
bwitness("w_bk_purged", "bk_delete", "WitBkPurged", "the source is purged completely under an active backup")
bwitness("w_bk_destroyed", "bk_delete", "WitBkDestroyed", "a blobset that outlived its source is deleted after the backup")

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
MCLim == [reg |-> {reg}, ses |-> {ses}, q |-> {q}, scan |-> {scan}, gr |-> {gr}, cand |-> {cand}, lses |-> {lses},
          asg |-> {asg}, hb |-> {hb}, rst |-> {rst}]
MCTables == {{{tables}}}
MCGCs == {{{gcs}}}
MCScheds == {{{scheds}}}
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
  Tables <- MCTables
  GCs <- MCGCs
  Scheds <- MCScheds
  MaxLost = {lost}
  MaxRetries = {retries}
  MaxLog = {maxlog}
{spec}
'''
SAFETY = '''INIT Init
NEXT Next
CONSTRAINT StateConstraint
INVARIANTS
{invariants}'''
MCB = '''---- MODULE MC_{name} ----
\\* Configuration "{name}" of the model of backups and restores, generated by gen_configs.py: {about}.
EXTENDS SCMTBackup
MCOn == {{{on}}}
MCBugs == {{{bugs}}}
====
'''
CFGB = '''\\* Configuration "{name}", generated by gen_configs.py.  Expected result: {expect}.
CONSTANTS
  NB = {nb}
  Terms = {terms}
  MaxLost = {lost}
  On <- MCOn
  Bugs <- MCBugs
{spec}
'''
SAFETYB = '''INIT Init
NEXT Next
INVARIANTS
{invariants}'''
# A temporal property: the state space is finite without the constraint, which TLC would treat as a deadlock.
LIVENESS = '''SPECIFICATION LSpec
PROPERTY {prop}'''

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
                              opcases=opcases, on=", ".join(map(q, c["on"])), tables=", ".join(map(q, c["tables"])),
                              gcs=", ".join(map(q, c["gcs"])), scheds=", ".join(map(q, c["scheds"])), **c["lim"]))
        spec = (LIVENESS.format(prop=c["prop"]) if c["prop"]
                else SAFETY.format(invariants="\n".join("  " + i for i in c["invariants"])))
        with open(os.path.join(HERE, "MC_%s.cfg" % name), "w") as f:
            f.write(CFG.format(name=name, expect=c["expect"], lost=c["lost"], retries=c["retries"], maxlog=c["maxlog"],
                               spec=spec))
        tsv.append("%s\t%s\t%s" % (name, c["expect"], c["about"]))
    for name, b in B.items():
        with open(os.path.join(HERE, "MC_%s.tla" % name), "w") as f:
            f.write(MCB.format(name=name, about=b["about"], on=", ".join(map(q, b["on"])), bugs=", ".join(map(q, b["bugs"]))))
        spec = (LIVENESS.format(prop=b["prop"]) if b["prop"]
                else SAFETYB.format(invariants="\n".join("  " + i for i in b["invariants"])))
        with open(os.path.join(HERE, "MC_%s.cfg" % name), "w") as f:
            f.write(CFGB.format(name=name, expect=b["expect"], nb=b["nb"], terms=b["terms"], lost=b["lost"], spec=spec))
        tsv.append("%s\t%s\t%s" % (name, b["expect"], b["about"]))
    with open(os.path.join(HERE, "configs.tsv"), "w") as f:
        f.write("\n".join(tsv) + "\n")

if __name__ == "__main__":
    main()
