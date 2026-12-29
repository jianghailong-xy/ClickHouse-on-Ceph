---------------------------- MODULE KeeperMulti ----------------------------
(***************************************************************************)
(* ClickHouse Keeper as the catalog protocol relies on it: the properties  *)
(* K1-K8 and K13 of design/clickhouse-on-ceph-protocol.md, section 2,      *)
(* restricted to the operations the modelled writes use.                   *)
(*                                                                         *)
(* K1  A multi is applied atomically; its operations are applied in order, *)
(*     each one sees the effects of the earlier ones; at the first failing *)
(*     operation the whole multi is rolled back and the response names     *)
(*     that operation.                                                     *)
(* K2  Sequential children of T/log are numbered by the parent's counter;  *)
(*     K4: the entries of one multi get consecutive numbers in operation   *)
(*     order.  Rule 4.3.2 of the specification (only sequential children   *)
(*     under T/log, T/log never removed while the table exists) makes the  *)
(*     counter equal to the length of the log, so the log is a sequence    *)
(*     here.  M-LOG-DELETE removes a prefix; SCMT keeps the whole sequence *)
(*     as the history of the log and tracks the deleted prefix separately  *)
(*     (part 2).  Other sequential children (part 3: leader candidates,    *)
(*     merge assignments) are numbered by a counter kept in the parent.    *)
(* K3  A failed multi changes nothing, including the counters.             *)
(* K5  set / check / remove with an expected version; -1 matches any.      *)
(* K6  check-absent (CheckNotExists) fails with ZNODEEXISTS.               *)
(* K7  create-if-absent (CreateIfNotExists).                               *)
(* K8  remove fails with ZNONODE, ZBADVERSION, ZNOTEMPTY; create fails     *)
(*     with ZNONODE (no parent) or ZNODEEXISTS.  TRY_REMOVE returns ZOK    *)
(*     without removing anything on a missing node, a version mismatch,    *)
(*     or children.                                                        *)
(* K13 czxid grows in Raft order.  The model stamps a created node with    *)
(*     the length of the log of the multi's table at that point, which     *)
(*     grows in Raft order as well; the only reader of creation order      *)
(*     (M-DEDUP-CLEAR) compares deduplication nodes of a table, each       *)
(*     created by a multi that also appends a group to that table's log,   *)
(*     with the sequence number of a log header.                           *)
(*                                                                         *)
(* The store is a function from node identifiers to records                *)
(* [v |-> data version, d |-> data, cz |-> czxid].  A node identifier is a *)
(* tuple whose first component names the family of the node; nodes of a   *)
(* table T carry its UUID t as the second component:                       *)
(*   <<"meta", t>>, <<"lay", t>>, <<"mf", t>>, <<"tf", t>>                 *)
(*                                  T/metadata, T/layout_version,          *)
(*                                  T/mutation_fence, T/table_fence        *)
(*   <<"logn", t>>                  T/log (its entries are SCMT's log[t])  *)
(*   <<"fen", t, q>>, <<"pfen", t, q>>  T/fences/<q>, T/patch_fences/<q>   *)
(*   <<"part", u>>                  T/parts/<u> (part UUIDs are unique)    *)
(*   <<"bs", b>>, <<"refs", b>>, <<"ref", b, id>>                          *)
(*                                  R/blobsets/<b>, its refs, a reference: *)
(*                                  id is a part UUID, <<"op", o, 0>>      *)
(*                                  (op-<o>), or <<"bk", o, 0>> (backup-)  *)
(*   <<"att", b>>                   R/nodes/<n>/attempts/<b> (one node n)  *)
(*   <<"dq", t, q>>, <<"dh", t, q, h>>  T/dedup/<q>, T/dedup/<q>/<h>       *)
(* from part 2 (P0.3) on:                                                  *)
(*   <<"gch", t>>, <<"snap", t>>    T/gc_horizon, T/snapshot               *)
(*   <<"gen">>, <<"latch">>         R/gc_generation, R/gc/latch            *)
(*   <<"rdr", x, r>>                T/readers/<r> of query node x          *)
(*                                  (ephemeral: its data names the session)*)
(*   <<"op", o>>, <<"opb", o>>, <<"opbk", o, k>>                           *)
(*                                  T_s/ops/<o>, its batches, batch k      *)
(*   <<"rop", o>>                   the restore record of operation o      *)
(*   <<"bk", o>>, <<"bkb", o>>, <<"bkbk", o, k>>                           *)
(*                                  R/backups/<id> of the backup made by   *)
(*                                  operation o, its batches, batch k      *)
(*   <<"rel", id>>                  R/gc/released/<id>                     *)
(* and from part 3 (P0.4) on:                                              *)
(*   <<"cid">>, <<"clock">>         R/cluster_id, R/gc/clock               *)
(*   <<"node">>, <<"attc">>         R/nodes/<n> and its attempts container *)
(*   <<"lead", role>>, <<"cand", role, k>>                                 *)
(*                                  R/leaders/gc or T/leaders/scheduler,   *)
(*                                  candidate-<k> (ephemeral)              *)
(*   <<"aq", t>>, <<"asg", t, k>>   T/merges/queue, assignment-<k>         *)
(*   <<"cop", o>>                   T_t/ops/<o'>: the copy record of       *)
(*                                  operation o (M-ATTACH-COPY)            *)
(*   <<"rdrs", t>>                  T/readers: only its data version, the   *)
(*                                  pass of GC over the table (8.5)        *)
(*   <<"dropped", t>>, <<"bmap", t>>, <<"T", t>>                           *)
(*                                  T/dropped, T/bucket_map, T itself      *)
(* Parents that always exist while the table exists (T/parts, T/fences,    *)
(* R/blobsets, R/gc/released, ...) are not represented.                    *)
(***************************************************************************)
EXTENDS Naturals, Integers, Sequences, FiniteSets, TLC

\* The parent of a node, where it matters: for ZNONODE on create and
\* ZNOTEMPTY on remove.
Parent(n) ==
    CASE n[1] = "ref"  -> <<"refs", n[2]>>
      [] n[1] = "refs" -> <<"bs", n[2]>>
      [] n[1] = "dh"   -> <<"dq", n[2], n[3]>>
      [] n[1] = "opb"  -> <<"op", n[2]>>
      [] n[1] = "opbk" -> <<"opb", n[2]>>
      [] n[1] = "bkb"  -> <<"bk", n[2]>>
      [] n[1] = "bkbk" -> <<"bkb", n[2]>>
      [] n[1] = "att"  -> <<"attc">>
      [] n[1] = "attc" -> <<"node">>
      [] n[1] = "cand" -> <<"lead", n[2]>>
      [] OTHER         -> <<"root">>

ParentExists(zk, n) == Parent(n) = <<"root">> \/ Parent(n) \in DOMAIN zk

HasChildren(zk, n) == \E m \in DOMAIN zk : Parent(m) = n

Without(zk, n) == [m \in DOMAIN zk \ {n} |-> zk[m]]

\* The k-th sequential child of a parent that numbers its children itself.
SeqChild(n, k) == IF n[1] = "lead" THEN <<"cand", n[2], k>> ELSE <<"asg", n[2], k>>

(***************************************************************************)
(* Operations.  Every operation is a record with the same fields:          *)
(*   o    "create" | "cine" (create-if-absent) | "set" | "check" |         *)
(*        "chkabs" (check-absent) | "remove" | "tryrm" (TRY_REMOVE) |      *)
(*        "cseq" (create-seq T/log/entry-; n is <<"logn", t>>) |           *)
(*        "cseqc" (create-seq of a child of n numbered by n's counter:     *)
(*        a leader candidate or a merge assignment) |                      *)
(*        "chkown" (a mutant's check, not a Keeper operation: some         *)
(*        candidate of role n[1] belongs to process n[2]);                 *)
(*        "chkid" (CheckStat of a node's modification identity, abstracted *)
(*        by its version and data in the bounded lifecycle histories)      *)
(*   n    node identifier                                                  *)
(*   v    expected version (-1: any)                                       *)
(*   d    data of a create or a set; the log entry of a "cseq"             *)
(*   keep TRUE: a set keeps the data (a same-value set)                    *)
(*   lb   label of the operation in its write, used by the committer to    *)
(*        interpret a failure ("guard", "fence", "dedup", ...)             *)
(***************************************************************************)
Op(o, n, v, d, lb) == [o |-> o, n |-> n, v |-> v, d |-> d, keep |-> FALSE, lb |-> lb]
OpKeep(o, n, v, lb) == [o |-> o, n |-> n, v |-> v, d |-> "", keep |-> TRUE, lb |-> lb]

VerOK(zk, n, v) == v = -1 \/ zk[n].v = v

\* One operation applied to the uncommitted state [zk, lg] of a multi.
\* Returns [err, zk, lg].
Step(op, zk, lg) ==
    LET n == op.n
        z == Len(lg)
        ok(zk2, lg2) == [err |-> "ZOK", zk |-> zk2, lg |-> lg2]
        no(e)        == [err |-> e, zk |-> zk, lg |-> lg]
    IN CASE op.o = "create" ->
              IF n \in DOMAIN zk THEN no("ZNODEEXISTS")
              ELSE IF ~ParentExists(zk, n) THEN no("ZNONODE")
              ELSE ok(zk @@ (n :> [v |-> 0, d |-> op.d, cz |-> z]), lg)
         [] op.o = "cine" ->
              IF n \in DOMAIN zk THEN ok(zk, lg)
              ELSE IF ~ParentExists(zk, n) THEN no("ZNONODE")
              ELSE ok(zk @@ (n :> [v |-> 0, d |-> op.d, cz |-> z]), lg)
         [] op.o = "set" ->
              IF n \notin DOMAIN zk THEN no("ZNONODE")
              ELSE IF ~VerOK(zk, n, op.v) THEN no("ZBADVERSION")
              ELSE ok([zk EXCEPT ![n] = [v |-> @.v + 1,
                                         d |-> IF op.keep THEN @.d ELSE op.d,
                                         cz |-> @.cz]], lg)
         [] op.o = "check" ->
              IF n \notin DOMAIN zk THEN no("ZNONODE")
              ELSE IF ~VerOK(zk, n, op.v) THEN no("ZBADVERSION")
              ELSE ok(zk, lg)
         [] op.o = "chkid" ->
              IF n \notin DOMAIN zk THEN no("ZNONODE")
              ELSE IF ~VerOK(zk, n, op.v) \/ zk[n].d # op.d THEN no("ZBADVERSION")
              ELSE ok(zk, lg)
         [] op.o = "chkabs" ->
              IF n \in DOMAIN zk THEN no("ZNODEEXISTS") ELSE ok(zk, lg)
         [] op.o = "remove" ->
              IF n \notin DOMAIN zk THEN no("ZNONODE")
              ELSE IF ~VerOK(zk, n, op.v) THEN no("ZBADVERSION")
              ELSE IF HasChildren(zk, n) THEN no("ZNOTEMPTY")
              ELSE ok(Without(zk, n), lg)
         [] op.o = "tryrm" ->
              IF n \notin DOMAIN zk \/ ~VerOK(zk, n, op.v) \/ HasChildren(zk, n)
              THEN ok(zk, lg)
              ELSE ok(Without(zk, n), lg)
         [] op.o = "cseq" ->
              IF n \notin DOMAIN zk THEN no("ZNONODE")
              ELSE ok(zk, Append(lg, [op.d EXCEPT !.z = z]))
         [] op.o = "cseqc" ->
              IF n \notin DOMAIN zk THEN no("ZNONODE")
              ELSE LET k == zk[n].d.ctr
                   IN ok([zk EXCEPT ![n].d.ctr = k + 1]
                         @@ (SeqChild(n, k) :> [v |-> 0, d |-> op.d, cz |-> z]), lg)
         [] op.o = "chkown" ->
              IF \E m \in DOMAIN zk : m[1] = "cand" /\ m[2] = n[1] /\ zk[m].d.p = n[2]
              THEN ok(zk, lg) ELSE no("ZNONODE")

\* Whether an operation alone would succeed on a state; used by outcome
\* resolution to read a guard after sync (protocol specification 3.6 step 1).
OpOK(zk, lg, op) == Step(op, zk, lg).err = "ZOK"

RECURSIVE RunOps(_, _, _, _)
\* Applies ops[i..] in order.  Result: [ok, i (failing index or 0), err,
\* lb (label of the failing operation), zk, lg].
RunOps(ops, i, zk, lg) ==
    IF i > Len(ops)
    THEN [ok |-> TRUE, i |-> 0, err |-> "ZOK", lb |-> "", zk |-> zk, lg |-> lg]
    ELSE LET r == Step(ops[i], zk, lg)
         IN IF r.err # "ZOK"
            THEN [ok |-> FALSE, i |-> i, err |-> r.err, lb |-> ops[i].lb, zk |-> zk, lg |-> lg]
            ELSE RunOps(ops, i + 1, r.zk, r.lg)

\* K1, K3: on failure nothing changes.  lg is the log of the table that the
\* multi's "cseq" operations append to (a multi appends to one log at most,
\* except M-OP-COMMIT-MOVE, for which see MultiLogs).
Multi(ops, zk, lg) ==
    LET r == RunOps(ops, 1, zk, lg)
    IN IF r.ok THEN r ELSE [r EXCEPT !.zk = zk, !.lg = lg]

RECURSIVE RunOpsLogs(_, _, _, _, _)
RunOpsLogs(ops, i, zk, lgs, t) ==
    IF i > Len(ops)
    THEN [ok |-> TRUE, i |-> 0, err |-> "ZOK", lb |-> "", zk |-> zk, lgs |-> lgs]
    ELSE LET x == IF ops[i].o = "cseq" THEN ops[i].n[2] ELSE t
             r == Step(ops[i], zk, lgs[x])
         IN IF r.err # "ZOK"
            THEN [ok |-> FALSE, i |-> i, err |-> r.err, lb |-> ops[i].lb, zk |-> zk, lgs |-> lgs]
            ELSE RunOpsLogs(ops, i + 1, r.zk, [lgs EXCEPT ![x] = r.lg], t)

\* A multi whose "cseq" operations append to the logs of several tables; lgs
\* is the function of all logs.  K1, K3: all of them change, or none.
MultiLogs(ops, zk, lgs, t) ==
    LET r == RunOpsLogs(ops, 1, zk, lgs, t)
    IN IF r.ok THEN r ELSE [r EXCEPT !.zk = zk, !.lgs = lgs]

=============================================================================
