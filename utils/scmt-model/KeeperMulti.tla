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
(*     under T/log, T/log never removed) makes the counter equal to the    *)
(*     length of the log, so the log is a sequence here.  M-LOG-DELETE     *)
(*     removes a prefix; SCMT keeps the whole sequence as the history of   *)
(*     the log and tracks the deleted prefix separately (part 2).          *)
(* K3  A failed multi changes nothing, including the log counter.          *)
(* K5  set / check / remove with an expected version; -1 matches any.      *)
(* K6  check-absent (CheckNotExists) fails with ZNODEEXISTS.               *)
(* K7  create-if-absent (CreateIfNotExists).                               *)
(* K8  remove fails with ZNONODE, ZBADVERSION, ZNOTEMPTY; create fails     *)
(*     with ZNONODE (no parent) or ZNODEEXISTS.  TRY_REMOVE returns ZOK    *)
(*     without removing anything on a missing node, a version mismatch,    *)
(*     or children.                                                        *)
(* K13 czxid grows in Raft order.  The model stamps a created node with    *)
(*     the length of the log at that point, which grows in Raft order as   *)
(*     well; the only reader of creation order (M-DEDUP-CLEAR) compares    *)
(*     deduplication nodes, each created by a multi that also appends a    *)
(*     group, with the sequence number of a log header.                    *)
(*                                                                         *)
(* The store is a function from node identifiers to records                *)
(* [v |-> data version, d |-> data, cz |-> czxid].  A node identifier is a *)
(* tuple whose first component names the family of the node:               *)
(*   <<"meta">>, <<"lay">>, <<"mf">>, <<"tf">>  T/metadata, T/layout_version,*)
(*                                  T/mutation_fence, T/table_fence        *)
(*   <<"fen", q>>, <<"pfen", q>>    T/fences/<q>, T/patch_fences/<q>       *)
(*   <<"part", u>>                  T/parts/<u>                            *)
(*   <<"bs", b>>, <<"refs", b>>, <<"ref", b, id>>                          *)
(*                                  R/blobsets/<b>, its refs, a reference: *)
(*                                  id is a part UUID, <<"op", o, 0>>      *)
(*                                  (op-<o>), or <<"bk", o, 0>> (backup-)  *)
(*   <<"att", b>>                   R/nodes/<owner>/attempts/<b>           *)
(*   <<"dq", q>>, <<"dh", q, h>>    T/dedup/<q>, T/dedup/<q>/<h>           *)
(* and, from part 2 (P0.3) on:                                             *)
(*   <<"gch">>, <<"snap">>          T/gc_horizon, T/snapshot               *)
(*   <<"gen">>, <<"latch">>         R/gc_generation, R/gc/latch            *)
(*   <<"rdr", x, r>>                T/readers/<r> of query node x          *)
(*                                  (ephemeral: its data names the session)*)
(*   <<"op", o>>, <<"opb", o>>, <<"opbk", o, k>>                           *)
(*                                  T/ops/<o>, its batches, batch k        *)
(*   <<"rop", o>>                   the restore record of operation o      *)
(*   <<"bk", o>>, <<"bkb", o>>, <<"bkbk", o, k>>                           *)
(*                                  R/backups/<id> of the backup made by   *)
(*                                  operation o, its batches, batch k      *)
(*   <<"rel", id>>                  R/gc/released/<id>                     *)
(* Parents that always exist while the table exists (T/parts, T/fences,    *)
(* R/blobsets, T/readers, R/gc/released, ...) are not represented.         *)
(***************************************************************************)
EXTENDS Naturals, Integers, Sequences, FiniteSets, TLC

\* The parent of a node, where it matters: for ZNONODE on create and
\* ZNOTEMPTY on remove.
Parent(n) ==
    CASE n[1] = "ref"  -> <<"refs", n[2]>>
      [] n[1] = "refs" -> <<"bs", n[2]>>
      [] n[1] = "dh"   -> <<"dq", n[2]>>
      [] n[1] = "opb"  -> <<"op", n[2]>>
      [] n[1] = "opbk" -> <<"opb", n[2]>>
      [] n[1] = "bkb"  -> <<"bk", n[2]>>
      [] n[1] = "bkbk" -> <<"bkb", n[2]>>
      [] OTHER         -> <<"root">>

ParentExists(zk, n) == Parent(n) = <<"root">> \/ Parent(n) \in DOMAIN zk

HasChildren(zk, n) == \E m \in DOMAIN zk : Parent(m) = n

Without(zk, n) == [m \in DOMAIN zk \ {n} |-> zk[m]]

(***************************************************************************)
(* Operations.  Every operation is a record with the same fields:          *)
(*   o    "create" | "cine" (create-if-absent) | "set" | "check" |         *)
(*        "chkabs" (check-absent) | "remove" | "tryrm" (TRY_REMOVE) |      *)
(*        "cseq" (create-seq T/log/entry-)                                 *)
(*   n    node identifier (ignored by "cseq")                              *)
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
              ok(zk, Append(lg, [op.d EXCEPT !.z = z]))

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

\* K1, K3: on failure nothing changes.
Multi(ops, zk, lg) ==
    LET r == RunOps(ops, 1, zk, lg)
    IN IF r.ok THEN r ELSE [r EXCEPT !.zk = zk, !.lg = lg]

=============================================================================
