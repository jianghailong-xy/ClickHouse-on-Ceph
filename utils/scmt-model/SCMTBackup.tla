------------------------------ MODULE SCMTBackup ------------------------------
(***************************************************************************)
(* Model of the restore commit and of in-place backups (plan item P5.5) of *)
(* the catalog protocol of SharedCatalogMergeTree: creation, restore in    *)
(* batches, deletion, and completion by GC.                                *)
(*                                                                         *)
(* Source of truth: design/clickhouse-on-ceph-protocol.md, sections 9.2 -  *)
(* 9.7, 3.7, and 8.6 - 8.10.  Every write below is named by its identifier *)
(* there and builds its operation list; KeeperMulti interprets it.         *)
(*                                                                         *)
(* SCMT.tla has an early form of these writes: one restore batch without a *)
(* blobset of its own, no FENCE-CHECK, and no lost answers.  This module   *)
(* models the writes of P5.5 in full, and only what they touch:            *)
(*                                                                         *)
(*   - a source table "src" with NB parts, one per blobset, which can be   *)
(*     dropped and purged while the backup refers to its blobsets;         *)
(*   - a target table "dst" with a log, a range fence and layout_version;  *)
(*   - the owner of the backup, the owner of the restore, the user who     *)
(*     deletes the backup, and GC in leader terms 1..Terms.                *)
(*                                                                         *)
(* Lost answers.  Every write of every actor either is applied and         *)
(* answered in one step, or its answer is lost (at most MaxLost times):    *)
(* the request stays in net, may be applied at any later time or never     *)
(* (K12), and the actor resolves the unknown outcome by section 3.7.  A    *)
(* write that is applied late is also a write of a process that read       *)
(* Keeper long ago, so the late requests of a GC leader that lost its      *)
(* fence are among them.                                                   *)
(*                                                                         *)
(* An actor can stop for good at every step: no step of an owner or of the *)
(* user is ever forced, and GC may declare any owner dead at any time      *)
(* (section 8.4: liveness of owners is hygiene, not safety).               *)
(***************************************************************************)
EXTENDS KeeperMulti

CONSTANTS
    NB,         \* blobsets of the source, reference batches, restore batches
    Terms,      \* GC leader terms: Terms - 1 leaders lose their fence
    MaxLost,    \* lost answers in one behaviour
    On,         \* actors and adversaries switched on (see README.md)
    Bugs        \* pre-fix forms and mutants; {} checks the protocol

VARIABLES
    zk,     \* Keeper nodes (KeeperMulti)
    log,    \* T/log of dst: groups, one entry each ("attach", "drop", "alter")
    net,    \* requests whose answer was lost and that Keeper has not processed
    lost,   \* lost answers so far
    ow,     \* the owner of the backup
    rs,     \* the owner of the restore
    term,   \* the current GC leader term; smaller terms are zombie leaders
    src,    \* the parts of src: "live" or "dropped"
    pend,   \* parts removed from a catalog that GC still has to process (8.10)
    del,    \* history: blobsets whose objects were deleted
    gv,     \* history: failures of GC and the user that the protocol excludes
    hv      \* history for the invariants

vars == <<zk, log, net, lost, ow, rs, term, src, pend, del, gv, hv>>

-----------------------------------------------------------------------------
(* Names *)

Ks == 1..NB
SB(k) == <<"b", k>>             \* blobset k of the source (and of the backup)
SP(k) == <<"s", k>>             \* source part k, which reads SB(k)
RB(j, a) == <<"r", j, a>>       \* b' of batch j of the restore, attempt a; also the UUID of its part
OPR == <<"op", "o">>            \* T_s/ops/<o>, and refs/op-<o>
BK == <<"bk", "o">>             \* R/backups/<id>, and refs/backup-<id>
ROP(i) == <<"rop", i>>          \* T_r/ops/<o>, the restore record of operation ID i
LOGN(t) == <<"logn", t>>
GCH == <<"gch", "src">>         \* gc_horizon of src; pos 1: past the drop of its parts

Has(n) == n \in DOMAIN zk
St(n) == IF Has(n) THEN zk[n].d.st ELSE "none"
BsSt(b) == St(<<"bs", b>>)
Referenced(b) == HasChildren(zk, <<"refs", b>>)
Batches(fam) == {n \in DOMAIN zk : n[1] = fam}      \* "opbk" or "bkbk"
RelNodes == {n \in DOMAIN zk : n[1] = "rel"}
RopIds == {n[2] : n \in {m \in DOMAIN zk : m[1] = "rop"}}
NodeBs == {n[2] : n \in {m \in DOMAIN zk : m[1] = "bs"}}

RECURSIVE Flat(_, _, _)
Flat(F(_), i, n) == IF i > n THEN <<>> ELSE F(i) \o Flat(F, i + 1, n)
Max2(a, b) == IF a > b THEN a ELSE b

\* The applied state of dst at the tip of its log: a DROP PARTITION covers
\* every part added before it.
LastDrop == LET D == {i \in 1..Len(log) : log[i].t = "drop"} IN IF D = {} THEN 0 ELSE CHOOSE i \in D : \A x \in D : x <= i
LiveDst == {log[i].u : i \in {x \in (LastDrop + 1)..Len(log) : log[x].t = "attach"}}
PartBss(u) == IF u[1] = "s" THEN {SB(u[2])} ELSE {u, SB(u[2])}
Logged(j) == {i \in 1..Len(log) : log[i].t = "attach" /\ log[i].u[2] = j}

-----------------------------------------------------------------------------
(***************************************************************************)
(* History.  m = [k, a, t]: the kind of an applied write, its argument,    *)
(* and the GC term that issued it (0: not GC).                             *)
(*   opAb, ropAb  the operation, the restore records, abandoned while      *)
(*                their owner held them                                    *)
(*   late         commits of an operation applied after its abandonment    *)
(*   act, udel    the backup became active; the user deleted it            *)
(*   top, ovl     the highest GC term that wrote; an earlier one wrote     *)
(*                after it                                                 *)
(***************************************************************************)
M(k, a, t) == [k |-> k, a |-> a, t |-> t]
OwHolds == ow.ph \notin {"init", "end"}
RsHolds(i) == rs.id = i /\ rs.ph \notin {"init", "start"}
Hist(m) ==
    LET h1 == IF m.t = 0 THEN hv ELSE [hv EXCEPT !.top = Max2(@, m.t), !.ovl = @ \/ m.t < hv.top]
    IN CASE m.k = "opab"  -> [h1 EXCEPT !.opAb = @ \/ OwHolds]
         [] m.k = "ropab" -> [h1 EXCEPT !.ropAb = IF RsHolds(m.a) THEN @ \cup {m.a} ELSE @]
         [] m.k = "act"   -> [h1 EXCEPT !.act = TRUE, !.late = IF hv.opAb THEN @ \cup {"activate"} ELSE @]
         [] m.k = "batch" -> [h1 EXCEPT !.late = IF m.a \in hv.ropAb THEN @ \cup {"batch"} ELSE @]
         [] m.k = "udel"  -> [h1 EXCEPT !.udel = TRUE]
         [] OTHER         -> h1

\* A write that is applied (or fails) and answered; res is Multi(ops, ...).
Done(res, m) == /\ zk' = res.zk /\ log' = res.lg
                /\ hv' = IF res.ok THEN Hist(m) ELSE hv
                /\ UNCHANGED <<net, lost>>
\* A write whose answer is lost: it stays in flight.
Lose(ops, m) == /\ lost < MaxLost /\ lost' = lost + 1
                /\ net' = net \cup {[n |-> lost + 1, ops |-> ops, m |-> m]}
                /\ UNCHANGED <<zk, log, hv>>
Run(ops) == Multi(ops, zk, log)

\* Keeper processes a request of a lost connection, at any later time.
Deliver == \E r \in net :
    LET res == Run(r.ops)
    IN /\ zk' = res.zk /\ log' = res.lg
       /\ hv' = IF res.ok THEN Hist(r.m) ELSE hv
       /\ net' = net \ {r}
       /\ UNCHANGED <<lost, ow, rs, term, src, pend, del, gv>>

-----------------------------------------------------------------------------
(***************************************************************************)
(* The owner of the backup.  Fields: ph phase; k batch; w version of the   *)
(* record it last wrote; l the outcome of the last write of this phase is  *)
(* unknown; pl the same for the pin; hz the version of gc_horizon in the   *)
(* pin; out what the BACKUP query reports; v excluded failures it met.     *)
(***************************************************************************)
OW0 == [ph |-> "init", k |-> 1, w |-> 0, l |-> FALSE, pl |-> FALSE, hz |-> 0, out |-> "none", v |-> {}]
OwFail(o) == [o EXCEPT !.ph = "end", !.out = "failed", !.l = FALSE]
OwViol(o, lb) == [o EXCEPT !.ph = "end", !.out = "failed", !.l = FALSE, !.v = @ \cup {lb}]
OwNext(o, ph2) == IF o.k < NB THEN [o EXCEPT !.k = @ + 1, !.l = FALSE]
                  ELSE [o EXCEPT !.k = 1, !.ph = ph2, !.l = FALSE]
OwOnly == UNCHANGED <<rs, term, src, pend, del, gv>>

\* One write of the owner: answered (F gives the owner's next state from
\* the result), or lost (the owner's next state is lst).
OwWrite(ops, m, F(_), lst) ==
    /\ \/ LET res == Run(ops) IN Done(res, m) /\ ow' = F(res)
       \/ Lose(ops, m) /\ ow' = lst
    /\ OwOnly

\* M-OP-PIN (9.2) with the backup record; the source position and the
\* snapshot are in SCMT.tla.  The parts are taken at a position the pin
\* protects, so the horizon has not passed their removal.  When the
\* re-issue of a lost pin fails because gc_horizon has moved, the lost one
\* may have applied and GC may have abandoned and removed its records.  The
\* owner never uses these IDs again (a new operation is a new behaviour of
\* the model): a record created twice repeats its versions, and a late
\* write of GC against the first one would apply to the second.  Pre-fix
\* form PIN_SAME_ID: a new pin with the same IDs.
PinOps(u) == << Op("create", OPR, 0, [st |-> "running"], "guard"),
                Op("create", <<"opb", "o">>, 0, "", "rec"),
                Op("create", BK, 0, [st |-> "writing"], "rec"),
                Op("create", <<"bkb", "o">>, 0, "", "rec"),
                OpKeep("set", GCH, u, "hz"),
                Op("check", LOGN("src"), -1, "", "srclog") >>
PinF(res) == IF res.ok THEN [ow EXCEPT !.ph = "ref", !.k = 1, !.w = 0, !.pl = FALSE]
             ELSE IF res.lb = "hz" /\ (~ow.pl \/ "PIN_SAME_ID" \in Bugs) THEN [ow EXCEPT !.pl = FALSE]
             ELSE IF res.lb = "hz" THEN OwFail([ow EXCEPT !.pl = FALSE])
             ELSE IF res.lb = "srclog" THEN OwFail([ow EXCEPT !.pl = FALSE])
             ELSE OwViol(ow, "pin")
OwPin ==
    /\ ow.ph = "init"
    /\ IF ~ow.pl
       THEN /\ Has(GCH) /\ zk[GCH].d.pos = 0 /\ Has(LOGN("src"))
            /\ OwWrite(PinOps(zk[GCH].v), M("pin", 0, 0), PinF, [ow EXCEPT !.pl = TRUE, !.hz = zk[GCH].v])
       ELSE IF Has(OPR)     \* 3.7: the record exists means applied
       THEN /\ ow' = IF St(OPR) = "running" THEN [ow EXCEPT !.ph = "ref", !.k = 1, !.w = zk[OPR].v, !.pl = FALSE]
                     ELSE OwFail([ow EXCEPT !.pl = FALSE])
            /\ OwOnly /\ UNCHANGED <<zk, log, net, lost, hv>>
       ELSE OwWrite(PinOps(ow.hz), M("pin", 0, 0), PinF, ow)    \* the identical write again

\* M-OP-REF (9.3) of batch k; after an unknown outcome as create-if-absent.
RefOps(k, again) ==
    LET c == IF again THEN "cine" ELSE "create"
    IN << Op("check", OPR, ow.w, "", "guard"),
          Op(c, <<"opbk", "o", k>>, 0, [bss |-> {SB(k)}], "batch"),
          Op(c, <<"ref", SB(k), OPR>>, 0, "", "ref") >>
OwRef == /\ ow.ph = "ref"
         /\ OwWrite(RefOps(ow.k, ow.l), M("ref", 0, 0),
                    LAMBDA res : IF res.ok THEN OwNext(ow, "convert")
                                 ELSE IF res.lb = "guard" THEN OwFail(ow) ELSE OwViol(ow, "ref"),
                    [ow EXCEPT !.l = TRUE])

\* M-OP-BACKUP-CONVERT (9.7) of batch k; after an unknown outcome the
\* creates are create-if-absent and only what still exists is removed.
ConvertOps(k, again) ==
    LET c   == IF again THEN "cine" ELSE "create"
        opr == <<"ref", SB(k), OPR>>
        opb == <<"opbk", "o", k>>
    IN (IF "CONVERT_NO_CHECK" \in Bugs THEN <<>> ELSE << Op("check", OPR, ow.w, "", "guard") >>)
       \o (IF "CONVERT_NO_BATCH" \in Bugs THEN <<>>
           ELSE << Op(c, <<"bkbk", "o", k>>, 0, [bss |-> {SB(k)}], "batch") >>)
       \o (IF "NO_BACKUP_REF" \in Bugs THEN <<>> ELSE << Op(c, <<"ref", SB(k), BK>>, 0, "", "ref") >>)
       \o (IF again /\ ~Has(opr) THEN <<>> ELSE << Op("remove", opr, -1, "", "opref") >>)
       \o (IF again /\ ~Has(opb) THEN <<>> ELSE << Op("remove", opb, -1, "", "opbatch") >>)
OwConvert == /\ ow.ph = "convert"
             /\ OwWrite(ConvertOps(ow.k, ow.l), M("convert", 0, 0),
                        LAMBDA res : IF res.ok THEN OwNext(ow, "activate")
                                     ELSE IF res.lb = "guard" THEN OwFail(ow) ELSE OwViol(ow, "convert"),
                        [ow EXCEPT !.l = TRUE])

\* M-BACKUP-ACTIVATE (9.7).  Resolution of an unknown outcome (3.7) by the
\* operation's record: committed at w + 1 means applied, unchanged means
\* re-issue.  Otherwise GC changed the record, possibly after the write had
\* applied, and only the backup's record tells: active means applied.
\* Pre-fix form ACTIVATE_BY_RECORD: anything else means not applied.
ActivateOps == << Op("set", OPR, IF "ACTIVATE_ANY_VERSION" \in Bugs THEN -1 ELSE ow.w, [st |-> "committed"], "guard"),
                  Op("set", BK, 0, [st |-> "active"], "backup") >>
Activated(o) == [o EXCEPT !.ph = "finish", !.w = @ + 1, !.l = FALSE, !.out = "ok"]
OwActivate ==
    /\ ow.ph = "activate"
    /\ LET mine == Has(OPR) /\ zk[OPR].v = ow.w
           F(res) == IF res.ok THEN Activated(ow)
                     ELSE IF res.lb = "guard" THEN [ow EXCEPT !.l = TRUE] ELSE OwViol(ow, "activate")
       IN IF ow.l /\ ~mine
          THEN /\ ow' = IF Has(OPR) /\ zk[OPR].v = ow.w + 1 /\ St(OPR) = "committed" THEN Activated(ow)
                        ELSE IF St(BK) = "active" /\ "ACTIVATE_BY_RECORD" \notin Bugs THEN Activated(ow)
                        ELSE OwFail(ow)
               /\ OwOnly /\ UNCHANGED <<zk, log, net, lost, hv>>
          ELSE OwWrite(ActivateOps, M("act", 0, 0), F, [ow EXCEPT !.l = TRUE])

\* The end of a finished backup: M-OP-RELEASE of every batch that the
\* operation still has (a late copy of M-OP-REF can create one again after
\* its conversion, because neither write changes the operation's version;
\* pre-fix form FINISH_ONLY: not expected), then M-OP-FINISH.  A record
\* that is gone or changed: GC took over.
FinishOps ==
    LET bn == CHOOSE n \in Batches("opbk") : TRUE
    IN IF Batches("opbk") # {} /\ "FINISH_ONLY" \notin Bugs
       THEN << Op("check", OPR, ow.w, "", "guard"),
               Op("remove", <<"ref", SB(bn[3]), OPR>>, -1, "", "ref"),
               Op("remove", bn, -1, "", "batch"),
               Op("create", <<"rel", <<"op", bn[3]>>>>, 0, [bss |-> {SB(bn[3])}], "rel") >>
       ELSE << Op("remove", <<"opb", "o">>, -1, "", "batches"), Op("remove", OPR, ow.w, "", "guard") >>
OwFinish ==
    /\ ow.ph = "finish"
    /\ IF ~(Has(OPR) /\ zk[OPR].v = ow.w)
       THEN ow' = [ow EXCEPT !.ph = "end"] /\ OwOnly /\ UNCHANGED <<zk, log, net, lost, hv>>
       ELSE OwWrite(FinishOps, M("finish", 0, 0),
                    LAMBDA res : IF ~res.ok THEN [OwViol(ow, "finish") EXCEPT !.out = "ok"]
                                 ELSE IF OPR \in DOMAIN res.zk THEN ow ELSE [ow EXCEPT !.ph = "end"],
                    ow)

\* M-OP-ABANDON-OWN (9.5) of a BACKUP that failed or was cancelled at any
\* step; not while a lost M-BACKUP-ACTIVATE can still apply (3.7: an issuer
\* never gives up a write while a lost copy of it can still apply).
OwGiveUp ==
    /\ "giveup" \in On
    /\ ow.ph \in {"ref", "convert", "abandon"} \/ (ow.ph = "activate" /\ ~ow.l)
    /\ IF Has(OPR) /\ zk[OPR].v = ow.w
       THEN OwWrite(<< Op("set", OPR, ow.w, [st |-> "abandoned"], "guard") >>, M("opab", 0, 0),
                    LAMBDA res : OwFail(ow), [ow EXCEPT !.ph = "abandon", !.l = TRUE])
       ELSE ow' = OwFail(ow) /\ OwOnly /\ UNCHANGED <<zk, log, net, lost, hv>>

OwnerNext == "backup" \in On /\ (OwPin \/ OwRef \/ OwConvert \/ OwActivate \/ OwFinish \/ OwGiveUp)

-----------------------------------------------------------------------------
(***************************************************************************)
(* The owner of the restore into dst.  Fields: ph phase; id operation ID;  *)
(* w version of its record; y version of the backup read with state        *)
(* active; bf, bl, bp the basis (fence, layout, log length) at the start;  *)
(* j batch, a attempt (blobset and part UUIDs of the batch); l unknown     *)
(* outcome; out what the RESTORE query reports; nap batches that it knows  *)
(* are not applied; v excluded failures.                                   *)
(***************************************************************************)
RS0 == [ph |-> "init", id |-> 1, w |-> 0, y |-> 0, bf |-> 0, bl |-> 0, bp |-> 0, j |-> 1, a |-> 1,
        l |-> FALSE, out |-> "none", nap |-> {}, v |-> {}]
RsOnly == UNCHANGED <<ow, term, src, pend, del, gv>>
RsWrite(ops, m, F(_), lst) ==
    /\ \/ LET res == Run(ops) IN Done(res, m) /\ rs' = F(res)
       \/ Lose(ops, m) /\ rs' = lst
    /\ RsOnly
RsRead(r) == rs' = r /\ RsOnly /\ UNCHANGED <<zk, log, net, lost, hv>>
RsViol(lb) == [rs EXCEPT !.ph = "end", !.out = "failed", !.v = @ \cup {lb}]

\* The reads: the backup is active at version y, the basis of all batches.
RsInit == /\ rs.ph = "init" /\ St(BK) = "active"
          /\ RsRead([rs EXCEPT !.ph = "start", !.y = zk[BK].v, !.bf = zk[<<"fen", "dst">>].v,
                               !.bl = zk[<<"lay", "dst">>].v, !.bp = Len(log)])

\* M-OP-START (9.4).  After an unknown outcome the owner starts again with a
\* new operation ID, as for M-INTENT; the lost record, if it appears, is
\* untracked and is abandoned.  Pre-fix form START_SAME_ID: it adopts the
\* record if it exists, and re-issues the identical write otherwise.
RsStart ==
    /\ rs.ph = "start"
    /\ LET ops == << Op("create", ROP(rs.id), 0, [st |-> "running", batch |-> 0], "guard") >>
           F(res) == IF res.ok THEN [rs EXCEPT !.ph = "intent", !.w = 0, !.l = FALSE] ELSE RsViol("start")
       IN IF rs.l /\ Has(ROP(rs.id))
          THEN RsRead(IF St(ROP(rs.id)) = "running" THEN [rs EXCEPT !.ph = "intent", !.w = 0, !.l = FALSE]
                      ELSE [rs EXCEPT !.ph = "end", !.out = "failed"])
          ELSE RsWrite(ops, M("start", rs.id, 0), F,
                       IF "START_SAME_ID" \in Bugs THEN [rs EXCEPT !.l = TRUE] ELSE [rs EXCEPT !.id = @ + 1])

\* M-INTENT (8.2) of b' of batch j: never re-issued with the same UUID.
IntentOps(b) == << Op("create", <<"bs", b>>, 0, [st |-> "writing"], "intent"),
                   Op("create", <<"refs", b>>, 0, "", "intent"),
                   Op("create", <<"att", b>>, 0, "", "intent") >>
RsIntent == /\ rs.ph = "intent"
            /\ RsWrite(IntentOps(RB(rs.j, rs.a)), M("intent", 0, 0),
                       LAMBDA res : IF res.ok THEN [rs EXCEPT !.ph = "commit"] ELSE RsViol("intent"),
                       [rs EXCEPT !.a = @ + 1])

\* M-RESTORE-ATTACH (9.7) of batch j.  Reactions: the guard: resolve;
\* COMMIT-BLOBSET (GC abandoned b'), the backup (it is being deleted),
\* LAYOUT-CHECK and FENCE-CHECK (an ALTER or a drop during the restore): the
\* restore fails; ADD-PART: violation.
RestoreOps(j, a) ==
    LET b == RB(j, a)
        g == IF "RESTORE_ANY_VERSION" \in Bugs THEN -1 ELSE rs.w
        refs == IF "RESTORE_NO_SOURCE_REF" \in Bugs THEN <<>> ELSE << Op("create", <<"ref", SB(j), b>>, 0, "", "add") >>
    IN (IF "NO_BATCH_GUARD" \in Bugs THEN <<>>
        ELSE << Op("set", ROP(rs.id), g, [st |-> "running", batch |-> j], "guard") >>)
       \o << Op("set", <<"bs", b>>, 0, [st |-> "committed"], "blobset"), Op("remove", <<"att", b>>, -1, "", "blobset") >>
       \o (IF "RESTORE_NO_BACKUP_CHECK" \in Bugs THEN <<>> ELSE << Op("check", BK, rs.y, "", "backup") >>)
       \o (IF "RESTORE_NO_LAYOUT_CHECK" \in Bugs THEN <<>> ELSE << Op("check", <<"lay", "dst">>, rs.bl, "", "layout") >>)
       \o (IF "RESTORE_NO_FENCE_CHECK" \in Bugs THEN <<>> ELSE << Op("check", <<"fen", "dst">>, rs.bf, "", "fence") >>)
       \o << Op("create", <<"part", b>>, 0, "", "add"), Op("create", <<"ref", b, b>>, 0, "", "add") >> \o refs
       \o << Op("cseq", LOGN("dst"), 0, [t |-> "attach", u |-> b, bp |-> rs.bp, z |-> 0], "group") >>
Applied == LET r == [rs EXCEPT !.l = FALSE, !.w = IF "NO_BATCH_GUARD" \in Bugs THEN @ ELSE @ + 1]
           IN IF rs.j < NB THEN [r EXCEPT !.ph = "intent", !.j = @ + 1, !.a = 1]
              ELSE [r EXCEPT !.ph = "finish", !.out = "ok"]
RsCommit ==
    /\ rs.ph = "commit"
    /\ LET n    == ROP(rs.id)
           same == Has(n) /\ zk[n].v = rs.w
           F(res) == IF res.ok THEN Applied
                     ELSE CASE res.lb = "guard" -> [rs EXCEPT !.l = TRUE]
                            [] res.lb \in {"blobset", "backup", "layout", "fence"} -> [rs EXCEPT !.ph = "undo", !.l = FALSE]
                            [] OTHER -> RsViol(res.lb)
       IN IF ~rs.l \/ same
          THEN \/ RsWrite(RestoreOps(rs.j, rs.a), M("batch", rs.id, 0), F,
                          IF "NO_RESOLVE" \in Bugs THEN [rs EXCEPT !.ph = "end", !.out = "failed", !.nap = rs.j..NB]
                          ELSE [rs EXCEPT !.l = TRUE])
               \* "fresh": a new blobset and new part UUIDs after an unknown
               \* outcome.  The protocol never does it (9.7); the guard alone
               \* must keep the batch from being committed twice.
               \/ /\ "fresh" \in On /\ rs.l
                  /\ RsRead([rs EXCEPT !.ph = "intent", !.a = @ + 1, !.l = FALSE])
          ELSE RsRead(IF Has(n) /\ zk[n].v = rs.w + 1 /\ St(n) = "running" /\ zk[n].d.batch = rs.j THEN Applied
                      ELSE [rs EXCEPT !.ph = "undo", !.l = FALSE])

\* A restore that failed: M-ABANDON-OWN of b' (8.3), which makes an unknown
\* outcome definitive, then M-OP-ABANDON-OWN of the record at its version.
RsUndo ==
    /\ rs.ph = "undo"
    /\ LET b == RB(rs.j, rs.a)
       IN IF BsSt(b) = "writing"
          THEN RsWrite(<< Op("set", <<"bs", b>>, 0, [st |-> "abandoned"], "guard"), Op("remove", <<"refs", b>>, -1, "", "refs") >>,
                       M("babandon", 0, 0), LAMBDA res : IF res.ok THEN [rs EXCEPT !.ph = "abort"] ELSE RsViol("undo"), rs)
          ELSE RsRead([rs EXCEPT !.ph = "abort"])
RsAbort ==
    /\ rs.ph = "abort"
    /\ LET n == ROP(rs.id)
           e == [rs EXCEPT !.ph = "end", !.out = "failed", !.nap = {j \in rs.j..NB : Logged(j) = {}}]
       IN IF St(n) = "running"
          THEN RsWrite(<< Op("set", n, zk[n].v, [st |-> "abandoned", batch |-> 0], "guard") >>, M("ropab", rs.id, 0),
                       LAMBDA res : e, rs)
          ELSE RsRead(e)

\* M-OP-FINISH of the restore record; gone or changed: GC took over.
RsFinish ==
    /\ rs.ph = "finish"
    /\ LET n == ROP(rs.id)
       IN IF Has(n) /\ zk[n].v = rs.w
          THEN RsWrite(<< Op("remove", n, rs.w, "", "guard") >>, M("rfinish", 0, 0), LAMBDA res : [rs EXCEPT !.ph = "end"], rs)
          ELSE RsRead([rs EXCEPT !.ph = "end"])

RestoreNext == "restore" \in On /\ (RsInit \/ RsStart \/ RsIntent \/ RsCommit \/ RsUndo \/ RsAbort \/ RsFinish)

-----------------------------------------------------------------------------
(***************************************************************************)
(* Commits of other clients: the drop of the source (its parts leave the   *)
(* catalog; with "purge" the whole table is dropped), and a DROP PARTITION *)
(* or a layout-changing ALTER of dst during the restore, at most one each. *)
(***************************************************************************)
Removed(U) == {<<u, PartBss(u)>> : u \in U}
DropSrc == /\ "srcdrop" \in On /\ src = "live"
           /\ src' = "dropped" /\ pend' = pend \cup Removed({SP(k) : k \in Ks})
           /\ UNCHANGED <<zk, log, net, lost, ow, rs, term, del, gv, hv>>
ClientDst(node, t) ==
    LET res == Run(<< Op("set", node, zk[node].v, "", "fence"),
                      Op("cseq", LOGN("dst"), 0, [t |-> t, u |-> <<"none", 0>>, bp |-> 0, z |-> 0], "group") >>)
    IN zk[node].v = 0 /\ res.ok /\ zk' = res.zk /\ log' = res.lg
DropDst == /\ "dstdrop" \in On /\ ClientDst(<<"fen", "dst">>, "drop")
           /\ pend' = pend \cup Removed(LiveDst)
           /\ UNCHANGED <<net, lost, ow, rs, term, src, del, gv, hv>>
AlterDst == /\ "alter" \in On /\ ClientDst(<<"lay", "dst">>, "alter")
            /\ UNCHANGED <<net, lost, ow, rs, term, src, pend, del, gv, hv>>

-----------------------------------------------------------------------------
(***************************************************************************)
(* The deletion of the backup (9.7), by the user (t = 0) and by GC (a      *)
(* leader term t, with GC-FENCE), possibly both at once, each stopping at  *)
(* any step.  A deleter keeps nothing but what it reads after sync (3.7),  *)
(* so its writes need no state of their own.                               *)
(***************************************************************************)
GCFence(t) == IF "NO_GC_FENCE" \in Bugs THEN <<>>
              ELSE << Op("check", <<"cand", "gc", t>>, -1, "", "gcfence"), Op("check", <<"gen">>, t, "", "gcfence"),
                      Op("chkabs", <<"latch">>, -1, "", "gcfence") >>
Fence(t) == IF t = 0 THEN <<>> ELSE GCFence(t)

\* One write of a deleter or of GC, answered or lost; any failure other
\* than GC-FENCE is one that the protocol excludes.
StoreWrite(t, ops, m) ==
    /\ \/ LET res == Run(Fence(t) \o ops)
          IN Done(res, m) /\ gv' = IF res.ok \/ res.lb = "gcfence" THEN gv ELSE gv \cup {m.k}
       \/ Lose(Fence(t) \o ops, m) /\ UNCHANGED gv
    /\ UNCHANGED <<ow, rs, term, src>>

\* M-BACKUP-DELETE: by the user, of an active backup; by GC (9.6), of a
\* writing backup whose operation is abandoned (mutant GC_DELETES_ACTIVE:
\* also of an active one).
CanBkDelete(t) == IF t = 0 THEN St(BK) = "active"
                  ELSE /\ St(OPR) = "abandoned"
                       /\ St(BK) \in {"writing"} \cup (IF "GC_DELETES_ACTIVE" \in Bugs THEN {"active"} ELSE {})
BkDelete(t) ==
    /\ CanBkDelete(t)
    /\ StoreWrite(t, << Op("set", BK, zk[BK].v, [st |-> "deleting"], "backup") >>, M(IF t = 0 THEN "udel" ELSE "gcdel", 0, t))
    /\ UNCHANGED <<pend, del>>

\* M-BACKUP-RELEASE of a batch, then M-BACKUP-FINISH, of a deleting backup.
\* Every GC round continues them (mutant GC_NO_COMPLETION: only those that GC
\* started, that is, while the abandoned operation leads to them).
CanBkRelease(t) == /\ St(BK) = "deleting"
                   /\ (t > 0 /\ "GC_NO_COMPLETION" \in Bugs) => St(OPR) = "abandoned"
BkRelease(t) ==
    /\ CanBkRelease(t)
    /\ LET yd == zk[BK].v
       IN IF Batches("bkbk") # {}
          THEN \E bn \in Batches("bkbk") :
                  StoreWrite(t, << Op("check", BK, yd, "", "backup"),
                                   Op("remove", <<"ref", SB(bn[3]), BK>>, -1, "", "ref"),
                                   Op("remove", bn, -1, "", "batch") >>
                                \o (IF "RELEASE_NO_RECORD" \in Bugs THEN <<>>
                                    ELSE << Op("create", <<"rel", <<"bk", bn[3]>>>>, 0, [bss |-> zk[bn].d.bss], "rel") >>),
                             M("bkrel", 0, t))
          ELSE StoreWrite(t, << Op("remove", <<"bkb", "o">>, -1, "", "batches"), Op("remove", BK, yd, "", "backup") >>,
                          M("bkfin", 0, t))
    /\ UNCHANGED <<pend, del>>
UserNext == "user" \in On /\ (BkDelete(0) \/ BkRelease(0))

-----------------------------------------------------------------------------
(***************************************************************************)
(* GC.  A new leader (its candidate, then M-GC-GENERATION) takes over at   *)
(* any time; every earlier term goes on as a zombie.  GC keeps nothing     *)
(* between two writes but what it reads after sync.  The Can... and To...  *)
(* operators say when each write has something to do; GCIdle uses them.    *)
(***************************************************************************)
GCTakeover ==
    /\ term < Terms /\ term' = term + 1
    /\ LET res == Run(<< Op("remove", <<"cand", "gc", term>>, -1, "", "cand"),
                         Op("create", <<"cand", "gc", term + 1>>, 0, "", "cand"),
                         Op("set", <<"gen">>, term, "", "gen") >>)
       IN res.ok /\ zk' = res.zk /\ log' = res.lg
    /\ UNCHANGED <<net, lost, ow, rs, src, pend, del, gv, hv>>

\* M-GC-OP-ABANDON (9.6) of the operation or of a restore record.
ToOpAbandon == {n \in {OPR} \cup {ROP(i) : i \in RopIds} : St(n) \in {"running", "committed"}}
GCOpAbandon(t) ==
    \E n \in ToOpAbandon :
        /\ StoreWrite(t, << Op("set", n, zk[n].v, [zk[n].d EXCEPT !.st = "abandoned"], "op") >>,
                      M(IF n = OPR THEN "opab" ELSE "ropab", n[2], t))
        /\ UNCHANGED <<pend, del>>

\* M-GC-OP-CLEANUP (9.6), per batch, then the record.  A backup that is not
\* active is deleted completely before the record is removed, because the
\* record is what leads GC to a writing backup, and because its owner may
\* still re-issue a lost M-OP-PIN, which creates both (mutant
\* CLEANUP_RECORD_FIRST: in any order).
CanOpCleanup == /\ St(OPR) = "abandoned"
                /\ Batches("opbk") # {} \/ St(BK) \in {"none", "active"} \/ "CLEANUP_RECORD_FIRST" \in Bugs
ToRopCleanup == {i \in RopIds : St(ROP(i)) = "abandoned"}
GCOpCleanup(t) ==
    /\ \/ /\ CanOpCleanup
          /\ IF Batches("opbk") # {}
             THEN \E bn \in Batches("opbk") :
                     LET r == <<"ref", SB(bn[3]), OPR>>
                     IN StoreWrite(t, << Op("check", OPR, zk[OPR].v, "", "op") >>
                                      \o (IF Has(r) THEN << Op("remove", r, -1, "", "ref") >> ELSE <<>>)
                                      \o << Op("remove", bn, -1, "", "batch") >>
                                      \o (IF Has(r) THEN << Op("create", <<"rel", <<"op", bn[3]>>>>, 0, [bss |-> zk[bn].d.bss], "rel") >>
                                          ELSE <<>>), M("opclean", 0, t))
             ELSE StoreWrite(t, << Op("remove", <<"opb", "o">>, -1, "", "batches"), Op("remove", OPR, zk[OPR].v, "", "op") >>,
                             M("opclean", 0, t))
       \/ \E i \in ToRopCleanup :
              StoreWrite(t, << Op("remove", ROP(i), zk[ROP(i)].v, "", "op") >>, M("ropclean", 0, t))
    /\ UNCHANGED <<pend, del>>

\* M-HORIZON-ADVANCE of src past the drop of its parts: no operation pins it.
CanHorizon == src = "dropped" /\ Has(GCH) /\ zk[GCH].d.pos = 0 /\ St(OPR) \in {"none", "abandoned"}
GCHorizon(t) ==
    /\ CanHorizon
    /\ StoreWrite(t, << Op("set", GCH, zk[GCH].v, [pos |-> 1], "hz") >>, M("hz", 0, t))
    /\ UNCHANGED <<pend, del>>

\* M-GC-COLLECT-PART (8.6), and step 4 of M-TABLE-PURGE.
Collectable(p) == p[1][1] = "s" => (IF Has(LOGN("src")) THEN zk[GCH].d.pos = 1 ELSE ~Has(OPR))
ToCollect == {p \in pend : Has(<<"part", p[1]>>) /\ Collectable(p)}
GCCollect(t) ==
    \E p \in ToCollect :
        /\ LET B == {b \in p[2] : Has(<<"ref", b, p[1]>>)}
               R(k) == LET b == IF k = 1 THEN SB(p[1][2]) ELSE p[1]
                       IN IF b \in B THEN << Op("remove", <<"ref", b, p[1]>>, -1, "", "ref") >> ELSE <<>>
           IN StoreWrite(t, << Op("remove", <<"part", p[1]>>, 0, "", "record") >> \o Flat(R, 1, 2), M("collect", 0, t))
        /\ UNCHANGED <<pend, del>>

\* The bookkeeping of 8.10: a removed part, or a released record
\* (M-GC-RELEASED), is dropped once each of its blobsets is still
\* referenced or deleted completely.
Settled(B) == \A b \in B : BsSt(b) = "none" \/ (BsSt(b) = "committed" /\ Referenced(b))
ToForget == {p \in pend : ~Has(<<"part", p[1]>>) /\ Settled(p[2])}
ToRelDone == {n \in RelNodes : Settled(zk[n].d.bss) \/ "RELEASED_TOO_EARLY" \in Bugs}
GCPendDone == \E p \in ToForget : /\ pend' = pend \ {p}
                                  /\ UNCHANGED <<zk, log, net, lost, ow, rs, term, src, del, gv, hv>>
GCReleased(t) == \E n \in ToRelDone : /\ StoreWrite(t, << Op("remove", n, -1, "", "rel") >>, M("released", 0, t))
                                      /\ UNCHANGED <<pend, del>>

\* M-GC-DELETE (8.7); ZNOTEMPTY: still referenced, nothing to do.
Cands == UNION {zk[n].d.bss : n \in RelNodes} \cup UNION {p[2] : p \in {x \in pend : ~Has(<<"part", x[1]>>)}}
ToDelete == {b \in Cands : BsSt(b) = "committed" /\ ~Referenced(b)}
GCDelete(t) == \E b \in ToDelete : /\ StoreWrite(t, << Op("set", <<"bs", b>>, 1, [st |-> "deleting"], "state"),
                                                       Op("remove", <<"refs", b>>, -1, "", "refs") >>, M("delete", 0, t))
                                   /\ UNCHANGED <<pend, del>>

\* M-GC-ABANDON (8.8): an attempt whose owner GC declares dead, or that
\* nobody tracks.
ToBsAbandon == {b \in NodeBs : BsSt(b) = "writing"}
GCAbandon(t) == \E b \in ToBsAbandon :
                                  /\ StoreWrite(t, << Op("set", <<"bs", b>>, 0, [st |-> "abandoned"], "state"),
                                                      Op("remove", <<"refs", b>>, -1, "", "refs") >>, M("abandon", 0, t))
                                  /\ UNCHANGED <<pend, del>>

\* The objects of a deleting or abandoned blobset, then
\* M-GC-REMOVE-BLOBSET: a zombie leader deletes objects before its write
\* fails on GC-FENCE.
ToDestroy == {b \in NodeBs : BsSt(b) \in {"deleting", "abandoned"}}
GCDestroy(t) == \E b \in ToDestroy :
    /\ StoreWrite(t, << Op("remove", <<"bs", b>>, IF BsSt(b) = "deleting" THEN 2 ELSE 1, "", "blobset") >>
                     \o (IF BsSt(b) = "abandoned" THEN << Op("remove", <<"att", b>>, -1, "", "attempt") >> ELSE <<>>),
                  M("destroy", 0, t))
    /\ del' = del \cup {b} /\ UNCHANGED pend

\* M-TABLE-PURGE (11.4) of src: step 2 removes the log, so that no operation
\* can pin the table any more; steps 3 and 4 are the actions above (GC may
\* abandon the operation at any time); step 6 removes the rest.
CanPurgeLog == "purge" \in On /\ src = "dropped" /\ Has(LOGN("src"))
CanPurgeRest == "purge" \in On /\ ~Has(LOGN("src")) /\ Has(GCH) /\ ~Has(OPR) /\ \A k \in Ks : ~Has(<<"part", SP(k)>>)
GCPurge(t) ==
    /\ \/ /\ CanPurgeLog
          /\ StoreWrite(t, << Op("remove", LOGN("src"), -1, "", "log") >>, M("purgelog", 0, t))
       \/ /\ CanPurgeRest
          /\ StoreWrite(t, << Op("remove", GCH, -1, "", "rest") >>, M("purgerest", 0, t))
    /\ UNCHANGED <<pend, del>>

GCWrites(t) == \/ BkDelete(t) \/ BkRelease(t) \/ GCOpAbandon(t) \/ GCOpCleanup(t) \/ GCHorizon(t) \/ GCCollect(t)
               \/ GCReleased(t) \/ GCDelete(t) \/ GCAbandon(t) \/ GCDestroy(t) \/ GCPurge(t)

\* The current leader has nothing to do.  Each of its answered writes
\* changes the state: GC-FENCE holds for the current term, and
\* InvBkNoViolation says that nothing else fails.
GCIdle == /\ ~CanBkDelete(term) /\ ~CanBkRelease(term) /\ ~CanOpCleanup /\ ~CanHorizon /\ ~CanPurgeLog /\ ~CanPurgeRest
          /\ ToOpAbandon = {} /\ ToRopCleanup = {} /\ ToCollect = {} /\ ToForget = {} /\ ToRelDone = {}
          /\ ToDelete = {} /\ ToBsAbandon = {} /\ ToDestroy = {}

-----------------------------------------------------------------------------
N0(d) == [v |-> 0, d |-> d, cz |-> 0]
N1(d) == [v |-> 1, d |-> d, cz |-> 0]
RECURSIVE Merge(_, _, _)
Merge(F(_), i, n) == IF i > n THEN [x \in {} |-> 0] ELSE F(i) @@ Merge(F, i + 1, n)
SrcNodes(k) ==
    (<<"bs", SB(k)>> :> N1([st |-> "committed"])) @@ (<<"refs", SB(k)>> :> N0(""))
    @@ (<<"part", SP(k)>> :> N0("")) @@ (<<"ref", SB(k), SP(k)>> :> N0(""))
BkNodes(k) == (<<"bkbk", "o", k>> :> N0([bss |-> {SB(k)}])) @@ (<<"ref", SB(k), BK>> :> N0(""))
\* Without "backup", an active backup exists from the start.
Init ==
    /\ zk = (LOGN("src") :> N0("")) @@ (LOGN("dst") :> N0("")) @@ (GCH :> N0([pos |-> 0]))
            @@ (<<"lay", "dst">> :> N0("")) @@ (<<"fen", "dst">> :> N0(""))
            @@ (<<"lead", "gc">> :> N0("")) @@ (<<"cand", "gc", 1>> :> N0("")) @@ (<<"gen">> :> N1("")) @@ (<<"attc">> :> N0(""))
            @@ Merge(SrcNodes, 1, NB)
            @@ (IF "backup" \in On THEN [x \in {} |-> 0]
                ELSE (BK :> N1([st |-> "active"])) @@ (<<"bkb", "o">> :> N0("")) @@ Merge(BkNodes, 1, NB))
    /\ log = <<>> /\ net = {} /\ lost = 0
    /\ ow = OW0 /\ rs = RS0
    /\ term = 1 /\ src = "live" /\ pend = {} /\ del = {} /\ gv = {}
    /\ hv = [opAb |-> FALSE, ropAb |-> {}, late |-> {}, act |-> "backup" \notin On, udel |-> FALSE, top |-> 0, ovl |-> FALSE]

Next == \/ OwnerNext \/ RestoreNext \/ UserNext \/ DropSrc \/ DropDst \/ AlterDst \/ Deliver
        \/ GCTakeover \/ GCPendDone \/ \E t \in 1..term : GCWrites(t)

-----------------------------------------------------------------------------
(***************************************************************************)
(* Invariants.                                                             *)
(***************************************************************************)

\* No blobset is deleted that a part of a catalog reads, that an active
\* backup lists (its content is what its manifest at the destination says,
\* whatever Keeper holds), or that the owner of a backup in progress copies
\* or refers to while its operation is running.
Held == (IF src = "live" THEN {SB(k) : k \in Ks} ELSE {})
        \cup UNION {PartBss(u) : u \in LiveDst}
        \cup (IF St(BK) = "active" THEN {SB(k) : k \in Ks} ELSE {})
        \cup (IF ow.ph \in {"convert", "activate"} /\ St(OPR) = "running" THEN {SB(k) : k \in Ks} ELSE {})
InvBkNoDeleteReachable == del \cap Held = {}

\* A batch of a restore is committed at most once.
InvBkBatchOnce == \A j \in Ks : Cardinality(Logged(j)) <= 1

\* I-OP: no batch and no activation applies after GC or the owner
\* abandoned the operation that the owner held.
InvBkNoCommitAfterAbandon == hv.late = {}

\* No restored part appears in the target after a drop or a layout-changing
\* ALTER that was committed during the restore.
InvBkRestoreBasis == \A i \in 1..Len(log) : log[i].t = "attach" => \A x \in (log[i].bp + 1)..i : log[x].t = "attach"

\* What the queries report: a BACKUP that succeeded made its backup active,
\* and one that failed leaves no active backup (nobody would delete it); a
\* RESTORE that succeeded committed every batch, and a batch that a failed one
\* knows is not applied never is, now or later.
InvBkOutcome == /\ ow.out = "ok" => hv.act
                /\ ow.out = "failed" => St(BK) # "active"
                /\ rs.out = "ok" => \A j \in Ks : Logged(j) # {}
                /\ \A j \in rs.nap : Logged(j) = {}

\* An active backup is deleted only by its user.
InvBkActiveKept == (hv.act /\ ~hv.udel) => St(BK) = "active"

\* No leak: whatever has to be released can be found by GC.  A blobset
\* without references, or being deleted, is listed by a released record or by
\* a removed part; an attempt has its entry; a reference of a backup or of an
\* operation is listed by one of its batches; a writing backup has the
\* operation record that leads GC to it.
Listed(b) == b \in UNION {zk[n].d.bss : n \in RelNodes} \cup UNION {p[2] : p \in pend}
InvBkTracked ==
    /\ \A b \in NodeBs : CASE BsSt(b) = "committed" -> Referenced(b) \/ Listed(b)
                           [] BsSt(b) = "deleting"  -> Listed(b)
                           [] OTHER                 -> Has(<<"att", b>>)
    /\ \A n \in DOMAIN zk : n[1] = "ref" =>
          /\ n[3] = BK => \E bn \in Batches("bkbk") : n[2] \in zk[bn].d.bss
          /\ n[3] = OPR => \E bn \in Batches("opbk") : n[2] \in zk[bn].d.bss
    /\ St(BK) = "writing" => Has(OPR)

\* No write of an earlier GC leader applies after one of a later leader.
InvBkLeaderTerms == ~hv.ovl

\* Nobody met a failure that the protocol excludes.
InvBkNoViolation == ow.v = {} /\ rs.v = {} /\ gv = {}

-----------------------------------------------------------------------------
(***************************************************************************)
(* Liveness, with fairness of the current GC leader only: every owner and  *)
(* the user may stop for good, and a lost request may never be applied.    *)
(* Every behaviour of the model stops changing (LBkStops: each step uses   *)
(* up a phase, a version, a node, or a lost answer), so weak fairness of   *)
(* the leader is the same as []<>GCIdle.  This form is used because TLC   *)
(* evaluates ENABLED of a multi in time exponential in its length.         *)
(***************************************************************************)
LSpec == Init /\ [][Next]_vars
LBkStops == <>[][FALSE]_vars

\* Once a backup is being deleted, its references and its record go away; in
\* the end every blobset is gone, or is referenced by a part of a catalog or
\* by an active backup.
BkGone == ~Has(BK) /\ \A k \in Ks : ~Has(<<"ref", SB(k), BK>>)
Clean == \A b \in NodeBs : /\ BsSt(b) = "committed"
                           /\ b \in (IF src = "live" THEN {SB(k) : k \in Ks} ELSE {}) \cup UNION {PartBss(u) : u \in LiveDst}
                                    \cup (IF St(BK) = "active" THEN {SB(k) : k \in Ks} ELSE {})
LBkReleased == ([]<>GCIdle) => ((St(BK) = "deleting") ~> BkGone) /\ <>[]Clean

-----------------------------------------------------------------------------
(***************************************************************************)
(* Reachability witnesses: TLC must report each as violated.               *)
(***************************************************************************)
\* A backup became active; a restore committed every batch.
WitBkActive == ~(hv.act /\ ow.out = "ok")
WitBkRestored == rs.out # "ok"
\* A restore stopped after some of its batches, because the backup was
\* deleted, or because the target was dropped or altered.
WitBkRestorePartial == ~(rs.out = "failed" /\ Logged(1) # {} /\ NB \in rs.nap /\ hv.udel)
WitBkRestoreFenced == ~(rs.out = "failed" /\ ~hv.udel /\ hv.ropAb = {1} /\ zk[<<"fen", "dst">>].v = 1)
\* GC completed a deletion that the user started; GC deleted the backup of
\* an abandoned operation; the source was purged under an active backup.
WitBkCompleted == ~(hv.udel /\ ~Has(BK) /\ hv.top > 0 /\ "bk" \in {n[2][1] : n \in RelNodes})
WitBkAbandoned == ~(hv.opAb /\ ~Has(BK) /\ ~Has(OPR) /\ ow.ph = "end")
WitBkPurged == ~(~Has(GCH) /\ St(BK) = "active" /\ ~\E k \in Ks : Has(<<"part", SP(k)>>))
\* A blobset outlived its source because of the backup, and went after it.
WitBkDestroyed == ~(hv.udel /\ SB(1) \in del /\ src = "dropped")
\* GC abandoned the committed operation of an active backup.
WitBkCommittedAbandoned == ~(hv.act /\ St(OPR) = "abandoned" /\ St(BK) = "active")
=============================================================================
