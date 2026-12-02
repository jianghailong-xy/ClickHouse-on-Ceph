-------------------------------- MODULE SCMT --------------------------------
(***************************************************************************)
(* Model of the catalog protocol of SharedCatalogMergeTree.                *)
(*                                                                         *)
(* Part 1 (plan item P0.2): the catalog log with groups, block numbers     *)
(* 2 * seq and 2P + 1, the commits that add, consume, drop, detach, and    *)
(* attach parts, fences from the applied state, layout_version,            *)
(* mutation_fence, and patch fences, with the outcome resolution of every  *)
(* commit.                                                                 *)
(*                                                                         *)
(* Part 2 (plan item P0.3): the blobset state machine with GC steps 1-4    *)
(* and R1-R3 under GC, the GC horizon protocol, snapshots and log          *)
(* truncation, reader registration and the serving gate, multi-step        *)
(* operations (ATTACH / REPLACE PARTITION FROM, in-place backups and       *)
(* restores), with the adversaries these mechanisms exist for: zombie      *)
(* writers and operation owners, lost intents, readers that lose their     *)
(* session (late ephemeral creates, K11), and the races of GC with         *)
(* registrations.  Everything of part 2 is switched off in the             *)
(* configurations of part 1, which behave exactly as before.               *)
(*                                                                         *)
(* Source of truth: design/clickhouse-on-ceph-protocol.md (draft 4); every *)
(* write below is named by its identifier there (M-INSERT, ...) and builds *)
(* exactly the operation list of the specification, in the same order.    *)
(* README.md maps writes to actions, lists the invariants and adversaries, *)
(* and says what is left to P0.4.                                          *)
(*                                                                         *)
(* One table.  Keeper is KeeperMulti.  A client is one logical request     *)
(* (an INSERT block, a merge, DROP PARTITION, ...); it takes its basis     *)
(* from the applied state at the tip of the log when it builds a multi,    *)
(* and the multi may be applied after any number of other commits: the    *)
(* requests in flight are a set, so a committer whose applied state lags   *)
(* behind the tip is the same as a committer whose multi is delayed.  A    *)
(* connection loss leaves a request in flight that may still be applied   *)
(* at any later time (K12), while its client resolves the unknown outcome  *)
(* (protocol specification 3.6).                                           *)
(***************************************************************************)
EXTENDS KeeperMulti

CONSTANTS
    Partitions,     \* partition IDs of the table (buckets included)
    Clients,        \* one client per logical request
    W,              \* W[c]: the request of client c (see README.md)
    MaxLost,        \* connection losses (unknown outcomes) in one behaviour
    MaxRetries,     \* retries of a commit on a new basis
    MaxLog,         \* bound on the length of the log (state constraint)
    Bugs,           \* pre-fix forms and mutants; {} checks the protocol
    Readers,        \* part 2: query nodes serving the table
    Ops,            \* part 2: owners of multi-step operations
    OW,             \* part 2: OW[o], the operation of owner o (see README.md)
    On,             \* part 2: the actors and adversaries switched on (see README.md)
    Lim             \* part 2: bounds [reg, ses, q, scan] (see README.md)

VARIABLES
    log,    \* T/log: log[i + 1] is entry-<i> (seq i); entries below ldel are deleted
    st,     \* applied state at the tip of the log, a function of log (I-LOG)
    zk,     \* all other Keeper nodes of the table and of R (KeeperMulti)
    net,    \* requests sent and not processed by Keeper yet
    cl,     \* state of every client
    lost,   \* connection losses so far
    gc,     \* part 2: the GC leader
    rd,     \* part 2: state of every reader
    op,     \* part 2: state of every operation owner
    objs,   \* part 2: blobsets with objects written after their attempt ended (zombies)
    del,    \* part 2, history: blobsets whose objects were deleted
    ldel,   \* part 2: log entries with a sequence number below ldel are deleted
    dead    \* part 2: Keeper sessions of readers that the server closed, <<x, s>>

vars == <<log, st, zk, net, cl, lost, gc, rd, op, objs, del, ldel, dead>>
p2vars == <<gc, rd, op, objs, del, ldel, dead>>

-----------------------------------------------------------------------------
(* Helpers *)

INF == 1000000
Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
EmptyFcn == [x \in {} |-> 0]
Restrict(f, D) == [x \in DOMAIN f \cap D |-> f[x]]
Override(f, g) == [x \in DOMAIN f \cup DOMAIN g |-> IF x \in DOMAIN g THEN g[x] ELSE f[x]]
RECURSIVE SeqOf(_)
SeqOf(S) == IF S = {} THEN <<>> ELSE LET x == CHOOSE y \in S : TRUE IN <<x>> \o SeqOf(S \ {x})
RECURSIVE Concat(_)
Concat(ss) == IF ss = <<>> THEN <<>> ELSE Head(ss) \o Concat(Tail(ss))
MapCat(sq, F(_)) == Concat([i \in 1..Len(sq) |-> F(sq[i])])
Bump(v) == IF v = -1 THEN 1 ELSE v + 1    \* a fence: absent (-1) -> 1, v -> v + 1

-----------------------------------------------------------------------------
(***************************************************************************)
(* Log entries (protocol specification 5).                                 *)
(*                                                                         *)
(* A header is a record with every field of every group type; the fields  *)
(* a type does not use keep their defaults.  A part node carries the       *)
(* catalog record of its part (5.2).  Records of parts added with block    *)
(* number 2 * seq (ADD_PARTS, ATTACH) have minB = maxB = -1 in the node:   *)
(* the number is known only from path_created, and the applier takes it    *)
(* from the node's sequence number.                                        *)
(*                                                                         *)
(* A part record: uuid, q (partition; for a patch part its base partition),*)
(* patch, minB, maxB, lvl, mut (mutation field of the part name; the data  *)
(* version is mut if non-zero, minB otherwise, as MergeTreePartInfo), lay  *)
(* (layout under which its data was written), bss (blobsets it reads),     *)
(* and the abstract data: rows, a function from row IDs to the set of      *)
(* operations (mutations, lightweight updates, conversions, by commit ID)  *)
(* physically applied to the row; for a patch part, op (its update) and    *)
(* tgt (the rows it updates) and P.                                        *)
(***************************************************************************)
HD == [kind |-> "H", type |-> "", k |-> 0, cid |-> "", z |-> 0, src |-> {}, rk |-> "",
       Q |-> {}, tw |-> FALSE, fv |-> EmptyFcn, tv |-> -1, F |-> {}, m |-> -1, f |-> -1,
       l |-> -1, conv |-> FALSE, P |-> -1, kc |-> "", amap |-> {}]
PN(r) == [kind |-> "P", z |-> 0, rec |-> r]

DV(r) == IF r.mut # 0 THEN r.mut ELSE r.minB

-----------------------------------------------------------------------------
(***************************************************************************)
(* Applied state (protocol specification 5.3, 5.4), and the reference     *)
(* semantics of the rows.                                                  *)
(*                                                                         *)
(* act, det     active and detached parts (uuid -> record)                 *)
(* cov          parts covered by a range drop; their records stay in      *)
(*              Keeper until GC collects them                              *)
(* rem          parts removed from the catalog (3.1): uuid -> [r, bss],    *)
(*              r the removal position; the pending-removal list of 5.4    *)
(*              is the part of it that GC has not collected yet            *)
(* known        every part UUID ever added                                 *)
(* fen, pfen    range and patch fence per partition: -1 absent, else the   *)
(*              version; tf, lay, mf, meta: table fence, layout version,   *)
(*              mutation fence, metadata version; lastConv: the layout set *)
(*              by the latest ALTER_METADATA with conversion commands      *)
(* muts         committed mutations not killed: [cid, v, F, conv, lay];    *)
(*              one is pending while an active part of its partitions has  *)
(*              a lower data version                                       *)
(* killed       commit IDs of killed mutations; convs: committed           *)
(*              conversions [cid, v, lay]                                  *)
(* exp, dexp    the reference: for every row that is logically in the      *)
(*              table (exp) or detached (dexp), the operations that must   *)
(*              be applied to it, derived from the meaning of each group:  *)
(*              a mutation applies to the rows active at its position, a   *)
(*              lightweight update linearized at P to the rows active at   *)
(*              P (design 9.3), a detach keeps a row's value, a drop       *)
(*              removes the row                                            *)
(* skipped, why groups that failed the defense-in-depth checks of 5.3      *)
(***************************************************************************)
NoFence == [q \in Partitions |-> -1]
Empty == [pos |-> -1, act |-> EmptyFcn, det |-> EmptyFcn, cov |-> {}, rem |-> EmptyFcn, known |-> {},
          fen |-> NoFence, pfen |-> NoFence, tf |-> 0, lay |-> 0, mf |-> 0, meta |-> 0,
          lastConv |-> 0, muts |-> {}, killed |-> {}, convs |-> {},
          exp |-> EmptyFcn, dexp |-> EmptyFcn, skipped |-> 0, why |-> {}]

RegAct(S) == {u \in DOMAIN S.act : ~S.act[u].patch}
PatchAct(S) == {u \in DOMAIN S.act : S.act[u].patch}
RowsIn(f, U) == UNION {DOMAIN f[u].rows : u \in U}
PartOfRow(f, U, r) == CHOOSE u \in U : r \in DOMAIN f[u].rows
MutsAbove(S, q, d) == {m \in S.muts : q \in m.F /\ m.v > d}
AddOp(e, R, o) == [r \in DOMAIN e |-> IF r \in R THEN e[r] \cup {o} ELSE e[r]]

\* Records of the part nodes of a group starting at s, block numbers resolved.
NodeRecs(s, nodes) ==
    [j \in 1..Len(nodes) |->
        IF nodes[j].rec.minB = -1
        THEN [nodes[j].rec EXCEPT !.minB = 2 * (s + j), !.maxB = 2 * (s + j)]
        ELSE nodes[j].rec]
AsFcn(rs) == [u \in {rs[j].uuid : j \in 1..Len(rs)} |->
                 rs[CHOOSE j \in 1..Len(rs) : rs[j].uuid = u]]

\* Defense in depth (5.3): the reasons a group is skipped; {} if none.
Checks(S, s, h, NA, n) ==
       (IF h.type \in {"REPLACE_PARTS", "DETACH"} /\ ~(h.src \subseteq DOMAIN S.act)
        THEN {"source not active"} ELSE {})
  \cup (IF h.type = "DROP_DETACHED" /\ ~(h.src \subseteq DOMAIN S.det)
        THEN {"source not detached"} ELSE {})
  \cup (IF h.type = "ATTACH" /\ ~({x[1] : x \in h.amap} \subseteq DOMAIN S.det)
        THEN {"attach source not detached"} ELSE {})
  \cup (IF DOMAIN NA \cap S.known # {} \/ Cardinality(DOMAIN NA) # n
        THEN {"part UUID known"} ELSE {})
  \cup (IF h.type = "DROP_RANGE" /\ \E q \in h.Q : h.fv[q] # Bump(S.fen[q])
        THEN {"range fence version"} ELSE {})
  \cup (IF h.type = "DROP_RANGE" /\ h.tw /\ h.tv # S.tf + 1
        THEN {"table fence version"} ELSE {})
  \cup (IF h.type = "MUTATION" /\ (h.m # S.meta \/ h.f # S.mf + 1)
        THEN {"mutation versions"} ELSE {})
  \cup (IF h.type = "ALTER_METADATA"
           /\ (h.m # S.meta + 1 \/ ~(\/ h.l = S.lay /\ h.f = -1
                                     \/ h.l = S.lay + 1 /\ h.f = S.mf + 1))
        THEN {"alter versions"} ELSE {})
  \cup (IF h.type \in {"PATCH", "DETACH"} /\ \E q \in h.Q : h.fv[q] # Bump(S.pfen[q])
        THEN {"patch fence version"} ELSE {})
  \cup (IF h.type = "PATCH" /\ ~(h.P < s) THEN {"patch P"} ELSE {})

GAddParts(S, NA) ==
    [S EXCEPT !.act = Override(S.act, NA), !.known = S.known \cup DOMAIN NA,
              !.exp = Override(S.exp, [r \in RowsIn(NA, DOMAIN NA) |->
                                         NA[PartOfRow(NA, DOMAIN NA, r)].rows[r]])]

GReplace(S, h, NA) ==
    LET gone == IF h.rk = "drop_part" THEN RowsIn(S.act, h.src) ELSE {}
    IN [S EXCEPT !.act = Override(Restrict(S.act, DOMAIN S.act \ h.src), NA),
                 !.known = S.known \cup DOMAIN NA,
                 !.exp = Restrict(S.exp, DOMAIN S.exp \ gone)]

\* Covers every active part of the partitions (and of their patch partitions)
\* below 2 * s; at s that is all of them (5.3).  The new parts of a
\* REPLACE PARTITION (M-OP-COMMIT-REPLACE) are numbered above (2 * seq).
GDropRange(S, s, h, NA) ==
    LET Qd == IF h.tw THEN Partitions ELSE h.Q
        covered == {u \in DOMAIN S.act : S.act[u].q \in Qd /\ S.act[u].maxB < 2 * s}
        S1 == [S EXCEPT !.act = Restrict(S.act, DOMAIN S.act \ covered),
                        !.cov = S.cov \cup covered,
                        !.fen = [q \in Partitions |-> IF q \in h.Q THEN h.fv[q] ELSE S.fen[q]],
                        !.tf = IF h.tw THEN h.tv ELSE S.tf,
                        !.exp = Restrict(S.exp, DOMAIN S.exp \ RowsIn(S.act, covered))]
    IN IF DOMAIN NA = {} THEN S1 ELSE GAddParts(S1, NA)

GMutation(S, s, h) ==
    LET R == RowsIn(S.act, {u \in RegAct(S) : S.act[u].q \in h.F})
    IN [S EXCEPT !.muts = S.muts \cup {[cid |-> h.cid, v |-> 2 * s, F |-> h.F,
                                       conv |-> FALSE, lay |-> -1]},
                 !.mf = h.f,
                 !.exp = AddOp(S.exp, R, h.cid)]

GKill(S, h) == [S EXCEPT !.muts = {m \in S.muts : m.cid # h.kc}, !.killed = S.killed \cup {h.kc}]

GAlter(S, s, h) ==
    LET R == RowsIn(S.act, RegAct(S))
    IN [S EXCEPT !.meta = h.m, !.lay = h.l, !.mf = IF h.f = -1 THEN S.mf ELSE h.f,
                 !.muts = IF h.conv
                          THEN S.muts \cup {[cid |-> h.cid, v |-> 2 * s, F |-> Partitions,
                                             conv |-> TRUE, lay |-> h.l]}
                          ELSE S.muts,
                 !.convs = IF h.conv THEN S.convs \cup {[cid |-> h.cid, v |-> 2 * s, lay |-> h.l]}
                           ELSE S.convs,
                 !.lastConv = IF h.conv THEN h.l ELSE S.lastConv,
                 !.exp = IF h.conv THEN AddOp(S.exp, R, h.cid) ELSE S.exp]

\* A lightweight update linearized at P applies to the rows that were active
\* at P (its targets); rows detached since are still owed the update.
GPatch(S, h, NA) ==
    LET T == UNION {NA[u].tgt : u \in DOMAIN NA}
        o == h.cid
    IN [S EXCEPT !.act = Override(S.act, NA), !.known = S.known \cup DOMAIN NA,
                 !.pfen = [q \in Partitions |-> IF q \in h.Q THEN h.fv[q] ELSE S.pfen[q]],
                 !.exp = AddOp(S.exp, T, o), !.dexp = AddOp(S.dexp, T, o)]

\* A detached part keeps its rows as they are; mutations not yet applied to
\* it never will be (as in MergeTree: it is re-attached with a new block
\* number above them).  Patches are not dropped from the reference: I-PATCH
\* says none is unapplied.
GDetach(S, h) ==
    LET R == RowsIn(S.act, h.src)
        lostMuts(r) == LET X == S.act[PartOfRow(S.act, h.src, r)]
                       IN {m.cid : m \in MutsAbove(S, X.q, DV(X))}
    IN [S EXCEPT !.act = Restrict(S.act, DOMAIN S.act \ h.src),
                 !.det = Override(S.det, Restrict(S.act, h.src)),
                 !.pfen = [q \in Partitions |-> IF q \in h.Q THEN h.fv[q] ELSE S.pfen[q]],
                 !.exp = Restrict(S.exp, DOMAIN S.exp \ R),
                 !.dexp = Override(S.dexp, [r \in R |-> S.exp[r] \ lostMuts(r)])]

GDropDetached(S, h) ==
    [S EXCEPT !.det = Restrict(S.det, DOMAIN S.det \ h.src),
              !.dexp = Restrict(S.dexp, DOMAIN S.dexp \ RowsIn(S.det, h.src))]

\* ATTACH: parts attached from detached keep their rows (amap); the copies of
\* a multi-step operation or a restore (part 2) bring rows of their own,
\* which hold what their source part physically had (5.1: an attached part
\* gets no pending mutation of the target).
GAttach(S, h, NA) ==
    LET srcs == {x[1] : x \in h.amap}
        R == RowsIn(S.det, srcs)
        NR == RowsIn(NA, DOMAIN NA) \ R
    IN [S EXCEPT !.det = Restrict(S.det, DOMAIN S.det \ srcs),
                 !.act = Override(S.act, NA), !.known = S.known \cup DOMAIN NA,
                 !.dexp = Restrict(S.dexp, DOMAIN S.dexp \ R),
                 !.exp = Override(Override(S.exp, [r \in R |-> S.dexp[r]]),
                                  [r \in NR |-> NA[PartOfRow(NA, DOMAIN NA, r)].rows[r]])]

\* Parts that the group removed from the catalog get their removal position.
WithRem(S, S2, e) ==
    LET recs == S.act @@ S.det
        gone == DOMAIN recs \ (DOMAIN S2.act \cup DOMAIN S2.det)
    IN [S2 EXCEPT !.rem = S.rem @@ [u \in gone |-> [r |-> e, bss |-> recs[u].bss]]]

ApplyGroup(S, s, h, nodes) ==
    LET e   == s + h.k
        NA  == AsFcn(NodeRecs(s, nodes))
        bad == Checks(S, s, h, NA, Len(nodes))
    IN IF h.type = "CREATE_TABLE" THEN [Empty EXCEPT !.pos = 0]
       ELSE IF bad # {} THEN [S EXCEPT !.pos = e, !.skipped = S.skipped + 1, !.why = S.why \cup bad]
       ELSE LET S1 == [S EXCEPT !.pos = e]
                S2 == CASE h.type = "ADD_PARTS"      -> GAddParts(S1, NA)
                        [] h.type = "REPLACE_PARTS"  -> GReplace(S1, h, NA)
                        [] h.type = "DROP_RANGE"     -> GDropRange(S1, s, h, NA)
                        [] h.type = "MUTATION"       -> GMutation(S1, s, h)
                        [] h.type = "KILL_MUTATION"  -> GKill(S1, h)
                        [] h.type = "ALTER_METADATA" -> GAlter(S1, s, h)
                        [] h.type = "PATCH"          -> GPatch(S1, h, NA)
                        [] h.type = "DETACH"         -> GDetach(S1, h)
                        [] h.type = "DROP_DETACHED"  -> GDropDetached(S1, h)
                        [] h.type = "ATTACH"         -> GAttach(S1, h, NA)
            IN WithRem(S1, S2, e)

\* state(p): every group ending at or before p, applied in log order to the
\* empty state; the variable st is state(tip), maintained incrementally.
RECURSIVE FoldTo(_, _, _, _)
FoldTo(lg, p, S, s) ==
    IF s > p THEN S
    ELSE LET h == lg[s + 1]
         IN FoldTo(lg, p, ApplyGroup(S, s, h, SubSeq(lg, s + 2, s + 1 + h.k)), s + h.k + 1)
StateAt(lg, p) == FoldTo(lg, p, Empty, 0)

-----------------------------------------------------------------------------
(***************************************************************************)
(* Fragments of protocol specification 3.4, and the operation lists of    *)
(* the writes.  The label of every operation says what its failure means   *)
(* ("guard" is the one-shot guard of 3.6).                                 *)
(***************************************************************************)
CommitBlobset(b) ==
    << Op("set", <<"bs", b>>, 0, [st |-> "committed"], "guard"),
       Op("remove", <<"att", b>>, -1, "", "attempt") >>

\* M-INTENT: the blobset, its refs container, and the attempt entry, applied
\* atomically together with the writing of the attempt's objects (the
\* objects of a blobset node are implicit: they exist while the node does).
\* Its unknown outcome is the adversary LostIntent of part 2: the writer
\* starts again with a new UUID, and the lost intent, applied later, is an
\* attempt that the process does not track (8.2, 8.3).
Intent(z, b) ==
    z @@ (<<"bs", b>> :> [v |-> 0, d |-> [st |-> "writing"], cz |-> 0])
      @@ (<<"refs", b>> :> [v |-> 0, d |-> [st |-> ""], cz |-> 0])
      @@ (<<"att", b>> :> [v |-> 0, d |-> [st |-> ""], cz |-> 0])

\* M-ABANDON-OWN
AbandonOps(b) ==
    << Op("set", <<"bs", b>>, 0, [st |-> "abandoned"], "guard"),
       Op("remove", <<"refs", b>>, -1, "", "refs") >>

FenceCheck(fen, tf, Q) ==
    MapCat(SeqOf(Q), LAMBDA q : IF fen[q] = -1
                                THEN << Op("chkabs", <<"fen", q>>, -1, "", "fence") >>
                                ELSE << Op("check", <<"fen", q>>, fen[q], "", "fence") >>)
    \o << Op("check", <<"tf">>, tf, "", "fence") >>

FenceBump(fam, fen, Q, lb) ==
    MapCat(SeqOf(Q), LAMBDA q : IF fen[q] = -1
                                THEN << Op("create", <<fam, q>>, 0, "", lb),
                                        Op("set", <<fam, q>>, 0, "", lb) >>
                                ELSE << Op("set", <<fam, q>>, fen[q], "", lb) >>)

WithGuard(ops) == [ops EXCEPT ![1].lb = "guard"]

LayoutCheck(l) == << Op("check", <<"lay">>, l, "", "layout") >>

AddPart(rec, B) ==
    << Op("create", <<"part", rec.uuid>>, 0, [st |-> "active"], "add") >>
    \o MapCat(SeqOf(B), LAMBDA b : << Op("create", <<"ref", b, rec.uuid>>, 0, "", "add") >>)

Group(h, recs) ==
    << Op("cseq", <<"log">>, 0, [h EXCEPT !.k = Len(recs)], "group") >>
    \o [i \in 1..Len(recs) |-> Op("cseq", <<"log">>, 0, PN(recs[i]), "group")]

\* M-INSERT (7.1).  parts: a sequence of [q, subs]; one part per element, one
\* deduplication hash per sub-insert (an asynchronous insert has several).
InsRec(c, a, j, q, subs, l, b) ==
    [uuid |-> <<c, a, j>>, q |-> q, patch |-> FALSE, minB |-> -1, maxB |-> -1, lvl |-> 0,
     mut |-> 0, lay |-> l, bss |-> {b}, rows |-> [r \in {<<h, c>> : h \in subs} |-> {}],
     op |-> "", tgt |-> {}, P |-> -1]

InsOps(c, a, b, parts, l) ==
    LET recs == [j \in 1..Len(parts) |-> InsRec(c, a, j, parts[j].q, parts[j].subs, l, b)]
        qs == {parts[j].q : j \in 1..Len(parts)}
        hashes(q) == UNION {parts[j].subs : j \in {i \in 1..Len(parts) : parts[i].q = q}}
    IN CommitBlobset(b)
       \o MapCat(SeqOf(qs), LAMBDA q :
              << Op("cine", <<"dq", q>>, 0, [st |-> ""], "dedup") >>
              \o MapCat(SeqOf(hashes(q)), LAMBDA h :
                     << Op("create", <<"dh", q, h>>, 0, [st |-> ""], "dedup") >>))
       \o (IF "NO_LAYOUT_CHECK" \in Bugs THEN <<>> ELSE LayoutCheck(l))
       \o MapCat(recs, LAMBDA r : AddPart(r, {b}))
       \o Group([HD EXCEPT !.type = "ADD_PARTS", !.cid = c], recs)

\* Merge predicate of the scheduler (design 8.2, 9.3): source sets of two or
\* more parts of one partition, contiguous in block order, not spanning the
\* version of a pending mutation.
MergeSets(S) ==
    { src \in SUBSET RegAct(S) :
        /\ Cardinality(src) >= 2
        /\ \E q \in Partitions : \A u \in src : S.act[u].q = q
        /\ LET q   == S.act[CHOOSE u \in src : TRUE].q
               lo  == Min({S.act[u].minB : u \in src})
               hi  == Max({S.act[u].maxB : u \in src})
               dlo == Min({DV(S.act[u]) : u \in src})
               dhi == Max({DV(S.act[u]) : u \in src})
           IN /\ \A x \in RegAct(S) \ src :
                     S.act[x].q = q => (S.act[x].maxB < lo \/ S.act[x].minB > hi)
              /\ \/ "NO_MERGE_PREDICATE" \in Bugs
                 \/ ~\E m \in S.muts : q \in m.F /\ dlo < m.v /\ m.v <= dhi }

NextMut(S, q, d) == LET vs == {m.v : m \in MutsAbove(S, q, d)} IN IF vs = {} THEN INF ELSE Min(vs)

\* MERGE result, as FutureMergedMutatedPart::assign: the patches applied are
\* those of upstream getPatchesToApplyOnMerge (above the lowest data version
\* of the sources, below the next pending mutation); the mutation field is
\* the maximum of the sources' and of the applied patch versions.
MergeRes(S, c, a, b, src) ==
    LET q   == S.act[CHOOSE u \in src : TRUE].q
        dlo == Min({DV(S.act[u]) : u \in src})
        AP  == {y \in PatchAct(S) : S.act[y].q = q /\ DV(S.act[y]) > dlo
                                    /\ DV(S.act[y]) < NextMut(S, q, dlo)}
        R   == RowsIn(S.act, src)
        rowOps(r) == LET X == S.act[PartOfRow(S.act, src, r)]
                     IN X.rows[r] \cup {S.act[y].op : y \in {y2 \in AP : r \in S.act[y2].tgt
                                                                   /\ DV(S.act[y2]) > DV(X)}}
    IN [uuid |-> <<c, a, 0>>, q |-> q, patch |-> FALSE,
        minB |-> Min({S.act[u].minB : u \in src}), maxB |-> Max({S.act[u].maxB : u \in src}),
        lvl |-> Max({S.act[u].lvl : u \in src}) + 1,
        mut |-> Max({S.act[u].mut : u \in src} \cup {DV(S.act[y]) : y \in AP}),
        lay |-> Min({S.act[u].lay : u \in src}), bss |-> {b},
        rows |-> [r \in R |-> rowOps(r)], op |-> "", tgt |-> {}, P |-> -1]

\* MUTATE result up to the pending mutation mt: every pending mutation of the
\* partition in (DV, mt.v] and every patch below mt.v is applied (MutateTask
\* reads with patches); it reuses the source's blobsets (R in 7.2).
MutateRes(S, c, a, b, u, mt) ==
    LET X  == S.act[u]
        AM == {m \in S.muts : X.q \in m.F /\ DV(X) < m.v /\ m.v <= mt.v}
        AP == {y \in PatchAct(S) : S.act[y].q = X.q /\ DV(X) < DV(S.act[y]) /\ DV(S.act[y]) < mt.v}
    IN [X EXCEPT !.uuid = <<c, a, 0>>, !.mut = mt.v,
                 !.lay = Max({X.lay} \cup {m.lay : m \in {m2 \in AM : m2.conv}}),
                 !.bss = {b} \cup X.bss,
                 !.rows = [r \in DOMAIN X.rows |->
                              X.rows[r] \cup {m.cid : m \in AM}
                                        \cup {S.act[y].op : y \in {y2 \in AP : r \in S.act[y2].tgt}}]]

\* M-MERGE (7.2); fen, tf, l: the versions of the basis.
MergeOps(c, b, src, res, kind, fen, tf, l) ==
    CommitBlobset(b)
    \o (IF "NO_FENCE_CHECK" \in Bugs THEN <<>> ELSE FenceCheck(fen, tf, {res.q}))
    \o LayoutCheck(l)
    \o MapCat(SeqOf(src), LAMBDA u :
          << Op("remove", <<"part", u>>, IF "MERGE_ANY_VERSION" \in Bugs THEN -1 ELSE 0, "", "consume") >>)
    \o AddPart(res, res.bss)
    \o Group([HD EXCEPT !.type = "REPLACE_PARTS", !.cid = c, !.src = src, !.rk = kind], <<res>>)

\* M-PART-DROP (7.3): DROP PART of a regular part, or the removal of an
\* obsolete patch part (no regular part of its partition below its version).
Obsolete(S, y) == \A x \in RegAct(S) : S.act[x].q = S.act[y].q => DV(S.act[x]) >= DV(S.act[y])
DropPartCands(S) == RegAct(S) \cup {y \in PatchAct(S) : Obsolete(S, y)}
DropPartOps(S, c, u) ==
    << Op("remove", <<"part", u>>, 0, "", "guard") >>
    \o FenceCheck(S.fen, S.tf, {S.act[u].q})
    \o Group([HD EXCEPT !.type = "REPLACE_PARTS", !.cid = c, !.src = {u}, !.rk = "drop_part"], <<>>)

\* M-DETACH (7.4): one part, or every regular part of a partition.  The
\* validation of I-PATCH (upstream assertNoPatchesForParts).  F3: the form of
\* draft 1 (commit 109ca71e43e), without the validation and the patch fence.
DetachCands(S, whole) ==
    IF whole THEN { {u \in RegAct(S) : S.act[u].q = q} :
                    q \in {S.act[u].q : u \in RegAct(S)} }
    ELSE { {u} : u \in RegAct(S) }
DetachValid(S, D) ==
    LET q  == S.act[CHOOSE u \in D : TRUE].q
        lo == Min({DV(S.act[u]) : u \in D})
    IN ~\E y \in PatchAct(S) : S.act[y].q = q /\ DV(S.act[y]) > lo
DetachOps(S, c, D) ==
    LET Ds == SeqOf(D)
        q  == S.act[Ds[1]].q
        sets == [i \in 1..Len(Ds) |-> Op("set", <<"part", Ds[i]>>, 0, [st |-> "detached"],
                                         IF i = 1 THEN "guard" ELSE "consume")]
    IN IF "F3" \in Bugs
       THEN FenceCheck(S.fen, S.tf, {q}) \o sets
            \o Group([HD EXCEPT !.type = "DETACH", !.cid = c, !.src = D], <<>>)
       ELSE sets \o FenceCheck(S.fen, S.tf, {q}) \o FenceBump("pfen", S.pfen, {q}, "pfence")
            \o Group([HD EXCEPT !.type = "DETACH", !.cid = c, !.src = D, !.Q = {q},
                                !.fv = [x \in {q} |-> Bump(S.pfen[q])]], <<>>)
DetachGi == IF "F3" \in Bugs THEN 3 ELSE 1   \* FENCE-CHECK of one partition is 2 operations

\* M-DROP-DETACHED (7.5)
DropDetOps(c, d) ==
    << Op("remove", <<"part", d>>, 1, "", "guard") >>
    \o Group([HD EXCEPT !.type = "DROP_DETACHED", !.cid = c, !.src = {d}], <<>>)

\* M-ATTACH-DETACHED (7.6): refused below the last conversion layout.
AttachValid(S, d) == "NO_ATTACH_LAYOUT_RULE" \in Bugs \/ S.det[d].lay >= S.lastConv
AttachOps(S, c, a, d) ==
    LET rec == [S.det[d] EXCEPT !.uuid = <<c, a, 0>>, !.minB = -1, !.maxB = -1, !.mut = 0]
    IN << Op("remove", <<"part", d>>, 1, "", "guard") >>
       \o LayoutCheck(S.lay)
       \o AddPart(rec, rec.bss)
       \o Group([HD EXCEPT !.type = "ATTACH", !.cid = c, !.amap = {<<d, rec.uuid>>}], <<rec>>)

\* M-DROP-RANGE (7.7): DROP PARTITION of Q, or TRUNCATE (tw).
DropRangeOps(S, c, Q, tw) ==
    IF tw
    THEN << Op("set", <<"tf">>, S.tf, "", "guard") >>
         \o Group([HD EXCEPT !.type = "DROP_RANGE", !.cid = c, !.tw = TRUE, !.tv = S.tf + 1], <<>>)
    ELSE WithGuard(FenceBump("fen", S.fen, Q, "fence"))
         \o Group([HD EXCEPT !.type = "DROP_RANGE", !.cid = c, !.Q = Q,
                             !.fv = [q \in Q |-> Bump(S.fen[q])]], <<>>)

\* M-MUTATION (7.8).  F1: the order of draft 1 (check of metadata first).
MutOps(S, c, F) ==
    LET g   == Op("set", <<"mf">>, S.mf, "", "guard")
        mc  == Op("check", <<"meta">>, S.meta, "", "meta")
        grp == Group([HD EXCEPT !.type = "MUTATION", !.cid = c, !.F = F, !.m = S.meta,
                                !.f = S.mf + 1], <<>>)
    IN IF "F1" \in Bugs THEN << mc, g >> \o grp ELSE << g, mc >> \o grp
MutGi == IF "F1" \in Bugs THEN 2 ELSE 1

\* M-KILL-MUTATION (7.9): no check, no guard.
KillOps(c, kc) == Group([HD EXCEPT !.type = "KILL_MUTATION", !.cid = c, !.kc = kc], <<>>)

\* M-ALTER (7.10): kind "meta" (metadata-only), "layout" (layout-changing,
\* no conversion), "conv" (with conversion commands).
AlterOps(S, c, kind) ==
    IF kind = "meta"
    THEN << Op("set", <<"meta">>, S.meta, "", "guard") >>
         \o Group([HD EXCEPT !.type = "ALTER_METADATA", !.cid = c, !.m = S.meta + 1, !.l = S.lay], <<>>)
    ELSE << Op("set", <<"meta">>, S.meta, "", "guard"),
            Op("set", <<"lay">>, S.lay, "", "layout"),
            Op("set", <<"mf">>, S.mf, "", "mfence") >>
         \o Group([HD EXCEPT !.type = "ALTER_METADATA", !.cid = c, !.m = S.meta + 1,
                             !.l = S.lay + 1, !.f = S.mf + 1, !.conv = (kind = "conv")], <<>>)

\* M-PATCH (7.11): one patch part per touched partition, at P = the tip
\* after sync, targeting the rows active at P.
UpdTargets(S, q) == RowsIn(S.act, {u \in RegAct(S) : S.act[u].q = q})
UpdOps(S, c, a, b, Q) ==
    LET P == S.pos
        Qs == SeqOf(Q)
        recs == [i \in 1..Len(Qs) |->
                    [uuid |-> <<c, a, Qs[i]>>, q |-> Qs[i], patch |-> TRUE,
                     minB |-> 2 * P + 1, maxB |-> 2 * P + 1, lvl |-> 0, mut |-> 0,
                     lay |-> S.lay, bss |-> {b}, rows |-> EmptyFcn, op |-> c,
                     tgt |-> UpdTargets(S, Qs[i]), P |-> P]]
    IN CommitBlobset(b)
       \o (IF "NO_MFENCE_CHECK" \in Bugs THEN <<>> ELSE << Op("check", <<"mf">>, S.mf, "", "mfence") >>)
       \o LayoutCheck(S.lay)
       \o FenceCheck(S.fen, S.tf, Q)
       \o FenceBump("pfen", S.pfen, Q, "pfence")
       \o MapCat(recs, LAMBDA r : AddPart(r, {b}))
       \o Group([HD EXCEPT !.type = "PATCH", !.cid = c, !.Q = Q, !.P = P,
                           !.fv = [q \in Q |-> Bump(S.pfen[q])]], recs)

-----------------------------------------------------------------------------
(***************************************************************************)
(* Clients.  Fields of a client:                                           *)
(*   ph     "init" | "planned" | "wait" | "resolve" | "decide" | "retry" | *)
(*          "dedup" | "abandon" | "clear" | "done"                         *)
(*   rk     what the awaited request is: "commit" or "abandon"             *)
(*   rq     number of the awaited request                                  *)
(*   att    attempt number (part UUIDs and blobsets of an attempt)         *)
(*   tries  retries on a new basis                                         *)
(*   ops    the current commit multi, re-issued identically by 3.6         *)
(*   gi     index of its one-shot guard (0: none, M-KILL-MUTATION)         *)
(*   bs     the committing blobset (<<>> for writes without one)           *)
(*   unk    a copy of a commit multi with this guard may still apply       *)
(*   out    final outcome: "applied", "notApplied", "dedup", "refused",    *)
(*          "noop", or "violation" (a failure the invariants exclude)      *)
(*   nxt    what follows a successful M-ABANDON-OWN                        *)
(*   prm    parameters of the request chosen at its start                  *)
(*   fl     history for the reachability witnesses: labels of the failed   *)
(*          operations seen, and "lost" after a connection loss            *)
(*   li, zw part 2: an earlier attempt's M-INTENT was lost (LostIntent);   *)
(*          the client wrote objects as a zombie (ZombieWrite)             *)
(***************************************************************************)
Phases == {"init", "planned", "wait", "resolve", "decide", "retry", "dedup", "abandon", "clear", "done"}
CInit == [ph |-> "init", rk |-> "none", rq |-> 0, att |-> 0, tries |-> 0,
          ops |-> <<>>, gi |-> 0, bs |-> <<>>, unk |-> FALSE, out |-> "none", nxt |-> "none",
          prm |-> [x |-> 0], fl |-> {}, li |-> FALSE, zw |-> FALSE]

\* Requests in flight: net is a function from <<client, request number>> to
\* the operation list, so requests are never compared by their operations.
Send(c, k, ops) == net' = net @@ (<<c, k>> :> ops)

UsesBlobset(c) == W[c].t \in {"insert", "merge", "update"}
NeedsClear(c) == W[c].t = "dropRange" \/ (W[c].t = "detach" /\ W[c].whole)
InLog(c) == \E i \in 1..Len(log) : log[i].kind = "H" /\ log[i].cid = c

\* A client whose next step is M-ABANDON-OWN sends it at once (8.3).
Post(c, C, nt) ==
    IF C.ph = "abandon"
    THEN /\ net' = nt @@ (<<c, C.rq + 1>> :> AbandonOps(C.bs))
         /\ cl' = [cl EXCEPT ![c] = [C EXCEPT !.ph = "wait", !.rk = "abandon", !.rq = C.rq + 1]]
    ELSE /\ net' = nt
         /\ cl' = [cl EXCEPT ![c] = C]

SetC(c, C2) == /\ Post(c, C2, net)
               /\ UNCHANGED <<log, st, zk, lost>>

Done(C, o) == [C EXCEPT !.ph = "done", !.out = o]

\* Reaction to a failure of the guard once no lost copy can apply (3.5).
GuardReact(c, C) ==
    LET t == W[c].t IN
    CASE t \in {"insert", "merge", "update"} -> [C EXCEPT !.ph = "decide"]
      [] t \in {"dropRange", "mutation", "alter", "attach"} -> [C EXCEPT !.ph = "retry"]
      [] OTHER -> Done(C, "notApplied")   \* DROP PART, DETACH, DROP DETACHED: no such part

\* "On failure" of each write (sections 7.1-7.11), for an operation after the
\* guard: abandon the blobset and stop, abandon and recompute (lightweight
\* update), retry on a new basis, or violation.
OnFail(c, C, lb) ==
    LET t == W[c].t
        abandon(nx) == [C EXCEPT !.ph = "abandon", !.nxt = nx]
    IN CASE lb \in {"add", "group", "attempt", "refs", "guard"} -> Done(C, "violation")
         [] t = "insert" -> (CASE lb = "dedup"  -> [C EXCEPT !.ph = "dedup"]
                               [] lb = "layout" -> abandon("notApplied")
                               [] OTHER         -> Done(C, "violation"))
         [] t = "merge"  -> abandon("notApplied")
         [] t = "update" -> abandon("retry")
         [] t \in {"dropPart", "detach"} -> IF lb = "consume" THEN Done(C, "notApplied")
                                            ELSE [C EXCEPT !.ph = "retry"]
         [] t = "dropDetached" -> Done(C, "notApplied")
         [] t \in {"attach", "mutation", "alter", "dropRange"} -> [C EXCEPT !.ph = "retry"]
         [] OTHER -> Done(C, "violation")

Applied(c, C) == [C EXCEPT !.ph = IF NeedsClear(c) THEN "clear" ELSE "done", !.out = "applied",
                           !.unk = FALSE, !.rk = "none"]
AfterAbandon(C) ==
    IF C.nxt = "retry" THEN [C EXCEPT !.ph = "retry", !.unk = FALSE, !.rk = "none"]
    ELSE [C EXCEPT !.ph = "done", !.out = IF C.nxt = "none" THEN "notApplied" ELSE C.nxt,
                   !.unk = FALSE, !.rk = "none"]

\* Steps 3 and 4 of 3.6, after sync: the guard changed.  A blobset that no
\* longer exists (GC removed it, part 2; "gone" for the witness) was
\* committed if and only if the commit is in the log (step 4); otherwise it
\* was abandoned, and the lost multi can never apply.  The committer's
\* applier sees every header after its basis (step 4): the committers of
\* the model stay registered, so the case of step 5 (the log truncated past
\* the committer) does not arise.
Decide(c, C) ==
    LET n == <<"bs", C.bs>>
        step4 == IF InLog(c) THEN Applied(c, C) ELSE GuardReact(c, [C EXCEPT !.unk = FALSE])
        C2 == [C EXCEPT !.fl = @ \cup {"gone"}]
    IN IF UsesBlobset(c) /\ n \in DOMAIN zk
       THEN CASE zk[n].d.st \in {"committed", "deleting"} -> Applied(c, C)
              [] zk[n].d.st = "abandoned" -> AfterAbandon(C)
              [] OTHER -> Done(C, "violation")
       ELSE IF UsesBlobset(c) THEN (IF InLog(c) THEN Applied(c, C2) ELSE AfterAbandon(C2))
       ELSE step4

\* The reaction to a response (the client received it).
React(c, C, res) ==
    IF C.rk = "abandon"
    THEN IF res.ok THEN AfterAbandon(C)
         ELSE IF res.lb = "guard" THEN [C EXCEPT !.ph = "decide"]   \* a lost commit applied in between
         ELSE Done(C, "violation")                                \* ZNOTEMPTY on refs
    ELSE IF res.ok THEN Applied(c, C)
    ELSE IF res.i = C.gi
         THEN IF C.unk THEN [C EXCEPT !.ph = "resolve"] ELSE GuardReact(c, C)
    ELSE IF res.i < C.gi /\ C.unk /\ "F1" \notin Bugs
         \* an operation before the guard failed: whether the lost copy applied
         \* is decided by steps 3-4 (3.6, step 2).  Draft 1 instead reacted
         \* as "On failure" says, as if the guard had passed (F1).
         THEN [C EXCEPT !.ph = "decide"]
    ELSE \* the guard passed, so the lost copy had not applied and never will,
         \* unless the failure is a deduplication node (3.6, step 2)
         OnFail(c, [C EXCEPT !.unk = C.unk /\ res.lb = "dedup"], res.lb)

-----------------------------------------------------------------------------
(* Actions *)

SendNew(c, C, ops, gi) ==
    /\ Send(c, C.rq + 1, ops)
    /\ cl' = [cl EXCEPT ![c] = [C EXCEPT !.ph = "wait", !.rk = "commit", !.rq = C.rq + 1,
                                         !.ops = ops, !.gi = gi,
                                         !.unk = FALSE, !.nxt = "none"]]

StartPlain(c, ops, gi, prm) ==
    /\ SendNew(c, [CInit EXCEPT !.att = 1, !.prm = prm], ops, gi)
    /\ UNCHANGED <<log, st, zk, lost>>

StartBlob(c, b, ops, prm) ==
    /\ zk' = Intent(zk, b)
    /\ SendNew(c, [CInit EXCEPT !.att = 1, !.bs = b, !.prm = prm], ops, 1)
    /\ UNCHANGED <<log, st, lost>>

StartMerge(c) ==
    LET b == <<c, 1>>
        go(src, res, kind) ==
            IF "FENCE_FROM_KEEPER" \in Bugs
            THEN /\ zk' = Intent(zk, b)
                 /\ cl' = [cl EXCEPT ![c] = [CInit EXCEPT !.ph = "planned", !.att = 1, !.bs = b,
                                               !.prm = [src |-> src, res |-> res, kind |-> kind,
                                                        lay |-> st.lay]]]
                 /\ UNCHANGED <<log, st, net, lost>>
            ELSE StartBlob(c, b, MergeOps(c, b, src, res, kind, st.fen, st.tf, st.lay),
                           [src |-> src, res |-> res, kind |-> kind, lay |-> st.lay])
    IN \/ \E src \in MergeSets(st) : go(src, MergeRes(st, c, 1, b, src), "merge")
       \/ \E u \in RegAct(st) : \E mt \in MutsAbove(st, st.act[u].q, DV(st.act[u])) :
              go({u}, MutateRes(st, c, 1, b, u, mt), "mutate")

\* Mutant FENCE_FROM_KEEPER only: the executor of a merge planned on its
\* basis reads the fence versions from Keeper when it commits (forbidden by
\* design 5.5 and I-BASIS).
MergeSend(c) ==
    /\ cl[c].ph = "planned"
    /\ LET C == cl[c]
           fenK == [q \in Partitions |-> IF <<"fen", q>> \in DOMAIN zk THEN zk[<<"fen", q>>].v ELSE -1]
       IN SendNew(c, C, MergeOps(c, C.bs, C.prm.src, C.prm.res, C.prm.kind, fenK,
                                 zk[<<"tf">>].v, C.prm.lay), 1)
    /\ UNCHANGED <<log, st, zk, lost>>

Start(c) ==
    /\ cl[c].ph = "init"
    /\ LET t == W[c].t IN
       CASE t = "insert" ->
              StartBlob(c, <<c, 1>>, InsOps(c, 1, <<c, 1>>, W[c].parts, st.lay),
                        [parts |-> W[c].parts, lay |-> st.lay])
         [] t = "merge" -> StartMerge(c)
         [] t = "update" ->
              LET Q == {q \in W[c].Q : UpdTargets(st, q) # {}} IN
              IF Q = {} THEN SetC(c, Done(CInit, "noop"))
              ELSE StartBlob(c, <<c, 1>>, UpdOps(st, c, 1, <<c, 1>>, Q), [x |-> 0])
         [] t = "dropRange" -> StartPlain(c, DropRangeOps(st, c, W[c].Q, W[c].tw), 1, [x |-> 0])
         [] t = "dropPart" -> \E u \in DropPartCands(st) :
                                 StartPlain(c, DropPartOps(st, c, u), 1,
                                            [u |-> u, q |-> st.act[u].q, patch |-> st.act[u].patch])
         [] t = "detach" -> \E D \in DetachCands(st, W[c].whole) :
                               IF "F3" \notin Bugs /\ ~DetachValid(st, D)
                               THEN SetC(c, Done(CInit, "refused"))
                               ELSE StartPlain(c, DetachOps(st, c, D), DetachGi,
                                               [D |-> D, q |-> st.act[CHOOSE u \in D : TRUE].q])
         [] t = "dropDetached" -> \E d \in DOMAIN st.det :
                                     StartPlain(c, DropDetOps(c, d), 1, [d |-> d])
         [] t = "attach" -> \E d \in DOMAIN st.det :
                               IF ~AttachValid(st, d) THEN SetC(c, Done(CInit, "refused"))
                               ELSE StartPlain(c, AttachOps(st, c, 1, d), 1, [d |-> d])
         [] t = "mutation" -> StartPlain(c, MutOps(st, c, W[c].F), MutGi, [x |-> 0])
         [] t = "kill" -> \E m \in {m2 \in st.muts : ~m2.conv} :
                             StartPlain(c, KillOps(c, m.cid), 0, [kc |-> m.cid])
         [] t = "alter" -> StartPlain(c, AlterOps(st, c, W[c].kind), 1, [x |-> 0])

\* Keeper processes a request; its response reaches the client only if the
\* client still waits for it (otherwise the connection was lost).  A lost
\* intent (part 2, request number 0) has no waiting client.
DeliverC(k) ==
    /\ LET res  == Multi(net[k], zk, log)
           c    == k[1]
           mine == cl[c].ph = "wait" /\ cl[c].rq = k[2]
           n0   == Len(log)
       IN /\ zk' = res.zk
          /\ log' = res.lg
          /\ st' = IF Len(res.lg) > n0
                   THEN ApplyGroup(st, n0, res.lg[n0 + 1], SubSeq(res.lg, n0 + 2, Len(res.lg)))
                   ELSE st
          /\ IF mine THEN Post(c, React(c, [cl[c] EXCEPT !.fl = @ \cup (IF res.ok THEN {} ELSE {res.lb})], res),
                               Restrict(net, DOMAIN net \ {k}))
             ELSE /\ net' = Restrict(net, DOMAIN net \ {k})
                  /\ UNCHANGED cl
    /\ UNCHANGED lost

\* Adversary: the connection is lost while a request is in flight; the
\* request may still be applied later (K12), or never.
ConnLoss(c) ==
    /\ lost < MaxLost
    /\ cl[c].ph = "wait"
    /\ <<c, cl[c].rq>> \in DOMAIN net
    /\ cl' = [cl EXCEPT ![c].ph = "resolve", ![c].unk = cl[c].unk \/ cl[c].rk = "commit",
                         ![c].fl = @ \cup {"lost"}]
    /\ lost' = lost + 1
    /\ UNCHANGED <<log, st, zk, net>>

Reissue(c, C, kind, ops) ==
    /\ Send(c, C.rq + 1, ops)
    /\ cl' = [cl EXCEPT ![c] = [C EXCEPT !.ph = "wait", !.rk = kind, !.rq = C.rq + 1]]
    /\ UNCHANGED <<log, st, zk, lost>>

\* Outcome resolution (3.6), on a new session: sync, then read.
Resolve(c) ==
    /\ cl[c].ph \in {"resolve", "decide"}
    /\ LET C == cl[c] IN
       IF C.ph = "decide" THEN SetC(c, Decide(c, C))
       ELSE IF C.rk = "abandon"
            THEN IF <<"bs", C.bs>> \in DOMAIN zk /\ zk[<<"bs", C.bs>>].d.st = "writing"
                 THEN Reissue(c, C, "abandon", AbandonOps(C.bs))
                 ELSE SetC(c, Decide(c, C))
       ELSE IF C.gi = 0 THEN Reissue(c, C, "commit", C.ops)           \* idempotent kill
       ELSE IF OpOK(zk, log, C.ops[C.gi]) THEN Reissue(c, C, "commit", C.ops)   \* step 2
       ELSE SetC(c, Decide(c, C))

\* Retry on a new basis: apply the log after sync, recompute, re-validate.
Retry(c) ==
    /\ cl[c].ph = "retry"
    /\ LET C == cl[c]
           t == W[c].t
           C1 == [C EXCEPT !.tries = C.tries + 1]
           go(ops, gi) == SendNew(c, C1, ops, gi) /\ UNCHANGED <<log, st, zk, lost>>
       IN IF C.tries >= MaxRetries THEN SetC(c, Done(C, "notApplied"))
          ELSE CASE t = "dropRange" -> go(DropRangeOps(st, c, W[c].Q, W[c].tw), 1)
                 [] t = "mutation"  -> go(MutOps(st, c, W[c].F), MutGi)
                 [] t = "alter"     -> go(AlterOps(st, c, W[c].kind), 1)
                 [] t = "dropPart"  ->
                      IF C.prm.u \in DOMAIN st.act THEN go(DropPartOps(st, c, C.prm.u), 1)
                      ELSE SetC(c, Done(C, "notApplied"))
                 [] t = "detach" ->
                      IF ~(C.prm.D \subseteq DOMAIN st.act) THEN SetC(c, Done(C, "notApplied"))
                      ELSE IF "F3" \notin Bugs /\ ~DetachValid(st, C.prm.D)
                      THEN SetC(c, Done(C, "refused"))
                      ELSE go(DetachOps(st, c, C.prm.D), DetachGi)
                 [] t = "attach" ->
                      IF C.prm.d \notin DOMAIN st.det THEN SetC(c, Done(C, "notApplied"))
                      ELSE IF ~AttachValid(st, C.prm.d) THEN SetC(c, Done(C, "refused"))
                      ELSE /\ SendNew(c, [C1 EXCEPT !.att = C.att + 1],
                                      AttachOps(st, c, C.att + 1, C.prm.d), 1)
                           /\ UNCHANGED <<log, st, zk, lost>>
                 [] t = "update" ->
                      LET a2 == C.att + 1
                          b2 == <<c, a2>>
                          Q  == {q \in W[c].Q : UpdTargets(st, q) # {}}
                      IN IF Q = {} THEN SetC(c, Done(C, "noop"))
                         ELSE /\ zk' = Intent(zk, b2)
                              /\ SendNew(c, [C1 EXCEPT !.att = a2, !.bs = b2],
                                         UpdOps(st, c, a2, b2, Q), 1)
                              /\ UNCHANGED <<log, st, lost>>
                 [] OTHER -> SetC(c, Done(C, "violation"))

\* M-INSERT, failure on a deduplication node (7.1): sync, read which hashes
\* exist, keep the parts and sub-inserts that are not duplicates, rewrite them
\* into the same blobset b (still writing) and retry; if nothing remains,
\* abandon b.  F2: the form of draft 1, which rewrote into a new blobset and
\* left b writing.
RECURSIVE FilterParts(_, _)
FilterParts(ps, EX) ==
    IF ps = <<>> THEN <<>>
    ELSE LET p  == Head(ps)
             rs == {h \in p.subs : <<p.q, h>> \notin EX}
         IN (IF rs = {} THEN <<>> ELSE << [q |-> p.q, subs |-> rs] >>) \o FilterParts(Tail(ps), EX)

Dedup(c) ==
    /\ cl[c].ph = "dedup"
    /\ LET C    == cl[c]
           EX   == {<<n[2], n[3]>> : n \in {m \in DOMAIN zk : m[1] = "dh"}}
           rest == FilterParts(C.prm.parts, EX)
           a2   == C.att + 1
           prm2 == [parts |-> rest, lay |-> C.prm.lay]
       IN IF rest = <<>> THEN SetC(c, [C EXCEPT !.ph = "abandon", !.nxt = "dedup"])
          ELSE IF "F2" \in Bugs
          THEN LET b2 == <<c, a2>>
                   ops == InsOps(c, a2, b2, rest, C.prm.lay)
               IN /\ zk' = Intent(zk, b2)
                  /\ Send(c, C.rq + 1, ops)
                  /\ cl' = [cl EXCEPT ![c] = [C EXCEPT !.ph = "wait", !.rk = "commit",
                                                !.rq = C.rq + 1, !.att = a2, !.bs = b2, !.ops = ops,
                                                !.gi = 1, !.unk = FALSE, !.prm = prm2]]
                  /\ UNCHANGED <<log, st, lost>>
          ELSE LET ops == InsOps(c, a2, C.bs, rest, C.prm.lay)
               IN /\ Send(c, C.rq + 1, ops)
                  /\ cl' = [cl EXCEPT ![c] = [C EXCEPT !.ph = "wait", !.rk = "commit",
                                                !.rq = C.rq + 1, !.att = a2, !.ops = ops,
                                                !.gi = 1, !.prm = prm2]]
                  /\ UNCHANGED <<log, st, zk, lost>>

\* M-DEDUP-CLEAR (11.6) after a range drop or the detach of a whole
\* partition: remove the hashes created before the drop's header.  Its
\* batches are removals without checks; modelled as one step.
DedupClear(c) ==
    /\ cl[c].ph = "clear"
    /\ LET sd == (CHOOSE i \in 1..Len(log) : log[i].kind = "H" /\ log[i].cid = c) - 1
           Qd == IF W[c].t = "dropRange"
                 THEN (IF W[c].tw THEN Partitions ELSE W[c].Q)
                 ELSE {cl[c].prm.q}
           gone == {n \in DOMAIN zk : n[1] = "dh" /\ n[2] \in Qd
                                     /\ (zk[n].cz < sd \/ "DEDUP_CLEAR_ALL" \in Bugs)}
       IN zk' = [n \in DOMAIN zk \ gone |-> zk[n]]
    /\ cl' = [cl EXCEPT ![c].ph = "done"]
    /\ UNCHANGED <<log, st, net, lost>>

-----------------------------------------------------------------------------
(***************************************************************************)
(* Part 2 (P0.3).  Helpers shared by GC, readers, and operation owners.    *)
(***************************************************************************)
Tip == Len(log) - 1
NextEnd(p) == p + 1 + log[p + 2].k       \* the end of the group after position p
Exists(p) == p + 1 >= ldel               \* that group is still in Keeper (not truncated)
\* The applied state at position p (a group end).
StateAtPos(p) == IF p = Tip THEN st ELSE StateAt(log, p)

ReaderNodes(z) == {n \in DOMAIN z : n[1] = "rdr"}
\* Pinning operations that are not abandoned (9.1); restore records do not pin.
PinOps(z) == {n \in DOMAIN z : n[1] = "op" /\ z[n].d.st # "abandoned"}
BsSt(b) == IF <<"bs", b>> \in DOMAIN zk THEN zk[<<"bs", b>>].d.st ELSE "none"
OpRec(o) == <<"op", o>>
OpRef(o) == <<"op", o, 0>>       \* the reference op-<o>
BkRef(o) == <<"bk", o, 0>>       \* the reference backup-<id> of the backup of operation o
Bss(f) == UNION {f[u].bss : u \in DOMAIN f}
Basis(S) == [fen |-> S.fen, tf |-> S.tf, lay |-> S.lay, lastConv |-> S.lastConv]
RelNodes == {n \in DOMAIN zk : n[1] = "rel"}
NodeBs == {n[2] : n \in {m \in DOMAIN zk : m[1] = "bs"}}

\* GC-FENCE (3.4) without the leader's candidate (P0.4: leader elections): the
\* generation written by the round's M-GC-GENERATION and the absence of the
\* latch.  One GC leader in one round here: w_gen is the initial version.
GCFence == << Op("check", <<"gen">>, 0, "", "gcfence"), Op("chkabs", <<"latch">>, -1, "", "gcfence") >>

-----------------------------------------------------------------------------
(***************************************************************************)
(* GC (protocol specification 8, 9.6, 9.7, 10).  One GC leader that never  *)
(* fails over (zombie leaders and Keeper restores are P0.4's).  Fields:    *)
(*   pos    GC's applied position (it applies the log to its tip when it   *)
(*          lists for M-HORIZON-ADVANCE and when it publishes a snapshot)  *)
(*   H      the horizon GC acts on: the last value it set                  *)
(*   hz     M-HORIZON-ADVANCE in progress: [ph, H, u, M] read and computed *)
(*   tr     M-TRUNCATE in progress: [ph, w, S, T] read and computed        *)
(*   col    parts collected (M-GC-COLLECT-PART)                            *)
(*   orph   the orphan scan: [ph, L listed, C candidates, n scans so far]  *)
(*   viol   failures that the protocol excludes (LOGICAL_ERROR: GC stops)  *)
(*   fl     history for the reachability witnesses                         *)
(* A write whose reads after sync are exact, because only GC changes what  *)
(* it reads (M-GC-COLLECT-PART, M-GC-DELETE, M-GC-ABANDON,                 *)
(* M-GC-REMOVE-BLOBSET, ...), is one step together with its reads.  The    *)
(* two writes that race with registrations, M-HORIZON-ADVANCE and          *)
(* M-TRUNCATE, read and list in one step and write in a later one; the     *)
(* orphan scan lists, checks, and re-checks in three.  Every GC write      *)
(* includes GC-FENCE (I-GC).  GC's candidates are a superset of those of   *)
(* the protocol (any blobset of a collected part or a released record, at  *)
(* any time): the writes are safe whenever they are issued.                *)
(***************************************************************************)
GCOn == "gc" \in On
HZ0 == [ph |-> "idle", H |-> 0, u |-> 0, M |-> 0]
TR0 == [ph |-> "idle", w |-> 0, S |-> 0, T |-> 0]
OR0(n) == [ph |-> "idle", L |-> {}, C |-> {}, n |-> n]
GC0 == [pos |-> 0, H |-> 0, hz |-> HZ0, tr |-> TR0, col |-> {}, orph |-> OR0(0), viol |-> {}, fl |-> {}]
GCRun == GCOn /\ gc.viol = {}
Viol(why) == [gc EXCEPT !.viol = @ \cup {why}]

\* The pins of M-HORIZON-ADVANCE (10.5): every reader, and every pinning
\* operation that is not abandoned.
HzPins(z) == (IF "HORIZON_IGNORES_READERS" \in Bugs THEN {} ELSE {z[n].d.pin : n \in ReaderNodes(z)})
             \cup (IF "HORIZON_IGNORES_OPS" \in Bugs THEN {} ELSE {z[n].d.pin : n \in PinOps(z)})

\* M-HORIZON-ADVANCE, the reads: gc_horizon (H, version u); GC applies the
\* log, syncs, lists readers and operations, and computes M, which includes
\* its own applied position.  M < H is a violation; nothing is written
\* unless M > H.
GCHzList ==
    /\ GCRun /\ gc.hz.ph = "idle"
    /\ LET H == zk[<<"gch">>].d.pos
           M == Min(HzPins(zk) \cup {Tip})
       IN IF M < H THEN gc' = [Viol("M < H") EXCEPT !.pos = Tip]
          ELSE /\ M > H
               /\ gc' = [gc EXCEPT !.pos = Tip, !.hz = [ph |-> "listed", H |-> H, u |-> zk[<<"gch">>].v, M |-> M]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, objs, del, ldel, dead>>

\* M-HORIZON-ADVANCE, the write: GC-FENCE, set gc_horizon v<u> {M}.  Only
\* after it succeeded does GC collect below M.  ZBADVERSION: a registration
\* or a pin in between; GC lists again.
GCHzWrite ==
    /\ GCRun /\ gc.hz.ph = "listed"
    /\ LET u   == IF "HORIZON_ANY_VERSION" \in Bugs THEN -1 ELSE gc.hz.u
           res == Multi(GCFence \o << Op("set", <<"gch">>, u, [pos |-> gc.hz.M], "horizon") >>, zk, log)
       IN /\ zk' = res.zk
          /\ gc' = [gc EXCEPT !.hz = HZ0, !.H = IF res.ok THEN gc.hz.M ELSE @,
                              !.fl = @ \cup (IF res.ok THEN {} ELSE {"hzfail"})]
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead>>

\* Step 1 (8.6): parts removed from the catalog whose removal position GC
\* knows and is at or before the horizon it acts on (I-H2).
Collectable(u) ==
    /\ u \in DOMAIN st.rem /\ u \notin gc.col
    /\ st.rem[u].r <= gc.pos
    /\ st.rem[u].r <= gc.H \/ "COLLECT_IGNORES_HORIZON" \in Bugs

\* M-GC-COLLECT-PART: GC-FENCE, remove the record v0 if it still exists (a
\* part covered by a range drop), remove the references that exist.
GCCollect(u) ==
    /\ GCRun /\ Collectable(u)
    /\ LET rec  == <<"part", u>>
           refs == {b \in st.rem[u].bss : <<"ref", b, u>> \in DOMAIN zk}
           ops  == GCFence
                   \o (IF rec \in DOMAIN zk THEN << Op("remove", rec, 0, "", "record") >> ELSE <<>>)
                   \o MapCat(SeqOf(refs), LAMBDA b : << Op("remove", <<"ref", b, u>>, -1, "", "ref") >>)
           res  == Multi(ops, zk, log)
       IN /\ zk' = res.zk
          /\ gc' = IF res.ok THEN [gc EXCEPT !.col = @ \cup {u}] ELSE Viol("collect")
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead>>

\* Candidates of step 2 (8.7, 8.10): blobsets of collected parts and of
\* released records.
DelCands == UNION {st.rem[u].bss : u \in gc.col} \cup UNION {zk[n].d.bss : n \in RelNodes}

\* M-GC-DELETE: GC-FENCE, set v1 deleting, a plain remove of refs (mutant
\* GC_DELETE_TRY_REMOVE: TRY_REMOVE, K8).  ZNOTEMPTY: still referenced,
\* nothing changes (the step is not taken).
GCDelete(b) ==
    /\ GCRun /\ b \in DelCands /\ BsSt(b) = "committed"
    /\ LET rm  == IF "GC_DELETE_TRY_REMOVE" \in Bugs THEN "tryrm" ELSE "remove"
           res == Multi(GCFence \o << Op("set", <<"bs", b>>, 1, [st |-> "deleting"], "state"),
                                      Op(rm, <<"refs", b>>, -1, "", "refs") >>, zk, log)
       IN /\ res.ok \/ res.err # "ZNOTEMPTY"
          /\ zk' = res.zk
          /\ gc' = IF res.ok THEN gc ELSE Viol("delete")
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead>>

\* The objects of a deleting or abandoned blobset (those listed in its
\* journal, and any that a zombie wrote before) are deleted, then
\* M-GC-REMOVE-BLOBSET (8.7, 8.8): GC-FENCE, remove the node v2 or v1, and
\* for an abandoned one its attempt entry.
GCDestroy(b) ==
    /\ GCRun /\ BsSt(b) \in {"deleting", "abandoned"}
    /\ LET ab  == BsSt(b) = "abandoned"
           res == Multi(GCFence \o << Op("remove", <<"bs", b>>, IF ab THEN 1 ELSE 2, "", "blobset") >>
                                \o (IF ab THEN << Op("remove", <<"att", b>>, -1, "", "attempt") >> ELSE <<>>),
                        zk, log)
       IN /\ zk' = res.zk
          /\ gc' = IF res.ok THEN gc ELSE Viol("remove blobset")
    /\ objs' = objs \ {b}
    /\ del' = del \cup {b}
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, ldel, dead>>

\* M-GC-ABANDON (8.8): GC-FENCE, set v0 abandoned, remove refs, for an
\* attempt whose owner GC declares dead.  Owner liveness is hygiene (8.4):
\* with the adversary "zombie", GC declares any owner dead at any time, and
\* the owner goes on.  GC listed the attempt entries earlier, so any
\* blobset can be a candidate: the write fails on the version of operation
\* 1 once the owner committed or abandoned it, and GC drops the candidate
\* (mutant ABANDON_ANY_VERSION: any version).  Any other failure is a
\* violation: a writing blobset has no references (R3).
GCAbandon(b) ==
    /\ GCRun /\ "zombie" \in On
    /\ LET v   == IF "ABANDON_ANY_VERSION" \in Bugs THEN -1 ELSE 0
           res == Multi(GCFence \o << Op("set", <<"bs", b>>, v, [st |-> "abandoned"], "guard"),
                                      Op("remove", <<"refs", b>>, -1, "", "refs") >>, zk, log)
       IN /\ res.ok \/ res.lb # "guard"
          /\ zk' = res.zk
          /\ gc' = IF res.ok THEN [gc EXCEPT !.fl = @ \cup {"abandon"}] ELSE Viol("abandon")
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead>>

\* The orphan scan (8.9): list objects, sync, and record as candidates the
\* objects whose blobset node does not exist; after orphan_grace, GC-FENCE
\* and check-absent per candidate, then delete.  Every blobset node has
\* objects (written after M-INTENT), and zombies add more (objs).  Mutant
\* ORPHAN_CHECK_BEFORE_LIST: the existence check is not ordered after the
\* listing, as if the nodes were read before the objects were listed.
Listed == NodeBs \cup objs

GCOrphanList ==
    /\ GCRun /\ "orphan" \in On /\ gc.orph.ph = "idle" /\ gc.orph.n < Lim.scan
    /\ gc' = [gc EXCEPT !.orph = [OR0(gc.orph.n + 1) EXCEPT !.ph = "listed",
                                     !.L = IF "ORPHAN_CHECK_BEFORE_LIST" \in Bugs THEN NodeBs ELSE Listed]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, objs, del, ldel, dead>>

GCOrphanCheck ==
    /\ GCRun /\ gc.orph.ph = "listed"
    /\ LET C == IF "ORPHAN_CHECK_BEFORE_LIST" \in Bugs THEN Listed \ gc.orph.L ELSE gc.orph.L \ NodeBs
       IN gc' = [gc EXCEPT !.orph = IF C = {} THEN OR0(gc.orph.n) ELSE [OR0(gc.orph.n) EXCEPT !.ph = "cands", !.C = C]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, objs, del, ldel, dead>>

\* M-GC-ORPHAN-RECHECK; ZNODEEXISTS is a violation (and M-GC-LATCH).
GCOrphanDelete(b) ==
    /\ GCRun /\ gc.orph.ph = "cands" /\ b \in gc.orph.C
    /\ LET res  == Multi(GCFence \o << Op("chkabs", <<"bs", b>>, -1, "", "absent") >>, zk, log)
           rest == gc.orph.C \ {b}
       IN IF res.ok
          THEN /\ objs' = objs \ {b}
               /\ del' = del \cup {b}
               /\ gc' = [gc EXCEPT !.orph = IF rest = {} THEN OR0(gc.orph.n) ELSE [@ EXCEPT !.C = rest],
                                   !.fl = @ \cup {"orphan"}]
          ELSE /\ gc' = Viol("orphan")
               /\ UNCHANGED <<objs, del>>
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, ldel, dead>>

\* M-SNAPSHOT-PUBLISH (10.1): GC applies the log to its tip, writes and
\* validates the snapshot objects (always loadable in the model), then
\* GC-FENCE, set snapshot v<w> {position, truncated_below unchanged}.  The
\* read of w and the write are one step: a registration in between would
\* only make the write fail and be retried.
GCSnapshot ==
    /\ GCRun /\ "snap" \in On /\ Tip > zk[<<"snap">>].d.S
    /\ LET sn  == zk[<<"snap">>]
           res == Multi(GCFence \o << Op("set", <<"snap">>, sn.v, [S |-> Tip, T |-> sn.d.T], "snapshot") >>, zk, log)
       IN /\ zk' = res.zk
          /\ gc' = IF res.ok THEN [gc EXCEPT !.pos = Tip] ELSE Viol("snapshot")
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead>>

\* M-TRUNCATE (10.2), the reads: snapshot (S, T, version w), sync, list
\* readers and operations; T' = min(S, applied of every reader, pinned of
\* every pinning operation that is not abandoned; mutant
\* TRUNC_IGNORES_SNAPSHOT: the tip instead of S).  With "truncFree" in On
\* the operations do not hold the log back: the variant that answers the
\* open item of protocol specification 14.
TrBound(z, sn) ==
    Min({IF "TRUNC_IGNORES_SNAPSHOT" \in Bugs THEN Tip ELSE sn.d.S}
        \cup (IF "TRUNC_IGNORES_READERS" \in Bugs THEN {} ELSE {z[n].d.app : n \in ReaderNodes(z)})
        \cup (IF "truncFree" \in On THEN {} ELSE {z[n].d.pin : n \in PinOps(z)}))

GCTruncList ==
    /\ GCRun /\ "trunc" \in On /\ gc.tr.ph = "idle"
    /\ LET sn == zk[<<"snap">>]
           Tn == TrBound(zk, sn)
       IN /\ Tn > sn.d.T
          /\ gc' = [gc EXCEPT !.tr = [ph |-> "listed", w |-> sn.v, S |-> sn.d.S, T |-> Tn]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, objs, del, ldel, dead>>

\* M-TRUNCATE, the write: GC-FENCE, set snapshot v<w> {S, truncated_below T'}.
\* ZBADVERSION: a registration, a pin, or a publication in between.
GCTruncWrite ==
    /\ GCRun /\ gc.tr.ph = "listed"
    /\ LET w   == IF "TRUNC_ANY_VERSION" \in Bugs THEN -1 ELSE gc.tr.w
           res == Multi(GCFence \o << Op("set", <<"snap">>, w, [S |-> gc.tr.S, T |-> gc.tr.T], "truncate") >>, zk, log)
       IN /\ zk' = res.zk
          /\ gc' = [gc EXCEPT !.tr = IF res.ok THEN [@ EXCEPT !.ph = "delete"] ELSE TR0,
                              !.fl = @ \cup (IF res.ok THEN {} ELSE {"trfail"})]
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead>>

\* M-LOG-DELETE (10.2): GC-FENCE, remove the entries below T' (one batch).
GCLogDelete ==
    /\ GCRun /\ gc.tr.ph = "delete"
    /\ ldel' = Max({ldel, gc.tr.T})
    /\ gc' = [gc EXCEPT !.tr = TR0]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, objs, del, dead>>

\* M-GC-OP-ABANDON (9.6): GC-FENCE, set v<w> abandoned, for a running or
\* committed operation (fam "op") or restore record (fam "rop") whose owner
\* GC declares dead (adversary "opZombie": at any time, while the owner goes
\* on).  abAt and rabAt record the length of the log when a running
\* operation or restore was abandoned, for InvOps.
GCOpAbandon(o, fam) ==
    /\ GCRun /\ "opZombie" \in On
    /\ <<fam, o>> \in DOMAIN zk /\ zk[<<fam, o>>].d.st \in {"running", "committed"}
    /\ LET n   == <<fam, o>>
           res == Multi(GCFence \o << Op("set", n, zk[n].v, [zk[n].d EXCEPT !.st = "abandoned"], "op") >>, zk, log)
       IN /\ zk' = res.zk
          /\ op' = IF ~res.ok \/ zk[n].d.st # "running" THEN op
                   ELSE IF fam = "op" THEN [op EXCEPT ![o].abAt = Len(log)]
                   ELSE [op EXCEPT ![o].rabAt = Len(log)]
          /\ gc' = IF res.ok THEN [gc EXCEPT !.fl = @ \cup {"opabandon"}] ELSE Viol("opabandon")
    /\ UNCHANGED <<log, st, net, cl, lost, rd, objs, del, ldel, dead>>

\* M-GC-OP-CLEANUP (9.6), per batch: GC-FENCE, check the abandoned record
\* v<w_a>, remove the op references that exist, the batch, and create a
\* released record for the references removed; finally GC-FENCE, remove
\* batches, remove the record v<w_a>.  A restore record has no batches.
OpBatchNodes(o) == {n \in DOMAIN zk : n[1] = "opbk" /\ n[2] = o}
GCOpCleanup(o, fam) ==
    /\ GCRun
    /\ <<fam, o>> \in DOMAIN zk /\ zk[<<fam, o>>].d.st = "abandoned"
    /\ LET n  == <<fam, o>>
           wa == zk[n].v
       IN IF fam = "op" /\ OpBatchNodes(o) # {}
          THEN \E bn \in OpBatchNodes(o) :
                  LET B   == {b \in zk[bn].d.bss : <<"ref", b, OpRef(o)>> \in DOMAIN zk}
                      ops == GCFence \o << Op("check", n, wa, "", "op") >>
                             \o MapCat(SeqOf(B), LAMBDA b : << Op("remove", <<"ref", b, OpRef(o)>>, -1, "", "ref") >>)
                             \o << Op("remove", bn, -1, "", "batch") >>
                             \o (IF B = {} THEN <<>>
                                 ELSE << Op("create", <<"rel", <<"op", o, bn[3]>>>>, 0, [bss |-> B], "rel") >>)
                      res == Multi(ops, zk, log)
                  IN /\ zk' = res.zk
                     /\ gc' = IF ~res.ok THEN Viol("opcleanup")
                              ELSE [gc EXCEPT !.fl = @ \cup (IF B = {} THEN {} ELSE {"opcleanup"})]
          ELSE LET ops == GCFence
                          \o (IF fam = "op" THEN << Op("remove", <<"opb", o>>, -1, "", "batches") >> ELSE <<>>)
                          \o << Op("remove", n, wa, "", "op") >>
                   res == Multi(ops, zk, log)
               IN /\ zk' = res.zk
                  /\ gc' = IF res.ok THEN gc ELSE Viol("opcleanup")
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead>>

\* M-GC-RELEASED (8.7): GC-FENCE, remove the released record, once each of
\* its blobsets is still referenced or deleted completely.
GCReleased(n) ==
    /\ GCRun /\ n \in RelNodes
    /\ \A b \in zk[n].d.bss : BsSt(b) = "none" \/ (BsSt(b) = "committed" /\ HasChildren(zk, <<"refs", b>>))
    /\ LET res == Multi(GCFence \o << Op("remove", n, -1, "", "rel") >>, zk, log)
       IN /\ zk' = res.zk
          /\ gc' = IF res.ok THEN [gc EXCEPT !.fl = @ \cup {"released"}] ELSE Viol("released")
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead>>

\* M-BACKUP-DELETE by GC (9.6): GC-FENCE, set v<y> deleting, for the backup
\* of an abandoned (or already removed) operation that is still writing.
GCBackupDelete(o) ==
    /\ GCRun
    /\ <<"bk", o>> \in DOMAIN zk /\ zk[<<"bk", o>>].d.st = "writing"
    /\ ~(OpRec(o) \in DOMAIN zk /\ zk[OpRec(o)].d.st # "abandoned")
    /\ LET n   == <<"bk", o>>
           res == Multi(GCFence \o << Op("set", n, zk[n].v, [st |-> "deleting", by |-> "gc"], "backup") >>, zk, log)
       IN /\ zk' = res.zk
          /\ gc' = IF res.ok THEN gc ELSE Viol("backup delete")
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead>>

GCNext ==
    \/ GCHzList \/ GCHzWrite \/ GCSnapshot \/ GCTruncList \/ GCTruncWrite \/ GCLogDelete
    \/ GCOrphanList \/ GCOrphanCheck
    \/ \E u \in DOMAIN st.rem : GCCollect(u)
    \/ \E b \in NodeBs : GCDelete(b) \/ GCDestroy(b) \/ GCAbandon(b)
    \/ \E b \in gc.orph.C : GCOrphanDelete(b)
    \/ \E o \in Ops : \/ GCOpAbandon(o, "op") \/ GCOpAbandon(o, "rop")
                      \/ GCOpCleanup(o, "op") \/ GCOpCleanup(o, "rop") \/ GCBackupDelete(o)
    \/ \E n \in RelNodes : GCReleased(n)

-----------------------------------------------------------------------------
(***************************************************************************)
(* Readers: query nodes serving the table (protocol specification 10.3-    *)
(* 10.6).  Fields of rd[x]:                                                *)
(*   ph   "off" (not registered) | "reg" (M-READER-REGISTER sent) |        *)
(*        "gate" (registered, applying the log up to pinned) | "serve"     *)
(*   pos  applied position (-1: no state)                                  *)
(*   rid  number of the latest registration: reader node <<"rdr", x, rid>>*)
(*   ses  the client's current Keeper session                              *)
(*   pin  the pin of the latest registration or update                     *)
(*   qp   position of the running query (-1: none); qu, qb the parts it    *)
(*        reads and their blobsets (functions of qp and the log); nq       *)
(*        queries so far                                                   *)
(*   nl   session losses so far; fl history for the witnesses             *)
(* A session is closed by the server (SesExpire), which removes its        *)
(* ephemeral nodes, and observed by the client (RdDrop, RdNotice), in      *)
(* either order.  A registration goes through net, so it can be applied    *)
(* late, after its session was closed: the node it creates then belongs    *)
(* to the closed session and is removed when that session expires again   *)
(* (ReExpire, K11).                                                        *)
(***************************************************************************)
RD0 == [ph |-> "off", pos |-> -1, rid |-> 0, ses |-> 1, pin |-> -1, qp |-> -1, qu |-> {}, qb |-> {},
        nq |-> 0, nl |-> 0, fl |-> {}]
RNode(x) == <<"rdr", x, rd[x].rid>>
SesAlive(x) == <<x, rd[x].ses>> \notin dead
\* The node of the reader's current registration exists in its current session.
Registered(x) == RNode(x) \in DOMAIN zk /\ zk[RNode(x)].d.ses = rd[x].ses

\* M-READER-REGISTER (10.3): snapshot (S, T, w) and gc_horizon (H, u) read
\* after sync; A is the node's own applied position if A + 1 >= T, otherwise
\* the node loads snapshot S; pinned = max(A, H); then the multi.
RdRegister(x) ==
    /\ rd[x].ph = "off" /\ rd[x].rid < Lim.reg /\ SesAlive(x)
    /\ LET sn  == zk[<<"snap">>]
           hz  == zk[<<"gch">>]
           own == rd[x].pos >= 0 /\ (rd[x].pos + 1 >= sn.d.T \/ "REG_NO_RELOAD" \in Bugs)
           A   == IF own THEN rd[x].pos ELSE sn.d.S
           P   == IF "PIN_APPLIED_ONLY" \in Bugs THEN A ELSE Max({A, hz.d.pos})
           r   == rd[x].rid + 1
           ops == << Op("create", <<"rdr", x, r>>, 0, [pin |-> P, app |-> A, ses |-> rd[x].ses], "reg") >>
                  \o (IF "REG_NO_HORIZON_SET" \in Bugs THEN <<>> ELSE << OpKeep("set", <<"gch">>, hz.v, "hz") >>)
                  \o (IF "REG_NO_SNAPSHOT_SET" \in Bugs THEN <<>> ELSE << OpKeep("set", <<"snap">>, sn.v, "snap") >>)
       IN /\ net' = net @@ (<<x, r>> :> ops)
          /\ rd' = [rd EXCEPT ![x] = [@ EXCEPT !.ph = "reg", !.pos = A, !.rid = r, !.pin = P,
                                               !.fl = @ \cup (IF A < hz.d.pos THEN {"gated"} ELSE {})]]
    /\ UNCHANGED <<log, st, zk, cl, lost, gc, op, objs, del, ldel, dead>>

\* Keeper applies a registration.  The response reaches the reader only in
\* the session that sent it.  Success: serve once applied >= pinned (the
\* serving gate; mutant NO_SERVING_GATE: at once).  ZBADVERSION: GC advanced
\* the horizon, truncated or published, or another reader registered or an
\* operation pinned: register again.
RdDeliver(k) ==
    LET x    == k[1]
        res  == Multi(net[k], zk, log)
        mine == rd[x].ph = "reg" /\ rd[x].rid = k[2] /\ SesAlive(x)
        gate == rd[x].pos >= rd[x].pin \/ "NO_SERVING_GATE" \in Bugs
    IN /\ zk' = res.zk
       /\ net' = Restrict(net, DOMAIN net \ {k})
       /\ rd' = IF ~mine THEN rd
                ELSE IF res.ok THEN [rd EXCEPT ![x].ph = IF gate THEN "serve" ELSE "gate"]
                ELSE [rd EXCEPT ![x].ph = "off", ![x].fl = @ \cup {"regfail"}]
       /\ UNCHANGED <<log, st, cl, lost, gc, op, objs, del, ldel, dead>>

\* The node applies the next group if it is still in the log; in "gate" it
\* starts serving once it has applied its pin.
RdApply(x) ==
    /\ rd[x].ph \in {"reg", "gate", "serve"} /\ rd[x].pos >= 0 /\ rd[x].pos < Tip /\ Exists(rd[x].pos)
    /\ LET p2 == NextEnd(rd[x].pos)
       IN rd' = [rd EXCEPT ![x].pos = p2, ![x].ph = IF rd[x].ph = "gate" /\ p2 >= rd[x].pin THEN "serve" ELSE @]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, op, objs, del, ldel, dead>>

\* A query of the table at the applied position: it reads the active parts
\* of that state and their blobsets.
RdQuery(x) ==
    /\ rd[x].ph = "serve" /\ rd[x].qp = -1 /\ rd[x].nq < Lim.q
    /\ LET S == StateAtPos(rd[x].pos)
       IN rd' = [rd EXCEPT ![x].qp = rd[x].pos, ![x].qu = DOMAIN S.act, ![x].qb = Bss(S.act), ![x].nq = @ + 1]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, op, objs, del, ldel, dead>>

RdQueryEnd(x) ==
    /\ rd[x].qp # -1
    /\ rd' = [rd EXCEPT ![x] = [@ EXCEPT !.qp = -1, !.qu = {}, !.qb = {}]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, op, objs, del, ldel, dead>>

\* M-READER-UPDATE (10.4): pinned is the position of the running query, or
\* the applied position if none runs; values only grow.  Mutant
\* UPDATE_PIN_APPLIED: the applied position even while a query runs.  The
\* requests of one session are applied in order, and a late one finds the
\* node gone, so the update is one step.
RdUpdate(x) ==
    /\ "rdUpdate" \in On /\ rd[x].ph = "serve" /\ SesAlive(x) /\ Registered(x)
    /\ LET n  == RNode(x)
           P2 == IF rd[x].qp # -1 /\ "UPDATE_PIN_APPLIED" \notin Bugs THEN rd[x].qp ELSE rd[x].pos
       IN /\ P2 >= zk[n].d.pin /\ rd[x].pos >= zk[n].d.app
          /\ <<P2, rd[x].pos>> # <<zk[n].d.pin, zk[n].d.app>>
          /\ zk' = [zk EXCEPT ![n] = [@ EXCEPT !.v = @ + 1, !.d = [@ EXCEPT !.pin = P2, !.app = rd[x].pos]]]
          /\ rd' = [rd EXCEPT ![x].pin = P2]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, op, objs, del, ldel, dead>>

\* M-READER-UNREGISTER (10.4): the node stops serving the table and drops its
\* state (it registers again from the snapshot, like a restarted node).
RdUnregister(x) ==
    /\ "rdUnreg" \in On /\ rd[x].ph = "serve" /\ rd[x].qp = -1
    /\ zk' = IF RNode(x) \in DOMAIN zk THEN Without(zk, RNode(x)) ELSE zk
    /\ rd' = [rd EXCEPT ![x].ph = "off", ![x].pos = -1]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, op, objs, del, ldel, dead>>

\* Adversary "rdLoss": the client observes the loss of its session, stops
\* serving and cancels its query; the server closes the session then or
\* later (SesExpire).
RdDrop(x) ==
    /\ "rdLoss" \in On /\ rd[x].nl < Lim.ses /\ SesAlive(x)
    /\ rd' = [rd EXCEPT ![x] = [@ EXCEPT !.ph = "off", !.ses = @ + 1, !.qp = -1, !.qu = {}, !.qb = {},
                                         !.nl = @ + 1]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, op, objs, del, ldel, dead>>

\* The client finds that the server closed its session.
RdNotice(x) ==
    /\ ~SesAlive(x)
    /\ rd' = [rd EXCEPT ![x] = [@ EXCEPT !.ph = "off", !.ses = @ + 1, !.qp = -1, !.qu = {}, !.qb = {}]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, op, objs, del, ldel, dead>>

EphOf(x, s) == {n \in ReaderNodes(zk) : n[2] = x /\ zk[n].d.ses = s}
\* The server closes a session and removes its ephemeral nodes: an old one
\* that the client dropped, or (adversary "rdLoss", counted as a loss) the
\* current one before the client notices: its reader node vanishes while
\* the node goes on tailing the log and serving.
SesExpire(x, s) ==
    /\ <<x, s>> \notin dead
    /\ \/ s < rd[x].ses
       \/ s = rd[x].ses /\ "rdLoss" \in On /\ rd[x].nl < Lim.ses
    /\ dead' = dead \cup {<<x, s>>}
    /\ zk' = [n \in DOMAIN zk \ EphOf(x, s) |-> zk[n]]
    /\ rd' = IF s = rd[x].ses THEN [rd EXCEPT ![x].nl = @ + 1] ELSE rd
    /\ UNCHANGED <<log, st, net, cl, lost, gc, op, objs, del, ldel>>

\* K11: a node created by a late request of a closed session is removed when
\* the session expires again.
ReExpire(n) ==
    /\ n \in ReaderNodes(zk) /\ <<n[2], zk[n].d.ses>> \in dead
    /\ zk' = Without(zk, n)
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, op, objs, del, ldel, dead>>

\* Truncation detection (10.6): applied + 1 < truncated_below: stop serving
\* and register again, which loads the snapshot.
RdTruncCheck(x) ==
    /\ rd[x].ph \in {"gate", "serve"} /\ rd[x].pos + 1 < zk[<<"snap">>].d.T
    /\ rd' = [rd EXCEPT ![x] = [@ EXCEPT !.ph = "off", !.qp = -1, !.qu = {}, !.qb = {}, !.fl = @ \cup {"reload"}]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, op, objs, del, ldel, dead>>

RdNext(x) ==
    \/ RdRegister(x) \/ RdApply(x) \/ RdQuery(x) \/ RdQueryEnd(x) \/ RdUpdate(x) \/ RdUnregister(x)
    \/ RdDrop(x) \/ RdNotice(x) \/ RdTruncCheck(x)
    \/ \E s \in 1..rd[x].ses : SesExpire(x, s)

-----------------------------------------------------------------------------
(***************************************************************************)
(* Multi-step operations (protocol specification 9).  The source and the   *)
(* target are the table itself: ATTACH / REPLACE PARTITION q FROM adds     *)
(* copies of the regular parts of partition q (new part UUIDs and row IDs, *)
(* the same blobsets); an in-place backup references them, and its restore *)
(* adds copies of them again (into the same table, not a new one).  The    *)
(* owner's writes are single steps: each checks or sets the operation      *)
(* record at the version the owner last wrote (I-OP), so a write that is   *)
(* applied late, after GC changed the record, is the same as one issued    *)
(* after it, which the adversary "opZombie" covers.  Fields of op[o]:      *)
(*   ph   phase; P pinned; w version last written                          *)
(*   pos  the owner's applied position: the owner is a node that has       *)
(*        applied the log since the table was created and lags at 0 when   *)
(*        it pins, unless the log was truncated past it (then it loads the *)
(*        snapshot, as a registration does)                                *)
(*   src  source parts taken (uuid -> record) at position sp               *)
(*   B    their blobsets, one per reference batch; k next batch            *)
(*   bas  basis of the target (fences, layout) of the final commit or of   *)
(*        the restore, taken from the tip when it is built                 *)
(*   y    version of the backup read with state active (restore)           *)
(*   rw   version of the restore record; tries retries of the commit       *)
(*   out, rout  outcome of the operation, of its restore                   *)
(*   abAt, rabAt  length of the log when the running operation, the       *)
(*        running restore, was abandoned (-1: never); fl history           *)
(***************************************************************************)
OpPhases == {"init", "apply", "ref", "commit", "release", "convert", "activate", "bfinish", "backed",
             "restore", "rfinish", "rabandon", "restored", "abandon", "done", "stopped"}
OP0 == [ph |-> "init", pos |-> 0, P |-> -1, w |-> 0, src |-> EmptyFcn, sp |-> -1, B |-> <<>>,
        k |-> 1, bas |-> Basis(Empty), y |-> 0, rw |-> 0, tries |-> 0, out |-> "none", rout |-> "none",
        abAt |-> -1, rabAt |-> -1, fl |-> {}]

\* M-OP-PIN (9.2): snapshot (T, w_s) and gc_horizon (H, u) read after sync;
\* A as for a registration; P = max(A, H); create the record and its batches
\* (and, for a backup, the backup record and its batches), same-value sets of
\* gc_horizon and snapshot.  ZBADVERSION: read again and retry.
OpPin(o) ==
    /\ op[o].ph = "init"
    /\ LET sn  == zk[<<"snap">>]
           hz  == zk[<<"gch">>]
           A   == IF op[o].pos >= 0 /\ op[o].pos + 1 >= sn.d.T THEN op[o].pos ELSE sn.d.S
           P   == IF "OP_PIN_APPLIED_ONLY" \in Bugs THEN A ELSE Max({A, hz.d.pos})
           ops == << Op("create", OpRec(o), 0, [st |-> "running", pin |-> P], "guard"),
                     Op("create", <<"opb", o>>, 0, "", "rec") >>
                  \o (IF OW[o].t = "backup"
                      THEN << Op("create", <<"bk", o>>, 0, [st |-> "writing", by |-> ""], "rec"),
                              Op("create", <<"bkb", o>>, 0, "", "rec") >> ELSE <<>>)
                  \o (IF "OP_PIN_NO_HORIZON_SET" \in Bugs THEN <<>> ELSE << OpKeep("set", <<"gch">>, hz.v, "hz") >>)
                  \o (IF "OP_PIN_NO_SNAPSHOT_SET" \in Bugs THEN <<>> ELSE << OpKeep("set", <<"snap">>, sn.v, "snap") >>)
           res == Multi(ops, zk, log)
       IN /\ zk' = res.zk
          /\ op' = [op EXCEPT ![o] = IF res.ok THEN [@ EXCEPT !.ph = "apply", !.pos = A, !.P = P, !.w = 0]
                                     ELSE [@ EXCEPT !.pos = A, !.fl = @ \cup {"pinfail"}]]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead>>

\* The owner applies the log; an entry already deleted makes it load the
\* latest snapshot (S >= truncated_below > the next entry).
OpApply(o) ==
    /\ op[o].ph = "apply" /\ op[o].pos >= 0 /\ op[o].pos < Tip
    /\ op' = [op EXCEPT ![o] = IF Exists(op[o].pos) THEN [@ EXCEPT !.pos = NextEnd(op[o].pos)]
                               ELSE [@ EXCEPT !.pos = zk[<<"snap">>].d.S, !.fl = @ \cup {"reload"}]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, rd, objs, del, ldel, dead>>

\* M-OP-ABANDON-OWN (9.5): set v<w> abandoned.  ZBADVERSION: GC abandoned it.
OpAbandonOwn(o, why) ==
    LET n   == OpRec(o)
        res == Multi(<< Op("set", n, op[o].w, [st |-> "abandoned", pin |-> op[o].P], "guard") >>, zk, log)
    IN /\ zk' = res.zk
       /\ op' = [op EXCEPT ![o] = [@ EXCEPT !.ph = IF res.ok THEN "done" ELSE "stopped",
                                            !.out = IF res.ok THEN why ELSE "abandoned",
                                            !.abAt = IF res.ok /\ zk[n].d.st = "running" THEN Len(log) ELSE @]]

\* The sources: the regular parts of partition q at the applied position,
\* once it is at or after the pin (the serving gate, 9.2; mutant OP_NO_GATE:
\* at any position).  Validation (9.2): no patch part of q above a source's
\* data version (I-PATCH) and no source below the last conversion layout
\* (I-LAYOUT, which the attached copies must satisfy); otherwise, or with
\* nothing to take, M-OP-ABANDON-OWN.
OpSelect(o) ==
    /\ op[o].ph = "apply" /\ op[o].pos >= 0
    /\ op[o].pos >= op[o].P \/ "OP_NO_GATE" \in Bugs
    /\ LET S   == StateAtPos(op[o].pos)
           src == {u \in RegAct(S) : S.act[u].q = OW[o].q}
           ok  == src # {} /\ DetachValid(S, src) /\ \A u \in src : S.act[u].lay >= S.lastConv
       IN IF ok
          THEN /\ op' = [op EXCEPT ![o] = [@ EXCEPT !.ph = "ref", !.src = Restrict(S.act, src), !.sp = op[o].pos,
                                                     !.B = SeqOf(Bss(Restrict(S.act, src))), !.k = 1]]
               /\ UNCHANGED zk
          ELSE OpAbandonOwn(o, "refused")
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead>>

\* M-OP-REF (9.3), batch k: check v<w>, create the batch record, create
\* refs/op-<o> for its blobset.  ZNONODE on the reference while the check
\* passed violates R3 for operations; the owner stops (fail closed).  The
\* basis of the final commit is taken after the last batch.
OpRefBatch(o) ==
    /\ op[o].ph = "ref"
    /\ LET k    == op[o].k
           b    == op[o].B[k]
           ops  == (IF "OP_REF_NO_CHECK" \in Bugs THEN <<>> ELSE << Op("check", OpRec(o), op[o].w, "", "guard") >>)
                   \o << Op("create", <<"opbk", o, k>>, 0, [bss |-> {b}], "batch"),
                         Op("create", <<"ref", b, OpRef(o)>>, 0, "", "ref") >>
           res  == Multi(ops, zk, log)
           last == k = Len(op[o].B)
           nx   == IF OW[o].t = "backup" THEN "convert" ELSE "commit"
       IN /\ zk' = res.zk
          /\ op' = [op EXCEPT ![o] =
                       IF res.ok THEN [@ EXCEPT !.k = IF last THEN 1 ELSE k + 1, !.ph = IF last THEN nx ELSE "ref",
                                                !.bas = IF last /\ nx = "commit" THEN Basis(st) ELSE @]
                       ELSE IF res.lb = "guard" THEN [@ EXCEPT !.ph = "stopped", !.out = "abandoned"]
                       ELSE [@ EXCEPT !.ph = "done", !.out = "violation", !.fl = @ \cup {res.lb}]]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead>>

\* A copy of source part u: new UUID and row IDs, block number 2 * seq.
CopyRec(o, tag, u, s) ==
    [s EXCEPT !.uuid = <<o, tag, u>>, !.minB = -1, !.maxB = -1, !.mut = 0,
              !.rows = [r \in {<<o, r2>> : r2 \in DOMAIN s.rows} |-> s.rows[r[2]]]]
Copies(o, tag) == LET us == SeqOf(DOMAIN op[o].src)
                  IN [i \in 1..Len(us) |-> CopyRec(o, tag, us[i], op[o].src[us[i]])]

\* The group of a commit applied to the applied state at the tip.
ApplyNew(res, n0) == IF Len(res.lg) > n0 THEN ApplyGroup(st, n0, res.lg[n0 + 1], SubSeq(res.lg, n0 + 2, Len(res.lg)))
                     ELSE st

\* M-OP-COMMIT-ATTACH / M-OP-COMMIT-REPLACE (9.4) on the basis bas of the
\* target: set the record v<w> committed (the guard), LAYOUT-CHECK,
\* FENCE-CHECK(q) (ATTACH) or FENCE-BUMP(q) (REPLACE), ADD-PART of every copy
\* with its source's blobsets, the group (ATTACH; DROP_RANGE of q with the
\* copies as new parts).  Failures: the guard: GC abandoned it, stop;
\* LAYOUT-CHECK, FENCE-*: re-validate on a new basis and retry; ADD-PART:
\* violation.  The copies are validated against the basis (layout rule).
\* FENCE-CHECK(q) of ATTACH has no mutant: no invariant depends on it, since
\* the copies are numbered above every range drop before the group (design
\* 5.5) and the operation validates nothing that a fence version protects.
OpCommit(o) ==
    /\ op[o].ph = "commit"
    /\ LET q    == OW[o].q
           rep  == OW[o].t = "replace"
           bas  == op[o].bas
           recs == Copies(o, "cp")
           ok   == \A u \in DOMAIN op[o].src : op[o].src[u].lay >= bas.lastConv
           g    == IF "OP_COMMIT_ANY_VERSION" \in Bugs THEN -1 ELSE op[o].w
           ops  == << Op("set", OpRec(o), g, [st |-> "committed", pin |-> op[o].P], "guard") >>
                   \o (IF "OP_NO_LAYOUT_CHECK" \in Bugs THEN <<>> ELSE LayoutCheck(bas.lay))
                   \o (IF rep THEN FenceBump("fen", bas.fen, {q}, "fence") ELSE FenceCheck(bas.fen, bas.tf, {q}))
                   \o MapCat(recs, LAMBDA r : AddPart(r, r.bss))
                   \o Group(IF rep THEN [HD EXCEPT !.type = "DROP_RANGE", !.cid = o, !.Q = {q},
                                                   !.fv = [x \in {q} |-> Bump(bas.fen[q])]]
                            ELSE [HD EXCEPT !.type = "ATTACH", !.cid = o], recs)
           res  == Multi(ops, zk, log)
           gone == IF DOMAIN op[o].src \subseteq DOMAIN st.act THEN {} ELSE {"srcgone"}
       IN IF ~ok THEN OpAbandonOwn(o, "refused") /\ UNCHANGED <<log, st>>
          ELSE /\ zk' = res.zk
               /\ log' = res.lg
               /\ st' = ApplyNew(res, Len(log))
               /\ op' = [op EXCEPT ![o] =
                           IF res.ok THEN [@ EXCEPT !.ph = "release", !.w = @ + 1, !.k = 1, !.out = "applied",
                                                    !.fl = @ \cup gone]
                           ELSE IF res.lb = "guard" THEN [@ EXCEPT !.ph = "stopped", !.out = "abandoned"]
                           ELSE IF res.lb \in {"layout", "fence"}
                                THEN IF op[o].tries < MaxRetries
                                     THEN [@ EXCEPT !.tries = @ + 1, !.bas = Basis(st), !.fl = @ \cup {res.lb}]
                                     ELSE [@ EXCEPT !.ph = "abandon", !.fl = @ \cup {res.lb}]
                           ELSE [@ EXCEPT !.ph = "done", !.out = "violation", !.fl = @ \cup {res.lb}]]
    /\ UNCHANGED <<net, cl, lost, gc, rd, objs, del, ldel, dead>>

\* M-OP-RELEASE (9.5), per batch: check v<w'>, remove refs/op-<o>, remove the
\* batch, create the released record; then M-OP-FINISH: remove batches,
\* remove the record v<w'> (which releases the pin).  ZBADVERSION: GC
\* abandoned the operation and took over its cleanup.  The check has no
\* mutant: the removal of the batch already makes the owner's release and
\* GC's cleanup of a batch exclusive, so the check only stops the owner.  M-OP-FINISH fails
\* on its first operation if GC abandoned a committed operation and removed
\* its batches already: the owner reads the record, and stops if it is no
\* longer at v<w'> (any other failure is a violation).
OpRelease(o) ==
    /\ op[o].ph = "release"
    /\ LET k   == op[o].k
           fin == k > Len(op[o].B)
           ops == IF fin
                  THEN << Op("remove", <<"opb", o>>, -1, "", "batches"),
                          Op("remove", OpRec(o), op[o].w, "", "guard") >>
                  ELSE << Op("check", OpRec(o), op[o].w, "", "guard"),
                          Op("remove", <<"ref", op[o].B[k], OpRef(o)>>, -1, "", "ref"),
                          Op("remove", <<"opbk", o, k>>, -1, "", "batch"),
                          Op("create", <<"rel", <<"op", o, k>>>>, 0, [bss |-> {op[o].B[k]}], "rel") >>
           res == Multi(ops, zk, log)
           mine == OpRec(o) \in DOMAIN zk /\ zk[OpRec(o)].v = op[o].w
       IN /\ zk' = res.zk
          /\ op' = [op EXCEPT ![o] =
                       IF res.ok THEN (IF fin THEN [@ EXCEPT !.ph = "done"] ELSE [@ EXCEPT !.k = k + 1])
                       ELSE IF res.lb = "guard" \/ ~mine THEN [@ EXCEPT !.ph = "stopped"]
                       ELSE [@ EXCEPT !.ph = "done", !.out = "violation", !.fl = @ \cup {res.lb}]]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead>>

\* M-OP-BACKUP-CONVERT (9.7), per batch: check v<w>, create the backup batch,
\* create refs/backup-<id>, remove refs/op-<o>, remove the op batch.
OpConvert(o) ==
    /\ op[o].ph = "convert"
    /\ LET k    == op[o].k
           b    == op[o].B[k]
           ops  == (IF "OP_CONVERT_NO_CHECK" \in Bugs THEN <<>> ELSE << Op("check", OpRec(o), op[o].w, "", "guard") >>)
                   \o << Op("create", <<"bkbk", o, k>>, 0, [bss |-> {b}], "batch"),
                      Op("create", <<"ref", b, BkRef(o)>>, 0, "", "ref"),
                      Op("remove", <<"ref", b, OpRef(o)>>, -1, "", "ref"),
                      Op("remove", <<"opbk", o, k>>, -1, "", "batch") >>
           res  == Multi(ops, zk, log)
           last == k = Len(op[o].B)
       IN /\ zk' = res.zk
          /\ op' = [op EXCEPT ![o] =
                       IF res.ok THEN [@ EXCEPT !.k = IF last THEN 1 ELSE k + 1,
                                                !.ph = IF last THEN "activate" ELSE "convert"]
                       ELSE IF res.lb = "guard" THEN [@ EXCEPT !.ph = "stopped", !.out = "abandoned"]
                       ELSE [@ EXCEPT !.ph = "done", !.out = "violation", !.fl = @ \cup {res.lb}]]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead>>

\* M-BACKUP-ACTIVATE (9.7): set the record v<w> committed, set the backup v0
\* active (after the backup's metadata, with the catalog state at position
\* sp, was written); then M-OP-FINISH.
OpActivate(o) ==
    /\ op[o].ph = "activate"
    /\ LET g   == IF "OP_ACTIVATE_ANY_VERSION" \in Bugs THEN -1 ELSE op[o].w
           res == Multi(<< Op("set", OpRec(o), g, [st |-> "committed", pin |-> op[o].P], "guard"),
                           Op("set", <<"bk", o>>, 0, [st |-> "active", by |-> ""], "backup") >>, zk, log)
       IN /\ zk' = res.zk
          /\ op' = [op EXCEPT ![o] =
                       IF res.ok THEN [@ EXCEPT !.ph = "bfinish", !.w = @ + 1, !.out = "applied"]
                       ELSE IF res.lb = "guard" THEN [@ EXCEPT !.ph = "stopped", !.out = "abandoned"]
                       ELSE [@ EXCEPT !.ph = "done", !.out = "violation", !.fl = @ \cup {res.lb}]]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead>>

\* M-OP-FINISH of the backup operation: remove batches, remove the record.
\* ZBADVERSION: GC abandoned the committed operation and removes it; the
\* backup stays active.
OpBkFinish(o) ==
    /\ op[o].ph = "bfinish"
    /\ LET res == Multi(<< Op("remove", <<"opb", o>>, -1, "", "batches"),
                           Op("remove", OpRec(o), op[o].w, "", "guard") >>, zk, log)
       IN /\ zk' = res.zk
          /\ op' = [op EXCEPT ![o].ph = "backed"]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead>>

\* M-OP-START (9.4) of the restore record, after reading the backup active
\* with version y; the basis of the restore is taken now.
OpRestoreStart(o) ==
    /\ op[o].ph = "backed" /\ "restore" \in On
    /\ IF <<"bk", o>> \in DOMAIN zk /\ zk[<<"bk", o>>].d.st = "active"
       THEN /\ zk' = Multi(<< Op("create", <<"rop", o>>, 0, [st |-> "running", batch |-> 0], "guard") >>, zk, log).zk
            /\ op' = [op EXCEPT ![o] = [@ EXCEPT !.ph = "restore", !.rw = 0, !.y = zk[<<"bk", o>>].v,
                                                 !.bas = Basis(st)]]
       ELSE /\ op' = [op EXCEPT ![o].ph = "restored", ![o].rout = "noBackup"]
            /\ UNCHANGED zk
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead>>

\* Ends the restore record: M-OP-ABANDON-OWN, or M-OP-FINISH.
RestoreEnd(o, abandon) ==
    LET n   == <<"rop", o>>
        res == Multi(IF abandon
                     THEN << Op("set", n, op[o].rw, [st |-> "abandoned", batch |-> 0], "guard") >>
                     ELSE << Op("remove", n, op[o].rw, "", "guard") >>, zk, log)
    IN /\ zk' = res.zk
       /\ op' = [op EXCEPT ![o] = [@ EXCEPT !.ph = "restored",
                                            !.rabAt = IF abandon /\ res.ok THEN Len(log) ELSE @]]

\* M-RESTORE-ATTACH (9.7), one batch: set the restore record v<w> {batch},
\* check the backup v<y>, LAYOUT-CHECK, ADD-PART of every restored part
\* (copies of the parts taken at sp) with the backup's blobsets, the group.
\* Failures: the guard: GC abandoned the restore; the backup check: it is
\* being deleted, the restore fails; LAYOUT-CHECK: an ALTER during the
\* restore, it fails; ADD-PART: violation (R3 through the active backup).
\* The model restores into the table itself, so the restored parts are
\* validated against its last conversion layout as attached copies are.
OpRestore(o) ==
    /\ op[o].ph = "restore"
    /\ LET bas  == op[o].bas
           recs == Copies(o, "rs")
           ok   == \A u \in DOMAIN op[o].src : op[o].src[u].lay >= bas.lastConv
           g    == IF "RESTORE_ANY_VERSION" \in Bugs THEN -1 ELSE op[o].rw
           ops  == << Op("set", <<"rop", o>>, g, [st |-> "running", batch |-> 1], "guard") >>
                   \o (IF "RESTORE_NO_BACKUP_CHECK" \in Bugs THEN <<>>
                       ELSE << Op("check", <<"bk", o>>, op[o].y, "", "backup") >>)
                   \o LayoutCheck(bas.lay)
                   \o MapCat(recs, LAMBDA r : AddPart(r, r.bss))
                   \o Group([HD EXCEPT !.type = "ATTACH", !.cid = "r" \o o], recs)
           res  == Multi(ops, zk, log)
       IN IF ~ok THEN /\ op' = [op EXCEPT ![o].ph = "rabandon", ![o].rout = "refused"]
                      /\ UNCHANGED <<log, st, zk>>
          ELSE /\ zk' = res.zk
               /\ log' = res.lg
               /\ st' = ApplyNew(res, Len(log))
               /\ op' = [op EXCEPT ![o] =
                           IF res.ok THEN [@ EXCEPT !.ph = "rfinish", !.rw = @ + 1, !.rout = "applied"]
                           ELSE IF res.lb = "guard" THEN [@ EXCEPT !.ph = "restored", !.rout = "abandoned"]
                           ELSE IF res.lb \in {"backup", "layout"}
                                THEN [@ EXCEPT !.ph = "rabandon", !.rout = "failed", !.fl = @ \cup {res.lb}]
                           ELSE [@ EXCEPT !.ph = "restored", !.rout = "violation", !.fl = @ \cup {res.lb}]]
    /\ UNCHANGED <<net, cl, lost, gc, rd, objs, del, ldel, dead>>

\* M-BACKUP-DELETE (9.7) by the backup's owner (adversary "bkdel": at any
\* time while it is active).
BkDelete(o) ==
    /\ "bkdel" \in On /\ <<"bk", o>> \in DOMAIN zk /\ zk[<<"bk", o>>].d.st = "active"
    /\ zk' = Multi(<< Op("set", <<"bk", o>>, zk[<<"bk", o>>].v, [st |-> "deleting", by |-> "owner"], "backup") >>,
                   zk, log).zk
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, op, objs, del, ldel, dead>>

\* M-BACKUP-RELEASE (9.7) per batch: check v<y_d>, remove refs/backup-<id>,
\* the batch, create the released record; then M-BACKUP-FINISH: remove
\* batches, remove the backup v<y_d>.  By whoever set it deleting (with
\* GC-FENCE if GC).  A failure is excluded by the protocol ("bkfail").
BkBatchNodes(o) == {n \in DOMAIN zk : n[1] = "bkbk" /\ n[2] = o}
BkReleaseOps(o, bn, n, yd) ==
    << Op("check", n, yd, "", "backup") >>
    \o MapCat(SeqOf(zk[bn].d.bss), LAMBDA b : << Op("remove", <<"ref", b, BkRef(o)>>, -1, "", "ref") >>)
    \o << Op("remove", bn, -1, "", "batch"),
          Op("create", <<"rel", <<"bk", o, bn[3]>>>>, 0, [bss |-> zk[bn].d.bss], "rel") >>
BkRelease(o) ==
    /\ <<"bk", o>> \in DOMAIN zk /\ zk[<<"bk", o>>].d.st = "deleting"
    /\ zk[<<"bk", o>>].d.by = "gc" => GCRun
    /\ LET n     == <<"bk", o>>
           yd    == zk[n].v
           fence == IF zk[n].d.by = "gc" THEN GCFence ELSE <<>>
       IN \E ops \in IF BkBatchNodes(o) # {}
                     THEN {fence \o BkReleaseOps(o, bn, n, yd) : bn \in BkBatchNodes(o)}
                     ELSE {fence \o << Op("remove", <<"bkb", o>>, -1, "", "batches"),
                                       Op("remove", n, yd, "", "backup") >>} :
             LET res == Multi(ops, zk, log)
             IN /\ zk' = res.zk
                /\ op' = IF res.ok THEN op ELSE [op EXCEPT ![o].fl = @ \cup {"bkfail"}]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead>>

OpNext(o) ==
    \/ OpPin(o) \/ OpApply(o) \/ OpSelect(o) \/ OpRefBatch(o) \/ OpCommit(o) \/ OpRelease(o)
    \/ OpConvert(o) \/ OpActivate(o) \/ OpBkFinish(o) \/ OpRestoreStart(o) \/ OpRestore(o)
    \/ /\ op[o].ph = "abandon"
       /\ OpAbandonOwn(o, "notApplied")
       /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead>>
    \/ /\ op[o].ph \in {"rfinish", "rabandon"}
       /\ RestoreEnd(o, op[o].ph = "rabandon")
       /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead>>
    \/ BkDelete(o) \/ BkRelease(o)

-----------------------------------------------------------------------------
(***************************************************************************)
(* Part 2 adversaries of writers.                                          *)
(***************************************************************************)
IntentOps(b) == << Op("create", <<"bs", b>>, 0, [st |-> "writing"], "intent"),
                   Op("create", <<"refs", b>>, 0, [st |-> ""], "intent"),
                   Op("create", <<"att", b>>, 0, [st |-> ""], "intent") >>

\* "lostIntent": an earlier attempt of the writer sent M-INTENT for blobset
\* <<c, 0>>, lost the response, and started again with a new UUID (8.2):
\* the lost request may still be applied, at any later time (K12).  No
\* object is ever written for it.
LostIntent(c) ==
    /\ "lostIntent" \in On /\ UsesBlobset(c) /\ cl[c].ph = "init" /\ ~cl[c].li
    /\ net' = net @@ (<<c, 0>> :> IntentOps(<<c, 0>>))
    /\ cl' = [cl EXCEPT ![c].li = TRUE]
    /\ UNCHANGED <<log, st, zk, lost>>
    /\ UNCHANGED p2vars

\* The self-cleanup (8.3): the process abandons (M-ABANDON-OWN) a writing
\* attempt of its own that it does not track: the lost intent.
SelfClean(c) ==
    /\ "lostIntent" \in On /\ BsSt(<<c, 0>>) = "writing"
    /\ zk' = Multi(AbandonOps(<<c, 0>>), zk, log).zk
    /\ cl' = [cl EXCEPT ![c].fl = @ \cup {"selfclean"}]
    /\ UNCHANGED <<log, st, net, lost>>
    /\ UNCHANGED p2vars

\* "zombie": a writer whose attempt was abandoned (or abandoned and removed)
\* goes on writing objects of it (recorded in the journal first, design 5.6).
ZombieWrite(c) ==
    /\ "zombie" \in On /\ UsesBlobset(c) /\ ~cl[c].zw /\ cl[c].bs # <<>>
    /\ BsSt(cl[c].bs) = "abandoned" \/ (BsSt(cl[c].bs) = "none" /\ ~InLog(c))
    /\ objs' = objs \cup {cl[c].bs}
    /\ cl' = [cl EXCEPT ![c].zw = TRUE]
    /\ UNCHANGED <<log, st, zk, net, lost, gc, rd, op, del, ldel, dead>>

\* Keeper processes a request in flight.
Deliver(k) == IF k[1] \in Clients THEN DeliverC(k) /\ UNCHANGED p2vars ELSE RdDeliver(k)

-----------------------------------------------------------------------------
Init ==
    /\ log = << [HD EXCEPT !.type = "CREATE_TABLE", !.cid = "create"] >>
    /\ st = [Empty EXCEPT !.pos = 0]
    /\ zk = [n \in {<<"meta">>, <<"lay">>, <<"mf">>, <<"tf">>, <<"gen">>} |-> [v |-> 0, d |-> "", cz |-> 0]]
            @@ (<<"gch">> :> [v |-> 0, d |-> [pos |-> 0], cz |-> 0])
            @@ (<<"snap">> :> [v |-> 0, d |-> [S |-> 0, T |-> 0], cz |-> 0])
    /\ net = EmptyFcn
    /\ cl = [c \in Clients |-> CInit]
    /\ lost = 0
    /\ gc = GC0
    /\ rd = [x \in Readers |-> RD0]
    /\ op = [o \in Ops |-> OP0]
    /\ objs = {}
    /\ del = {}
    /\ ldel = 0
    /\ dead = {}

Next ==
    \/ /\ \E c \in Clients : \/ Start(c) \/ MergeSend(c) \/ Resolve(c) \/ Retry(c) \/ Dedup(c)
                             \/ DedupClear(c) \/ ConnLoss(c)
       /\ UNCHANGED p2vars
    \/ \E c \in Clients : LostIntent(c) \/ SelfClean(c) \/ ZombieWrite(c)
    \/ \E k \in DOMAIN net : Deliver(k)
    \/ GCNext
    \/ \E x \in Readers : RdNext(x)
    \/ \E n \in ReaderNodes(zk) : ReExpire(n)
    \/ \E o \in Ops : OpNext(o)

Spec == Init /\ [][Next]_vars

StateConstraint == Len(log) <= MaxLog

-----------------------------------------------------------------------------
(***************************************************************************)
(* Invariants.  Each is checked in every reachable state.                 *)
(***************************************************************************)

\* I-LOG: the log starts with CREATE_TABLE at 0 and is a sequence of whole
\* groups, a header followed by its k part nodes, created by one multi each.
RECURSIVE WF(_)
WF(s) == IF s >= Len(log) THEN TRUE
         ELSE LET h == log[s + 1] IN
              /\ h.kind = "H"
              /\ s + h.k <= Len(log) - 1
              /\ \A j \in 1..h.k : log[s + 1 + j].kind = "P"
              /\ WF(s + h.k + 1)
InvLogWellFormed == log[1].kind = "H" /\ log[1].type = "CREATE_TABLE" /\ WF(0)

\* Defense in depth never fires (5.3: "by the invariants of section 6 this
\* does not happen"): every REPLACE_PARTS and DETACH consumes active parts
\* (I-PART, I-FENCE), every group's versions follow from the applied state
\* (I-BASIS), no part UUID is added twice, P < s for every PATCH.
InvNoSkippedGroup == st.skipped = 0

\* Keeper agrees with the applied state at the tip: fence and version nodes,
\* and the part records: version 0 while active (or covered by a range drop
\* and not collected by GC yet), version 1 while detached (I-PART).
FenceNodeOK(fam, f) ==
    \A q \in Partitions : IF f[q] = -1 THEN <<fam, q>> \notin DOMAIN zk
                          ELSE <<fam, q>> \in DOMAIN zk /\ zk[<<fam, q>>].v = f[q]
InvKeeperCoupled ==
    /\ zk[<<"meta">>].v = st.meta /\ zk[<<"lay">>].v = st.lay
    /\ zk[<<"mf">>].v = st.mf /\ zk[<<"tf">>].v = st.tf
    /\ FenceNodeOK("fen", st.fen) /\ FenceNodeOK("pfen", st.pfen)
    /\ {n[2] : n \in {m \in DOMAIN zk : m[1] = "part" /\ zk[m].v = 0}} = DOMAIN st.act \cup (st.cov \ gc.col)
    /\ {n[2] : n \in {m \in DOMAIN zk : m[1] = "part" /\ zk[m].v = 1}} = DOMAIN st.det

\* Exactly once: no commit is in the log twice; a committer reports "applied"
\* only for a commit in the log, and a commit it reported as not applied
\* never appears, now or later (the lost copies are still in flight).  Only
\* KILL_MUTATION, which has no guard, may repeat.
HeadersOf(c) == {i \in 1..Len(log) : log[i].kind = "H" /\ log[i].cid = c}
InvExactlyOnce ==
    \A c \in Clients :
        /\ W[c].t # "kill" => Cardinality(HeadersOf(c)) <= 1
        /\ cl[c].out = "applied" => HeadersOf(c) # {}
        /\ cl[c].out \in {"notApplied", "dedup", "refused", "noop"} => HeadersOf(c) = {}

\* No committer met a failure that the invariants exclude ("violation").
InvNoViolation == \A c \in Clients : cl[c].out # "violation"

\* Block numbers (design 5.4, D10): blocks of regular parts are even, patch
\* versions 2P + 1 are odd, with P before the header; the active regular parts
\* of a partition have disjoint block ranges; mutation versions are even.
InvBlockNumbers ==
    /\ \A u \in RegAct(st) : st.act[u].minB % 2 = 0 /\ st.act[u].maxB % 2 = 0
                             /\ st.act[u].minB <= st.act[u].maxB
    /\ \A u \in PatchAct(st) : st.act[u].minB = 2 * st.act[u].P + 1 /\ st.act[u].maxB = st.act[u].minB
    /\ \A u1, u2 \in RegAct(st) :
          u1 # u2 /\ st.act[u1].q = st.act[u2].q
          => st.act[u1].maxB < st.act[u2].minB \/ st.act[u2].maxB < st.act[u1].minB
    /\ \A m \in st.muts : m.v % 2 = 0
    /\ \A i \in 1..Len(log) : log[i].kind = "H" /\ log[i].type = "PATCH" => log[i].P < i - 1

\* Derived property of 7.11: within a base partition, a patch committed after
\* another one has P at or after the end of the other's group, so committed
\* patch versions increase in commit order.
InvPatchOrder ==
    \A i, j \in 1..Len(log) :
        (/\ i < j
         /\ log[i].kind = "H" /\ log[i].type = "PATCH"
         /\ log[j].kind = "H" /\ log[j].type = "PATCH"
         /\ log[i].Q \cap log[j].Q # {})
        => log[j].P >= (i - 1) + log[i].k

\* No lost rows, no duplicated rows, no lost or misapplied mutation, update,
\* or conversion: every row of the table is in exactly one active part, every
\* detached row in one detached part, and the operations a row has or will
\* get from the pending mutations and the active patch parts above its part's
\* data version are exactly those the reference owes it.  Killed mutations
\* are excluded on both sides (a MUTATE result committed concurrently with
\* KILL MUTATION stays, 7.9).
Eff(S, u, r) ==
    LET X == S.act[u] IN
    X.rows[r] \cup {m.cid : m \in MutsAbove(S, X.q, DV(X))}
              \cup {S.act[y].op : y \in {y2 \in PatchAct(S) : S.act[y2].q = X.q
                                         /\ DV(S.act[y2]) > DV(X) /\ r \in S.act[y2].tgt}}
InvRows ==
    LET K == st.killed
        regs == RegAct(st)
    IN /\ \A u1, u2 \in regs : u1 # u2 => DOMAIN st.act[u1].rows \cap DOMAIN st.act[u2].rows = {}
       /\ \A d1, d2 \in DOMAIN st.det : d1 # d2 => DOMAIN st.det[d1].rows \cap DOMAIN st.det[d2].rows = {}
       /\ RowsIn(st.act, regs) = DOMAIN st.exp
       /\ RowsIn(st.det, DOMAIN st.det) = DOMAIN st.dexp
       /\ DOMAIN st.exp \cap DOMAIN st.dexp = {}
       /\ \A u \in regs : \A r \in DOMAIN st.act[u].rows : Eff(st, u, r) \ K = st.exp[r] \ K
       /\ \A d \in DOMAIN st.det : \A r \in DOMAIN st.det[d].rows :
              st.det[d].rows[r] \ K = st.dexp[r] \ K

\* I-LAYOUT: no active part (regular or patch) misses a conversion: if its
\* layout predates a committed conversion, the conversion is still pending for
\* it (above its data version, and never killed).
InvLayout ==
    \A u \in DOMAIN st.act : \A cv \in st.convs :
        st.act[u].lay < cv.lay => (DV(st.act[u]) < cv.v /\ cv.cid \notin st.killed)

\* Deduplication (design 5.11): two inserts of the same sub-insert hash in a
\* partition are both in the log only if a range drop or a detach of that
\* partition lies between them (after which M-DEDUP-CLEAR lets the same data
\* be inserted again, as in ReplicatedMergeTree).
GroupHashes(i) == UNION {{<<log[i + j].rec.q, r[1]>> : r \in DOMAIN log[i + j].rec.rows} : j \in 1..log[i].k}
Clears(k, q) == /\ log[k].kind = "H"
                /\ \/ log[k].type = "DROP_RANGE" /\ (log[k].tw \/ q \in log[k].Q)
                   \/ log[k].type = "DETACH"
InvDedup ==
    \A i, j \in 1..Len(log) :
        (/\ i < j
         /\ log[i].kind = "H" /\ log[i].type = "ADD_PARTS"
         /\ log[j].kind = "H" /\ log[j].type = "ADD_PARTS")
        => \A x \in GroupHashes(i) \cap GroupHashes(j) : \E k \in (i + 1)..(j - 1) : Clears(k, x[1])

\* R1 and R2 (6), with GC: refs exists exactly while its blobset is writing or
\* committed; every active or detached part references only committed
\* blobsets, whose references to it exist; and every part record in Keeper
\* (a covered part included, until GC collects it) has its references.
RecBss(u) == IF u \in DOMAIN st.act THEN st.act[u].bss
             ELSE IF u \in DOMAIN st.det THEN st.det[u].bss
             ELSE IF u \in DOMAIN st.rem THEN st.rem[u].bss ELSE {}
InvR1R2 ==
    /\ \A n \in DOMAIN zk : n[1] = "bs" =>
          ((<<"refs", n[2]>> \in DOMAIN zk) <=> zk[n].d.st \in {"writing", "committed"})
    /\ \A u \in DOMAIN st.act \cup DOMAIN st.det : \A b \in RecBss(u) :
          <<"ref", b, u>> \in DOMAIN zk /\ BsSt(b) = "committed"
    /\ \A n \in DOMAIN zk : n[1] = "part" => \A b \in RecBss(n[2]) : <<"ref", b, n[2]>> \in DOMAIN zk

\* The incrementally maintained st equals the fold of the log (for small
\* configurations; it validates the model, not the protocol).
InvStateIsFold == st = StateAt(log, Len(log) - 1)

TypeOK ==
    /\ \A c \in Clients : cl[c].ph \in Phases
    /\ lost \in 0..MaxLost
    /\ \A x \in Readers : rd[x].ph \in {"off", "reg", "gate", "serve"}
    /\ \A o \in Ops : op[o].ph \in OpPhases
    /\ gc.hz.ph \in {"idle", "listed"} /\ gc.tr.ph \in {"idle", "listed", "delete"}
    /\ gc.orph.ph \in {"idle", "listed", "cands"}

\* The bound on the log never cuts a behaviour short: with it, the bounded
\* configurations are explored completely (every client runs to its end).
InvLogBound == Len(log) < MaxLog

-----------------------------------------------------------------------------
(***************************************************************************)
(* Invariants of part 2: the blobset state machine, R3, I-BS1, I-H1, I-T1,  *)
(* I-OP (protocol specification 6), and the invariants of design 10.       *)
(***************************************************************************)

\* The blobset state machine (8.1) and R3: the version of every state, the
\* attempt entry from the intent until the commit or the node's removal,
\* and references only to committed blobsets (the first reference to a
\* blobset is created by the multi that commits it).
InvBlobsets ==
    /\ \A n \in DOMAIN zk : n[1] = "bs" =>
          zk[n].v = (CASE zk[n].d.st = "writing" -> 0
                       [] zk[n].d.st \in {"committed", "abandoned"} -> 1
                       [] zk[n].d.st = "deleting" -> 2
                       [] OTHER -> -1)
    /\ \A n \in DOMAIN zk : n[1] = "bs" /\ zk[n].d.st = "writing" => <<"att", n[2]>> \in DOMAIN zk
    /\ \A n \in DOMAIN zk : n[1] = "att" => BsSt(n[2]) \in {"writing", "abandoned"}
    /\ \A n \in DOMAIN zk : n[1] = "ref" => BsSt(n[2]) = "committed"

\* No commit after abandonment (design 10, I-BS1): no part in the log reads a
\* blobset that is writing or abandoned, whichever order a commit and an
\* abandonment of the blobset were tried in.
InvNoCommitAfterAbandon ==
    \A i \in 1..Len(log) : log[i].kind = "P" => \A b \in log[i].rec.bss : BsSt(b) \notin {"writing", "abandoned"}

\* No blob deleted while reachable (design 10): no blobset whose objects were
\* deleted is read by an active or detached part, is referenced, or belongs
\* to a backup that is writing or active.
LiveBss == Bss(st.act) \cup Bss(st.det)
RefBss == {n[2] : n \in {m \in DOMAIN zk : m[1] = "ref"}}
BackupBss == UNION {zk[n].d.bss : n \in {m \in DOMAIN zk : m[1] = "bkbk"
                                          /\ zk[<<"bk", m[2]>>].d.st \in {"writing", "active"}}}
InvNoDeleteReachable == del \cap (LiveBss \cup RefBss \cup BackupBss) = {}

\* No blob deleted while readable by a pinned reader (design 10): a part
\* removed after the horizon can still be read by a reader pinned at or
\* above it; a running query of a registered reader, and a pinning
\* operation that is not abandoned, read the parts of their positions.  A
\* reader whose node vanished is not pinned: its queries may fail (design
\* 5.9).
PinnedBss == LET H == zk[<<"gch">>].d.pos
             IN UNION {st.rem[u].bss : u \in {v \in DOMAIN st.rem : st.rem[v].r > H}}
QueryBss == UNION {rd[x].qb : x \in {y \in Readers : rd[y].qp # -1 /\ Registered(y)}}
OpBss == UNION {Bss(op[o].src) : o \in {p \in Ops : op[p].ph \in {"ref", "commit", "convert", "activate"}
                                                   /\ OpRec(p) \in DOMAIN zk
                                                   /\ zk[OpRec(p)].d.st # "abandoned"}}
InvNoDeleteReadable == del \cap (PinnedBss \cup QueryBss \cup OpBss) = {}

\* I-H1, and no reader pinned below an acted-on gc_horizon (design 10): every
\* reader node and every pinning operation that is not abandoned has a pin
\* at or above H; H is the value GC acts on and at most GC's applied
\* position.
InvH1 ==
    LET H == zk[<<"gch">>].d.pos
    IN /\ \A n \in ReaderNodes(zk) : zk[n].d.pin >= H
       /\ \A n \in PinOps(zk) : zk[n].d.pin >= H
       /\ gc.H = H /\ H <= gc.pos

\* I-T1: truncated_below is at most applied + 1 of every reader node, pinned
\* + 1 of every pinning operation that is not abandoned (not with
\* "truncFree", whose operations do not hold the log), and the snapshot
\* position; no entry at or above it is deleted.
InvT1 ==
    LET sn == zk[<<"snap">>].d
    IN /\ ldel <= sn.T /\ sn.T <= sn.S /\ sn.S <= Tip
       /\ \A n \in ReaderNodes(zk) : sn.T <= zk[n].d.app + 1
       /\ "truncFree" \notin On => \A n \in PinOps(zk) : sn.T <= zk[n].d.pin + 1

\* No node serving a table below truncated_below (design 10): a registered
\* reader that serves or waits at its gate can apply the next group.
InvNoServeTruncated ==
    \A x \in Readers : rd[x].ph \in {"gate", "serve"} /\ Registered(x) => rd[x].pos + 1 >= zk[<<"snap">>].d.T

\* I-OP and no multi-step operation commit after abandonment (design 10): the
\* versions of the operation and restore records; each operation and each
\* restore commits at most once, and never after it was abandoned while
\* running; no owner met a failure that the protocol excludes.
InvOps ==
    \A o \in Ops :
        /\ OpRec(o) \in DOMAIN zk =>
              LET r == zk[OpRec(o)]
              IN CASE r.d.st = "running" -> r.v = 0
                   [] r.d.st = "committed" -> r.v = 1
                   [] r.d.st = "abandoned" -> r.v \in {1, 2}
                   [] OTHER -> FALSE
        /\ <<"rop", o>> \in DOMAIN zk =>
              LET r == zk[<<"rop", o>>]
              IN CASE r.d.st = "running" -> r.v \in {0, 1}
                   [] r.d.st = "abandoned" -> r.v \in {1, 2}
                   [] OTHER -> FALSE
        /\ Cardinality(HeadersOf(o)) <= 1 /\ Cardinality(HeadersOf("r" \o o)) <= 1
        /\ op[o].abAt >= 0 => \A i \in HeadersOf(o) : i <= op[o].abAt
        /\ op[o].rabAt >= 0 => \A i \in HeadersOf("r" \o o) : i <= op[o].rabAt
        /\ op[o].out # "violation" /\ op[o].rout # "violation"
        /\ "bkfail" \notin op[o].fl

\* GC never met a failure that the protocol excludes (M < H, a failed
\* collection or removal, a blobset node found by the orphan re-check, ...).
InvGCSound == gc.viol = {}

-----------------------------------------------------------------------------
(***************************************************************************)
(* Reachability witnesses.  Each states that an interesting situation      *)
(* never happens; the runner expects TLC to report it as violated, which   *)
(* shows that the configuration reaches the situation (the checks of the   *)
(* other invariants are not vacuous there).                                *)
(***************************************************************************)
Clients_(t) == {c \in Clients : W[c].t = t}
\* Two merges raced for a source part; the loser failed on its consumption.
WitMergeRace == ~\E c \in Clients_("merge") : cl[c].out = "notApplied" /\ "consume" \in cl[c].fl
\* A merge planned before a range drop failed its fence check.
WitMergeFenced == ~\E c \in Clients_("merge") : "fence" \in cl[c].fl
\* A commit whose response was lost was resolved as applied / not applied.
WitLostApplied == ~\E c \in Clients : "lost" \in cl[c].fl /\ cl[c].out = "applied"
WitLostNotApplied == ~\E c \in Clients : "lost" \in cl[c].fl /\ cl[c].out \in {"notApplied", "dedup"}
\* An insert failed on a deduplication node, filtered, and committed the rest.
WitDedupRewrite == ~\E c \in Clients_("insert") : "dedup" \in cl[c].fl /\ cl[c].out = "applied"
\* A MUTATE result was committed.
WitMutateCommitted == ~\E i \in 1..Len(log) : log[i].kind = "H" /\ log[i].type = "REPLACE_PARTS"
                                             /\ log[i].rk = "mutate"
\* An insert failed LAYOUT-CHECK after a layout-changing ALTER.
WitInsertLayoutConflict == ~\E c \in Clients_("insert") : "layout" \in cl[c].fl
\* A lightweight update conflicted (mutation, range drop, detach, or another
\* update after P) and was recomputed at a new P.
WitUpdateRecomputed == ~\E c \in Clients_("update") : cl[c].out = "applied" /\ cl[c].tries > 0
\* A merge or a mutation materialized a lightweight update into a part.
WitPatchMaterialized == ~\E u \in RegAct(st) : \E r \in DOMAIN st.act[u].rows :
                            \E c \in Clients_("update") : c \in st.act[u].rows[r]
\* DETACH refused because of an unapplied patch (I-PATCH), or retried after a
\* lightweight update committed after its basis.
WitDetachRefused == ~\E c \in Clients_("detach") : cl[c].out = "refused"
WitDetachRetried == ~\E c \in Clients_("detach") : "pfence" \in cl[c].fl
\* ATTACH applied / refused by the layout rule.
WitAttachApplied == ~\E c \in Clients_("attach") : cl[c].out = "applied"
WitAttachRefused == ~\E c \in Clients_("attach") : cl[c].out = "refused"
\* A MUTATE result of a killed mutation was committed (7.9).
WitKilledButMutated == ~\E u \in RegAct(st) : \E r \in DOMAIN st.act[u].rows : st.act[u].rows[r] \cap st.killed # {}
\* An obsolete patch part was dropped.
WitObsoletePatchDropped == ~\E c \in Clients_("dropPart") : cl[c].out = "applied" /\ cl[c].prm.patch


\* Part 2.  The objects of a removed part's blobset were deleted (GC steps 1-2).
WitDeleted == del \cap Bss(st.rem) = {}
\* An unknown outcome was resolved after GC had removed the committing blobset
\* (3.6, step 3 to step 4).
WitResolvedGone == ~\E c \in Clients : "gone" \in cl[c].fl
\* Truncation passed the pin of a running operation (only with "truncFree").
WitTruncPastOp == ~\E n \in PinOps(zk) : zk[<<"snap">>].d.T > zk[n].d.pin + 1
\* M-HORIZON-ADVANCE failed on gc_horizon's version (a registration or a pin
\* between GC's listing and its write: adversary 7).
WitHzRace == "hzfail" \notin gc.fl
\* A registration failed on a same-value set, and was retried.
WitRegFailed == ~\E x \in Readers : "regfail" \in rd[x].fl
\* A reader node of a closed session exists: a late registration (K11).
WitStaleNode == ~\E n \in ReaderNodes(zk) : <<n[2], zk[n].d.ses>> \in dead
\* A reader registered below the horizon, passed its serving gate, and served
\* (adversary 12).
WitGated == ~\E x \in Readers : "gated" \in rd[x].fl /\ rd[x].ph = "serve"
\* A reader found the log truncated past it and reloaded (10.6).
WitReload == ~\E x \in Readers : "reload" \in rd[x].fl
\* Log entries were deleted (M-LOG-DELETE).
WitTruncated == ldel = 0
\* M-TRUNCATE failed on the snapshot's version (adversary 13).
WitTrRace == "trfail" \notin gc.fl
\* A running query of a registered reader reads a part that GC knows to be
\* removed: the pin holds it.
WitQueryHeld == ~\E x \in Readers : rd[x].qp # -1 /\ Registered(x)
                    /\ \E u \in rd[x].qu : u \in DOMAIN st.rem /\ st.rem[u].r <= gc.pos
\* A reader whose node vanished (session closed by the server) still serves.
WitVanished == ~\E x \in Readers : rd[x].ph = "serve" /\ ~SesAlive(x)
\* GC abandoned a writing attempt (adversary 3: the owner goes on).
WitGCAbandoned == "abandon" \notin gc.fl
\* A zombie writer wrote objects after its attempt was abandoned.
WitZombieWrote == ~\E c \in Clients : cl[c].zw
\* The orphan scan deleted objects after its re-check.
WitOrphanDeleted == "orphan" \notin gc.fl
\* A process's self-cleanup abandoned its lost intent.
WitSelfClean == ~\E c \in Clients : "selfclean" \in cl[c].fl
\* A released record was handed to GC and removed (M-GC-RELEASED).
WitReleased == "released" \notin gc.fl
\* A multi-step operation committed.
WitOpApplied == ~\E o \in Ops : op[o].out = "applied"
\* An operation committed copies of a source part removed after it was taken.
WitOpSourceGone == ~\E o \in Ops : "srcgone" \in op[o].fl
\* GC abandoned an operation whose owner went on and then stopped on its
\* version (adversary 8).
WitOpZombie == ~\E o \in Ops : op[o].ph = "stopped"
\* GC removed the references of an abandoned operation (M-GC-OP-CLEANUP).
WitOpCleanup == "opcleanup" \notin gc.fl
\* An operation found its next entry deleted and loaded the snapshot.
WitOpReload == ~\E o \in Ops : "reload" \in op[o].fl
\* A final commit was retried on a new basis.
WitOpRetried == ~\E o \in Ops : op[o].tries > 0
\* A restore applied; a restore failed (the backup was being deleted, or an
\* ALTER); a backup's references were released.
WitRestored == ~\E o \in Ops : op[o].rout = "applied"
WitRestoreFailed == ~\E o \in Ops : op[o].rout = "failed"
WitBackupReleased == ~\E n \in RelNodes : n[2][1] = "bk"

=============================================================================
