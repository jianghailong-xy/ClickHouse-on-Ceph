-------------------------------- MODULE SCMT --------------------------------
(***************************************************************************)
(* Model of the catalog protocol of SharedCatalogMergeTree, part 1 (plan   *)
(* item P0.2): the catalog log with groups, block numbers 2 * seq and      *)
(* 2P + 1, the commits that add, consume, drop, detach, and attach parts,  *)
(* fences from the applied state, layout_version, mutation_fence, and      *)
(* patch fences, with the outcome resolution of every commit.              *)
(*                                                                         *)
(* Source of truth: design/clickhouse-on-ceph-protocol.md (draft 4); every *)
(* write below is named by its identifier there (M-INSERT, ...) and builds *)
(* exactly the operation list of the specification, in the same order.    *)
(* README.md maps writes to actions, lists the invariants and adversaries, *)
(* and says what is left to P0.3 and P0.4.                                 *)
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
    Bugs            \* pre-fix forms and mutants; {} checks the protocol

VARIABLES
    log,    \* T/log: log[i + 1] is entry-<i> (seq i)
    st,     \* applied state at the tip of the log, a function of log (I-LOG)
    zk,     \* all other Keeper nodes of the table and of R (KeeperMulti)
    net,    \* requests sent and not processed by Keeper yet
    cl,     \* state of every client
    lost    \* connection losses so far

vars == <<log, st, zk, net, cl, lost>>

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
(*              Keeper until GC collects them (P0.3)                       *)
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
Empty == [pos |-> -1, act |-> EmptyFcn, det |-> EmptyFcn, cov |-> {}, known |-> {},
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
\* below 2 * s; at s that is all of them (5.3).
GDropRange(S, s, h) ==
    LET Qd == IF h.tw THEN Partitions ELSE h.Q
        covered == {u \in DOMAIN S.act : S.act[u].q \in Qd /\ S.act[u].maxB < 2 * s}
    IN [S EXCEPT !.act = Restrict(S.act, DOMAIN S.act \ covered),
                 !.cov = S.cov \cup covered,
                 !.fen = [q \in Partitions |-> IF q \in h.Q THEN h.fv[q] ELSE S.fen[q]],
                 !.tf = IF h.tw THEN h.tv ELSE S.tf,
                 !.exp = Restrict(S.exp, DOMAIN S.exp \ RowsIn(S.act, covered))]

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

GAttach(S, h, NA) ==
    LET srcs == {x[1] : x \in h.amap}
        R == RowsIn(S.det, srcs)
    IN [S EXCEPT !.det = Restrict(S.det, DOMAIN S.det \ srcs),
                 !.act = Override(S.act, NA), !.known = S.known \cup DOMAIN NA,
                 !.dexp = Restrict(S.dexp, DOMAIN S.dexp \ R),
                 !.exp = Override(S.exp, [r \in R |-> S.dexp[r]])]

ApplyGroup(S, s, h, nodes) ==
    LET e   == s + h.k
        NA  == AsFcn(NodeRecs(s, nodes))
        bad == Checks(S, s, h, NA, Len(nodes))
    IN IF h.type = "CREATE_TABLE" THEN [Empty EXCEPT !.pos = 0]
       ELSE IF bad # {} THEN [S EXCEPT !.pos = e, !.skipped = S.skipped + 1, !.why = S.why \cup bad]
       ELSE LET S1 == [S EXCEPT !.pos = e] IN
            CASE h.type = "ADD_PARTS"      -> GAddParts(S1, NA)
              [] h.type = "REPLACE_PARTS"  -> GReplace(S1, h, NA)
              [] h.type = "DROP_RANGE"     -> GDropRange(S1, s, h)
              [] h.type = "MUTATION"       -> GMutation(S1, s, h)
              [] h.type = "KILL_MUTATION"  -> GKill(S1, h)
              [] h.type = "ALTER_METADATA" -> GAlter(S1, s, h)
              [] h.type = "PATCH"          -> GPatch(S1, h, NA)
              [] h.type = "DETACH"         -> GDetach(S1, h)
              [] h.type = "DROP_DETACHED"  -> GDropDetached(S1, h)
              [] h.type = "ATTACH"         -> GAttach(S1, h, NA)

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
\* atomically and reliably in part 1 (its unknown outcome, which needs the
\* self-cleanup of 8.3, is modelled with the blobset state machine in P0.3).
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
(***************************************************************************)
Phases == {"init", "planned", "wait", "resolve", "decide", "retry", "dedup", "abandon", "clear", "done"}
CInit == [ph |-> "init", rk |-> "none", rq |-> 0, att |-> 0, tries |-> 0,
          ops |-> <<>>, gi |-> 0, bs |-> <<>>, unk |-> FALSE, out |-> "none", nxt |-> "none",
          prm |-> [x |-> 0], fl |-> {}]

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

\* Steps 3 and 4 of 3.6, after sync: the guard changed.
Decide(c, C) ==
    LET n == <<"bs", C.bs>>
        step4 == IF InLog(c) THEN Applied(c, C) ELSE GuardReact(c, [C EXCEPT !.unk = FALSE])
    IN IF UsesBlobset(c) /\ n \in DOMAIN zk
       THEN CASE zk[n].d.st \in {"committed", "deleting"} -> Applied(c, C)
              [] zk[n].d.st = "abandoned" -> AfterAbandon(C)
              [] OTHER -> Done(C, "violation")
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
\* client still waits for it (otherwise the connection was lost).
Deliver(k) ==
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
Init ==
    /\ log = << [HD EXCEPT !.type = "CREATE_TABLE", !.cid = "create"] >>
    /\ st = [Empty EXCEPT !.pos = 0]
    /\ zk = [n \in {<<"meta">>, <<"lay">>, <<"mf">>, <<"tf">>} |-> [v |-> 0, d |-> "", cz |-> 0]]
    /\ net = EmptyFcn
    /\ cl = [c \in Clients |-> CInit]
    /\ lost = 0

Next ==
    \/ \E c \in Clients : \/ Start(c) \/ MergeSend(c) \/ Resolve(c) \/ Retry(c) \/ Dedup(c)
                          \/ DedupClear(c) \/ ConnLoss(c)
    \/ \E k \in DOMAIN net : Deliver(k)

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
\* and not collected yet), version 1 while detached (I-PART).
FenceNodeOK(fam, f) ==
    \A q \in Partitions : IF f[q] = -1 THEN <<fam, q>> \notin DOMAIN zk
                          ELSE <<fam, q>> \in DOMAIN zk /\ zk[<<fam, q>>].v = f[q]
InvKeeperCoupled ==
    /\ zk[<<"meta">>].v = st.meta /\ zk[<<"lay">>].v = st.lay
    /\ zk[<<"mf">>].v = st.mf /\ zk[<<"tf">>].v = st.tf
    /\ FenceNodeOK("fen", st.fen) /\ FenceNodeOK("pfen", st.pfen)
    /\ {n[2] : n \in {m \in DOMAIN zk : m[1] = "part" /\ zk[m].v = 0}} = DOMAIN st.act \cup st.cov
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

\* R1 and R2 (6), in the form they take without GC (P0.3 checks them with GC):
\* refs exists exactly while its blobset is writing or committed, and every
\* active or detached part references only committed blobsets, whose
\* references to it exist.
InvR1R2 ==
    /\ \A n \in DOMAIN zk : n[1] = "bs" =>
          ((<<"refs", n[2]>> \in DOMAIN zk) <=> zk[n].d.st \in {"writing", "committed"})
    /\ \A u \in DOMAIN st.act : \A b \in st.act[u].bss :
          <<"ref", b, u>> \in DOMAIN zk /\ zk[<<"bs", b>>].d.st = "committed"
    /\ \A u \in DOMAIN st.det : \A b \in st.det[u].bss :
          <<"ref", b, u>> \in DOMAIN zk /\ zk[<<"bs", b>>].d.st = "committed"

\* The incrementally maintained st equals the fold of the log (for small
\* configurations; it validates the model, not the protocol).
InvStateIsFold == st = StateAt(log, Len(log) - 1)

TypeOK ==
    /\ \A c \in Clients : cl[c].ph \in Phases
    /\ lost \in 0..MaxLost

\* The bound on the log never cuts a behaviour short: with it, the bounded
\* configurations are explored completely (every client runs to its end).
InvLogBound == Len(log) < MaxLog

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

=============================================================================
