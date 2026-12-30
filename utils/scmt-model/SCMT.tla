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
(* registrations.                                                          *)
(*                                                                         *)
(* Part 3 (plan item P0.4): several tables, the node registry and node     *)
(* restarts, leader elections with their fences (GC-FENCE, SCHED-FENCE)    *)
(* and zombie leaders, GC rounds (M-GC-GENERATION, M-GC-LATCH,             *)
(* M-GC-CLOCK, the regression checks against the meta store) and Keeper    *)
(* restored from an older backup, merge assignments and the P1 interim     *)
(* merge path, the table lifecycle, M-DEDUP-CLEANUP, M-BUCKET-MAP,         *)
(* M-BOOTSTRAP, operations across tables and copies (M-ATTACH-COPY,        *)
(* M-OP-DONE).  Everything of parts 2 and 3 is switched off in the         *)
(* configurations of part 1, and everything of part 3 in those of part 2,  *)
(* which behave exactly as before.                                         *)
(*                                                                         *)
(* Source of truth: design/clickhouse-on-ceph-protocol.md (draft 4); every *)
(* write below is named by its identifier there (M-INSERT, ...) and builds *)
(* exactly the operation list of the specification, in the same order.    *)
(* README.md maps writes to actions, lists the invariants and adversaries, *)
(* and states the bounds.                                                  *)
(*                                                                         *)
(* Keeper is KeeperMulti.  A client is one logical request (an INSERT      *)
(* block, a merge, DROP PARTITION, ...) on one table; it takes its basis   *)
(* from the applied state at the tip of the table's log when it builds a   *)
(* multi, and the multi may be applied after any number of other commits:  *)
(* the requests in flight are a set, so a committer whose applied state    *)
(* lags behind the tip is the same as a committer whose multi is delayed.  *)
(* A connection loss leaves a request in flight that may still be applied *)
(* at any later time (K12), while its client resolves the unknown outcome  *)
(* (protocol specification 3.6).                                           *)
(***************************************************************************)
EXTENDS KeeperMulti

CONSTANTS
    Tables,         \* part 3: table UUIDs; "t1" is the table of parts 1 and 2
    Partitions,     \* partition IDs of every table (buckets are not partitions)
    Clients,        \* one client per logical request
    W,              \* W[c]: the request of client c (see README.md)
    MaxLost,        \* connection losses (unknown outcomes) in one behaviour
    MaxRetries,     \* retries of a commit on a new basis
    MaxLog,         \* bound on the length of every log (state constraint)
    Bugs,           \* pre-fix forms and mutants; {} checks the protocol
    Readers,        \* part 2: query nodes serving table "t1"
    Ops,            \* part 2: owners of multi-step operations
    OW,             \* part 2: OW[o], the operation of owner o (see README.md)
    On,             \* part 2: the actors and adversaries switched on (see README.md)
    Lim,            \* part 2: bounds (see README.md)
    GCs,            \* part 3: GC-eligible processes
    Scheds          \* part 3: scheduler-eligible processes of table "t1"

VARIABLES
    log,    \* log[t]: T/log of table t: log[t][i + 1] is entry-<i> (seq i)
    st,     \* st[t]: applied state at the tip of log[t], a function of it (I-LOG)
    zk,     \* all other Keeper nodes of the tables and of R (KeeperMulti)
    net,    \* requests sent and not processed by Keeper yet
    cl,     \* state of every client
    lost,   \* connection losses so far
    gc,     \* part 2: gc[g], the GC-eligible process g (part 2: one leader)
    rd,     \* part 2: state of every reader
    op,     \* part 2: state of every operation owner
    objs,   \* part 2: blobsets with objects that Keeper does not account for
    del,    \* part 2, history: blobsets whose objects were deleted
    ldel,   \* part 2: ldel[t]: entries of log[t] below ldel[t] are deleted
    dead,   \* part 2: closed Keeper sessions <<x, s>> of readers, GC and scheduler processes
    sc,     \* part 3: sc[x], the election state of GC or scheduler process x
    ms,     \* part 3: the meta store: gc_state, the latest snapshot positions, the tombstones
    ks,     \* part 3: a Keeper backup and its restore (adversary 5)
    hv,     \* part 3: history for the invariants of part 3
    nd      \* part 3: the process of the writer node (node registry, restarts)

vars == <<log, st, zk, net, cl, lost, gc, rd, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>
p2vars == <<gc, rd, op, objs, del, ldel, dead>>
p3vars == <<sc, ms, ks, hv, nd>>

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

\* Optional fields of the requests and operations of a configuration.
Opt(r, f, d) == IF f \in DOMAIN r THEN r[f] ELSE d
TB(c) == Opt(W[c], "tb", "t1")      \* the table of client c
Owner(c) == Opt(W[c], "owner", "db") \* the logical database whose table attachment c registers or drops
By(c) == Opt(W[c], "by", "")        \* part 3: the scheduler process that executes c (P1 interim path)
SrcT(o) == Opt(OW[o], "src", "t1")  \* the source table of operation o
TgtT(o) == Opt(OW[o], "tgt", SrcT(o))
RT == "t1"                          \* the table that the readers serve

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
(* physically applied to the row; for a patch part, eff, a function from   *)
(* the rows it updates to the updates it holds for them, and P.  A patch   *)
(* part made by a merge of patch parts (P2.9) has the updates of all of    *)
(* them, the range minB .. maxB of their versions, and maxB as its data    *)
(* version (mut, as catalogPartInfoFromRecord).                            *)
(***************************************************************************)
HD == [kind |-> "H", type |-> "", k |-> 0, cid |-> "", z |-> 0, src |-> {}, rk |-> "",
       Q |-> {}, tw |-> FALSE, fv |-> EmptyFcn, tv |-> -1, F |-> {}, m |-> -1, f |-> -1,
       l |-> -1, conv |-> FALSE, P |-> -1, kc |-> "", amap |-> {}, p0 |-> -1]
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
(* mexp         the same for the rows that M-OP-COMMIT-MOVE took away:     *)
(*              <<operation, row>> -> [s, ops]: the sequence number of the *)
(*              MOVE group, and what the row must have in the other table  *)
(* skipped, why groups that failed the defense-in-depth checks of 5.3      *)
(***************************************************************************)
NoFence == [q \in Partitions |-> -1]
Empty == [pos |-> -1, act |-> EmptyFcn, det |-> EmptyFcn, cov |-> {}, rem |-> EmptyFcn, known |-> {},
          fen |-> NoFence, pfen |-> NoFence, tf |-> 0, lay |-> 0, mf |-> 0, meta |-> 0,
          lastConv |-> 0, muts |-> {}, killed |-> {}, convs |-> {},
          exp |-> EmptyFcn, dexp |-> EmptyFcn, mexp |-> EmptyFcn, skipped |-> 0, why |-> {}]

RegAct(S) == {u \in DOMAIN S.act : ~S.act[u].patch}
PatchAct(S) == {u \in DOMAIN S.act : S.act[u].patch}
RowsIn(f, U) == UNION {DOMAIN f[u].rows : u \in U}
PartOfRow(f, U, r) == CHOOSE u \in U : r \in DOMAIN f[u].rows
MutsAbove(S, q, d) == {m \in S.muts : q \in m.F /\ m.v > d}
\* The updates that the patch parts Y hold for row r.
Upd(S, Y, r) == UNION {S.act[y].eff[r] : y \in {y2 \in Y : r \in DOMAIN S.act[y2].eff}}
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
       (IF h.type \in {"REPLACE_PARTS", "DETACH", "MOVE"} /\ ~(h.src \subseteq DOMAIN S.act)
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
           /\ (h.m # S.meta + 1 \/ ~(\/ h.l = S.lay /\ h.f = S.mf
                                     \/ h.l = S.lay + 1 /\ h.f = S.mf + 1))
        THEN {"alter versions"} ELSE {})
  \cup (IF h.type \in {"PATCH", "DETACH", "MOVE"} /\ \E q \in h.Q : h.fv[q] # Bump(S.pfen[q])
        THEN {"patch fence version"} ELSE {})
  \cup (IF h.type = "PATCH" /\ ~(h.P < s) THEN {"patch P"} ELSE {})

GAddParts(S, NA) ==
    [S EXCEPT !.act = Override(S.act, NA), !.known = S.known \cup DOMAIN NA,
              !.exp = Override(S.exp, [r \in RowsIn(NA, DOMAIN NA) |->
                                         NA[PartOfRow(NA, DOMAIN NA, r)].rows[r]])]

GReplace(S, h, NA) ==
    LET gone == IF h.rk \in {"drop_part", "ttl"} THEN RowsIn(S.act, h.src) ELSE {}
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
    IN [S EXCEPT !.meta = h.m, !.lay = h.l, !.mf = h.f,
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
    LET T == UNION {DOMAIN NA[u].eff : u \in DOMAIN NA}
        o == h.cid
    IN [S EXCEPT !.act = Override(S.act, NA), !.known = S.known \cup DOMAIN NA,
                 !.pfen = [q \in Partitions |-> IF q \in h.Q THEN h.fv[q] ELSE S.pfen[q]],
                 !.exp = AddOp(S.exp, T, o), !.dexp = AddOp(S.dexp, T, o),
                 !.mexp = [x \in DOMAIN S.mexp |-> IF x[2] \in T /\ h.P < S.mexp[x].s
                                                    THEN [S.mexp[x] EXCEPT !.ops = @ \cup {o}] ELSE S.mexp[x]]]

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

\* MOVE (5.1, 9.9): the parts leave this table; the ATTACH group of the same
\* multi adds their copies to the other one.  A pending mutation does not
\* follow a part.  Of the conversions, a moved row has those of the layout h.l
\* under which the statement compared the structures of the tables.
GMove(S, s, h) ==
    LET R == RowsIn(S.act, h.src)
        lostMuts(r) == LET X == S.act[PartOfRow(S.act, h.src, r)]
                       IN {m.cid : m \in {m2 \in MutsAbove(S, X.q, DV(X)) : ~m2.conv}}
        later == {cv.cid : cv \in {c \in S.convs : c.lay > h.l}}
    IN [S EXCEPT !.act = Restrict(S.act, DOMAIN S.act \ h.src),
                 !.pfen = [q \in Partitions |-> IF q \in h.Q THEN h.fv[q] ELSE S.pfen[q]],
                 !.exp = Restrict(S.exp, DOMAIN S.exp \ R),
                 !.mexp = S.mexp @@ [x \in {<<h.cid, r>> : r \in R} |->
                                       [s |-> s, ops |-> (S.exp[x[2]] \ lostMuts(x[2])) \ later]]]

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
                        [] h.type = "MOVE"           -> GMove(S1, s, h)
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
(* ("guard" is the one-shot guard of 3.6).  T is the table of the write.   *)
(***************************************************************************)
CommitBlobset(b) ==
    << Op("set", <<"bs", b>>, 0, [st |-> "committed"], "guard"),
       Op("remove", <<"att", b>>, -1, "", "attempt") >>

\* M-INTENT: the blobset, its refs container, and the attempt entry, applied
\* atomically together with the writing of the attempt's objects (the
\* objects of a blobset node are implicit: they exist while the node does).
\* Its unknown outcome is the adversary LostIntent of part 2: the writer
\* starts again with a new UUID, and the lost intent, applied later, is an
\* attempt that the process does not track (8.2, 8.3).  Operation 3 fails
\* with ZNONODE once M-NODE-REMOVE removed the node record (part 3): the
\* caller checks IntentOK first.
Intent(z, b) ==
    z @@ (<<"bs", b>> :> [v |-> 0, d |-> [st |-> "writing"], cz |-> 0])
      @@ (<<"refs", b>> :> [v |-> 0, d |-> [st |-> ""], cz |-> 0])
      @@ (<<"att", b>> :> [v |-> 0, d |-> [st |-> ""], cz |-> 0])
IntentOK(z) == <<"attc">> \in DOMAIN z

\* M-ABANDON-OWN
AbandonOps(b) ==
    << Op("set", <<"bs", b>>, 0, [st |-> "abandoned"], "guard"),
       Op("remove", <<"refs", b>>, -1, "", "refs") >>

FenceCheck(T, fen, tf, Q) ==
    MapCat(SeqOf(Q), LAMBDA q : IF fen[q] = -1
                                THEN << Op("chkabs", <<"fen", T, q>>, -1, "", "fence") >>
                                ELSE << Op("check", <<"fen", T, q>>, fen[q], "", "fence") >>)
    \o << Op("check", <<"tf", T>>, tf, "", "fence") >>

FenceBump(T, fam, fen, Q, lb) ==
    MapCat(SeqOf(Q), LAMBDA q : IF fen[q] = -1
                                THEN << Op("create", <<fam, T, q>>, 0, "", lb),
                                        Op("set", <<fam, T, q>>, 0, "", lb) >>
                                ELSE << Op("set", <<fam, T, q>>, fen[q], "", lb) >>)

WithGuard(ops) == [ops EXCEPT ![1].lb = "guard"]

LayoutCheck(T, l) == << Op("check", <<"lay", T>>, l, "", "layout") >>

AddPart(rec, B) ==
    << Op("create", <<"part", rec.uuid>>, 0, [st |-> "active"], "add") >>
    \o MapCat(SeqOf(B), LAMBDA b : << Op("create", <<"ref", b, rec.uuid>>, 0, "", "add") >>)

Group(T, h, recs) ==
    << Op("cseq", <<"logn", T>>, 0, [h EXCEPT !.k = Len(recs)], "group") >>
    \o [i \in 1..Len(recs) |-> Op("cseq", <<"logn", T>>, 0, PN(recs[i]), "group")]

\* M-INSERT (7.1).  parts: a sequence of [q, subs]; one part per element, one
\* deduplication hash per sub-insert (an asynchronous insert has several).
InsRec(c, a, j, q, subs, l, b) ==
    [uuid |-> <<c, a, j>>, q |-> q, patch |-> FALSE, minB |-> -1, maxB |-> -1, lvl |-> 0,
     mut |-> 0, lay |-> l, bss |-> {b}, rows |-> [r \in {<<h, c>> : h \in subs} |-> {}],
     eff |-> EmptyFcn, P |-> -1]

InsOps(T, c, a, b, parts, l) ==
    LET recs == [j \in 1..Len(parts) |-> InsRec(c, a, j, parts[j].q, parts[j].subs, l, b)]
        qs == {parts[j].q : j \in 1..Len(parts)}
        hashes(q) == UNION {parts[j].subs : j \in {i \in 1..Len(parts) : parts[i].q = q}}
    IN CommitBlobset(b)
       \o MapCat(SeqOf(qs), LAMBDA q :
              << Op("cine", <<"dq", T, q>>, 0, [st |-> ""], "dedup") >>
              \o MapCat(SeqOf(hashes(q)), LAMBDA h :
                     << Op("create", <<"dh", T, q, h>>, 0,
                           IF "rec" \in On THEN [st |-> "", b |-> b] ELSE [st |-> ""], "dedup") >>))
       \o (IF "NO_LAYOUT_CHECK" \in Bugs THEN <<>> ELSE LayoutCheck(T, l))
       \o MapCat(recs, LAMBDA r : AddPart(r, {b}))
       \o Group(T, [HD EXCEPT !.type = "ADD_PARTS", !.cid = c], recs)

\* Merge predicate of the scheduler (design 8.2, 9.3) for regular parts:
\* source sets of n or more parts of one partition, contiguous in block
\* order, not spanning the version of a pending mutation.
MergeSetsOf(S, n) ==
    { src \in SUBSET RegAct(S) :
        /\ Cardinality(src) >= n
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
MergeSets(S) == MergeSetsOf(S, 2)

NextMut(S, q, d) == LET vs == {m.v : m \in MutsAbove(S, q, d)} IN IF vs = {} THEN INF ELSE Min(vs)

\* The patch parts that a merge of the regular parts src applies: those of
\* upstream getPatchesToApplyOnMerge (above the lowest data version of the
\* sources, below the next pending mutation), below the version bnd (INF
\* unless patch parts are being merged, see PatchBound).
MergePatches(S, src, bnd) ==
    LET q   == S.act[CHOOSE u \in src : TRUE].q
        dlo == Min({DV(S.act[u]) : u \in src})
    IN {y \in PatchAct(S) : S.act[y].q = q /\ DV(S.act[y]) > dlo
                            /\ DV(S.act[y]) < NextMut(S, q, dlo) /\ DV(S.act[y]) < bnd}

\* MERGE result, as FutureMergedMutatedPart::assign, applying the patch parts
\* AP; the mutation field is the maximum of the sources' and of the applied
\* patch versions.
MergeRes(S, c, a, b, src, AP) ==
    LET q   == S.act[CHOOSE u \in src : TRUE].q
        R   == RowsIn(S.act, src)
        rowOps(r) == LET X == S.act[PartOfRow(S.act, src, r)]
                     IN X.rows[r] \cup Upd(S, {y \in AP : DV(S.act[y]) > DV(X)}, r)
    IN [uuid |-> <<c, a, 0>>, q |-> q, patch |-> FALSE,
        minB |-> Min({S.act[u].minB : u \in src}), maxB |-> Max({S.act[u].maxB : u \in src}),
        lvl |-> Max({S.act[u].lvl : u \in src}) + 1,
        mut |-> Max({S.act[u].mut : u \in src} \cup {DV(S.act[y]) : y \in AP}),
        lay |-> Min({S.act[u].lay : u \in src}), bss |-> {b},
        rows |-> [r \in R |-> rowOps(r)], eff |-> EmptyFcn, P |-> -1]

\* The result of a merge of the patch parts src (P2.8, P2.9).
PatchMergeRes(S, c, a, b, src) ==
    LET R  == UNION {DOMAIN S.act[y].eff : y \in src}
        hi == Max({S.act[y].maxB : y \in src})
    IN [uuid |-> <<c, a, 0>>, q |-> S.act[CHOOSE y \in src : TRUE].q, patch |-> TRUE,
        minB |-> Min({S.act[y].minB : y \in src}), maxB |-> hi,
        lvl |-> Max({S.act[y].lvl : y \in src}) + 1, mut |-> hi,
        lay |-> Min({S.act[y].lay : y \in src}), bss |-> {b}, rows |-> EmptyFcn,
        eff |-> [r \in R |-> Upd(S, src, r)], P |-> -1]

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
                                        \cup Upd(S, AP, r)]]

\* M-MERGE (7.2); fen, tf, l: the versions of the basis.  pre: operation 0,
\* SCHED-FENCE of the P1 interim path (part 3); asg: operation 5, the
\* removal of the assignment with any version (part 3).  ap: the patch parts
\* that a merge of regular parts applies; their records are checked with
\* version 0 (P2.8).
MergeOps(T, c, b, src, ap, res, kind, fen, tf, l, pre, asg) ==
    pre
    \o CommitBlobset(b)
    \o (IF "NO_FENCE_CHECK" \in Bugs THEN <<>> ELSE FenceCheck(T, fen, tf, {res.q}))
    \o LayoutCheck(T, l)
    \o MapCat(SeqOf(src), LAMBDA u :
          << Op("remove", <<"part", u>>, IF "MERGE_ANY_VERSION" \in Bugs THEN -1 ELSE 0, "", "consume") >>)
    \o (IF "NO_APPLIED_CHECK" \in Bugs THEN <<>>
        ELSE MapCat(SeqOf(ap), LAMBDA y : << Op("check", <<"part", y>>, 0, "", "applied") >>))
    \o asg
    \o AddPart(res, res.bss)
    \o Group(T, [HD EXCEPT !.type = "REPLACE_PARTS", !.cid = c, !.src = src, !.rk = kind], <<res>>)

\* M-PART-DROP (7.3): DROP PART of a regular part, or the removal of an
\* obsolete patch part (no regular part of its partition below its version).
\* pre: SCHED-FENCE when the scheduler leader issues it (P1 interim path).
Obsolete(S, y) == \A x \in RegAct(S) : S.act[x].q = S.act[y].q => DV(S.act[x]) >= DV(S.act[y])
DropPartCands(S) == RegAct(S) \cup {y \in PatchAct(S) : Obsolete(S, y)}
\* DropPartsOps is the general form: the parts src of partition q, with the
\* basis fen, tf, the kind rk of the group ("drop_part" or "ttl"), and asg,
\* operation 3, the removal of the assignment (P2.9).
DropPartsOps(T, c, src, rk, fen, tf, q, pre, asg) ==
    pre
    \o WithGuard(MapCat(SeqOf(src), LAMBDA u : << Op("remove", <<"part", u>>, 0, "", "consume") >>))
    \o FenceCheck(T, fen, tf, {q})
    \o asg
    \o Group(T, [HD EXCEPT !.type = "REPLACE_PARTS", !.cid = c, !.src = src, !.rk = rk], <<>>)
DropPartOps(T, S, c, u, pre) == DropPartsOps(T, c, {u}, "drop_part", S.fen, S.tf, S.act[u].q, pre, <<>>)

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
\* A command that detaches a partition detaches what was committed up to the
\* position p0 of its first basis (log[T][1] is position 0).  On a new basis
\* it chooses again: a merge may have consumed some of the parts (P5.3).
DetachAgain(S, C, whole) ==
    IF whole THEN {u \in RegAct(S) : S.act[u].q = C.prm.q /\ S.act[u].minB <= 2 * C.prm.p0} ELSE C.prm.D
DetachOps(T, S, c, D, p0) ==
    LET Ds == SeqOf(D)
        q  == S.act[Ds[1]].q
        sets == [i \in 1..Len(Ds) |-> Op("set", <<"part", Ds[i]>>, 0, [st |-> "detached"],
                                         IF i = 1 THEN "guard" ELSE "consume")]
    IN IF "F3" \in Bugs
       THEN FenceCheck(T, S.fen, S.tf, {q}) \o sets
            \o Group(T, [HD EXCEPT !.type = "DETACH", !.cid = c, !.src = D, !.p0 = p0], <<>>)
       ELSE sets \o FenceCheck(T, S.fen, S.tf, {q}) \o FenceBump(T, "pfen", S.pfen, {q}, "pfence")
            \o Group(T, [HD EXCEPT !.type = "DETACH", !.cid = c, !.src = D, !.p0 = p0, !.Q = {q},
                                   !.fv = [x \in {q} |-> Bump(S.pfen[q])]], <<>>)
DetachGi == IF "F3" \in Bugs THEN 3 ELSE 1   \* FENCE-CHECK of one partition is 2 operations

\* M-DROP-DETACHED (7.5)
DropDetOps(T, c, d) ==
    << Op("remove", <<"part", d>>, 1, "", "guard") >>
    \o Group(T, [HD EXCEPT !.type = "DROP_DETACHED", !.cid = c, !.src = {d}], <<>>)

\* M-ATTACH-DETACHED (7.6): refused below the last conversion layout.
AttachValid(S, d) == "NO_ATTACH_LAYOUT_RULE" \in Bugs \/ S.det[d].lay >= S.lastConv
AttachOps(T, S, c, a, d) ==
    LET rec == [S.det[d] EXCEPT !.uuid = <<c, a, 0>>, !.minB = -1, !.maxB = -1, !.mut = 0]
    IN << Op("remove", <<"part", d>>, 1, "", "guard") >>
       \o LayoutCheck(T, S.lay)
       \o AddPart(rec, rec.bss)
       \o Group(T, [HD EXCEPT !.type = "ATTACH", !.cid = c, !.amap = {<<d, rec.uuid>>}], <<rec>>)

\* M-DROP-RANGE (7.7): DROP PARTITION of Q, or TRUNCATE (tw).
DropRangeOps(T, S, c, Q, tw) ==
    IF tw
    THEN << Op("set", <<"tf", T>>, S.tf, "", "guard") >>
         \o Group(T, [HD EXCEPT !.type = "DROP_RANGE", !.cid = c, !.tw = TRUE, !.tv = S.tf + 1], <<>>)
    ELSE WithGuard(FenceBump(T, "fen", S.fen, Q, "fence"))
         \o Group(T, [HD EXCEPT !.type = "DROP_RANGE", !.cid = c, !.Q = Q,
                                !.fv = [q \in Q |-> Bump(S.fen[q])]], <<>>)

\* M-MUTATION (7.8).  F1: the order of draft 1 (check of metadata first).
MutOps(T, S, c, F) ==
    LET g   == Op("set", <<"mf", T>>, S.mf, "", "guard")
        mc  == Op("check", <<"meta", T>>, S.meta, "", "meta")
        grp == Group(T, [HD EXCEPT !.type = "MUTATION", !.cid = c, !.F = F, !.m = S.meta,
                                   !.f = S.mf + 1], <<>>)
    IN IF "F1" \in Bugs THEN << mc, g >> \o grp ELSE << g, mc >> \o grp
MutGi == IF "F1" \in Bugs THEN 2 ELSE 1

\* M-KILL-MUTATION (7.9): no check, no guard.
KillOps(T, c, kc) == Group(T, [HD EXCEPT !.type = "KILL_MUTATION", !.cid = c, !.kc = kc], <<>>)

\* M-ALTER (7.10): kind "meta" (metadata-only: it checks mutation_fence, so
\* that no mutation that was not validated against commits before it),
\* "layout" (layout-changing, no conversion), "conv" (with conversion
\* commands).
AlterOps(T, S, c, kind) ==
    IF kind = "meta"
    THEN << Op("set", <<"meta", T>>, S.meta, "", "guard") >>
         \o (IF "ALTER_NO_MFENCE_CHECK" \in Bugs THEN <<>>
             ELSE << Op("check", <<"mf", T>>, S.mf, "", "mfence") >>)
         \o Group(T, [HD EXCEPT !.type = "ALTER_METADATA", !.cid = c, !.m = S.meta + 1, !.l = S.lay,
                                !.f = S.mf], <<>>)
    ELSE << Op("set", <<"meta", T>>, S.meta, "", "guard"),
            Op("set", <<"lay", T>>, S.lay, "", "layout"),
            Op("set", <<"mf", T>>, S.mf, "", "mfence") >>
         \o Group(T, [HD EXCEPT !.type = "ALTER_METADATA", !.cid = c, !.m = S.meta + 1,
                                !.l = S.lay + 1, !.f = S.mf + 1, !.conv = (kind = "conv")], <<>>)

\* M-PATCH (7.11): one patch part per touched partition, at P = the tip
\* after sync, targeting the rows active at P.
UpdTargets(S, q) == RowsIn(S.act, {u \in RegAct(S) : S.act[u].q = q})
UpdOps(T, S, c, a, b, Q) ==
    LET P == S.pos
        Qs == SeqOf(Q)
        recs == [i \in 1..Len(Qs) |->
                    [uuid |-> <<c, a, Qs[i]>>, q |-> Qs[i], patch |-> TRUE,
                     minB |-> 2 * P + 1, maxB |-> 2 * P + 1, lvl |-> 0, mut |-> 0,
                     lay |-> S.lay, bss |-> {b}, rows |-> EmptyFcn,
                     eff |-> [r \in UpdTargets(S, Qs[i]) |-> {c}], P |-> P]]
    IN CommitBlobset(b)
       \o (IF "NO_MFENCE_CHECK" \in Bugs THEN <<>> ELSE << Op("check", <<"mf", T>>, S.mf, "", "mfence") >>)
       \o LayoutCheck(T, S.lay)
       \o FenceCheck(T, S.fen, S.tf, Q)
       \o FenceBump(T, "pfen", S.pfen, Q, "pfence")
       \o MapCat(recs, LAMBDA r : AddPart(r, {b}))
       \o Group(T, [HD EXCEPT !.type = "PATCH", !.cid = c, !.Q = Q, !.P = P,
                              !.fv = [q \in Q |-> Bump(S.pfen[q])]], recs)

\* Part 3.  SCHED-FENCE (3.4): the check of the scheduler leader's own
\* candidate.  Mutant SCHED_FENCE_BY_OWNER: the check finds the leader's
\* candidate by its process instead of by its sequence number, so a late
\* candidate create of a closed session (K11) passes it; mutant
\* SCHED_FENCE_NONE: no fence (a check of T/merges/queue, which always
\* passes).  The data of the check (which Keeper ignores) carries the
\* leader's term, the sequence number of its candidate, for the history of
\* InvLeaderTerms.
SR(T) == "sch_" \o T      \* the scheduler role of table T
SchedFence(T, s, k) ==
    IF "SCHED_FENCE_BY_OWNER" \in Bugs THEN << Op("chkown", <<SR(T), s>>, -1, k, "sfence") >>
    ELSE IF "SCHED_FENCE_NONE" \in Bugs THEN << Op("check", <<"aq", T>>, -1, k, "sfence") >>
    ELSE << Op("check", <<"cand", SR(T), k>>, -1, k, "sfence") >>

\* M-BUCKET-MAP (11.7): a single versioned set; the data records the epoch
\* and, for the invariant only, every request whose map was written.
BmapOps(T, c, x, d) ==
    << Op("set", <<"bmap", T>>, IF "BMAP_ANY_VERSION" \in Bugs THEN -1 ELSE x,
          [e |-> d.e + 1, hist |-> d.hist \cup {c}], "guard") >>

\* M-BOOTSTRAP (11.3) and M-TABLE-CREATE (11.4), each one multi; the parent
\* nodes without data are not represented.  The guard is the create of
\* R/cluster_id, of T (mutants BOOT_IF_ABSENT, TABLE_CREATE_IF_ABSENT:
\* create-if-absent, for every node of the multi).
BootOps(c) ==
    LET cr == IF "BOOT_IF_ABSENT" \in Bugs THEN "cine" ELSE "create"
    IN << Op(cr, <<"cid">>, 0, [id |-> c], "guard"),
          Op(cr, <<"gen">>, 0, [g |-> 0], "boot"),
          Op(cr, <<"clock">>, 0, "", "boot"),
          Op(cr, <<"lead", "gc">>, 0, [ctr |-> 0], "boot") >>
TableCreateOps(T, c) ==
    LET cr == IF "TABLE_CREATE_IF_ABSENT" \in Bugs THEN "cine" ELSE "create"
    IN << Op(cr, <<"T", T>>, 0, [by |-> c], "guard") >>
       \o [i \in 1..12 |-> Op(cr, << <<"meta", T>>, <<"lay", T>>, <<"mf", T>>, <<"tf", T>>, <<"logn", T>>,
                                     <<"snap", T>>, <<"gch", T>>, <<"aq", T>>, <<"bmap", T>>,
                                     <<"lead", SR(T)>>, <<"attachments", T>>, <<"rdrs", T>> >>[i], 0,
                              << "", "", "", "", "", [S |-> 0, T |-> 0], [pos |-> 0], [ctr |-> 0],
                                 [e |-> 1, hist |-> {}], [ctr |-> 0], "", "" >>[i], "create")]
       \o Group(T, [HD EXCEPT !.type = "CREATE_TABLE", !.cid = c], <<>>)

-----------------------------------------------------------------------------
(***************************************************************************)
(* Helpers on the tables (part 2, per table from part 3 on).               *)
(***************************************************************************)
Tip(t) == Len(log[t]) - 1
NextEnd(t, p) == p + 1 + log[t][p + 2].k     \* the end of the group after position p
Exists(t, p) == p + 1 >= ldel[t]             \* that group is still in Keeper (not truncated)
\* The applied state at position p (a group end).
StateAtPos(t, p) == IF p = Tip(t) THEN st[t] ELSE StateAt(log[t], p)
Live(t) == <<"T", t>> \in DOMAIN zk          \* the table exists in Keeper
HasLog(t) == <<"logn", t>> \in DOMAIN zk
DropSt(t) == IF <<"dropped", t>> \in DOMAIN zk THEN zk[<<"dropped", t>>].d.st ELSE "live"
Purging(t) == DropSt(t) = "purging"
\* Part 3: tables created by M-TABLE-CREATE in the behaviour, and whether
\* M-BOOTSTRAP is still to come.
Fresh == {TB(c) : c \in {c2 \in Clients : W[c2].t = "create"}}
Unbooted == \E c \in Clients : W[c].t = "boot"
\* Process numbers of the writer node (part 3: node restarts); the
\* scheduler and GC processes that are leaders in their own view.
SchedLeaders == {s \in Scheds : sc[s].ld}

\* Part 2.  Helpers shared by clients, GC, readers, and operation owners.
ReaderNodes(z) == {n \in DOMAIN z : n[1] = "rdr"}
\* Pinning operations of table t that are not abandoned (9.1); restore and
\* copy records do not pin.
PinOps(z, t) == {n \in DOMAIN z : n[1] = "op" /\ SrcT(n[2]) = t /\ z[n].d.st # "abandoned"}
BsSt(b) == IF <<"bs", b>> \in DOMAIN zk THEN zk[<<"bs", b>>].d.st ELSE "none"
OpRec(o) == <<"op", o>>
OpRef(o) == <<"op", o, 0>>       \* the reference op-<o>
BkRef(o) == <<"bk", o, 0>>       \* the reference backup-<id> of the backup of operation o
Bss(f) == UNION {f[u].bss : u \in DOMAIN f}
Basis(S) == [fen |-> S.fen, tf |-> S.tf, lay |-> S.lay, lastConv |-> S.lastConv]
RelNodes == {n \in DOMAIN zk : n[1] = "rel"}
NodeBs == {n[2] : n \in {m \in DOMAIN zk : m[1] = "bs"}}
\* Part 3: a multi of role r with leader term k (the sequence number of the
\* leader's candidate) was applied: the history of InvLeaderTerms.
Term(h, r, k) == [h EXCEPT !.top[r] = Max({@, k}), !.ovl = @ \/ k < h.top[r]]

-----------------------------------------------------------------------------
(***************************************************************************)
(* Clients.  Fields of a client:                                           *)
(*   ph     "init" | "planned" | "wait" | "resolve" | "decide" | "retry" | *)
(*          "dedup" | "abandon" | "clear" | "claimed" | "done"             *)
(*   rk     what the awaited request is: "commit", "abandon", or "claim"   *)
(*   rq     number of the awaited request                                  *)
(*   att    attempt number (part UUIDs and blobsets of an attempt)         *)
(*   tries  retries on a new basis                                         *)
(*   ops    the current commit multi, re-issued identically by 3.6         *)
(*   gi     index of its one-shot guard (0: none, M-KILL-MUTATION)         *)
(*   bs     the committing blobset (<<>> for writes without one)           *)
(*   unk    a copy of a commit multi with this guard may still apply       *)
(*   out    final outcome: "applied", "notApplied", "dedup", "refused",    *)
(*          "noop", "unknown" (part 3: the process stopped as a zombie), *)
(*          or "violation" (a failure the invariants exclude)              *)
(*   nxt    what follows a successful M-ABANDON-OWN                        *)
(*   prm    parameters of the request chosen at its start                  *)
(*   fl     history for the reachability witnesses: labels of the failed   *)
(*          operations seen, and "lost" after a connection loss            *)
(*   li, zw part 2: an earlier attempt's M-INTENT was lost (LostIntent);   *)
(*          the client wrote objects as a zombie (ZombieWrite)             *)
(*   rs     part 3: the client's process was restarted during a request,   *)
(*          which the user then retried (adversary 6)                      *)
(*   rb     part 3, "rec": the blobsets whose commit records (8.11) the    *)
(*          client writes before it acknowledges                           *)
(*   dr     part 3, "rec", history: the rows of other requests that the    *)
(*          client reports as deduplicated                                 *)
(***************************************************************************)
Phases == {"init", "planned", "dbcheck", "wait", "resolve", "decide", "retry", "dedup", "abandon", "clear", "claimed", "record", "confirm", "done"}
CInit == [ph |-> "init", rk |-> "none", rq |-> 0, att |-> 0, tries |-> 0,
          ops |-> <<>>, gi |-> 0, bs |-> <<>>, unk |-> FALSE, out |-> "none", nxt |-> "none",
          prm |-> [x |-> 0], fl |-> {}, li |-> FALSE, zw |-> FALSE, rs |-> FALSE,
          rb |-> {}, dr |-> {}]
\* A new request of client c keeps its request numbers and attempt numbers
\* (a restarted process starts its retry with new UUIDs).
C0(c) == [CInit EXCEPT !.rq = cl[c].rq, !.att = cl[c].att + 1, !.rs = cl[c].rs]

\* Requests in flight: net is a function from <<client, request number>> to
\* the operation list, so requests are never compared by their operations.
Send(c, k, ops) == net' = net @@ (<<c, k>> :> ops)

UsesBlobset(c) == W[c].t \in {"insert", "merge", "update", "worker"}
\* P2.9: a worker that commits M-PART-DROP (an assignment that writes no data,
\* whose claim has no blobset, or a TTL merge without rows, whose blobset it
\* abandons after the commit).
IsDrop(c, C) == W[c].t = "worker" /\ C.prm.dr
NeedsClear(c) == W[c].t = "dropRange" \/ (W[c].t = "detach" /\ W[c].whole)
InLogT(t, c) == \E i \in 1..Len(log[t]) : log[t][i].kind = "H" /\ log[t][i].cid = c
InLog(c) == InLogT(TB(c), c)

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

\* Commit records (8.11; "rec"): a request that a user waits for, and that adds
\* data, is acknowledged only after the record of its blobset is in the meta
\* store.  C is the client at the point where it would report outcome C.out.
RecOn == "rec" \in On
Ack(c, C) ==
    LET own == IF C.out = "applied" THEN {C.bs} ELSE {}
        B   == C.rb \cup own
    IN IF RecOn /\ W[c].t \in {"insert", "update"} /\ C.ph = "done" /\ C.out \in {"applied", "dedup"} /\ B # {}
       THEN [C EXCEPT !.ph = "record", !.rb = B]
       ELSE C

\* Reaction to a failure of the guard once no lost copy can apply (3.5).
GuardReact(c, C) ==
    LET t == W[c].t IN
    CASE IsDrop(c, C) -> IF C.bs = <<>> THEN Done(C, "notApplied")
                         ELSE [C EXCEPT !.ph = "abandon", !.nxt = "notApplied"]
      [] t \in {"insert", "merge", "update", "worker"} -> [C EXCEPT !.ph = "decide"]
      [] t \in {"dropRange", "mutation", "alter", "attach"} -> [C EXCEPT !.ph = "retry"]
      [] t \in {"boot", "create"} -> Done(C, "noop")    \* another node created it (11.3, 11.4)
      [] t \in {"tattach", "tmove", "tdrop"} -> [C EXCEPT !.ph = "retry"]
      [] t = "detach" /\ W[c].whole -> [C EXCEPT !.ph = "retry"]    \* chooses the parts of the partition again
      [] OTHER -> Done(C, "notApplied")   \* DROP PART, DETACH PART, DROP DETACHED: no such part;
                                          \* M-BUCKET-MAP: a concurrent rebalance

\* "On failure" of each write (sections 7.1-7.11), for an operation after the
\* guard: abandon the blobset and stop, abandon and recompute (lightweight
\* update), retry on a new basis, or violation.  Part 3: "sfence" is
\* operation 0 of the P1 interim path (lost leadership, definitive); "asg"
\* operation 5 of M-MERGE or 3 of M-PART-DROP (the assignment was cancelled,
\* definitive); "applied" a patch part to apply that is gone (P2.8);
\* "purged" a GROUP that found T/log removed by M-TABLE-PURGE (definitive:
\* the table is gone).
OnFail(c, C, lb) ==
    LET t == W[c].t
        abandon(nx) == IF C.bs = <<>> THEN Done(C, nx) ELSE [C EXCEPT !.ph = "abandon", !.nxt = nx]
    IN CASE lb = "purged" -> IF UsesBlobset(c) THEN abandon("notApplied") ELSE Done(C, "notApplied")
         [] lb \in {"add", "group", "attempt", "refs", "guard"} -> Done(C, "violation")
         [] t = "insert" -> (CASE lb = "dedup"  -> [C EXCEPT !.ph = "dedup"]
                               [] lb = "layout" -> abandon("notApplied")
                               [] OTHER         -> Done(C, "violation"))
         [] t \in {"merge", "worker"} -> abandon("notApplied")
         [] t = "update" -> abandon("retry")
         [] t = "dropPart" -> IF lb \in {"consume", "sfence"} THEN Done(C, "notApplied")
                              ELSE [C EXCEPT !.ph = "retry"]
         [] t = "detach" -> IF lb = "consume" /\ ~W[c].whole THEN Done(C, "notApplied")
                            ELSE [C EXCEPT !.ph = "retry"]
         [] t = "dropDetached" -> Done(C, "notApplied")
         [] t \in {"attach", "mutation", "alter", "dropRange"} -> [C EXCEPT !.ph = "retry"]
         [] t = "tattach" -> IF lb = "attachment" THEN Done(C, "applied") ELSE [C EXCEPT !.ph = "retry"]
         [] t \in {"tmove", "tdrop"} -> [C EXCEPT !.ph = "retry"]
         [] OTHER -> Done(C, "violation")

Applied(c, C) ==
    \* Mutant MOVE_SOURCE_FIRST: the first multi of the move removed the source; the second one creates the destination.
    IF W[c].t = "tmove" /\ "MOVE_SOURCE_FIRST" \in Bugs /\ \E i \in 1..Len(C.ops) : C.ops[i].o = "remove"
    THEN [C EXCEPT !.ph = "retry", !.unk = FALSE, !.rk = "none"]
    ELSE IF IsDrop(c, C) /\ C.bs # <<>> THEN [C EXCEPT !.ph = "abandon", !.nxt = "applied", !.unk = FALSE]
    ELSE Ack(c, [C EXCEPT !.ph = IF NeedsClear(c) THEN "clear" ELSE "done", !.out = "applied",
                          !.unk = FALSE, !.rk = "none"])
AfterAbandon(c, C) ==
    IF C.nxt = "retry" THEN [C EXCEPT !.ph = "retry", !.unk = FALSE, !.rk = "none"]
    ELSE Ack(c, [C EXCEPT !.ph = "done", !.out = IF C.nxt = "none" THEN "notApplied" ELSE C.nxt,
                          !.unk = FALSE, !.rk = "none"])

\* Steps 3 and 4 of 3.6, after sync: the guard changed, or (part 3) a
\* re-issue failed on SCHED-FENCE, which precedes the guard.  A blobset that no
\* longer exists (GC removed it, part 2; "gone" for the witness) was
\* committed if and only if the commit is in the log (step 4); otherwise it
\* was abandoned, and the lost multi can never apply.  The committer's
\* applier sees every header after its basis (step 4): the committers of
\* the model stay registered, so the case of step 5 (the log truncated past
\* the committer) does not arise.  Part 3 (3.7): M-BOOTSTRAP and
\* M-TABLE-CREATE are decided by the node they create, M-BUCKET-MAP by the
\* map it writes.
Decide(c, C) ==
    LET T == TB(c)
        n == <<"bs", C.bs>>
        step4 == IF InLog(c) THEN Applied(c, C) ELSE GuardReact(c, [C EXCEPT !.unk = FALSE])
        C2 == [C EXCEPT !.fl = @ \cup {"gone"}]
        has(m, f, x) == m \in DOMAIN zk /\ zk[m].d[f] = x
    IN CASE IsDrop(c, C) -> IF C.rk = "abandon" THEN AfterAbandon(c, C) ELSE step4
         [] W[c].t = "boot" -> IF has(<<"cid">>, "id", c) THEN Applied(c, C) ELSE Done(C, "noop")
         [] W[c].t = "create" -> IF has(<<"T", T>>, "by", c) THEN Applied(c, C) ELSE Done(C, "noop")
         [] W[c].t = "rebalance" -> IF <<"bmap", T>> \in DOMAIN zk /\ c \in zk[<<"bmap", T>>].d.hist
                                    THEN Applied(c, C) ELSE Done(C, "notApplied")
         [] UsesBlobset(c) /\ n \in DOMAIN zk ->
              (CASE zk[n].d.st \in {"committed", "deleting"} -> Applied(c, C)
                 [] zk[n].d.st = "abandoned" -> AfterAbandon(c, C)
                 \* 3.6, step 2: the re-issue failed on SCHED-FENCE, so no copy
                 \* can apply any more; an unchanged blobset means not applied,
                 \* and the owner abandons it (as for any definitive failure).
                 [] zk[n].d.st = "writing" /\ "sfence" \in C.fl -> [C EXCEPT !.ph = "abandon", !.nxt = "notApplied"]
                 [] OTHER -> Done(C, "violation"))
         [] UsesBlobset(c) -> IF InLog(c) THEN Applied(c, C2) ELSE AfterAbandon(c, C2)
         [] OTHER -> step4

\* Part 3: the response to M-CLAIM (11.5).  ZBADVERSION or ZNONODE on the
\* assignment: claimed by another worker, reassigned, or cancelled; skip it
\* (only once 3.7 ruled out that a lost claim applied).  ZNONODE on the
\* attempt entry: the node record was removed, the process is a zombie.
ReactClaim(c, C, res) ==
    IF res.ok THEN [C EXCEPT !.ph = "claimed", !.rk = "none", !.unk = FALSE]
    ELSE IF res.lb = "claim" THEN (IF C.unk THEN [C EXCEPT !.ph = "resolve"]
                                   ELSE [C EXCEPT !.ph = "init", !.rk = "none", !.fl = @ \cup {"claimskip"}])
    ELSE IF res.lb = "intent" /\ res.err = "ZNONODE" THEN Done(C, "notApplied")
    ELSE Done(C, "violation")

\* The reaction to a response (the client received it).
React(c, C, res) ==
    IF C.rk = "claim" THEN ReactClaim(c, C, res)
    ELSE IF C.rk = "abandon"
    THEN IF res.ok THEN AfterAbandon(c, C)
         ELSE IF res.lb = "guard" THEN [C EXCEPT !.ph = "decide"]   \* a lost commit applied in between
         ELSE Done(C, "violation")                                \* ZNOTEMPTY on refs
    ELSE IF res.ok THEN Applied(c, C)
    ELSE IF res.i = C.gi
         THEN IF C.unk THEN [C EXCEPT !.ph = "resolve"] ELSE GuardReact(c, C)
    ELSE IF res.i < C.gi /\ C.unk /\ "F1" \notin Bugs
         \* an operation before the guard failed: whether the lost copy applied
         \* is decided by steps 3-4 (3.6, step 2): with F1, the check of the
         \* metadata; in part 3, SCHED-FENCE (a candidate never comes back).
         \* Draft 1 instead reacted as "On failure" says, as if the guard had
         \* passed (F1).
         THEN [C EXCEPT !.ph = "decide"]
    ELSE \* the guard passed, so the lost copy had not applied and never will,
         \* unless the failure is a deduplication node (3.6, step 2)
         OnFail(c, [C EXCEPT !.unk = C.unk /\ res.lb = "dedup"], res.lb)

-----------------------------------------------------------------------------
(* Actions of the clients *)

SendNew(c, C, ops, gi) ==
    /\ Send(c, C.rq + 1, ops)
    /\ cl' = [cl EXCEPT ![c] = [C EXCEPT !.ph = "wait", !.rk = "commit", !.rq = C.rq + 1,
                                         !.ops = ops, !.gi = gi,
                                         !.unk = FALSE, !.nxt = "none"]]

StartPlain(c, ops, gi, prm) ==
    /\ SendNew(c, [C0(c) EXCEPT !.prm = prm], ops, gi)
    /\ UNCHANGED <<log, st, zk, lost>>

\* M-INTENT is applied together with the start of the attempt (its outcome
\* is known; LostIntent is the adversary of a lost one).  Part 3: it fails
\* on its operation 3 once M-NODE-REMOVE removed the node record; the
\* process is a zombie and stops.
StartBlob(c, b, ops, gi, prm) ==
    IF IntentOK(zk)
    THEN /\ zk' = Intent(zk, b)
         /\ SendNew(c, [C0(c) EXCEPT !.bs = b, !.prm = prm], ops, gi)
         /\ UNCHANGED <<log, st, lost>>
    ELSE SetC(c, Done([C0(c) EXCEPT !.fl = {"zombie"}], "notApplied"))

\* The interim path of P1 (part 3): a merge or a part drop that the
\* scheduler leader issues in its role, with SCHED-FENCE as operation 0.
\* The client records the process and its candidate.
Interim(c) == By(c) = "sched"
Pre(c, prm) == IF Interim(c) THEN SchedFence(TB(c), prm.s, prm.k) ELSE <<>>
Roles(c) == IF Interim(c) THEN {[s |-> s, k |-> sc[s].k] : s \in SchedLeaders} ELSE {[s |-> "", k |-> -1]}

StartMerge(c) ==
    LET T == TB(c)
        S == st[T]
        a == cl[c].att + 1
        b == <<c, a>>
        go(src, ap, res, kind, r) ==
            IF "FENCE_FROM_KEEPER" \in Bugs
            THEN /\ zk' = Intent(zk, b)
                 /\ cl' = [cl EXCEPT ![c] = [C0(c) EXCEPT !.ph = "planned", !.bs = b,
                                               !.prm = [src |-> src, ap |-> ap, res |-> res, kind |-> kind,
                                                        lay |-> S.lay, s |-> r.s, k |-> r.k]]]
                 /\ UNCHANGED <<log, st, net, lost>>
            ELSE LET pre == Pre(c, r)
                 IN StartBlob(c, b, MergeOps(T, c, b, src, ap, res, kind, S.fen, S.tf, S.lay, pre, <<>>),
                              Len(pre) + 1, [src |-> src, ap |-> ap, res |-> res, kind |-> kind, lay |-> S.lay,
                                             s |-> r.s, k |-> r.k])
    IN \E r \in Roles(c) :
          \/ \E src \in MergeSets(S) : LET ap == MergePatches(S, src, INF)
                                       IN go(src, ap, MergeRes(S, c, a, b, src, ap), "merge", r)
          \/ \E u \in RegAct(S) : \E mt \in MutsAbove(S, S.act[u].q, DV(S.act[u])) :
                 go({u}, {}, MutateRes(S, c, a, b, u, mt), "mutate", r)

\* Mutant FENCE_FROM_KEEPER only: the executor of a merge planned on its
\* basis reads the fence versions from Keeper when it commits (forbidden by
\* design 5.5 and I-BASIS).
MergeSend(c) ==
    /\ cl[c].ph = "planned"
    /\ LET C == cl[c]
           T == TB(c)
           fenK == [q \in Partitions |-> IF <<"fen", T, q>> \in DOMAIN zk THEN zk[<<"fen", T, q>>].v ELSE -1]
       IN SendNew(c, C, MergeOps(T, c, C.bs, C.prm.src, C.prm.ap, C.prm.res, C.prm.kind, fenK,
                                 zk[<<"tf", T>>].v, C.prm.lay, <<>>, <<>>), 1)
    /\ UNCHANGED <<log, st, zk, lost>>

\* Part 3: M-CLAIM (11.5) of an assignment without owner: the set of the
\* assignment and the operations of M-INTENT, in one multi; without a blobset
\* (b = <<>>) for an assignment that writes no data (P2.9: a whole-part TTL
\* drop "ttl", or DROP_PATCHES, "dropp").
NoData(d) == d.kind \in {"ttl", "dropp"}
ClaimOps(T, a, x, d, c, b) ==
    << Op("set", <<"asg", T, a>>, x, [d EXCEPT !.ow = c, !.bs = b], "claim") >>
    \o (IF b = <<>> THEN <<>>
        ELSE << Op("create", <<"bs", b>>, 0, [st |-> "writing"], "intent"),
                Op("create", <<"refs", b>>, 0, [st |-> ""], "intent"),
                Op("create", <<"att", b>>, 0, [st |-> ""], "intent") >>)
Assignments(T) == {n \in DOMAIN zk : n[1] = "asg" /\ n[2] = T}

StartClaim(c) ==
    LET T == TB(c)
        a == cl[c].att + 1
    IN /\ a <= MaxRetries + 1
       /\ \E n \in Assignments(T) : \E r \in Roles(c) :
             /\ zk[n].d.ow = ""
             /\ LET b == IF NoData(zk[n].d) THEN <<>> ELSE <<c, a>>
                    ops == ClaimOps(T, n[3], zk[n].v, zk[n].d, c, b)
                IN /\ Send(c, cl[c].rq + 1, ops)
                   /\ cl' = [cl EXCEPT ![c] = [C0(c) EXCEPT !.ph = "wait", !.rk = "claim", !.rq = cl[c].rq + 1,
                                                  !.ops = ops, !.gi = 1, !.bs = b,
                                                  !.prm = [a |-> n[3], x |-> zk[n].v, d |-> zk[n].d, dr |-> FALSE,
                                                           s |-> r.s, k |-> r.k]]]
       /\ UNCHANGED <<log, st, zk, lost>>

\* M-MERGE by the worker that claimed the assignment: the basis, sources,
\* and result are those of the assignment; operation 5 removes the
\* assignment with any version (mutant MERGE_KEEPS_ASSIGNMENT: only checks
\* that it exists, and leaves it).  P2.9: the local executor (by = "sched")
\* prepends SCHED-FENCE; an assignment that writes no data, and with
\* "ttlEmpty" a merge that found every row expired, commit M-PART-DROP with
\* the removal of the assignment as operation 3.
WorkerCommit(c) ==
    /\ cl[c].ph = "claimed"
    /\ LET C == cl[c]
           T == TB(c)
           d == C.prm.d
           res == [d.res EXCEPT !.uuid = <<c, C.att, 0>>, !.bss = (@ \ {<<>>}) \cup {C.bs}]
           asg == << Op(IF "MERGE_KEEPS_ASSIGNMENT" \in Bugs THEN "check" ELSE "remove",
                        <<"asg", T, C.prm.a>>, -1, "", "asg") >>
           pre == Pre(c, C.prm)
       IN \/ /\ ~NoData(d)
             /\ SendNew(c, [C EXCEPT !.prm = [@ EXCEPT !.d = [d EXCEPT !.res = res]]],
                        MergeOps(T, c, C.bs, d.src, d.ap, res, IF d.kind = "mutate" THEN "mutate" ELSE "merge",
                                 d.fen, d.tf, d.lay, pre, asg), Len(pre) + 1)
          \/ /\ NoData(d) \/ ("ttlEmpty" \in On /\ d.kind = "merge")
             /\ SendNew(c, [C EXCEPT !.prm.dr = TRUE],
                        DropPartsOps(T, c, d.src, IF d.kind = "dropp" THEN "drop_part" ELSE "ttl",
                                     d.fen, d.tf, d.q, pre, asg), Len(pre) + 1)
    /\ UNCHANGED <<log, st, zk, lost>>

\* M-RELEASE (11.5) by a worker that gives up after an exception (adversary
\* "wkFail"): release the assignment and abandon the claim's blobset.  On a
\* failure of operation 1 (reassigned or cancelled meanwhile) the worker
\* issues M-ABANDON-OWN alone; on a failure of operation 2 (the blobset was
\* abandoned meanwhile) operation 1 alone.  The three multis are versioned,
\* so they are one step here.
WorkerRelease(c) ==
    /\ "wkFail" \in On /\ cl[c].ph = "claimed"
    /\ LET C   == cl[c]
           T   == TB(c)
           n   == <<"asg", T, C.prm.a>>
           op1 == IF n \in DOMAIN zk
                  THEN << Op("set", n, C.prm.x + 1, [zk[n].d EXCEPT !.ow = "", !.bs = <<>>, !.n = @ + 1], "release") >>
                  ELSE <<>>
           ab  == IF BsSt(C.bs) = "writing" THEN AbandonOps(C.bs) ELSE <<>>
           r1  == Multi(op1 \o ab, zk, log[T])
       IN /\ zk' = IF r1.ok THEN r1.zk
                   ELSE IF r1.lb = "release" THEN Multi(ab, zk, log[T]).zk
                   ELSE Multi(op1, zk, log[T]).zk
          /\ cl' = [cl EXCEPT ![c] = Done(C, "notApplied")]
    /\ UNCHANGED <<log, st, net, lost>>

\* Part 3: attachment registration, M-TABLE-DROP and M-TABLE-UNDROP (11.4).
\* Registration and the final-owner drop serialize through the data version of
\* T/attachments.  The operation lists wait in net, so another attachment can
\* race them.  DROP_NO_ATTACH_VERSION omits that guard; ATTACH_NO_DROP_CHECK
\* omits the check of T/dropped.  DROP_IGNORES_ENTRY keeps the older lifecycle
\* mutant and drops whatever entry was applied before.
\*
\* A Replicated database (field db of a request) is in a Keeper of its own, so
\* no multi covers it and T.  The request W[c].db removes its last replica: the
\* database exists until that request is done.  A registration for it reads
\* T/attachments, then asks whether the database exists (phase "dbcheck"), then
\* sends its multi.  The cleanup is a tdrop with field db, after the removal.
\* Every drop changes the version of T/attachments, also if its own owner is
\* absent, so a registration that asked before the removal and is still in
\* flight fails and asks again.  DROP_ABSENT_NO_VERSION writes nothing for an
\* absent owner of a catalog that stays live; ATTACH_NO_DB_CHECK does not ask;
\* ATTACH_DB_CHECK_FIRST asks before it reads the version.
\*
\* The cleanup finds the catalogs of the database in the Keeper of the database:
\* in the stubs of its tables, <<"stub", T>>, and in the records of catalogs
\* without a stub, <<"rec", T>> (a cleanup with field list; one without knows the
\* catalog anyway).  Each step on them is one multi there, which also checks the
\* last replica: "dbrec" records the catalog before a query registers the owner
\* (field rec of the registration names it), "dbcommit" commits the query (field
\* q: its registration), or it fails for any reason, "dbdetach" is DETACH TABLE
\* PERMANENTLY, "dbdrop" the commit of a DROP TABLE, after its tdrop.  Field try
\* of a request of a query names the moment in which another replica gives up
\* waiting for the query; later queries run after it.  REGISTER_NO_RECORD,
\* DETACH_NO_RECORD: no record; CLEANUP_STUBS_ONLY: the cleanup reads only the
\* stubs; ATTACH_NO_TRY_CHECK: a registration does not ask whether the query
\* was given up.
DbRemoved(c) == cl[W[c].db].ph = "done"
GivenUp(c) == "try" \in DOMAIN W[c] /\ cl[W[c].try].ph = "done"
IsDbCleanup(c) == W[c].t = "tdrop" /\ "db" \in DOMAIN W[c]
CatalogListed(T) == <<"stub", T>> \in DOMAIN zk \/ (<<"rec", T>> \in DOMAIN zk /\ "CLEANUP_STUBS_ONLY" \notin Bugs)
DbStep(c) ==
    LET T == TB(c)
        t == W[c].t
        stub == <<"stub", T>>
        rec == <<"rec", T>>
        to(new) == zk' = [n \in (DOMAIN zk \ {stub, rec}) \cup new |->
                              IF n \in DOMAIN zk THEN zk[n] ELSE [v |-> 0, d |-> "", cz |-> 0]]
        possible == /\ ~DbRemoved(c) /\ ~GivenUp(c)
                    /\ t = "dbcommit" /\ "q" \in DOMAIN W[c] => cl[W[c].q].out = "applied"
                    /\ t \in {"dbdetach", "dbdrop"} => stub \in DOMAIN zk
        finish(out) == cl' = [cl EXCEPT ![c] = Done(C0(c), out)]
    IN /\ UNCHANGED <<log, st, net, lost>>
       /\ \/ ~possible /\ finish("refused") /\ UNCHANGED zk
          \/ t = "dbcommit" /\ possible /\ finish("failed") /\ UNCHANGED zk
          \/ /\ possible
             /\ finish("applied")
             /\ CASE t = "dbrec" -> to(({stub} \cap DOMAIN zk) \cup (IF "REGISTER_NO_RECORD" \in Bugs THEN {} ELSE {rec}))
                  [] t = "dbcommit" -> to({stub})
                  [] t = "dbdetach" -> to(IF "DETACH_NO_RECORD" \in Bugs THEN {} ELSE {rec})
                  [] t = "dbdrop" -> to({rec} \cap DOMAIN zk)
AttachmentContainer(T) == <<"attachments", T>>
AttachmentNode(T, o) == <<"attachment", T, o>>
AttachmentOwners(T) == {n[3] : n \in {m \in DOMAIN zk : m[1] = "attachment" /\ m[2] = T}}
DropCheckOps(T) ==
    IF "ATTACH_NO_DROP_CHECK" \in Bugs THEN <<>>
    ELSE IF <<"dropped", T>> \in DOMAIN zk
         THEN <<Op("check", <<"dropped", T>>, zk[<<"dropped", T>>].v, "", "dropped")>>
         ELSE <<Op("chkabs", <<"dropped", T>>, -1, "", "dropped")>>
AttachmentVersionOps(T) ==
    IF "DROP_NO_ATTACH_VERSION" \in Bugs THEN <<>>
    ELSE <<Op("set", AttachmentContainer(T), zk[AttachmentContainer(T)].v, "", "attachments")>>
DropRecordOps(T, e) ==
    IF <<"dropped", T>> \notin DOMAIN zk
    THEN <<Op("create", <<"dropped", T>>, 0, [st |-> "dropped", e |-> e], "drop")>>
    ELSE <<Op("set", <<"dropped", T>>, zk[<<"dropped", T>>].v, [st |-> "dropped", e |-> e], "drop")>>
AttachOwnerOps(c) ==
    LET T == TB(c)
        C == AttachmentContainer(T)
    IN <<Op("set", C, zk[C].v, "", "attachments"),
         Op("create", AttachmentNode(T, Owner(c)), 0, "", "attachment")>> \o DropCheckOps(T)
\* C is the client with its attempt counted.
SendAttach(c, C) ==
    IF "db" \notin DOMAIN W[c]
    THEN SendNew(c, C, AttachOwnerOps(c), 1) /\ UNCHANGED <<log, st, zk, lost>>
    ELSE IF "ATTACH_DB_CHECK_FIRST" \in Bugs /\ DbRemoved(c)
    THEN SetC(c, Done(C, "refused"))
    ELSE SetC(c, [C EXCEPT !.ph = "dbcheck", !.ops = AttachOwnerOps(c)])
AttachDbCheck(c) ==
    /\ cl[c].ph = "dbcheck"
    /\ LET C == cl[c]
           T == TB(c)
           first == "ATTACH_DB_CHECK_FIRST" \in Bugs
           gone == \/ "ATTACH_NO_DB_CHECK" \notin Bugs /\ DbRemoved(c)
                   \/ "ATTACH_NO_TRY_CHECK" \notin Bugs /\ GivenUp(c)
       IN IF ~first /\ gone
          THEN SetC(c, Done(C, "refused"))
          ELSE IF first /\ DropSt(T) \in {"dropped", "purging"} THEN SetC(c, Done(C, "refused"))
          ELSE IF first /\ AttachmentContainer(T) \notin DOMAIN zk THEN SetC(c, Done(C, "noop"))
          ELSE /\ SendNew(c, C, IF first THEN AttachOwnerOps(c) ELSE C.ops, 1)
               /\ UNCHANGED <<log, st, zk, lost>>
TableAttach(c) ==
    LET T == TB(c)
        C == AttachmentContainer(T)
        own == AttachmentNode(T, Owner(c))
    IN IF C \notin DOMAIN zk
       THEN SetC(c, Done(C0(c), "noop"))
       ELSE IF "rec" \in DOMAIN W[c] /\ cl[W[c].rec].out # "applied"
            THEN SetC(c, Done(C0(c), "refused"))    \* the query failed before
       ELSE IF DropSt(T) \in {"dropped", "purging"}
            THEN SetC(c, Done(C0(c), "refused"))
            ELSE IF own \in DOMAIN zk
                 THEN SetC(c, Done(C0(c), "applied"))
                 ELSE SendAttach(c, C0(c))
\* The move of an attachment by RENAME TABLE or EXCHANGE TABLES from the
\* database Owner(c) to W[c].to: one multi that creates the destination, if it
\* is absent, before it removes the source.  MOVE_NO_ATTACH_VERSION omits the
\* version of T/attachments, MOVE_NO_DROP_CHECK the check of T/dropped, and
\* MOVE_SOURCE_FIRST removes the source in a multi of its own.  <<>>: nothing
\* to write, the outcome is MoveOut.
MoveOut(c) ==
    LET T == TB(c) IN
    IF AttachmentContainer(T) \notin DOMAIN zk THEN "noop"
    ELSE IF DropSt(T) \in {"dropped", "purging"} THEN "refused"
    ELSE IF Owner(c) \in AttachmentOwners(T) THEN "none"
    ELSE IF W[c].to \in AttachmentOwners(T) THEN "applied"
    ELSE IF "MOVE_SOURCE_FIRST" \in Bugs /\ cl[c].ph = "retry" THEN "none"
    ELSE "refused"
MoveOps(c) ==
    LET T == TB(c)
        C == AttachmentContainer(T)
        create == IF W[c].to \in AttachmentOwners(T) THEN <<>>
                  ELSE <<Op("create", AttachmentNode(T, W[c].to), 0, "", "attachment")>>
        remove == IF Owner(c) \in AttachmentOwners(T)
                  THEN <<Op("remove", AttachmentNode(T, Owner(c)), -1, "", "attachment")>> ELSE <<>>
    IN IF MoveOut(c) # "none" THEN <<>>
       ELSE (IF "MOVE_NO_ATTACH_VERSION" \in Bugs THEN <<>>
             ELSE <<Op("set", C, zk[C].v, "", "attachments")>>)
            \o (IF "MOVE_SOURCE_FIRST" \in Bugs /\ remove # <<>> THEN remove ELSE create \o remove)
            \o (IF "MOVE_NO_DROP_CHECK" \in Bugs THEN <<>> ELSE DropCheckOps(T))
TableMove(c) ==
    LET ops == MoveOps(c)
    IN IF ops = <<>> THEN SetC(c, Done(C0(c), MoveOut(c)))
       ELSE StartPlain(c, ops, 1, [x |-> 0])
TableDropOps(c) ==
    LET T == TB(c)
        n == <<"dropped", T>>
        e == W[c].e
        C == AttachmentContainer(T)
        own == AttachmentNode(T, Owner(c))
        own_exists == own \in DOMAIN zk
        another_owner_exists == \E o \in AttachmentOwners(T) : o # Owner(c)
        skip == n \in DOMAIN zk
                 /\ (zk[n].d.st = "purging"
                     \/ (zk[n].d.st = "dropped" /\ "DROP_IGNORES_ENTRY" \notin Bugs /\ zk[n].d.e >= e)
                     \/ (zk[n].d.st = "live" /\ "DROP_IGNORES_ENTRY" \notin Bugs /\ zk[n].d.e >= e))
    IN IF C \notin DOMAIN zk
       THEN DropRecordOps(T, e)
       ELSE IF another_owner_exists
            THEN IF own_exists
                 THEN AttachmentVersionOps(T) \o <<Op("remove", own, -1, "", "attachment")>>
                 ELSE IF "DROP_ABSENT_NO_VERSION" \in Bugs THEN <<>>
                 ELSE AttachmentVersionOps(T)
            ELSE IF skip
            THEN IF IsDbCleanup(c) /\ zk[n].d.st = "live"
                    /\ (own_exists \/ "DROP_ABSENT_NO_VERSION" \notin Bugs)
                 THEN AttachmentVersionOps(T)
                      \o (IF own_exists THEN <<Op("remove", own, -1, "", "attachment")>> ELSE <<>>)
                      \o <<Op("check", n, zk[n].v, "", "dropped")>>
                 ELSE <<>>
            ELSE AttachmentVersionOps(T)
                 \o (IF own_exists THEN <<Op("remove", own, -1, "", "attachment")>> ELSE <<>>)
                 \o DropRecordOps(T, e)
TableDrop(c) ==
    LET ops == TableDropOps(c)
    IN IF "list" \in DOMAIN W[c] /\ ~CatalogListed(TB(c)) THEN SetC(c, Done([C0(c) EXCEPT !.fl = {"unlisted"}], "noop"))
       ELSE IF ops = <<>> THEN SetC(c, Done([C0(c) EXCEPT !.fl = {"later"}], "noop"))
       ELSE StartPlain(c, ops, 1, [x |-> 0])
TableUndrop(c) ==
    LET T == TB(c)
        n == <<"dropped", T>>
        e == W[c].e
    IN IF n \in DOMAIN zk /\ zk[n].d.st = "dropped" /\ zk[n].d.e < e
       THEN /\ zk' = [zk EXCEPT ![n] = [@ EXCEPT !.v = @ + 1, !.d = [st |-> "live", e |-> e]]]
            /\ cl' = [cl EXCEPT ![c] = Done(C0(c), "applied")]
       ELSE /\ cl' = [cl EXCEPT ![c] = Done(C0(c), IF DropSt(T) = "purging" THEN "refused" ELSE "noop")]
            /\ UNCHANGED zk

\* Whether client c can start: its table exists (part 3: it may be created
\* or purged during the behaviour), its node's process runs, and the
\* request it must follow on its node is done (field after: a node
\* executes the entries of the database log in order).
CanStart(c) ==
    /\ cl[c].ph = "init"
    /\ W[c].t \in {"boot", "create"} \/ Live(TB(c))
    /\ "node" \in On => nd.ph = "run"
    /\ "after" \in DOMAIN W[c] => cl[W[c].after].ph = "done"
    /\ ((W[c].t = "tundrop" /\ "undropAfterRestore" \in On) => ks.ph = "restored")

Start(c) ==
    /\ CanStart(c)
    /\ LET t == W[c].t
           T == TB(c)
           S == st[T]
           a == cl[c].att + 1
           b == <<c, a>>
       IN
       CASE t = "insert" ->
              StartBlob(c, b, InsOps(T, c, a, b, W[c].parts, S.lay), 1, [parts |-> W[c].parts, lay |-> S.lay])
         [] t = "merge" -> StartMerge(c)
         [] t = "update" ->
              LET Q == {q \in W[c].Q : UpdTargets(S, q) # {}} IN
              IF Q = {} THEN SetC(c, Done(C0(c), "noop"))
              ELSE StartBlob(c, b, UpdOps(T, S, c, a, b, Q), 1, [x |-> 0])
         [] t = "dropRange" -> StartPlain(c, DropRangeOps(T, S, c, W[c].Q, W[c].tw), 1, [x |-> 0])
         [] t = "dropPart" -> \E u \in DropPartCands(S) : \E r \in Roles(c) :
                                 LET prm == [u |-> u, q |-> S.act[u].q, patch |-> S.act[u].patch,
                                             s |-> r.s, k |-> r.k]
                                 IN StartPlain(c, DropPartOps(T, S, c, u, Pre(c, prm)), Len(Pre(c, prm)) + 1, prm)
         [] t = "detach" -> \E D \in DetachCands(S, W[c].whole) :
                               IF "F3" \notin Bugs /\ ~DetachValid(S, D)
                               THEN SetC(c, Done(C0(c), "refused"))
                               ELSE StartPlain(c, DetachOps(T, S, c, D, S.pos), DetachGi,
                                               [D |-> D, q |-> S.act[CHOOSE u \in D : TRUE].q, p0 |-> S.pos])
         [] t = "dropDetached" -> \E d \in DOMAIN S.det :
                                     StartPlain(c, DropDetOps(T, c, d), 1, [d |-> d])
         [] t = "attach" -> \E d \in DOMAIN S.det :
                               IF ~AttachValid(S, d) THEN SetC(c, Done(C0(c), "refused"))
                               ELSE StartPlain(c, AttachOps(T, S, c, a, d), 1, [d |-> d])
         [] t = "mutation" -> StartPlain(c, MutOps(T, S, c, W[c].F), MutGi, [x |-> 0])
         [] t = "kill" -> \E m \in {m2 \in S.muts : ~m2.conv} :
                             StartPlain(c, KillOps(T, c, m.cid), 0, [kc |-> m.cid])
         [] t = "alter" -> StartPlain(c, AlterOps(T, S, c, W[c].kind), 1, [x |-> 0])
         \* part 3
         [] t = "worker" -> StartClaim(c)
         [] t = "boot" -> StartPlain(c, BootOps(c), 1, [x |-> 0])
         [] t = "create" -> StartPlain(c, TableCreateOps(T, c), 1, [x |-> 0])
         [] t = "rebalance" -> StartPlain(c, BmapOps(T, c, zk[<<"bmap", T>>].v, zk[<<"bmap", T>>].d), 1, [x |-> 0])
         [] t = "tattach" -> TableAttach(c)
         [] t = "tmove" -> TableMove(c)
         [] t = "tdrop" -> TableDrop(c)
         [] t = "tundrop" -> TableUndrop(c) /\ UNCHANGED <<log, st, net, lost>>
         [] t = "dbremove" -> SetC(c, Done(C0(c), "applied"))    \* in the Keeper of the database
         [] t \in {"dbrec", "dbcommit", "dbdetach", "dbdrop"} -> DbStep(c)
         [] t = "dbgiveup" -> SetC(c, Done(C0(c), "applied"))

\* Keeper processes a request; its response reaches the client only if the
\* client still waits for it (otherwise the connection was lost).  A lost
\* intent (part 2, request number 0) has no waiting client.  Part 3: a GROUP
\* that fails with ZNONODE found T/log removed by M-TABLE-PURGE; a commit of
\* the interim path, applied, records the leader term it ran in, and a
\* worker's commit the assignment it completed.
DeliverC(k) ==
    /\ LET c    == k[1]
           T    == TB(c)
           res0 == Multi(net[k], zk, log[T])
           res  == IF ~res0.ok /\ res0.lb = "group" /\ res0.err = "ZNONODE" THEN [res0 EXCEPT !.lb = "purged"] ELSE res0
           mine == cl[c].ph = "wait" /\ cl[c].rq = k[2]
           n0   == Len(log[T])
           sf   == Len(net[k]) > 0 /\ net[k][1].lb = "sfence"
           ai   == {i \in 1..Len(net[k]) : net[k][i].lb = "asg"}
       IN /\ zk' = res.zk
          /\ log' = [log EXCEPT ![T] = res.lg]
          /\ st' = IF Len(res.lg) > n0
                   THEN [st EXCEPT ![T] = ApplyGroup(st[T], n0, res.lg[n0 + 1], SubSeq(res.lg, n0 + 2, Len(res.lg)))]
                   ELSE st
          /\ hv' = IF ~res.ok THEN hv
                   ELSE LET h1 == IF sf THEN Term(hv, SR(T), net[k][1].d) ELSE hv
                        IN IF ai # {} THEN [h1 EXCEPT !.adone = @ \cup {<<T, net[k][CHOOSE i \in ai : TRUE].n[3]>>}]
                           ELSE h1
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
    /\ cl' = [cl EXCEPT ![c].ph = "resolve", ![c].unk = cl[c].unk \/ cl[c].rk \in {"commit", "claim"},
                         ![c].fl = @ \cup {"lost"}]
    /\ lost' = lost + 1
    /\ UNCHANGED <<log, st, zk, net>>

Reissue(c, C, kind, ops) ==
    /\ Send(c, C.rq + 1, ops)
    /\ cl' = [cl EXCEPT ![c] = [C EXCEPT !.ph = "wait", !.rk = kind, !.rq = C.rq + 1]]
    /\ UNCHANGED <<log, st, zk, lost>>

\* Outcome resolution (3.6), on a new session: sync, then read.  Part 3: the
\* resolution of M-CLAIM (3.7): our owner and blobset in the assignment
\* mean applied; the version unchanged means not applied, re-issue;
\* otherwise it was not applied (or applied and the assignment reassigned
\* or cancelled since), and it never will be: skip the assignment.
Resolve(c) ==
    /\ cl[c].ph \in {"resolve", "decide"}
    /\ LET C == cl[c]
           T == TB(c)
           na == <<"asg", T, C.prm.a>>
       IN
       IF C.ph = "decide" THEN SetC(c, Decide(c, C))
       ELSE IF C.rk = "claim"
            THEN IF na \in DOMAIN zk /\ zk[na].d.ow = c /\ zk[na].d.bs = C.bs
                 THEN SetC(c, [C EXCEPT !.ph = "claimed", !.rk = "none", !.unk = FALSE])
                 ELSE IF na \in DOMAIN zk /\ zk[na].v = C.prm.x THEN Reissue(c, C, "claim", C.ops)
                 ELSE SetC(c, [C EXCEPT !.ph = "init", !.rk = "none", !.unk = FALSE, !.fl = @ \cup {"claimskip"}])
       ELSE IF C.rk = "abandon"
            THEN IF <<"bs", C.bs>> \in DOMAIN zk /\ zk[<<"bs", C.bs>>].d.st = "writing"
                 THEN Reissue(c, C, "abandon", AbandonOps(C.bs))
                 ELSE SetC(c, Decide(c, C))
       ELSE IF C.gi = 0 THEN Reissue(c, C, "commit", C.ops)           \* idempotent kill
       ELSE IF OpOK(zk, log[T], C.ops[C.gi]) THEN Reissue(c, C, "commit", C.ops)   \* step 2
       ELSE SetC(c, Decide(c, C))

\* Retry on a new basis: apply the log after sync, recompute, re-validate.
Retry(c) ==
    /\ cl[c].ph = "retry"
    /\ LET C == cl[c]
           t == W[c].t
           T == TB(c)
           S == st[T]
           C1 == [C EXCEPT !.tries = C.tries + 1]
           go(ops, gi) == SendNew(c, C1, ops, gi) /\ UNCHANGED <<log, st, zk, lost>>
       IN IF C.tries >= MaxRetries /\ t \notin {"tattach", "tmove", "tdrop"} THEN SetC(c, Done(C, "notApplied"))
          ELSE CASE t = "dropRange" -> go(DropRangeOps(T, S, c, W[c].Q, W[c].tw), 1)
                 [] t = "mutation"  -> go(MutOps(T, S, c, W[c].F), MutGi)
                 [] t = "alter"     -> go(AlterOps(T, S, c, W[c].kind), 1)
                 [] t = "dropPart"  ->
                      IF C.prm.u \in DOMAIN S.act THEN go(DropPartOps(T, S, c, C.prm.u, Pre(c, C.prm)),
                                                          Len(Pre(c, C.prm)) + 1)
                      ELSE SetC(c, Done(C, "notApplied"))
                 [] t = "detach" ->
                      LET D == DetachAgain(S, C, W[c].whole) IN
                      IF D = {} \/ ~(D \subseteq DOMAIN S.act) THEN SetC(c, Done(C, "notApplied"))
                      ELSE IF "F3" \notin Bugs /\ ~DetachValid(S, D)
                      THEN SetC(c, Done(C, "refused"))
                      ELSE go(DetachOps(T, S, c, D, C.prm.p0), DetachGi)
                 [] t = "attach" ->
                      IF C.prm.d \notin DOMAIN S.det THEN SetC(c, Done(C, "notApplied"))
                      ELSE IF ~AttachValid(S, C.prm.d) THEN SetC(c, Done(C, "refused"))
                      ELSE /\ SendNew(c, [C1 EXCEPT !.att = C.att + 1],
                                      AttachOps(T, S, c, C.att + 1, C.prm.d), 1)
                           /\ UNCHANGED <<log, st, zk, lost>>
                 [] t = "tattach" ->
                      IF AttachmentContainer(T) \notin DOMAIN zk THEN SetC(c, Done(C0(c), "noop"))
                      ELSE IF DropSt(T) \in {"dropped", "purging"} /\ "ATTACH_NO_DROP_CHECK" \notin Bugs THEN SetC(c, Done(C0(c), "refused"))
                      ELSE SendAttach(c, C1)
                 [] t = "tmove" -> IF MoveOps(c) = <<>> THEN SetC(c, Done([C0(c) EXCEPT !.fl = {"reread"}], MoveOut(c)))
                                   ELSE go(MoveOps(c), 1)
                 [] t = "tdrop" -> IF TableDropOps(c) = <<>> THEN SetC(c, Done(C0(c), "noop")) ELSE go(TableDropOps(c), 1)
                 [] t = "update" ->
                      LET a2 == C.att + 1
                          b2 == <<c, a2>>
                          Q  == {q \in W[c].Q : UpdTargets(S, q) # {}}
                      IN IF Q = {} THEN SetC(c, Done(C, "noop"))
                         ELSE /\ zk' = Intent(zk, b2)
                              /\ SendNew(c, [C1 EXCEPT !.att = a2, !.bs = b2],
                                         UpdOps(T, S, c, a2, b2, Q), 1)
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
    /\ LET T    == TB(c)
           \* "rec": the deduplication nodes name the blobsets of the
           \* duplicates.  One that is still committed needs its record
           \* before this client reports the duplicate, because its own
           \* committer may never have written it (mutant DEDUP_NO_RECORD).
           \* The parts of a deleting or removed one were consumed before the
           \* current or an earlier GC round began.
           dups == IF ~RecOn THEN {}
                   ELSE {n \in DOMAIN zk : n[1] = "dh" /\ n[2] = T
                                           /\ \E i \in 1..Len(cl[c].prm.parts) : /\ cl[c].prm.parts[i].q = n[3]
                                                                               /\ n[4] \in cl[c].prm.parts[i].subs}
           C    == IF dups = {} THEN cl[c]
                   ELSE [cl[c] EXCEPT !.rb = @ \cup (IF "DEDUP_NO_RECORD" \in Bugs THEN {}
                                                    ELSE {b \in {zk[n].d.b : n \in dups} : BsSt(b) = "committed"}),
                                      !.dr = @ \cup {<<n[4], zk[n].d.b[1]>> : n \in dups}]
           EX   == {<<n[3], n[4]>> : n \in {m \in DOMAIN zk : m[1] = "dh" /\ m[2] = T}}
           rest == FilterParts(C.prm.parts, EX)
           a2   == C.att + 1
           prm2 == [parts |-> rest, lay |-> C.prm.lay]
       IN IF rest = <<>> THEN SetC(c, [C EXCEPT !.ph = "abandon", !.nxt = "dedup"])
          ELSE IF "F2" \in Bugs
          THEN LET b2 == <<c, a2>>
                   ops == InsOps(T, c, a2, b2, rest, C.prm.lay)
               IN /\ zk' = Intent(zk, b2)
                  /\ Send(c, C.rq + 1, ops)
                  /\ cl' = [cl EXCEPT ![c] = [C EXCEPT !.ph = "wait", !.rk = "commit",
                                                !.rq = C.rq + 1, !.att = a2, !.bs = b2, !.ops = ops,
                                                !.gi = 1, !.unk = FALSE, !.prm = prm2]]
                  /\ UNCHANGED <<log, st, lost>>
          ELSE LET ops == InsOps(T, c, a2, C.bs, rest, C.prm.lay)
               IN /\ Send(c, C.rq + 1, ops)
                  /\ cl' = [cl EXCEPT ![c] = [C EXCEPT !.ph = "wait", !.rk = "commit",
                                                !.rq = C.rq + 1, !.att = a2, !.ops = ops,
                                                !.gi = 1, !.prm = prm2]]
                  /\ UNCHANGED <<log, st, zk, lost>>

\* M-DEDUP-CLEAR (11.6) after a range drop or the detach of a whole
\* partition.  A range drop removes the hashes created before its header.  A
\* detach removes those created up to the first basis of the command (P5.3):
\* an insert between the basis and the header stays active, so its hash stays.
\* The batches are removals without checks; modelled as one step.
DedupClear(c) ==
    /\ cl[c].ph = "clear"
    /\ LET T  == TB(c)
           sd == (CHOOSE i \in 1..Len(log[T]) : log[T][i].kind = "H" /\ log[T][i].cid = c) - 1
           bound == IF W[c].t = "detach" /\ "DETACH_CLEARS_TO_HEADER" \notin Bugs THEN cl[c].prm.p0 + 1 ELSE sd
           Qd == IF W[c].t = "dropRange"
                 THEN (IF W[c].tw THEN Partitions ELSE W[c].Q)
                 ELSE {cl[c].prm.q}
           gone == {n \in DOMAIN zk : n[1] = "dh" /\ n[2] = T /\ n[3] \in Qd
                                     /\ (zk[n].cz < bound \/ "DEDUP_CLEAR_ALL" \in Bugs)}
       IN zk' = [n \in DOMAIN zk \ gone |-> zk[n]]
    /\ cl' = [cl EXCEPT ![c].ph = "done"]
    /\ UNCHANGED <<log, st, net, lost>>

\* The commit record (8.11): putIfAbsent commits/<b> for every blobset
\* of the acknowledgement, after the commit is known to have applied and
\* before the acknowledgement.
RecWrite(c) ==
    /\ cl[c].ph = "record"
    /\ ms' = [ms EXCEPT !.rec = @ \cup cl[c].rb]
    /\ cl' = [cl EXCEPT ![c].ph = IF "RECORD_NO_CONFIRM" \in Bugs THEN "done" ELSE "confirm"]
    /\ UNCHANGED <<log, st, zk, net, lost, gc, rd, op, objs, del, ldel, dead, sc, ks, hv, nd>>

\* The confirmation (8.11): sync, then read the blobsets.  The commit is known
\* to have applied, so any state but committed or deleting means that
\* Keeper was restored in between, or that the blobset was removed: GC may
\* have looked for the record before it was there, and the client reports an
\* unknown outcome.  The implementation leaves the read out when less than
\* a second passed since before the commit, in which Keeper cannot have been
\* restored.  Mutant CONFIRM_ACCEPTS_MISSING: a blobset without a node is
\* taken for one that was merged and collected.
RecConfirm(c) ==
    /\ cl[c].ph = "confirm"
    /\ LET ok == {"committed", "deleting"} \cup (IF "CONFIRM_ACCEPTS_MISSING" \in Bugs THEN {"none"} ELSE {})
       IN cl' = [cl EXCEPT ![c].ph = "done",
                           ![c].out = IF \A b \in cl[c].rb : BsSt(b) \in ok THEN @ ELSE "unknown"]
    /\ UNCHANGED <<log, st, zk, net, lost, gc, rd, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

-----------------------------------------------------------------------------
(***************************************************************************)
(* GC (protocol specification 8, 9.6, 9.7, 10, part 3: 8.5, 11.1, 11.4,    *)
(* 11.6).  gc[g] is the GC state of the GC-eligible process g; its leader  *)
(* election is in sc[g] (below).  Fields:                                  *)
(*   pos    pos[t]: GC's applied position of table t (it applies the log   *)
(*          to its tip when it lists for M-HORIZON-ADVANCE and when it     *)
(*          publishes a snapshot)                                          *)
(*   H      H[t]: the horizon GC acts on: the last value it set or read    *)
(*   x      x[t]: the pass over table t: the version of T/readers that GC  *)
(*          read or wrote (8.5), NoPass before it read it in this round    *)
(*   hu     hu[t]: mutant COLLECT_CHECKS_HORIZON: gc_horizon's version     *)
(*   hz     hz[t]: M-HORIZON-ADVANCE in progress: [ph, H, u, M]            *)
(*   tr     tr[t]: M-TRUNCATE in progress: [ph, w, S, T]                   *)
(*   col    parts collected (M-GC-COLLECT-PART)                            *)
(*   orph   the orphan scan: [ph, L listed, C candidates, n scans so far]  *)
(*   viol   failures that the protocol excludes (LOGICAL_ERROR: GC stops)  *)
(*   fl     history for the reachability witnesses                         *)
(*   wg, rd, nr  part 3 ("rounds"): w_gen of the current round, whether a  *)
(*          round runs, rounds started                                     *)
(*   pg     pg[t]: part 3, the version of T/dropped read by M-TABLE-PURGE  *)
(*   pm     pm[t]: the purge decision of this round: PM0 before step 1,    *)
(*          then the version and data identifying the T/dropped write      *)
(*   pl     pl[t]: part 3, step 3 of M-TABLE-PURGE: <<>> before GC listed  *)
(*          the operations of the table, then <<the operations listed>>    *)
(* A write whose reads after sync are exact, because only GC changes what  *)
(* it reads (M-GC-COLLECT-PART, M-GC-DELETE, M-GC-ABANDON,                 *)
(* M-GC-REMOVE-BLOBSET, ...), is one step together with its reads.  The    *)
(* writes that race with registrations, M-HORIZON-ADVANCE and M-TRUNCATE,  *)
(* read and list in one step and write in a later one; the orphan scan     *)
(* lists, checks, and re-checks in three, and M-TABLE-PURGE reads T/dropped*)
(* before its versioned write.  Every GC write includes GC-FENCE (I-GC).   *)
(* GC's candidates are a superset of those of the protocol (any blobset of *)
(* a collected part or a released record, at any time): the writes are     *)
(* safe whenever they are issued.                                          *)
(***************************************************************************)
GCOn == "gc" \in On
Elect == "elect" \in On      \* part 3: GC leader elections (GC-FENCE with the candidate)
Rounds == "rounds" \in On    \* part 3: GC rounds with M-GC-GENERATION and the regression checks
NoPass == -1
PM0 == [v |-> -1, d |-> ""]
HZ0 == [ph |-> "idle", H |-> 0, u |-> 0, M |-> 0]
TR0 == [ph |-> "idle", w |-> 0, S |-> 0, T |-> 0]
\* With "gcMem": what GC's own applier of a table holds, across its rounds: the
\* log that it applied and the parts removed in it.  Otherwise the model
\* takes both from the current log.
AP0 == [log |-> <<>>, rem |-> EmptyFcn]
\* Bound: M-GC-PASS per round with "hzSteps", where a round can list again
\* without writing anything else.
MaxPasses == 2
GcMem == "gcMem" \in On
OR0(n) == [ph |-> "idle", L |-> {}, C |-> {}, n |-> n]
GC0 == [pos |-> [t \in Tables |-> 0], H |-> [t \in Tables |-> 0], x |-> [t \in Tables |-> IF Rounds THEN NoPass ELSE 0],
        hu |-> [t \in Tables |-> 0],
        hz |-> [t \in Tables |-> HZ0],
        tr |-> [t \in Tables |-> TR0], col |-> {}, orph |-> OR0(0), viol |-> {}, fl |-> {},
        wg |-> 0, rd |-> "idle", nr |-> 0, pg |-> [t \in Tables |-> -1], pl |-> [t \in Tables |-> <<>>],
        pm |-> [t \in Tables |-> PM0],
        bp |-> [t \in Tables |-> 0], ck |-> {}, np |-> 0,
        ap |-> [t \in Tables |-> AP0], vf |-> [t \in Tables |-> FALSE]]
GCRun(g) == GCOn /\ gc[g].viol = {} /\ (Elect => sc[g].ld) /\ (Rounds => gc[g].rd = "round")
Viol(g, why) == [gc EXCEPT ![g].viol = @ \cup {why}]
LR == log[RT]       \* the log passed to multis that append to no log (it only stamps czxid)
TblOK(t) == <<"gch", t>> \in DOMAIN zk /\ HasLog(t) /\ ~Purging(t)

\* GC-FENCE (3.4): the leader's own candidate (part 3, "elect"), the
\* generation written by the round's M-GC-GENERATION (part 2: the initial
\* version; mutant GC_FENCE_NO_GENERATION: none), and the absence of the
\* latch (mutant FENCE_IGNORES_LATCH: not checked).  The check of the
\* candidate is also the first operation of M-GC-GENERATION and
\* M-GC-LATCH; mutants GC_FENCE_BY_OWNER (any candidate of the process,
\* found by its process ID, as a late create of a closed session leaves
\* one, K11) and GC_FENCE_NO_CANDIDATE (none) change it in all of them.
CandCheck(x, lb) ==
    IF "GC_FENCE_BY_OWNER" \in Bugs THEN << Op("chkown", <<"gc", x>>, -1, "", lb) >>
    ELSE IF "GC_FENCE_NO_CANDIDATE" \in Bugs THEN <<>>
    ELSE << Op("check", <<"cand", "gc", sc[x].k>>, -1, "", lb) >>
GCFence(g) ==
    (IF Elect THEN CandCheck(g, "gcfence") ELSE <<>>)
    \o (IF "GC_FENCE_NO_GENERATION" \in Bugs THEN <<>> ELSE << Op("check", <<"gen">>, gc[g].wg, "", "gcfence") >>)
    \o (IF "FENCE_IGNORES_LATCH" \in Bugs THEN <<>> ELSE << Op("chkabs", <<"latch">>, -1, "", "gcfence") >>)
\* PASS-CHECK(T) and PASS-MOVE(T) (3.4): the data version of T/readers, which
\* only GC moves.  A round reads it before anything else of the table; each
\* write that acts on what the round remembers of the table checks it, and
\* M-GC-PASS, M-HORIZON-ADVANCE and M-TRUNCATE move it.  So after a restore of
\* Keeper to a point before the last move, every such write fails, like a
\* failed GC-FENCE, and the round ends.
PassCheck(g, t) == << Op("check", <<"rdrs", t>>, gc[g].x[t], "", "gcfence") >>
PassMove(g, t) == << OpKeep("set", <<"rdrs", t>>, gc[g].x[t], "gcfence") >>

\* What this round decided about a table purge, retained across KRestore.
\* PURGE-CHECK is CheckStat T/dropped {version, mzxid, mtime} in the
\* implementation. The model abstracts the modification identity by the
\* version and data: every lifecycle transition changes the data. In
\* particular UNDROP after a restore can restore the version but not the
\* identity. Mutants omit the check or retain only its version.
PurgeActive(g, t) == gc[g].pm[t].v # -1
PurgeCheck(g, t) ==
    IF "PURGE_NO_DROP_CHECK" \in Bugs THEN <<>>
    ELSE IF "PURGE_CHECKS_VERSION_ONLY" \in Bugs
         THEN << Op("check", <<"dropped", t>>, gc[g].pm[t].v, "", "gcfence") >>
         ELSE << Op("chkid", <<"dropped", t>>, gc[g].pm[t].v, gc[g].pm[t].d, "gcfence") >>
PurgeCheckIf(g, t) == IF PurgeActive(g, t) THEN PurgeCheck(g, t) ELSE <<>>
FenceFail(res) == ~res.ok /\ res.lb = "gcfence"
\* A failed GC-FENCE ends the round: the process lost its leadership, a newer
\* round bumped the generation, the latch is set, or Keeper was restored.
Fenced(g) == [gc EXCEPT ![g] = [@ EXCEPT !.rd = "idle", !.x = [t \in Tables |-> NoPass], !.hz = [t \in Tables |-> HZ0], !.tr = [t \in Tables |-> TR0],
                                         !.np = 0, !.vf = [t \in Tables |-> FALSE], !.pg = [t \in Tables |-> -1],
                                         !.pl = [t \in Tables |-> <<>>], !.pm = [t \in Tables |-> PM0],
                                         !.orph = OR0(@.n), !.ck = {}, !.fl = @ \cup {"fenced"}]]
\* A successful fenced write records the leader term it ran in (InvLeaderTerms).
TermGC(g) == IF Elect THEN [Term(hv, "gc", sc[g].k) EXCEPT !.gcw = @ \cup {g}] ELSE hv

\* The pins of M-HORIZON-ADVANCE (10.5): every reader of the table, and every
\* pinning operation of the table that is not abandoned.
HzPins(z, t) ==
    (IF "HORIZON_IGNORES_READERS" \in Bugs \/ t # RT THEN {} ELSE {z[n].d.pin : n \in ReaderNodes(z)})
    \cup (IF "HORIZON_IGNORES_OPS" \in Bugs THEN {} ELSE {z[n].d.pin : n \in PinOps(z, t)})

\* The start of a pass over a table (8.5): the version of T/readers and, after
\* it, gc_horizon.  A round acts on any value that gc_horizon holds (I-H1).
\* Without "rounds" a pass goes on until a write fails.
GCPassStart(g, t) ==
    /\ GCRun(g) /\ TblOK(t) /\ gc[g].x[t] = NoPass
    /\ gc' = [gc EXCEPT ![g].x[t] = zk[<<"rdrs", t>>].v, ![g].H[t] = zk[<<"gch", t>>].d.pos,
                        ![g].pos[t] = IF GcMem THEN @ ELSE Max({@, zk[<<"gch", t>>].d.pos}),
                        ![g].hu[t] = IF "COLLECT_CHECKS_HORIZON" \in Bugs THEN zk[<<"gch", t>>].v ELSE @]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* GC applies the log up to its tip on top of what it applied before ("gcMem";
\* otherwise a part of M-GC-PASS).
GCApply(g, t) ==
    /\ GcMem /\ GCRun(g) /\ TblOK(t) /\ gc[g].x[t] # NoPass /\ ~gc[g].vf[t] /\ gc[g].hz[t].ph = "idle"
    /\ LET n   == Len(gc[g].ap[t].log)
           new == {u \in DOMAIN st[t].rem : st[t].rem[u].r >= n}
       IN /\ Len(log[t]) > n
          /\ gc' = [gc EXCEPT ![g].ap[t] = [log |-> @.log \o SubSeq(log[t], n + 1, Len(log[t])),
                                            rem |-> [u \in new |-> st[t].rem[u]] @@ @.rem],
                              ![g].pos[t] = Tip(t)]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>
\* After M-GC-PASS GC reads the last log entry that it applied, with the
\* readers: it must be the same node (czxid and ctime, which identify the log
\* up to it).  Otherwise the log was lost and Keeper's new one has reached
\* the position: GC stops (M-GC-LATCH) and forgets what it applied.  Mutant
\* PASS_NO_LOG_CHECK: not read.
AppliedLost(g, t) ==
    /\ GcMem /\ "PASS_NO_LOG_CHECK" \notin Bugs
    /\ LET a == gc[g].ap[t].log IN Len(log[t]) < Len(a) \/ SubSeq(log[t], 1, Len(a)) # a
Forgot(g, t) == [Fenced(g) EXCEPT ![g].ap[t] = AP0, ![g].pos[t] = 0, ![g].fl = @ \cup {"applost"}]
GCTip(g, t) == IF GcMem THEN gc[g].pos[t] ELSE Tip(t)

\* M-GC-PASS (10.5), before the readers and the operations are listed:
\* GC-FENCE, PASS-MOVE, check gc_horizon v<u>.  GC applied the log before.  It
\* binds u to the pass: after a restore to a point before it the pass is
\* another one, and after a restore to a later point the version is at least
\* u, so a registration in the restored Keeper moves it above u.  Without it
\* (mutant HORIZON_NO_PASS) registrations after the restore can bring the
\* version back to u.
\* The list follows in the same step, except with "hzSteps" (a restore, a
\* registration, or a new pin between the two).
GCHzPass(g, t) ==
    /\ GCRun(g) /\ TblOK(t) /\ gc[g].x[t] # NoPass /\ gc[g].hz[t].ph = "idle"
    /\ "hzSteps" \in On => gc[g].np < MaxPasses
    /\ LET H   == zk[<<"gch", t>>].d.pos
           u   == zk[<<"gch", t>>].v
           A   == GCTip(g, t)
           M   == Min(HzPins(zk, t) \cup {A})
           res == Multi(GCFence(g) \o (IF "HORIZON_NO_PASS" \in Bugs THEN PassCheck(g, t) ELSE PassMove(g, t))
                                   \o << Op("check", <<"gch", t>>, u, "", "horizon") >>, zk, log[t])
           gc2 == [gc EXCEPT ![g].pos[t] = A, ![g].H[t] = H, ![g].x[t] = res.zk[<<"rdrs", t>>].v,
                             ![g].np = IF "hzSteps" \in On THEN @ + 1 ELSE @,
                             ![g].hz[t] = [ph |-> "pass", H |-> H, u |-> u, M |-> 0]]
           first == GcMem /\ ~gc[g].vf[t]      \* the pass that finds whether GC applied this log
       IN /\ A > H \/ (first /\ A = H)
          /\ "hzSteps" \notin On => M # H \/ first
          /\ IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv>>
             ELSE /\ zk' = res.zk
                  /\ hv' = TermGC(g)
                  /\ gc' = IF "hzSteps" \in On THEN gc2
                           ELSE IF AppliedLost(g, t) THEN Forgot(g, t)
                           ELSE IF M < H THEN [gc2 EXCEPT ![g].viol = @ \cup {"M < H"}]
                           ELSE [gc2 EXCEPT ![g].vf[t] = GcMem,
                                            ![g].hz[t] = IF M = H THEN HZ0 ELSE [@ EXCEPT !.ph = "listed", !.M = M]]
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, nd>>

\* M-HORIZON-ADVANCE, the reads ("hzSteps"): GC lists readers and operations,
\* and computes M, which includes its own applied position.  M < H is a
\* violation; nothing is written unless M > H.
GCHzList(g, t) ==
    /\ GCRun(g) /\ TblOK(t) /\ gc[g].hz[t].ph = "pass"
    /\ LET H == gc[g].hz[t].H
           M == Min(HzPins(zk, t) \cup {gc[g].pos[t]})
       IN gc' = IF AppliedLost(g, t) THEN Forgot(g, t)
                ELSE IF M < H THEN Viol(g, "M < H")
                ELSE [gc EXCEPT ![g].vf[t] = GcMem,
                                ![g].hz[t] = IF M > H THEN [@ EXCEPT !.ph = "listed", !.M = M] ELSE HZ0]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* M-HORIZON-ADVANCE, the write: GC-FENCE, PASS-MOVE (mutant
\* HORIZON_KEEPS_PASS: only the check), set gc_horizon v<u> {M}.  Only
\* after it succeeded does GC collect below M.  ZBADVERSION: a registration
\* or a pin in between; GC lists again.
GCHzWrite(g, t) ==
    /\ GCRun(g) /\ gc[g].hz[t].ph = "listed"
    /\ LET u   == IF "HORIZON_ANY_VERSION" \in Bugs THEN -1 ELSE gc[g].hz[t].u
           res == Multi(GCFence(g) \o (IF "HORIZON_KEEPS_PASS" \in Bugs THEN PassCheck(g, t) ELSE PassMove(g, t))
                                   \o << Op("set", <<"gch", t>>, u, [pos |-> gc[g].hz[t].M], "horizon") >>, zk, log[t])
       IN IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv>>
          ELSE /\ zk' = res.zk
               /\ gc' = [gc EXCEPT ![g].hz[t] = HZ0, ![g].H[t] = IF res.ok THEN gc[g].hz[t].M ELSE @,
                                   ![g].hu[t] = IF "COLLECT_CHECKS_HORIZON" \in Bugs THEN res.zk[<<"gch", t>>].v ELSE @,
                                   ![g].x[t] = res.zk[<<"rdrs", t>>].v,
                                   ![g].fl = @ \cup (IF res.ok THEN {} ELSE {"hzfail"})]
               /\ hv' = IF res.ok THEN TermGC(g) ELSE hv
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, nd>>

\* Step 1 (8.6): parts removed from the catalog whose removal position GC
\* knows and is at or before the horizon it acts on (I-H2).  Part 3,
\* M-TABLE-PURGE step 4: every part of the final state of a table whose log
\* the purge removed, without the horizon condition.
\* With "gcMem" the removals are those that GC applied, after the pass found
\* them to be of this log.
Removed(g, t) == IF GcMem THEN gc[g].ap[t].rem ELSE st[t].rem
Collectable(g, t, u) ==
    /\ u \in DOMAIN Removed(g, t) /\ u \notin gc[g].col /\ gc[g].x[t] # NoPass /\ (GcMem => gc[g].vf[t])
    /\ LET r == Removed(g, t)[u].r
       IN /\ r <= gc[g].pos[t]
          /\ r <= gc[g].H[t] \/ "COLLECT_IGNORES_HORIZON" \in Bugs
          \* "rec": only parts removed before the round's M-GC-GENERATION (8.6), so
          \* that a restore to a point before the removal is before the last bump of
          \* the generation and the regression check finds it.
          /\ RecOn /\ "COLLECT_SAME_ROUND" \notin Bugs => r <= gc[g].bp[t]
PurgeParts(g, t) == IF PurgeActive(g, t) /\ ~HasLog(t) THEN DOMAIN st[t].act \cup DOMAIN st[t].det \cup DOMAIN st[t].rem ELSE {}
\* Step 4 of M-TABLE-PURGE follows step 3: GC listed the operations of the
\* table (PurgeOpsList) and each of them is abandoned or gone.
PurgeOpsDone(g, t) ==
    /\ gc[g].pl[t] # <<>>
    /\ \A o \in gc[g].pl[t][1] : IF OpRec(o) \in DOMAIN zk THEN zk[OpRec(o)].d.st = "abandoned" ELSE TRUE
RecBssT(t, u) == IF u \in DOMAIN st[t].act THEN st[t].act[u].bss
                 ELSE IF u \in DOMAIN st[t].det THEN st[t].det[u].bss
                 ELSE IF u \in DOMAIN st[t].rem THEN st[t].rem[u].bss ELSE {}

\* M-GC-COLLECT-PART: GC-FENCE, PASS-CHECK, or PURGE-CHECK in M-TABLE-PURGE,
\* which has no horizon condition. Remove the record v0 if it still exists (a
\* part covered by a range drop; in M-TABLE-PURGE v0 or v1), remove the
\* references that exist. Mutant COLLECT_NO_PASS_CHECK: a round that goes on
\* in a restored Keeper collects by the horizon that it remembers. Mutant
\* COLLECT_CHECKS_HORIZON: the version of gc_horizon instead, which
\* registrations move too.
GCCollect(g, t, u) ==
    /\ GCRun(g) /\ (Collectable(g, t, u) \/ (u \in PurgeParts(g, t) /\ u \notin gc[g].col /\ PurgeOpsDone(g, t)))
    /\ LET rec  == <<"part", u>>
           refs == {b \in RecBssT(t, u) : <<"ref", b, u>> \in DOMAIN zk}
           purging == u \in PurgeParts(g, t)
           ops  == GCFence(g)
                   \o (IF purging THEN PurgeCheck(g, t)
                       ELSE IF "COLLECT_NO_PASS_CHECK" \in Bugs THEN <<>>
                       ELSE IF "COLLECT_CHECKS_HORIZON" \in Bugs THEN << Op("check", <<"gch", t>>, gc[g].hu[t], "", "gcfence") >>
                       ELSE PassCheck(g, t))
                   \o (IF rec \in DOMAIN zk THEN << Op("remove", rec, IF purging THEN zk[rec].v ELSE 0, "", "record") >>
                       ELSE <<>>)
                   \o MapCat(SeqOf(refs), LAMBDA b : << Op("remove", <<"ref", b, u>>, -1, "", "ref") >>)
           res  == Multi(ops, zk, log[t])
       IN IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv>>
          ELSE /\ zk' = res.zk
               /\ gc' = IF res.ok THEN [gc EXCEPT ![g].col = @ \cup {u}] ELSE Viol(g, "collect")
               /\ hv' = IF res.ok THEN TermGC(g) ELSE hv
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, nd>>

\* Candidates of step 2 (8.7, 8.10): blobsets of collected parts and of
\* released records (the parts that any GC process collected).
Col == UNION {gc[g].col : g \in GCs}
DelCands == UNION {UNION {RecBssT(t, u) : t \in Tables} : u \in Col} \cup UNION {zk[n].d.bss : n \in RelNodes}
PurgeBlobTables(g, b) == {t \in Tables : PurgeActive(g, t) /\ \E u \in gc[g].col : b \in RecBssT(t, u)}
PurgeBlobCheck(g, b) ==
    LET T == PurgeBlobTables(g, b)
    IN IF T = {} THEN <<>> ELSE PurgeCheck(g, CHOOSE t \in T : TRUE)

\* M-GC-DELETE: GC-FENCE, PURGE-CHECK when this candidate belongs to a table
\* purge, set v1 deleting, a plain remove of refs (mutant
\* GC_DELETE_TRY_REMOVE: TRY_REMOVE, K8).  ZNOTEMPTY: still referenced,
\* nothing changes (the step is not taken).
GCDelete(g, b) ==
    /\ GCRun(g) /\ b \in DelCands /\ BsSt(b) = "committed"
    /\ LET rm  == IF "GC_DELETE_TRY_REMOVE" \in Bugs THEN "tryrm" ELSE "remove"
           res == Multi(GCFence(g) \o PurgeBlobCheck(g, b) \o << Op("set", <<"bs", b>>, 1, [st |-> "deleting"], "state"),
                                         Op(rm, <<"refs", b>>, -1, "", "refs") >>, zk, LR)
       IN /\ res.ok \/ res.err # "ZNOTEMPTY"
          /\ IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv>>
             ELSE /\ zk' = res.zk
                  /\ gc' = IF res.ok THEN gc ELSE Viol(g, "delete")
                  /\ hv' = IF res.ok THEN TermGC(g) ELSE hv
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, nd>>

\* The tombstone of a blobset (8.7): GC writes it to the meta store before
\* M-GC-REMOVE-BLOBSET, which is the only write that removes a blobset
\* node, so the absence of a node that GC removed has a durable proof that
\* a restore of Keeper does not undo.  Only the orphan scan reads it.
\* Mutant TOMBSTONE_AFTER_REMOVE: GC writes it after the removal and can
\* stop in between.
\* The commit record of the blobset goes with its objects (8.11).
TombWrite(b) ==
    LET m == IF RecOn THEN [ms EXCEPT !.rec = @ \ {b}] ELSE ms IN
    IF "orphan" \notin On THEN ms' = m
    ELSE \/ ms' = [m EXCEPT !.tomb = @ \cup {b}]
         \/ "TOMBSTONE_AFTER_REMOVE" \in Bugs /\ ms' = m

\* The objects of a deleting or abandoned blobset (those listed in its
\* journal, and any that a zombie wrote before) are deleted, then
\* M-GC-REMOVE-BLOBSET (8.7, 8.8): GC-FENCE, PURGE-CHECK for a purge candidate,
\* remove the node v2 or v1, and for an abandoned one its attempt entry.  The objects go before the
\* fenced write, so a failed fence does not undo their deletion.
GCDestroy(g, b) ==
    /\ GCRun(g) /\ BsSt(b) \in {"deleting", "abandoned"}
    /\ RecOn /\ BsSt(b) = "abandoned" /\ "RECORD_NOT_CHECKED" \notin Bugs => b \in gc[g].ck
    /\ LET ab  == BsSt(b) = "abandoned"
           res == Multi(GCFence(g) \o PurgeBlobCheck(g, b) \o << Op("remove", <<"bs", b>>, IF ab THEN 1 ELSE 2, "", "blobset") >>
                                   \o (IF ab THEN << Op("remove", <<"att", b>>, -1, "", "attempt") >> ELSE <<>>),
                        zk, LR)
       IN IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv>>
          ELSE /\ zk' = res.zk
               /\ gc' = IF res.ok THEN gc ELSE Viol(g, "remove blobset")
               /\ hv' = IF res.ok THEN TermGC(g) ELSE hv
    /\ objs' = objs \ {b}
    /\ del' = del \cup {b}
    /\ TombWrite(b)
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, ldel, dead, sc, ks, nd>>

\* M-GC-ABANDON (8.8): GC-FENCE, set v0 abandoned, remove refs, for an
\* attempt whose owner GC declares dead.  Owner liveness is hygiene (8.4):
\* with the adversary "zombie", GC declares any owner dead at any time, and
\* the owner goes on (this covers every verdict of the node registry, part
\* 3).  GC listed the attempt entries earlier, so any blobset can be a
\* candidate: the write fails on the version of operation 1 once the owner
\* committed or abandoned it, and GC drops the candidate (mutant
\* ABANDON_ANY_VERSION: any version).  Any other failure is a violation: a
\* writing blobset has no references (R3).
GCAbandon(g, b) ==
    /\ GCRun(g) /\ "zombie" \in On
    /\ LET v   == IF "ABANDON_ANY_VERSION" \in Bugs THEN -1 ELSE 0
           res == Multi(GCFence(g) \o << Op("set", <<"bs", b>>, v, [st |-> "abandoned"], "guard"),
                                         Op("remove", <<"refs", b>>, -1, "", "refs") >>, zk, LR)
       IN /\ res.ok \/ res.lb # "guard"
          /\ IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv>>
             ELSE /\ zk' = res.zk
                  /\ gc' = IF res.ok THEN [gc EXCEPT ![g].fl = @ \cup {"abandon"}] ELSE Viol(g, "abandon")
                  /\ hv' = IF res.ok THEN TermGC(g) ELSE hv
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, nd>>

\* M-GC-LATCH (8.5).
CandOps(g) == IF Elect THEN CandCheck(g, "lead") ELSE <<>>
LatchOps(g, why) == CandOps(g) \o << Op("create", <<"latch">>, 0, [why |-> why], "latch") >>

\* Before GC deletes the first object of an abandoned blobset, it looks for
\* the commit record (8.8; mutant RECORD_NOT_CHECKED: it does not).  An
\* abandoned blobset never committed, unless Keeper was restored to a point
\* before its commit: with a record, M-GC-LATCH, and nothing is deleted.  The
\* check and the deletion are two steps.
GCRecordCheck(g, b) ==
    /\ RecOn /\ GCRun(g) /\ BsSt(b) = "abandoned" /\ b \notin gc[g].ck
    /\ LET rl == Multi(LatchOps(g, "lost commit"), zk, LR)
       IN IF b \in ms.rec
          THEN /\ zk' = rl.zk
               /\ gc' = [Fenced(g) EXCEPT ![g].fl = gc[g].fl \cup {"latched", "lostcommit"}]
               /\ hv' = IF rl.ok THEN TermGC(g) ELSE hv
          ELSE /\ gc' = [gc EXCEPT ![g].ck = @ \cup {b}]
               /\ UNCHANGED <<zk, hv>>
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, nd>>

\* The orphan scan (8.9): list objects, sync, and look for the blobset node
\* of each.  An object whose blobset has no node is an orphan only if the
\* blobset has a tombstone: GC itself ended it.  Without one, Keeper forgot
\* a blobset that GC never removed (Keeper was restored or replaced):
\* M-GC-LATCH, and nothing is deleted.  The orphans are deleted after
\* orphan_grace, GC-FENCE, and check-absent per candidate.  Every blobset
\* node has objects (written after M-INTENT), and zombies add more (objs;
\* part 3: also the objects of the blobsets that a Keeper restore lost).
\* Mutant ORPHAN_NO_TOMBSTONE: every object without a node is an orphan.
\* Mutant ORPHAN_CHECK_BEFORE_LIST: the existence check is not ordered
\* after the listing, as if the nodes were read before the objects were
\* listed.
Listed == NodeBs \cup objs \cup ms.rec

GCOrphanList(g) ==
    /\ GCRun(g) /\ "orphan" \in On /\ gc[g].orph.ph = "idle" /\ gc[g].orph.n < Lim.scan
    /\ gc' = [gc EXCEPT ![g].orph = [OR0(gc[g].orph.n + 1) EXCEPT !.ph = "listed",
                                        !.L = IF "ORPHAN_CHECK_BEFORE_LIST" \in Bugs THEN NodeBs ELSE Listed]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

GCOrphanCheck(g) ==
    /\ GCRun(g) /\ gc[g].orph.ph = "listed"
    /\ LET C == IF "ORPHAN_CHECK_BEFORE_LIST" \in Bugs THEN Listed \ gc[g].orph.L ELSE gc[g].orph.L \ NodeBs
           lostC == IF "ORPHAN_NO_TOMBSTONE" \in Bugs THEN {} ELSE C \ ms.tomb
           rl == Multi(LatchOps(g, "lost blobset"), zk, LR)
       IN IF lostC # {}
          THEN /\ zk' = rl.zk
               /\ gc' = [gc EXCEPT ![g].orph = OR0(gc[g].orph.n), ![g].fl = @ \cup {"latched", "lostbs"}]
               /\ hv' = IF rl.ok THEN TermGC(g) ELSE hv
          ELSE /\ gc' = [gc EXCEPT ![g].orph = IF C = {} THEN OR0(gc[g].orph.n)
                                               ELSE [OR0(gc[g].orph.n) EXCEPT !.ph = "cands", !.C = C]]
               /\ UNCHANGED <<zk, hv>>
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, nd>>

\* M-GC-ORPHAN-RECHECK; ZNODEEXISTS is a violation (and M-GC-LATCH).
GCOrphanDelete(g, b) ==
    /\ GCRun(g) /\ gc[g].orph.ph = "cands" /\ b \in gc[g].orph.C
    /\ LET res  == Multi(GCFence(g) \o << Op("chkabs", <<"bs", b>>, -1, "", "absent") >>, zk, LR)
           rest == gc[g].orph.C \ {b}
       IN IF res.ok
          THEN /\ objs' = objs \ {b}
               /\ del' = del \cup {b}
               /\ gc' = [gc EXCEPT ![g].orph = IF rest = {} THEN OR0(gc[g].orph.n) ELSE [@ EXCEPT !.C = rest],
                                   ![g].fl = @ \cup {"orphan"} \cup (IF ks.ph = "restored" THEN {"orphanrst"} ELSE {})]
               /\ ms' = [ms EXCEPT !.rec = @ \ {b}]
               /\ hv' = TermGC(g)
          ELSE /\ gc' = IF FenceFail(res) THEN Fenced(g) ELSE Viol(g, "orphan")
               /\ UNCHANGED <<objs, del, ms, hv>>
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, ldel, dead, sc, ks, nd>>

\* M-SNAPSHOT-PUBLISH (10.1): GC applies the log to its tip, writes and
\* validates the snapshot objects (always loadable in the model), then
\* GC-FENCE, PASS-CHECK, set snapshot v<w> {position, truncated_below unchanged}.  The
\* read of w and the write are one step: a registration in between would
\* only make the write fail and be retried.  Part 3: the snapshot object
\* is in the meta store before the set (ms.snap, read by the regression
\* check of 8.5), even if the set fails.
GCSnapshot(g, t) ==
    /\ GCRun(g) /\ "snap" \in On /\ TblOK(t) /\ gc[g].x[t] # NoPass /\ Tip(t) > zk[<<"snap", t>>].d.S
    /\ LET sn  == zk[<<"snap", t>>]
           res == Multi(GCFence(g) \o PassCheck(g, t)
                                   \o << Op("set", <<"snap", t>>, sn.v, [S |-> Tip(t), T |-> sn.d.T], "snapshot") >>,
                        zk, log[t])
       IN IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv>>
          ELSE /\ zk' = res.zk
               /\ gc' = IF res.ok THEN [gc EXCEPT ![g].pos[t] = Tip(t)] ELSE Viol(g, "snapshot")
               /\ hv' = IF res.ok THEN TermGC(g) ELSE hv
    /\ ms' = IF Rounds THEN [ms EXCEPT !.snap[t] = Max({@, Tip(t)})] ELSE ms
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ks, nd>>

\* M-TRUNCATE (10.2), the reads: snapshot (S, T, version w), sync, list
\* readers and operations; T' = min(S, applied of every reader, pinned of
\* every pinning operation that is not abandoned; mutant
\* TRUNC_IGNORES_SNAPSHOT: the tip instead of S).  With "truncFree" in On
\* the operations do not hold the log back: the variant that answers the
\* open item of protocol specification 14.
TrBound(z, t, sn) ==
    Min({IF "TRUNC_IGNORES_SNAPSHOT" \in Bugs THEN Tip(t) ELSE sn.d.S}
        \cup (IF "TRUNC_IGNORES_READERS" \in Bugs \/ t # RT THEN {} ELSE {z[n].d.app : n \in ReaderNodes(z)})
        \cup (IF "truncFree" \in On THEN {} ELSE {z[n].d.pin : n \in PinOps(z, t)}))

\* Before the list, M-GC-PASS: GC-FENCE, PASS-MOVE, check snapshot v<w>, as
\* for the horizon (mutant TRUNC_NO_PASS: only the check).  The list follows
\* in the same step, except with "hzSteps".
GCTruncPass(g, t) ==
    /\ GCRun(g) /\ "trunc" \in On /\ TblOK(t) /\ gc[g].x[t] # NoPass /\ gc[g].tr[t].ph = "idle"
    /\ "hzSteps" \in On => gc[g].np < MaxPasses
    /\ LET sn  == zk[<<"snap", t>>]
           Tn  == TrBound(zk, t, sn)
           res == Multi(GCFence(g) \o (IF "TRUNC_NO_PASS" \in Bugs THEN PassCheck(g, t) ELSE PassMove(g, t))
                                   \o << Op("check", <<"snap", t>>, sn.v, "", "truncate") >>, zk, log[t])
       IN /\ sn.d.S > sn.d.T
          /\ "hzSteps" \notin On => Tn > sn.d.T
          /\ IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv>>
             ELSE /\ zk' = res.zk
                  /\ hv' = TermGC(g)
                  /\ gc' = [gc EXCEPT ![g].x[t] = res.zk[<<"rdrs", t>>].v,
                                      ![g].np = IF "hzSteps" \in On THEN @ + 1 ELSE @,
                                      ![g].tr[t] = [ph |-> IF "hzSteps" \in On THEN "pass" ELSE "listed", w |-> sn.v,
                                                    S |-> sn.d.S, T |-> IF "hzSteps" \in On THEN sn.d.T ELSE Tn]]
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, nd>>

GCTruncList(g, t) ==
    /\ GCRun(g) /\ TblOK(t) /\ gc[g].tr[t].ph = "pass"
    /\ LET tr == gc[g].tr[t]
           Tn == TrBound(zk, t, [d |-> [S |-> tr.S]])
       IN gc' = [gc EXCEPT ![g].tr[t] = IF Tn > tr.T THEN [@ EXCEPT !.ph = "listed", !.T = Tn] ELSE TR0]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* M-TRUNCATE, the write: GC-FENCE, PASS-MOVE (mutant TRUNC_KEEPS_PASS: only
\* the check), set snapshot v<w> {S, truncated_below T'}.
\* ZBADVERSION: a registration, a pin, or a publication in between.
GCTruncWrite(g, t) ==
    /\ GCRun(g) /\ gc[g].tr[t].ph = "listed"
    /\ LET w   == IF "TRUNC_ANY_VERSION" \in Bugs THEN -1 ELSE gc[g].tr[t].w
           res == Multi(GCFence(g) \o (IF "TRUNC_KEEPS_PASS" \in Bugs THEN PassCheck(g, t) ELSE PassMove(g, t))
                                   \o << Op("set", <<"snap", t>>, w, [S |-> gc[g].tr[t].S, T |-> gc[g].tr[t].T],
                                            "truncate") >>, zk, log[t])
       IN IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv>>
          ELSE /\ zk' = res.zk
               /\ gc' = [gc EXCEPT ![g].tr[t] = IF res.ok THEN [@ EXCEPT !.ph = "delete"] ELSE TR0,
                                   ![g].x[t] = res.zk[<<"rdrs", t>>].v,
                                   ![g].fl = @ \cup (IF res.ok THEN {} ELSE {"trfail"})]
               /\ hv' = IF res.ok THEN TermGC(g) ELSE hv
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, nd>>

\* M-LOG-DELETE (10.2): GC-FENCE, PASS-CHECK (mutant LOG_DELETE_NO_PASS_CHECK:
\* none), remove the entries below T' (one batch).
GCLogDelete(g, t) ==
    /\ GCRun(g) /\ gc[g].tr[t].ph = "delete"
    /\ IF Multi(GCFence(g) \o (IF "LOG_DELETE_NO_PASS_CHECK" \in Bugs THEN <<>> ELSE PassCheck(g, t)), zk, log[t]).ok
       THEN /\ ldel' = [ldel EXCEPT ![t] = Max({@, gc[g].tr[t].T})]
            /\ gc' = [gc EXCEPT ![g].tr[t] = TR0]
            /\ hv' = TermGC(g)
       ELSE /\ gc' = Fenced(g)
            /\ UNCHANGED <<ldel, hv>>
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, objs, del, dead, sc, ms, ks, nd>>

\* The table of an operation's record: a pinning operation and its in-place
\* restore are in the source table, a copy record (part 3) in the target.
RecT(o, fam) == IF fam = "cop" THEN TgtT(o) ELSE SrcT(o)

\* M-GC-OP-ABANDON (9.6): GC-FENCE, set v<w> abandoned, for a running or
\* committed operation (fam "op"), restore record (fam "rop"), or copy
\* record (fam "cop", part 3) whose owner GC declares dead (adversary
\* "opZombie": at any time, while the owner goes on; part 3: every operation
\* of a table that M-TABLE-PURGE purges, step 3).  abAt and rabAt record
\* the length of the log when a running operation or restore was abandoned,
\* for InvOps.
GCOpAbandon(g, o, fam) ==
    /\ GCRun(g) /\ ("opZombie" \in On \/ PurgeActive(g, RecT(o, fam)))
    /\ <<fam, o>> \in DOMAIN zk /\ zk[<<fam, o>>].d.st \in {"running", "committed"}
    /\ LET n   == <<fam, o>>
           T   == RecT(o, fam)
           res == Multi(GCFence(g) \o PurgeCheckIf(g, T) \o << Op("set", n, zk[n].v, [zk[n].d EXCEPT !.st = "abandoned"], "op") >>, zk, log[T])
       IN IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv, op>>
          ELSE /\ zk' = res.zk
               /\ op' = IF ~res.ok \/ zk[n].d.st # "running" THEN op
                        ELSE IF fam = "rop" THEN [op EXCEPT ![o].rabAt = Len(log[T])]
                        ELSE IF fam = "op" /\ OW[o].t = "copy" THEN op   \* the copy record guards its commit
                        ELSE [op EXCEPT ![o].abAt = Len(log[TgtT(o)])]
               /\ gc' = IF res.ok THEN [gc EXCEPT ![g].fl = @ \cup {"opabandon"}] ELSE Viol(g, "opabandon")
               /\ hv' = IF res.ok THEN TermGC(g) ELSE hv
    /\ UNCHANGED <<log, st, net, cl, lost, rd, objs, del, ldel, dead, sc, ms, ks, nd>>

\* M-GC-OP-CLEANUP (9.6), per batch: GC-FENCE, check the abandoned record
\* v<w_a>, remove the op references that exist, the batch, and create a
\* released record for the references removed; finally GC-FENCE, remove
\* batches, remove the record v<w_a>.  A restore or copy record has no
\* batches.
OpBatchNodes(o) == {n \in DOMAIN zk : n[1] = "opbk" /\ n[2] = o}
GCOpCleanup(g, o, fam) ==
    /\ GCRun(g)
    /\ <<fam, o>> \in DOMAIN zk /\ zk[<<fam, o>>].d.st = "abandoned"
    /\ LET n  == <<fam, o>>
           wa == zk[n].v
           T  == RecT(o, fam)
           fin(res) == IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv>>
                       ELSE /\ zk' = res.zk
                            /\ hv' = IF res.ok THEN TermGC(g) ELSE hv
                            /\ gc' = IF ~res.ok THEN Viol(g, "opcleanup") ELSE gc
       IN IF fam = "op" /\ OpBatchNodes(o) # {}
          THEN \E bn \in OpBatchNodes(o) :
                  LET B   == {b \in zk[bn].d.bss : <<"ref", b, OpRef(o)>> \in DOMAIN zk}
                      ops == GCFence(g) \o PurgeCheckIf(g, T) \o << Op("check", n, wa, "", "op") >>
                             \o MapCat(SeqOf(B), LAMBDA b : << Op("remove", <<"ref", b, OpRef(o)>>, -1, "", "ref") >>)
                             \o << Op("remove", bn, -1, "", "batch") >>
                             \o (IF B = {} THEN <<>>
                                 ELSE << Op("create", <<"rel", <<"op", o, bn[3]>>>>, 0, [bss |-> B], "rel") >>)
                      res == Multi(ops, zk, log[T])
                  IN IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv>>
                     ELSE /\ zk' = res.zk
                          /\ hv' = IF res.ok THEN TermGC(g) ELSE hv
                          /\ gc' = IF ~res.ok THEN Viol(g, "opcleanup")
                                   ELSE [gc EXCEPT ![g].fl = @ \cup (IF B = {} THEN {} ELSE {"opcleanup"})]
          ELSE fin(Multi(GCFence(g) \o PurgeCheckIf(g, T)
                         \o (IF fam = "op" THEN << Op("remove", <<"opb", o>>, -1, "", "batches") >> ELSE <<>>)
                         \o << Op("remove", n, wa, "", "op") >>, zk, log[T]))
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, nd>>

\* M-GC-RELEASED (8.7): GC-FENCE, remove the released record, once each of
\* its blobsets is still referenced or deleted completely.
GCReleased(g, n) ==
    /\ GCRun(g) /\ n \in RelNodes
    /\ \A b \in zk[n].d.bss : BsSt(b) = "none" \/ (BsSt(b) = "committed" /\ HasChildren(zk, <<"refs", b>>))
    /\ LET res == Multi(GCFence(g) \o << Op("remove", n, -1, "", "rel") >>, zk, LR)
       IN IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv>>
          ELSE /\ zk' = res.zk
               /\ gc' = IF res.ok THEN [gc EXCEPT ![g].fl = @ \cup {"released"}] ELSE Viol(g, "released")
               /\ hv' = IF res.ok THEN TermGC(g) ELSE hv
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, nd>>

\* M-BACKUP-DELETE by GC (9.6): GC-FENCE, set v<y> deleting, for the backup
\* of an abandoned (or already removed) operation that is still writing.
GCBackupDelete(g, o) ==
    /\ GCRun(g)
    /\ <<"bk", o>> \in DOMAIN zk /\ zk[<<"bk", o>>].d.st = "writing"
    /\ ~(OpRec(o) \in DOMAIN zk /\ zk[OpRec(o)].d.st # "abandoned")
    /\ LET n   == <<"bk", o>>
           res == Multi(GCFence(g) \o PurgeCheckIf(g, SrcT(o)) \o << Op("set", n, zk[n].v, [st |-> "deleting", by |-> "gc"], "backup") >>, zk, LR)
       IN IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv>>
          ELSE /\ zk' = res.zk
               /\ gc' = IF res.ok THEN gc ELSE Viol(g, "backup delete")
               /\ hv' = IF res.ok THEN TermGC(g) ELSE hv
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, nd>>

-----------------------------------------------------------------------------
(***************************************************************************)
(* Part 3: GC rounds (8.5).  Before any write that can lead to a deletion, *)
(* the regression checks after sync: R/cluster_id against gc_state of the *)
(* meta store, R/gc_generation not below the meta store's, and the        *)
(* latest snapshot position in the meta store not above the last entry of *)
(* the log of every table that is not purging (mutants                     *)
(* REGRESSION_NO_GEN_CHECK, REGRESSION_NO_SNAP_CHECK: not checked).  A     *)
(* failed check: M-GC-LATCH.  Otherwise M-GC-GENERATION, then              *)
(* raiseMonotonic(gc_state, g + 1), M-GC-LATCH if the meta store already   *)
(* holds a higher value, and M-GC-CLOCK.  The first round creates          *)
(* gc_state from Keeper's values.  The reads, the multis, and the meta     *)
(* store write are one step: a write in between only makes a versioned    *)
(* multi fail.                                                             *)
(***************************************************************************)

GCRoundStart(g) ==
    /\ Rounds /\ GCOn /\ gc[g].viol = {} /\ (Elect => sc[g].ld) /\ gc[g].rd = "idle" /\ gc[g].nr < Lim.gr
    /\ LET cidOK  == ms.cid = "" \/ zk[<<"cid">>].d.id = ms.cid
           genOK  == "REGRESSION_NO_GEN_CHECK" \in Bugs \/ zk[<<"gen">>].d.g >= ms.gen
           snapOK == "REGRESSION_NO_SNAP_CHECK" \in Bugs
                     \/ \A t \in Tables : HasLog(t) /\ ~Purging(t) =>
                            ms.snap[t] <= Tip(t) /\ Len(gc[g].ap[t].log) <= Len(log[t])
           gv     == zk[<<"gen">>].d.g
           r1     == Multi(CandOps(g) \o << Op("chkabs", <<"latch">>, -1, "", "latch"),
                                            Op("set", <<"gen">>, zk[<<"gen">>].v, [g |-> gv + 1], "gen") >>, zk, LR)
           wg     == zk[<<"gen">>].v + 1
           clk    == Multi(<< Op("check", <<"gen">>, wg, "", "gcfence"),
                              Op("set", <<"clock">>, -1, [leader |-> g], "clock") >>, r1.zk, LR)
           rl     == Multi(LatchOps(g, "regression"), zk, LR)
       IN IF ~(cidOK /\ genOK /\ snapOK)
          THEN /\ zk' = rl.zk
               /\ gc' = [gc EXCEPT ![g].nr = @ + 1, ![g].fl = @ \cup {"latched"}]
               /\ hv' = IF rl.ok THEN TermGC(g) ELSE hv
               /\ UNCHANGED ms
          ELSE IF ~r1.ok
          THEN /\ gc' = [gc EXCEPT ![g].nr = @ + 1, ![g].fl = @ \cup {"genfail"}]
               /\ UNCHANGED <<zk, ms, hv>>
          ELSE IF ms.gen > gv + 1
          THEN /\ zk' = Multi(LatchOps(g, "generation"), r1.zk, LR).zk
               /\ gc' = [gc EXCEPT ![g].nr = @ + 1, ![g].fl = @ \cup {"latched"}]
               /\ hv' = TermGC(g)
               /\ UNCHANGED ms
          ELSE /\ zk' = clk.zk
               /\ ms' = [ms EXCEPT !.gen = gv + 1, !.cid = IF @ = "" THEN zk[<<"cid">>].d.id ELSE @]
               /\ gc' = [gc EXCEPT ![g].nr = @ + 1, ![g].rd = "round", ![g].wg = wg,
                                   ![g].bp = IF RecOn THEN [t \in Tables |-> Tip(t)] ELSE @]
               /\ hv' = TermGC(g)
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ks, nd>>

GCRoundEnd(g) ==
    /\ Rounds /\ gc[g].rd = "round"
    /\ gc' = [gc EXCEPT ![g] = [@ EXCEPT !.rd = "idle", !.x = [t \in Tables |-> NoPass], !.hz = [t \in Tables |-> HZ0], !.tr = [t \in Tables |-> TR0],
                                         !.np = 0, !.vf = [t \in Tables |-> FALSE], !.pg = [t \in Tables |-> -1],
                                         !.pl = [t \in Tables |-> <<>>], !.pm = [t \in Tables |-> PM0],
                                         !.orph = OR0(@.n), !.ck = {}]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* M-NODE-REMOVE (11.1) by GC after a long absence (any time here, as owner
\* liveness), with GC-FENCE, only with no attempts left: remove the
\* attempts container, remove the node record v<v>.  ZNOTEMPTY: attempts
\* are left, nothing changes.  Mutant NODE_REMOVE_RECURSIVE: the attempt
\* entries are removed with the container.
GCNodeRemove(g) ==
    /\ GCRun(g) /\ "node" \in On /\ <<"node">> \in DOMAIN zk
    /\ LET atts == {n \in DOMAIN zk : n[1] = "att"}
           ops  == GCFence(g)
                   \o (IF "NODE_REMOVE_RECURSIVE" \in Bugs
                       THEN MapCat(SeqOf(atts), LAMBDA n : << Op("remove", n, -1, "", "attempts") >>) ELSE <<>>)
                   \o << Op("remove", <<"attc">>, -1, "", "attempts"),
                         Op("remove", <<"node">>, zk[<<"node">>].v, "", "node") >>
           res  == Multi(ops, zk, LR)
       IN /\ res.ok \/ res.err # "ZNOTEMPTY"
          /\ IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv>>
             ELSE /\ zk' = res.zk
                  /\ gc' = IF res.ok THEN [gc EXCEPT ![g].fl = @ \cup {"noderm"}] ELSE Viol(g, "node remove")
                  /\ hv' = IF res.ok THEN TermGC(g) ELSE hv
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, nd>>

\* M-DEDUP-CLEANUP (11.6), per batch: GC-FENCE, remove hashes outside the
\* deduplication window; for an empty partition GC-FENCE, remove
\* T/dedup/<q> (ZNOTEMPTY: a new hash appeared, the node stays).  The
\* window and the age are not modelled: any hash may go at any time (a
\* superset of the protocol's removals).  hv.dc records each removal and
\* the length of the table's log then, for the restated InvDedup.
GCDedupCleanup(g, n) ==
    /\ GCRun(g) /\ "dclean" \in On /\ n \in DOMAIN zk /\ n[1] \in {"dh", "dq"}
    /\ LET res == Multi(GCFence(g) \o << Op("remove", n, -1, "", "dedup") >>, zk, log[n[2]])
       IN /\ res.ok \/ res.err # "ZNOTEMPTY"
          /\ IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv>>
             ELSE /\ zk' = res.zk
                  /\ gc' = IF res.ok THEN [gc EXCEPT ![g].fl = @ \cup {"dclean"}] ELSE Viol(g, "dedup cleanup")
                  /\ hv' = IF res.ok /\ n[1] = "dh"
                           THEN [TermGC(g) EXCEPT !.dc = @ \cup {<<n[2], n[3], n[4], Len(log[n[2]])>>}]
                           ELSE IF res.ok THEN TermGC(g) ELSE hv
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, nd>>

\* M-TABLE-PURGE (11.4) by GC, once T/dropped is dropped (its age in Keeper
\* time is not modelled).  Step 1, the point of no return: read T/dropped
\* (version x), then GC-FENCE, set v<x> {purging, entry} (mutant
\* PURGE_ANY_VERSION: any version).  ZBADVERSION: an UNDROP (or a later
\* DROP) in between; read again.  hv.lbad records a purge of a table that
\* a later UNDROP entry had made live (InvLifecycle).
PurgeRead(g, t) ==
    /\ GCRun(g) /\ "purge" \in On /\ DropSt(t) = "dropped" /\ gc[g].pg[t] = -1 /\ ~PurgeActive(g, t)
    /\ gc' = [gc EXCEPT ![g].pg[t] = zk[<<"dropped", t>>].v]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>
PurgePoint(g, t) ==
    /\ GCRun(g) /\ gc[g].pg[t] # -1 /\ ~PurgeActive(g, t) /\ <<"dropped", t>> \in DOMAIN zk
    /\ LET n   == <<"dropped", t>>
           x   == IF "PURGE_ANY_VERSION" \in Bugs THEN -1 ELSE gc[g].pg[t]
           res == Multi(GCFence(g) \o << Op("set", n, x, [st |-> "purging", e |-> zk[n].d.e], "purge") >>, zk, log[t])
           ud  == {c \in Clients : W[c].t = "tundrop" /\ TB(c) = t /\ cl[c].out = "applied" /\ W[c].e > zk[n].d.e}
       IN IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv>>
          ELSE /\ zk' = res.zk
               /\ gc' = [gc EXCEPT ![g].pg[t] = -1,
                                   ![g].pm[t] = IF res.ok THEN [v |-> res.zk[n].v, d |-> res.zk[n].d] ELSE @]
               /\ hv' = IF ~res.ok THEN hv
                        ELSE [TermGC(g) EXCEPT !.lbad = @ \cup (IF ud = {} /\ zk[n].d.st = "dropped" THEN {} ELSE {t})]
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, nd>>

\* A new round resumes a purge that an earlier round started.
PurgeResume(g, t) ==
    /\ GCRun(g) /\ "purge" \in On /\ DropSt(t) = "purging" /\ ~PurgeActive(g, t)
    /\ gc' = [gc EXCEPT ![g].pm[t] = [v |-> zk[<<"dropped", t>>].v, d |-> zk[<<"dropped", t>>].d]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* Step 2: GC applies the log to its tip, publishes a snapshot at the tip,
\* removes the entries and T/log, with GC-FENCE and PURGE-CHECK (one step: a commit after
\* the read would make the removal fail with ZNOTEMPTY, and GC repeat it).
\* Once T/log is gone every commit fails (ZNONODE on its GROUP).
PurgeLog(g, t) ==
    /\ GCRun(g) /\ PurgeActive(g, t) /\ HasLog(t)
    /\ LET sn  == zk[<<"snap", t>>]
           res == Multi(GCFence(g) \o PurgeCheck(g, t)
                                   \o << Op("set", <<"snap", t>>, sn.v, [S |-> Tip(t), T |-> sn.d.T], "snapshot"),
                                         Op("remove", <<"logn", t>>, -1, "", "log") >>, zk, log[t])
       IN IF FenceFail(res) THEN /\ gc' = Fenced(g) /\ UNCHANGED <<zk, hv, ldel, ms>>
          ELSE /\ res.ok
               /\ zk' = res.zk
               /\ ldel' = [ldel EXCEPT ![t] = Len(log[t])]
               /\ gc' = [gc EXCEPT ![g].pos[t] = Tip(t)]
               /\ hv' = TermGC(g)
               /\ ms' = IF Rounds THEN [ms EXCEPT !.snap[t] = Max({@, Tip(t)})] ELSE ms
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, dead, sc, ks, nd>>

\* Step 3 lists the operations of the table once its log is gone (a list
\* made later misses nothing, because every M-OP-PIN checks T_s/log);
\* GCOpAbandon and GCOpCleanup above abandon and clean them up.
PurgeOpsList(g, t) ==
    /\ GCRun(g) /\ PurgeActive(g, t) /\ ~HasLog(t) /\ gc[g].pl[t] = <<>>
    /\ gc' = [gc EXCEPT ![g].pl[t] = << {o \in Ops : OpRec(o) \in DOMAIN zk /\ SrcT(o) = t} >>]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* Steps 3-6: once no part record and no operation record of the table is
\* left (steps 3-5 are GCOpAbandon, GCOpCleanup, GCCollect, GCDelete above),
\* remove the rest of the subtree (the queue, deduplication nodes, fences,
\* T/dropped, ...) and finally T, with GC-FENCE and PURGE-CHECK (one step; a lagging node's
\* write in between fails on a removed node).
TableNode(n, t) == n[1] \in {"meta", "lay", "mf", "tf", "logn", "fen", "pfen", "dq", "dh", "gch", "rdrs", "snap", "aq", "asg",
                             "bmap", "dropped", "attachments", "attachment", "T"} /\ n[2] = t
PurgeRest(g, t) ==
    /\ GCRun(g) /\ PurgeActive(g, t) /\ ~HasLog(t)
    /\ ~\E u \in PurgeParts(g, t) : <<"part", u>> \in DOMAIN zk
    /\ ~\E o \in Ops : \/ <<"op", o>> \in DOMAIN zk /\ SrcT(o) = t
                       \/ <<"rop", o>> \in DOMAIN zk /\ SrcT(o) = t
                       \/ <<"cop", o>> \in DOMAIN zk /\ TgtT(o) = t
    /\ Multi(GCFence(g) \o PurgeCheck(g, t), zk, LR).ok
    /\ zk' = [n \in {m \in DOMAIN zk : ~TableNode(m, t) /\ ~(m[1] = "cand" /\ m[2] = SR(t))
                                       /\ m # <<"lead", SR(t)>>} |-> zk[n]]
    /\ gc' = [gc EXCEPT ![g].pm[t] = PM0, ![g].pl[t] = <<>>]
    /\ hv' = [TermGC(g) EXCEPT !.purged = @ \cup {t}]
    /\ UNCHANGED <<log, st, net, cl, lost, rd, op, objs, del, ldel, dead, sc, ms, ks, nd>>

GCNext(g) ==
    \/ GCOrphanList(g) \/ GCOrphanCheck(g) \/ GCRoundStart(g) \/ GCRoundEnd(g) \/ GCNodeRemove(g)
    \/ \E t \in Tables :
          \/ GCPassStart(g, t) \/ GCHzPass(g, t) \/ GCHzList(g, t) \/ GCHzWrite(g, t) \/ GCSnapshot(g, t)
          \/ GCTruncPass(g, t) \/ GCTruncList(g, t) \/ GCTruncWrite(g, t)
          \/ GCLogDelete(g, t) \/ PurgeRead(g, t) \/ PurgePoint(g, t) \/ PurgeResume(g, t) \/ PurgeLog(g, t) \/ PurgeOpsList(g, t)
          \/ PurgeRest(g, t)
          \/ GCApply(g, t)
          \/ \E u \in DOMAIN Removed(g, t) \cup PurgeParts(g, t) : GCCollect(g, t, u)
    \/ \E b \in NodeBs : GCDelete(g, b) \/ GCDestroy(g, b) \/ GCAbandon(g, b) \/ GCRecordCheck(g, b)
    \/ \E b \in gc[g].orph.C : GCOrphanDelete(g, b)
    \/ \E o \in Ops : \/ GCOpAbandon(g, o, "op") \/ GCOpAbandon(g, o, "rop") \/ GCOpAbandon(g, o, "cop")
                      \/ GCOpCleanup(g, o, "op") \/ GCOpCleanup(g, o, "rop") \/ GCOpCleanup(g, o, "cop")
                      \/ GCBackupDelete(g, o)
    \/ \E n \in RelNodes : GCReleased(g, n)
    \/ \E n \in DOMAIN zk : GCDedupCleanup(g, n)

-----------------------------------------------------------------------------
(***************************************************************************)
(* Part 3: leader elections (11.2) of the GC-eligible processes (role      *)
(* R/leaders/gc, with "elect") and of the scheduler-eligible processes of  *)
(* table RT (role T/leaders/scheduler).  Fields of sc[x]:                  *)
(*   ses  the process's current Keeper session                             *)
(*   k    the sequence number of its candidate (-1: none), the one whose   *)
(*        check its fence includes                                         *)
(*   ld   it saw its candidate lowest: it acts as the leader               *)
(*   wc   the number of the awaited candidate create (0: none); nc creates *)
(*        sent so far; fd: a create's response was lost, the process will *)
(*        list the candidates (3.7)                                        *)
(*   nl   session losses so far                                            *)
(*   pl   P2.9 ("plan"): the plan of the scheduler's round ("rnd") and of  *)
(*        an OPTIMIZE ("opt"), see PlanList                                *)
(* A session is closed by the server (LExpire), which removes its          *)
(* candidate, and observed by the process (LDrop, LNotice), in either      *)
(* order: between the two the process is a zombie leader (adversary 14).   *)
(* A candidate create goes through net and can be applied after its       *)
(* session was closed: the node then belongs to the closed session and is  *)
(* removed when it is closed again (ReExpireCand, K11 as P0.6 established).*)
(***************************************************************************)
PL0 == [k |-> -1, v |-> -1, pos |-> -1, used |-> EmptyFcn]
SC0 == [ses |-> 1, k |-> -1, ld |-> FALSE, wc |-> 0, nc |-> 0, fd |-> FALSE, nl |-> 0, pl |-> [p \in {"rnd", "opt"} |-> PL0]]
Role(x) == IF x \in GCs THEN "gc" ELSE SR(RT)
LeadOn(x) == IF x \in GCs THEN Elect ELSE TRUE
LAlive(x) == <<x, sc[x].ses>> \notin dead
CandNodes(r) == {n \in DOMAIN zk : n[1] = "cand" /\ n[2] = r}
AllCands == {n \in DOMAIN zk : n[1] = "cand"}
\* What a GC process forgets when its round ends with its session.
GCReset(x) == IF x \in GCs
              THEN [gc EXCEPT ![x] = [@ EXCEPT !.rd = "idle", !.hz = [t \in Tables |-> HZ0],
                                               !.tr = [t \in Tables |-> TR0], !.orph = OR0(@.n)]]
              ELSE gc

\* M-LEADER-CANDIDATE: create-eph-seq candidate- {node, incarnation, process}.
LCand(x) ==
    /\ LeadOn(x) /\ LAlive(x) /\ sc[x].k = -1 /\ sc[x].wc = 0 /\ ~sc[x].fd /\ sc[x].nc < Lim.cand
    /\ net' = net @@ (<<x, sc[x].nc + 1>> :> << Op("cseqc", <<"lead", Role(x)>>, -1, [p |-> x, ses |-> sc[x].ses], "cand") >>)
    /\ sc' = [sc EXCEPT ![x].nc = @ + 1, ![x].wc = sc[x].nc + 1]
    /\ UNCHANGED <<log, st, zk, cl, lost, gc, rd, op, objs, del, ldel, dead, ms, ks, hv, nd>>

\* Keeper applies a candidate create (K11: also after its session was closed).
LDeliver(k) ==
    LET x    == k[1]
        n    == <<"lead", Role(x)>>
        res  == Multi(net[k], zk, LR)
        mine == sc[x].wc = k[2] /\ LAlive(x) /\ net[k][1].d.ses = sc[x].ses
    IN /\ zk' = res.zk
       /\ net' = Restrict(net, DOMAIN net \ {k})
       /\ sc' = IF ~mine THEN sc
                ELSE IF res.ok THEN [sc EXCEPT ![x].k = zk[n].d.ctr, ![x].wc = 0]
                ELSE [sc EXCEPT ![x].wc = 0]
       /\ UNCHANGED <<log, st, cl, lost, gc, rd, op, objs, del, ldel, dead, ms, ks, hv, nd>>

\* The response of a candidate create is lost (the connection, not the
\* session): the create may still apply later (K12).
LCandLoss(x) ==
    /\ lost < MaxLost /\ sc[x].wc # 0 /\ <<x, sc[x].wc>> \in DOMAIN net
    /\ sc' = [sc EXCEPT ![x].wc = 0, ![x].fd = TRUE]
    /\ lost' = lost + 1
    /\ UNCHANGED <<log, st, zk, net, cl, gc, rd, op, objs, del, ldel, dead, ms, ks, hv, nd>>

\* Its resolution (3.7): in the same session, list the candidates and find
\* ours by node, incarnation, and process ID (which also finds one that a
\* late create of an earlier, closed session of the process made); keep the
\* lowest, remove extra ones.  None: create again.
LCandFind(x) ==
    /\ sc[x].fd /\ LAlive(x)
    /\ LET mine == {n \in CandNodes(Role(x)) : zk[n].d.p = x}
           m    == IF mine = {} THEN <<>> ELSE CHOOSE n \in mine : \A n2 \in mine : n[3] <= n2[3]
       IN IF mine = {}
          THEN /\ sc' = [sc EXCEPT ![x].fd = FALSE]
               /\ UNCHANGED zk
          ELSE /\ zk' = [n \in DOMAIN zk \ (mine \ {m}) |-> zk[n]]
               /\ sc' = [sc EXCEPT ![x].fd = FALSE, ![x].k = m[3]]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, op, objs, del, ldel, dead, ms, ks, hv, nd>>

\* The process saw its candidate lowest (a watch on its predecessor fired).
LElect(x) ==
    /\ LeadOn(x) /\ LAlive(x) /\ ~sc[x].ld /\ sc[x].k # -1
    /\ <<"cand", Role(x), sc[x].k>> \in DOMAIN zk
    /\ \A m \in CandNodes(Role(x)) : m[3] >= sc[x].k
    /\ sc' = [sc EXCEPT ![x].ld = TRUE]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, rd, op, objs, del, ldel, dead, ms, ks, hv, nd>>

\* Adversary "leadLoss": the process observes the loss of its session; it
\* stops acting as leader and starts a new session.
LDrop(x) ==
    /\ LeadOn(x) /\ "leadLoss" \in On /\ sc[x].nl < Lim.lses /\ LAlive(x)
    /\ sc' = [sc EXCEPT ![x] = [SC0 EXCEPT !.ses = sc[x].ses + 1, !.nc = sc[x].nc, !.nl = sc[x].nl + 1]]
    /\ gc' = GCReset(x)
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, objs, del, ldel, dead, ms, ks, hv, nd>>

\* The process finds that the server closed its session.
LNotice(x) ==
    /\ ~LAlive(x)
    /\ sc' = [sc EXCEPT ![x] = [SC0 EXCEPT !.ses = sc[x].ses + 1, !.nc = sc[x].nc, !.nl = sc[x].nl]]
    /\ gc' = GCReset(x)
    /\ UNCHANGED <<log, st, zk, net, cl, lost, rd, op, objs, del, ldel, dead, ms, ks, hv, nd>>

\* The server closes a session of the process and removes its candidates:
\* an old one that the process dropped, or (adversary "leadLoss") the
\* current one before the process notices: a zombie leader.
LExpire(x, s) ==
    /\ LeadOn(x) /\ <<x, s>> \notin dead
    /\ \/ s < sc[x].ses
       \/ s = sc[x].ses /\ "leadLoss" \in On /\ sc[x].nl < Lim.lses
    /\ dead' = dead \cup {<<x, s>>}
    /\ zk' = [n \in DOMAIN zk \ {m \in AllCands : zk[m].d.p = x /\ zk[m].d.ses = s} |-> zk[n]]
    /\ sc' = IF s = sc[x].ses THEN [sc EXCEPT ![x].nl = @ + 1] ELSE sc
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, op, objs, del, ldel, ms, ks, hv, nd>>

\* K11: a candidate created by a late request of a closed session is removed
\* when that session is closed again.  Mutant NO_REEXPIRE (liveness only):
\* never.
ReExpireCand(n) ==
    /\ "NO_REEXPIRE" \notin Bugs
    /\ n \in AllCands /\ <<zk[n].d.p, zk[n].d.ses>> \in dead
    /\ zk' = Without(zk, n)
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

LeadNext(x) ==
    \/ LCand(x) \/ LCandLoss(x) \/ LCandFind(x) \/ LElect(x) \/ LDrop(x) \/ LNotice(x)
    \/ \E s \in 1..sc[x].ses : LExpire(x, s)

-----------------------------------------------------------------------------
(***************************************************************************)
(* Part 3: the scheduler of table RT and its merge assignments (11.5).     *)
(* The scheduler leader's writes are one step each: SCHED-FENCE is checked *)
(* when Keeper applies them, so a late write is the same as one issued     *)
(* later by a zombie leader, which LExpire provides.  Its applied state is *)
(* the one at the tip (a lagging scheduler is covered by delayed claims    *)
(* and commits).                                                           *)
(***************************************************************************)
SchedWrite(s, ops) == Multi(SchedFence(RT, s, sc[s].k) \o ops, zk, log[RT])
\* A role multi that applied records its term; a failed SCHED-FENCE ends the
\* leadership in the process's view.
SchedDone(s, res) ==
    /\ res.ok \/ res.lb = "sfence"
    /\ zk' = res.zk
    /\ hv' = IF res.ok THEN Term(hv, SR(RT), sc[s].k) ELSE hv
    /\ sc' = IF res.ok THEN sc ELSE [sc EXCEPT ![s].ld = FALSE]

\* M-ASSIGN: SCHED-FENCE, the set of T/merges/queue with the version of the
\* listing (P2.8), create-seq an assignment with the sources, the patch
\* parts to apply (ap), the basis, and the result of the merge (or MUTATE) as
\* the scheduler planned it; the worker that claims it writes the result into
\* its own blobset.  rdv: the data version of the result, if it is a regular
\* part (-1 otherwise); bp: the basis position (with "plan").
\* Kinds: "merge", "mutate", "pmerge" (a merge of patch parts), "ttl" (a
\* whole-part TTL drop), "dropp" (DROP_PATCHES).
PlanOn == "plan" \in On
AsgData(S, src, ap, res, kind) ==
    [src |-> src, ap |-> ap, res |-> res, kind |-> kind, q |-> S.act[CHOOSE u \in src : TRUE].q,
     rdv |-> IF kind \in {"merge", "mutate"} THEN DV(res) ELSE -1, bp |-> IF PlanOn THEN S.pos ELSE 0,
     fen |-> S.fen, tf |-> S.tf, lay |-> S.lay, ow |-> "", bs |-> <<>>, n |-> 0]
NoRes(S, u) == [S.act[u] EXCEPT !.uuid = <<>>]
AssignOps(v, d) ==
    (IF "NO_QUEUE_VERSION" \in Bugs THEN <<>> ELSE << OpKeep("set", <<"aq", RT>>, v, "queue") >>)
    \o << Op("cseqc", <<"aq", RT>>, -1, d, "assign") >>

\* Without "plan": listing, planning, and writing are one step, and the
\* sources of queued assignments are not excluded (a repeated or lagging
\* assignment).  Sound for regular parts, whatever is assigned twice.
SchedAssign(s) ==
    /\ ~PlanOn /\ sc[s].ld /\ Live(RT) /\ zk[<<"aq", RT>>].d.ctr < Lim.asg
    /\ LET S == st[RT]
           go(d) == SchedDone(s, SchedWrite(s, AssignOps(zk[<<"aq", RT>>].v, d)))
       IN \/ \E src \in MergeSets(S) : LET ap == MergePatches(S, src, INF)
                                       IN go(AsgData(S, src, ap, MergeRes(S, "w", 0, <<>>, src, ap), "merge"))
          \/ \E u \in RegAct(S) : \E mt \in MutsAbove(S, S.act[u].q, DV(S.act[u])) :
                 go(AsgData(S, {u}, {}, MutateRes(S, "w", 0, <<>>, u, mt), "mutate"))
          \/ /\ "ttl" \in On
             /\ \E src \in MergeSetsOf(S, 1) : go(AsgData(S, src, {}, NoRes(S, CHOOSE u \in src : TRUE), "ttl"))
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, op, objs, del, ldel, dead, ms, ks, nd>>

(***************************************************************************)
(* P2.9, "plan": planning in steps, as MergeScheduler::runRound and the    *)
(* OPTIMIZE of StorageSharedCatalogMergeTree do it, by two planners that   *)
(* act with the same candidate: the round "rnd" and (with "opt") an        *)
(* OPTIMIZE.  PlanList reads the queue and its version; PlanState takes    *)
(* the applied state at the tip after that (needsStateAtTip; a state       *)
(* without patch parts may be older than the listing); PlanWrite selects   *)
(* on that state, minus what the listed assignments use, and writes        *)
(* M-ASSIGN, any time later.  So a slow planner is also a late copy of an  *)
(* M-ASSIGN whose response was lost (K12), after which the planner started *)
(* again.  A plan: k the candidate it acts with, v the version of the      *)
(* queue (-1: not listed), pos the position of the state (-1: not taken),  *)
(* used the listed assignments.                                            *)
(* Mutants: PLAN_STATE_FIRST takes the state before the listing also with  *)
(* patch parts; NO_QUEUE_VERSION drops operation 2 of M-ASSIGN.            *)
(***************************************************************************)
Planners == IF PlanOn THEN {"rnd"} \cup (IF "opt" \in On THEN {"opt"} ELSE {}) ELSE {}
Summary(d) == [src |-> d.src, ap |-> d.ap, rdv |-> d.rdv, q |-> d.q, bp |-> d.bp]
SetPlan(s, p, pl) == /\ sc' = [sc EXCEPT ![s].pl[p] = pl]
                     /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, rd, op, objs, del, ldel, dead, ms, ks, hv, nd>>
PlanList(s, p) ==
    /\ sc[s].ld /\ Live(RT) /\ sc[s].pl[p].v = -1 /\ zk[<<"aq", RT>>].d.ctr < Lim.asg
    /\ LET pl == sc[s].pl[p]
       IN SetPlan(s, p, IF pl.pos # -1 /\ \E n \in Assignments(RT) : zk[n].d.bp > pl.pos
                        THEN PL0        \* the state is older than the basis of an assignment: catch up first
                        ELSE [pl EXCEPT !.k = sc[s].k, !.v = zk[<<"aq", RT>>].v,
                                        !.used = [i \in {n[3] : n \in Assignments(RT)} |-> Summary(zk[<<"asg", RT, i>>].d)]])
PlanState(s, p) ==
    /\ sc[s].ld /\ Live(RT) /\ sc[s].pl[p].pos = -1
    /\ sc[s].pl[p].v # -1 \/ PatchAct(st[RT]) = {} \/ "PLAN_STATE_FIRST" \in Bugs
    /\ SetPlan(s, p, [sc[s].pl[p] EXCEPT !.pos = Tip(RT)])

\* What the listed assignments use (MergeQueueUsage).  Mutants: PLAN_NO_USAGE
\* (merges of patch parts ignore the patch parts that queued merges apply and
\* the data versions of their results), PLAN_NO_RESULT_VERSIONS (only the
\* latter), PLAN_NO_PENDING_VERSIONS (they ignore the versions of pending
\* mutations), PLAN_NO_PART_VERSIONS (those of the active parts).
USrc(U) == UNION {U[i].src : i \in DOMAIN U}
UAp(U) == UNION {U[i].ap : i \in DOMAIN U}
\* The versions that the range of a merged patch part of partition q must not span.
Versions(S, U, q) ==
    (IF "PLAN_NO_PART_VERSIONS" \in Bugs THEN {} ELSE {DV(S.act[u]) : u \in {x \in RegAct(S) : S.act[x].q = q}})
    \cup (IF Bugs \cap {"PLAN_NO_USAGE", "PLAN_NO_RESULT_VERSIONS"} # {} THEN {}
          ELSE {U[i].rdv : i \in {j \in DOMAIN U : U[j].q = q /\ U[j].rdv # -1}})
    \cup (IF "PLAN_NO_PENDING_VERSIONS" \in Bugs THEN {} ELSE {m.v : m \in {m2 \in S.muts : q \in m2.F}})
PatchSets(S, U) ==
    { src \in SUBSET (PatchAct(S) \ (USrc(U) \cup (IF "PLAN_NO_USAGE" \in Bugs THEN {} ELSE UAp(U)))) :
        /\ Cardinality(src) >= 2
        /\ \E q \in Partitions :
              /\ \A y \in src : S.act[y].q = q
              /\ LET lo  == Min({S.act[y].minB : y \in src})
                     hi  == Max({S.act[y].maxB : y \in src})
                     dlo == Min({DV(S.act[y]) : y \in src})
                     dhi == Max({DV(S.act[y]) : y \in src})
                 IN /\ \A x \in PatchAct(S) \ src : S.act[x].q = q => (S.act[x].maxB < lo \/ S.act[x].minB > hi)
                    /\ ~\E v \in Versions(S, U, q) : dlo <= v /\ v < dhi }

\* Merges of regular parts do not apply a patch part at or above the first
\* version of the patch parts being merged (PatchBound; a patch part with
\* several updates that reaches the bound lowers it), and do not merge parts
\* on different sides of a version they do not apply (mutant
\* PLAN_ACROSS_UNAPPLIED), as SharedCatalogMergePredicate.
RECURSIVE LowerBound(_, _, _)
LowerBound(S, Y, b) ==
    LET X == {y \in Y : DV(S.act[y]) >= b /\ S.act[y].minB < b}
    IN IF X = {} THEN b ELSE LowerBound(S, Y, Min({S.act[y].minB : y \in X}))
PatchBound(S, U, q) ==
    LET Y == {y \in PatchAct(S) : S.act[y].q = q}
    IN LowerBound(S, Y, Min({INF} \cup {S.act[y].minB : y \in Y \cap USrc(U)}))
SameSide(S, src, q, bnd) ==
    \/ "PLAN_ACROSS_UNAPPLIED" \in Bugs
    \/ \A y \in PatchAct(S) : S.act[y].q = q /\ DV(S.act[y]) >= bnd =>
           \A u1, u2 \in src : (S.act[u1].mut >= DV(S.act[y])) <=> (S.act[u2].mut >= DV(S.act[y]))

\* The assignments the planner may choose on state S with usage U.  With
\* "single", a merge of one part that applies patch parts (OPTIMIZE FINAL).
Choices(S, U) ==
    LET free == RegAct(S) \ USrc(U)
        Q(src) == S.act[CHOOSE u \in src : TRUE].q
        AP(src) == MergePatches(S, src, PatchBound(S, U, Q(src)))
        merges == {src \in MergeSetsOf(S, IF "single" \in On THEN 1 ELSE 2) :
                      /\ src \subseteq free
                      /\ SameSide(S, src, Q(src), PatchBound(S, U, Q(src)))
                      /\ Cardinality(src) >= 2 \/ AP(src) # {}}
        obsolete(q) == {y \in PatchAct(S) : S.act[y].q = q /\ Obsolete(S, y)} \ (USrc(U) \cup UAp(U))
    IN {AsgData(S, src, AP(src), MergeRes(S, "w", 0, <<>>, src, AP(src)), "merge") : src \in merges}
       \cup {AsgData(S, src, {}, PatchMergeRes(S, "w", 0, <<>>, src), "pmerge") : src \in PatchSets(S, U)}
       \cup UNION {{AsgData(S, {u}, {}, MutateRes(S, "w", 0, <<>>, u, mt), "mutate") :
                       mt \in MutsAbove(S, S.act[u].q, DV(S.act[u]))} : u \in free}
       \cup (IF "dropPatches" \in On
             THEN {AsgData(S, obsolete(q), {}, NoRes(S, CHOOSE y \in obsolete(q) : TRUE), "dropp") :
                      q \in {q2 \in Partitions : obsolete(q2) # {}}}
             ELSE {})
PlanWrite(s, p) ==
    LET pl == sc[s].pl[p]
    IN /\ sc[s].ld /\ Live(RT) /\ pl.v # -1 /\ pl.pos # -1
       /\ LET S  == StateAtPos(RT, pl.pos)
              ch == Choices(S, pl.used)
          IN IF ch = {} \/ zk[<<"aq", RT>>].d.ctr >= Lim.asg THEN SetPlan(s, p, PL0)
             ELSE \E d \in ch :
                    LET res == Multi(SchedFence(RT, s, pl.k) \o AssignOps(pl.v, d), zk, log[RT])
                    IN /\ res.ok \/ res.lb \in {"sfence", "queue"}
                       /\ zk' = res.zk
                       /\ hv' = IF res.ok THEN Term(hv, SR(RT), pl.k) ELSE hv
                       /\ sc' = [sc EXCEPT ![s].pl[p] = PL0, ![s].ld = @ /\ (res.ok \/ res.lb = "queue")]
                       /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, op, objs, del, ldel, dead, ms, ks, nd>>

\* M-REASSIGN, for an assignment whose owner the scheduler declares dead
\* (adversary "zombie": any owner, at any time): SCHED-FENCE, set v<x>
\* {owner: none, attempts + 1}.  The old owner can still commit.
SchedReassign(s, n) ==
    /\ sc[s].ld /\ "zombie" \in On /\ n \in Assignments(RT) /\ zk[n].d.ow # ""
    /\ SchedDone(s, SchedWrite(s, << Op("set", n, zk[n].v, [zk[n].d EXCEPT !.ow = "", !.bs = <<>>, !.n = @ + 1],
                                        "reassign") >>))
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, op, objs, del, ldel, dead, ms, ks, nd>>

\* M-CANCEL: SCHED-FENCE, remove v<x>.  The reasons of MergeScheduler:
\* the assignment is stale (a source or a patch part to apply is no longer
\* active, a fence or the layout version of its basis moved, its mutation
\* was killed), an unclaimed duplicate of an earlier assignment, or (with
\* "maxAtt") unclaimed after its last allowed attempt.  The round drops a
\* cancelled assignment from the ones it listed.
Stale(S, d) ==
    \/ ~((d.src \cup d.ap) \subseteq DOMAIN S.act)
    \/ d.fen[d.q] # S.fen[d.q] \/ d.tf # S.tf \/ d.lay # S.lay
    \/ d.kind = "mutate" /\ ~\E m \in S.muts : m.v = d.res.mut
SchedCancel(s, n) ==
    /\ sc[s].ld /\ n \in Assignments(RT)
    /\ LET d == zk[n].d
       IN \/ Stale(st[RT], d)
          \/ d.ow = "" /\ \E n2 \in Assignments(RT) : n2[3] < n[3] /\ zk[n2].d.src \cap d.src # {}
          \/ d.ow = "" /\ "maxAtt" \in On /\ d.n >= 1 /\ d.kind # "mutate"
    /\ LET res == SchedWrite(s, << Op("remove", n, zk[n].v, "", "cancel") >>)
       IN /\ res.ok \/ res.lb = "sfence"
          /\ zk' = res.zk
          /\ hv' = IF res.ok THEN Term(hv, SR(RT), sc[s].k) ELSE hv
          /\ sc' = IF res.ok THEN [sc EXCEPT ![s].pl["rnd"].used = Restrict(@, DOMAIN @ \ {n[3]})]
                   ELSE [sc EXCEPT ![s].ld = FALSE]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, op, objs, del, ldel, dead, ms, ks, nd>>

SchedNext(s) == \/ SchedAssign(s)
                \/ \E n \in Assignments(RT) : SchedReassign(s, n) \/ SchedCancel(s, n)
                \/ \E p \in Planners : PlanList(s, p) \/ PlanState(s, p) \/ PlanWrite(s, p)

-----------------------------------------------------------------------------
(***************************************************************************)
(* Part 3: the node registry (11.1) of the writer node: the node record    *)
(* {incarnation, process} and its attempts container.  Fields of nd:      *)
(*   p    the current process (a new random ID at every start)             *)
(*   inc  its incarnation; ph "run" | "start" | "starting" (M-NODE-START    *)
(*        read the record) | "hbres" (a heartbeat's outcome is unknown) |  *)
(*        "zombie" (the process found another process in the record, or   *)
(*        none: it stops all catalog work) | "refused" (another process    *)
(*        with the node ID started concurrently)                           *)
(*   v    the record's version as the process knows it; rv: the record     *)
(*        read by M-NODE-START                                             *)
(*   hb   heartbeats sent (request numbers); wq the awaited one; rs        *)
(*        restarts so far; fl history for the witnesses                   *)
(***************************************************************************)
ND0 == [p |-> 1, inc |-> 1, ph |-> "run", v |-> 0, rv |-> [ex |-> FALSE, i |-> 0, v |-> 0], hb |-> 0, wq |-> 0, rs |-> 0,
        fl |-> {}]
NodeRec == <<"node">>
NodeOn == "node" \in On
NodeOK(z) == NodeRec \in DOMAIN z /\ z[NodeRec].d.p = nd.p

\* M-NODE-HEARTBEAT: set R/nodes/<n> v<v> {unchanged}, through net (it can
\* be applied late, after a restart, K12).
NodeHeartbeat ==
    /\ NodeOn /\ nd.ph = "run" /\ nd.wq = 0 /\ nd.hb < Lim.hb
    /\ net' = net @@ (<<"n1", nd.hb + 1>> :> << Op("set", NodeRec, nd.v, [inc |-> nd.inc, p |-> nd.p], "hb") >>)
    /\ nd' = [nd EXCEPT !.hb = @ + 1, !.wq = nd.hb + 1]
    /\ UNCHANGED <<log, st, zk, cl, lost, gc, rd, op, objs, del, ldel, dead, sc, ms, ks, hv>>

\* Its response: ZBADVERSION or ZNONODE: read the node after sync; our
\* process ID means an earlier heartbeat applied with its response lost
\* (adopt the version), anything else that this process is a zombie.
NodeDeliver(k) ==
    LET res  == Multi(net[k], zk, LR)
        mine == nd.ph = "run" /\ nd.wq = k[2]
    IN /\ zk' = res.zk
       /\ net' = Restrict(net, DOMAIN net \ {k})
       /\ nd' = IF ~mine THEN nd
                ELSE IF res.ok THEN [nd EXCEPT !.v = zk[NodeRec].v + 1, !.wq = 0]
                ELSE IF NodeOK(zk) THEN [nd EXCEPT !.v = zk[NodeRec].v, !.wq = 0]
                ELSE [nd EXCEPT !.ph = "zombie", !.wq = 0]
       /\ UNCHANGED <<log, st, cl, lost, gc, rd, op, objs, del, ldel, dead, sc, ms, ks, hv>>

\* A heartbeat's response is lost; the process resolves as for ZBADVERSION.
NodeHbLoss ==
    /\ NodeOn /\ lost < MaxLost /\ nd.ph = "run" /\ nd.wq # 0 /\ <<"n1", nd.wq>> \in DOMAIN net
    /\ nd' = [nd EXCEPT !.ph = "hbres", !.wq = 0]
    /\ lost' = lost + 1
    /\ UNCHANGED <<log, st, zk, net, cl, gc, rd, op, objs, del, ldel, dead, sc, ms, ks, hv>>
NodeHbResolve ==
    /\ nd.ph = "hbres"
    /\ nd' = IF NodeOK(zk) THEN [nd EXCEPT !.ph = "run", !.v = zk[NodeRec].v] ELSE [nd EXCEPT !.ph = "zombie"]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, rd, op, objs, del, ldel, dead, sc, ms, ks, hv>>

\* Adversary 6 (Lim.rst): the node's process dies and a new one starts.  Its
\* requests in flight may still be applied (K12); its attempts stay writing
\* until GC abandons them (the old owner is dead, "zombie" covers the
\* verdict).  The user retries an INSERT that was in progress: the client
\* starts again with new attempt UUIDs and the same data, so the same
\* deduplication hashes ("restart" for the witness).  Any other request in
\* progress ends with an unknown outcome (a background merge is planned
\* again by a new request).
NodeRestart ==
    /\ NodeOn /\ nd.rs < Lim.rst
    /\ nd' = [nd EXCEPT !.p = @ + 1, !.inc = 0, !.ph = "start", !.v = 0, !.wq = 0, !.rs = @ + 1]
    /\ cl' = [c \in Clients |-> IF cl[c].ph \in {"init", "done"} THEN cl[c]
                                ELSE IF W[c].t = "insert"
                                THEN [CInit EXCEPT !.rq = cl[c].rq, !.att = cl[c].att, !.rs = TRUE,
                                                   !.li = cl[c].li, !.fl = cl[c].fl \cup {"restart"}]
                                ELSE [cl[c] EXCEPT !.ph = "done", !.out = "unknown", !.fl = @ \cup {"restart"}]]
    /\ UNCHANGED <<log, st, zk, net, lost, gc, rd, op, objs, del, ldel, dead, sc, ms, ks, hv>>

\* M-NODE-START: read the record, then create it with its attempts container
\* (incarnation 1) or set it v<v> {incarnation i + 1}.  On failure: our
\* process ID cannot be in it (each write is one step); another process ID
\* with the incarnation read before means a late heartbeat moved the
\* version: read again; a higher incarnation, or a record created
\* meanwhile, means another process with this node ID started: refuse.
NodeStartRead ==
    /\ NodeOn /\ nd.ph = "start"
    /\ nd' = [nd EXCEPT !.ph = "starting",
                        !.rv = IF NodeRec \in DOMAIN zk THEN [ex |-> TRUE, i |-> zk[NodeRec].d.inc, v |-> zk[NodeRec].v]
                               ELSE [ex |-> FALSE, i |-> 0, v |-> 0]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, rd, op, objs, del, ldel, dead, sc, ms, ks, hv>>
NodeStartWrite ==
    /\ nd.ph = "starting"
    /\ LET i   == IF nd.rv.ex THEN nd.rv.i + 1 ELSE 1
           ops == IF nd.rv.ex THEN << Op("set", NodeRec, nd.rv.v, [inc |-> i, p |-> nd.p], "start") >>
                  ELSE << Op("create", NodeRec, 0, [inc |-> i, p |-> nd.p], "start"),
                          Op("create", <<"attc">>, 0, "", "start") >>
           res == Multi(ops, zk, LR)
       IN /\ zk' = res.zk
          /\ nd' = IF res.ok THEN [nd EXCEPT !.ph = "run", !.inc = i, !.v = IF nd.rv.ex THEN nd.rv.v + 1 ELSE 0]
                   ELSE IF nd.rv.ex /\ NodeRec \in DOMAIN zk /\ zk[NodeRec].d.inc = nd.rv.i
                   THEN [nd EXCEPT !.ph = "start", !.fl = @ \cup {"retry"}]
                   ELSE [nd EXCEPT !.ph = "refused"]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, op, objs, del, ldel, dead, sc, ms, ks, hv>>

\* A zombie process stops all catalog work: its requests in progress end
\* with an unknown outcome (their multis may still apply).
NodeZombieStop ==
    /\ nd.ph \in {"zombie", "refused"} /\ \E c \in Clients : cl[c].ph \notin {"init", "done"}
    /\ cl' = [c \in Clients |-> IF cl[c].ph \in {"init", "done"} THEN cl[c]
                                ELSE [cl[c] EXCEPT !.ph = "done", !.out = "unknown"]]
    /\ UNCHANGED <<log, st, zk, net, lost, gc, rd, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

NodeNext == NodeHeartbeat \/ NodeHbLoss \/ NodeHbResolve \/ NodeRestart \/ NodeStartRead \/ NodeStartWrite
            \/ NodeZombieStop

-----------------------------------------------------------------------------
(***************************************************************************)
(* Readers: query nodes serving table RT (protocol specification 10.3-     *)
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
LiveNodes == "liveNodes" \in On
LogAt(t, p) == SubSeq(log[t], 1, p + 1)
MemCurrent(t, p, mem) ==
    /\ mem # <<>>
    /\ Len(mem) = p + 1
    /\ Len(log[t]) >= Len(mem)
    /\ SubSeq(log[t], 1, Len(mem)) = mem

RD0 == [ph |-> "off", pos |-> -1, rid |-> 0, ses |-> 1, pin |-> -1, qp |-> -1, qu |-> {}, qb |-> {},
        nq |-> 0, nl |-> 0, fl |-> {}, mem |-> <<>>]
RNode(x) == <<"rdr", x, rd[x].rid>>
SesAlive(x) == <<x, rd[x].ses>> \notin dead
RdCurrent(x) == ~LiveNodes \/ rd[x].pos < 0 \/ MemCurrent(RT, rd[x].pos, rd[x].mem)
\* The node of the reader's current registration exists in its current session.
Registered(x) == RNode(x) \in DOMAIN zk /\ zk[RNode(x)].d.ses = rd[x].ses

\* M-READER-REGISTER (10.3): snapshot (S, T, w) and gc_horizon (H, u) read
\* after sync; A is the node's own applied position if A + 1 >= T, otherwise
\* the node loads snapshot S; pinned = max(A, H); then the multi.
RdRegister(x) ==
    /\ rd[x].ph = "off" /\ rd[x].rid < Lim.reg /\ SesAlive(x)
    /\ LET sn  == zk[<<"snap", RT>>]
           hz  == zk[<<"gch", RT>>]
           own == rd[x].pos >= 0 /\ (rd[x].pos + 1 >= sn.d.T \/ "REG_NO_RELOAD" \in Bugs)
                  /\ (~LiveNodes \/ "NODE_NO_LOG_CHECK" \in Bugs \/ RdCurrent(x))
           A   == IF own THEN rd[x].pos ELSE sn.d.S
           M   == IF LiveNodes /\ ~(own /\ rd[x].mem # <<>>) THEN LogAt(RT, A) ELSE rd[x].mem
           P   == IF "PIN_APPLIED_ONLY" \in Bugs THEN A ELSE Max({A, hz.d.pos})
           r   == rd[x].rid + 1
           ops == << Op("create", <<"rdr", x, r>>, 0, [pin |-> P, app |-> A, ses |-> rd[x].ses], "reg") >>
                  \o (IF "REG_NO_HORIZON_SET" \in Bugs THEN <<>> ELSE << OpKeep("set", <<"gch", RT>>, hz.v, "hz") >>)
                  \o (IF "REG_NO_SNAPSHOT_SET" \in Bugs THEN <<>> ELSE << OpKeep("set", <<"snap", RT>>, sn.v, "snap") >>)
       IN /\ net' = net @@ (<<x, r>> :> ops)
          /\ rd' = [rd EXCEPT ![x] = [@ EXCEPT !.ph = "reg", !.pos = A, !.rid = r, !.pin = P, !.mem = M,
                                               !.fl = @ \cup (IF A < hz.d.pos THEN {"gated"} ELSE {})]]
    /\ UNCHANGED <<log, st, zk, cl, lost, gc, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* Keeper applies a registration.  The response reaches the reader only in
\* the session that sent it.  Success: serve once applied >= pinned (the
\* serving gate; mutant NO_SERVING_GATE: at once).  ZBADVERSION: GC advanced
\* the horizon, truncated or published, or another reader registered or an
\* operation pinned: register again.
RdDeliver(k) ==
    LET x    == k[1]
        res  == Multi(net[k], zk, log[RT])
        mine == rd[x].ph = "reg" /\ rd[x].rid = k[2] /\ SesAlive(x)
        gate == rd[x].pos >= rd[x].pin \/ "NO_SERVING_GATE" \in Bugs
    IN /\ zk' = res.zk
       /\ net' = Restrict(net, DOMAIN net \ {k})
       /\ rd' = IF ~mine THEN rd
                ELSE IF res.ok THEN [rd EXCEPT ![x].ph = IF gate THEN "serve" ELSE "gate"]
                ELSE [rd EXCEPT ![x].ph = "off", ![x].fl = @ \cup {"regfail"}]
       /\ UNCHANGED <<log, st, cl, lost, gc, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* The node applies the next group if it is still in the log; in "gate" it
\* starts serving once it has applied its pin.
RdApply(x) ==
    /\ rd[x].ph \in {"reg", "gate", "serve"} /\ rd[x].pos >= 0 /\ rd[x].pos < Tip(RT) /\ Exists(RT, rd[x].pos)
    /\ (~LiveNodes \/ "NODE_NO_LOG_CHECK" \in Bugs \/ RdCurrent(x))
    /\ LET p2 == NextEnd(RT, rd[x].pos)
       IN rd' = [rd EXCEPT ![x].pos = p2, ![x].ph = IF rd[x].ph = "gate" /\ p2 >= rd[x].pin THEN "serve" ELSE @,
                           ![x].mem = IF LiveNodes THEN @ \o SubSeq(log[RT], Len(@) + 1, p2 + 1) ELSE @]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* A query of the table at the applied position: it reads the active parts
\* of that state and their blobsets.
RdQuery(x) ==
    /\ rd[x].ph = "serve" /\ rd[x].qp = -1 /\ rd[x].nq < Lim.q
    /\ (~LiveNodes \/ "NODE_NO_LOG_CHECK" \in Bugs \/ RdCurrent(x))
    /\ LET S == IF LiveNodes THEN StateAt(rd[x].mem, rd[x].pos) ELSE StateAtPos(RT, rd[x].pos)
       IN rd' = [rd EXCEPT ![x].qp = rd[x].pos, ![x].qu = DOMAIN S.act, ![x].qb = Bss(S.act), ![x].nq = @ + 1,
                           ![x].fl = @ \cup (IF LiveNodes /\ ~RdCurrent(x) THEN {"lost-query"} ELSE {})]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

RdQueryEnd(x) ==
    /\ rd[x].qp # -1
    /\ rd' = [rd EXCEPT ![x] = [@ EXCEPT !.qp = -1, !.qu = {}, !.qb = {}]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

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
    /\ UNCHANGED <<log, st, net, cl, lost, gc, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* M-READER-UNREGISTER (10.4): the node stops serving the table and drops its
\* state (it registers again from the snapshot, like a restarted node).
RdUnregister(x) ==
    /\ "rdUnreg" \in On /\ rd[x].ph = "serve" /\ rd[x].qp = -1
    /\ zk' = IF RNode(x) \in DOMAIN zk THEN Without(zk, RNode(x)) ELSE zk
    /\ rd' = [rd EXCEPT ![x].ph = "off", ![x].pos = -1]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* Adversary "rdLoss": the client observes the loss of its session, stops
\* serving and cancels its query; the server closes the session then or
\* later (SesExpire).
RdDrop(x) ==
    /\ "rdLoss" \in On /\ rd[x].nl < Lim.ses /\ SesAlive(x)
    /\ rd' = [rd EXCEPT ![x] = [@ EXCEPT !.ph = "off", !.ses = @ + 1, !.qp = -1, !.qu = {}, !.qb = {},
                                         !.nl = @ + 1]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* The client finds that the server closed its session.
RdNotice(x) ==
    /\ ~SesAlive(x)
    /\ rd' = [rd EXCEPT ![x] = [@ EXCEPT !.ph = "off", !.ses = @ + 1, !.qp = -1, !.qu = {}, !.qb = {}]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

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
    /\ UNCHANGED <<log, st, net, cl, lost, gc, op, objs, del, ldel, sc, ms, ks, hv, nd>>

\* K11: a node created by a late request of a closed session is removed when
\* the session expires again (mutant NO_REEXPIRE, liveness only: never).
ReExpire(n) ==
    /\ "NO_REEXPIRE" \notin Bugs
    /\ n \in ReaderNodes(zk) /\ <<n[2], zk[n].d.ses>> \in dead
    /\ zk' = Without(zk, n)
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* Truncation detection (10.6): applied + 1 < truncated_below: stop serving
\* and register again, which loads the snapshot.
RdTruncCheck(x) ==
    /\ rd[x].ph \in {"gate", "serve"} /\ rd[x].pos + 1 < zk[<<"snap", RT>>].d.T
    /\ rd' = [rd EXCEPT ![x] = [@ EXCEPT !.ph = "off", !.qp = -1, !.qu = {}, !.qb = {}, !.fl = @ \cup {"reload"}]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* A tailer pass finds that its last applied entry is not in this Keeper history. The reader stops, and its next
\* registration loads the published snapshot. Mutant NODE_NO_LOG_CHECK has no such action and serves the old memory.
RdLogCheck(x) ==
    /\ LiveNodes /\ "NODE_NO_LOG_CHECK" \notin Bugs
    /\ rd[x].ph \in {"reg", "gate", "serve"} /\ rd[x].pos >= 0 /\ ~RdCurrent(x)
    /\ rd' = [rd EXCEPT ![x] = [@ EXCEPT !.ph = "off", !.pos = -1, !.mem = <<>>, !.qp = -1, !.qu = {}, !.qb = {},
                                         !.fl = @ \cup {"logcheck", "reload"}]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

RdNext(x) ==
    \/ RdRegister(x) \/ RdApply(x) \/ RdQuery(x) \/ RdQueryEnd(x) \/ RdUpdate(x) \/ RdUnregister(x)
    \/ RdDrop(x) \/ RdNotice(x) \/ RdTruncCheck(x) \/ RdLogCheck(x)
    \/ \E s \in 1..rd[x].ses : SesExpire(x, s)

-----------------------------------------------------------------------------
(***************************************************************************)
(* Multi-step operations (protocol specification 9).  ATTACH / REPLACE     *)
(* PARTITION q FROM adds copies of the regular parts of partition q of the *)
(* source table SrcT(o) to the target table TgtT(o) (new part UUIDs and    *)
(* row IDs, the same blobsets; part 3: the tables may differ); an in-place *)
(* backup references them, and its restore adds copies of them again (into *)
(* the source table itself, not a new one); part 3: a copy across Keeper   *)
(* clusters (kind "copy") copies the data into a new blobset on the        *)
(* target's cluster and commits it with M-ATTACH-COPY, then ends the       *)
(* source operation with M-OP-DONE (the two clusters are disjoint sets of  *)
(* nodes here, and one GC serves both).  The owner's writes are single     *)
(* steps: each checks or sets the operation record at the version the      *)
(* owner last wrote (I-OP), so a write that is applied late, after GC     *)
(* changed the record, is the same as one issued after it, which the       *)
(* adversary "opZombie" covers; this is also why a lost response of the    *)
(* owner (adversary 11, an owner session blip) needs no action of its own: *)
(* reading the record after sync decides it (3.7).  Fields of op[o]:       *)
(*   ph   phase; P pinned; w version last written (cw: of the copy record) *)
(*   pos  the owner's applied position of the source table: the owner is a *)
(*        node that has applied the log since the table was created and    *)
(*        lags at 0 when it pins, unless the log was truncated past it     *)
(*        (then it loads the snapshot, as a registration does)             *)
(*   src  source parts taken (uuid -> record) at position sp               *)
(*   B    their blobsets, one per reference batch; k next batch            *)
(*   bas  basis of the target (fences, layout) of the final commit or of   *)
(*        the restore, taken from the tip when it is built                 *)
(*   y    version of the backup read with state active (restore)           *)
(*   rw   version of the restore record; tries retries of the commit       *)
(*   out, rout  outcome of the operation, of its restore                   *)
(*   p0, sb, slay  kind "move" (MOVE PARTITION TO TABLE, 9.9): position of *)
(*        the first choice of the sources, fences of the source at the last *)
(*        one, and the source's layout under which the structures of the   *)
(*        tables were compared                                             *)
(*   abAt, rabAt  length of the target's log when the running operation    *)
(*        (or its copy record), the running restore, was abandoned (-1:    *)
(*        never); fl history                                               *)
(***************************************************************************)
OpPhases == {"init", "apply", "ref", "intent", "commit", "release", "convert", "activate", "bfinish", "backed",
             "restore", "rfinish", "rabandon", "restored", "abandon", "done", "stopped",
             "cstart", "ccommit", "cdone", "cfinish"}
OP0 == [ph |-> "init", pos |-> 0, P |-> -1, w |-> 0, src |-> EmptyFcn, sp |-> -1, B |-> <<>>,
        k |-> 1, bas |-> Basis(Empty), y |-> 0, rw |-> 0, tries |-> 0, out |-> "none", rout |-> "none",
        abAt |-> -1, rabAt |-> -1, fl |-> {}, cw |-> 0, mem |-> <<>>, p0 |-> -1, sb |-> <<>>, slay |-> -1]
CopyBs(o) == <<o, "cp">>       \* the blobset b' of the new parts of an ATTACH, a REPLACE, or a copy across Keeper clusters
OpCurrent(o) == ~LiveNodes \/ MemCurrent(SrcT(o), op[o].pos, op[o].mem)

\* M-OP-PIN (9.2): snapshot (T, w_s) and gc_horizon (H, u) of the source read
\* after sync; A as for a registration; P = max(A, H); create the record and
\* its batches (and, for a backup, the backup record and its batches),
\* same-value sets of gc_horizon and snapshot, check T_s/log (found by
\* P0.4: without it a pin applied after step 2 of M-TABLE-PURGE escapes
\* step 3, and step 5 deletes its sources; mutant OP_PIN_NO_LOG_CHECK).
\* ZBADVERSION: read again and retry; ZNONODE on T_s/log: the source table
\* is being purged, the command fails.
OpPin(o) ==
    /\ op[o].ph = "init" /\ Live(SrcT(o)) /\ Live(TgtT(o))
    /\ LET T   == SrcT(o)
           sn  == zk[<<"snap", T>>]
           hz  == zk[<<"gch", T>>]
           own == op[o].pos >= 0 /\ op[o].pos + 1 >= sn.d.T
                  /\ (~LiveNodes \/ "NODE_NO_LOG_CHECK" \in Bugs \/ OpCurrent(o))
           A   == IF own THEN op[o].pos ELSE sn.d.S
           M   == IF LiveNodes /\ ~(own /\ op[o].mem # <<>>) THEN LogAt(T, A) ELSE op[o].mem
           P   == IF "OP_PIN_APPLIED_ONLY" \in Bugs THEN A ELSE Max({A, hz.d.pos})
           ops == << Op("create", OpRec(o), 0, [st |-> "running", pin |-> P], "guard"),
                     Op("create", <<"opb", o>>, 0, "", "rec") >>
                  \o (IF OW[o].t = "backup"
                      THEN << Op("create", <<"bk", o>>, 0, [st |-> "writing", by |-> ""], "rec"),
                              Op("create", <<"bkb", o>>, 0, "", "rec") >> ELSE <<>>)
                  \o (IF "OP_PIN_NO_HORIZON_SET" \in Bugs THEN <<>> ELSE << OpKeep("set", <<"gch", T>>, hz.v, "hz") >>)
                  \o (IF "OP_PIN_NO_SNAPSHOT_SET" \in Bugs THEN <<>> ELSE << OpKeep("set", <<"snap", T>>, sn.v, "snap") >>)
                  \o (IF "OP_PIN_NO_LOG_CHECK" \in Bugs THEN <<>> ELSE << Op("check", <<"logn", T>>, -1, "", "srclog") >>)
           res == Multi(ops, zk, log[T])
       IN /\ zk' = res.zk
          /\ op' = [op EXCEPT ![o] = IF res.ok THEN [@ EXCEPT !.ph = "apply", !.pos = A, !.P = P, !.w = 0, !.mem = M]
                                     ELSE IF res.lb = "srclog" THEN [@ EXCEPT !.ph = "done", !.out = "refused", !.pos = A, !.mem = M,
                                                                              !.fl = @ \cup {"pingone"}]
                                     ELSE [@ EXCEPT !.pos = A, !.mem = M, !.fl = @ \cup {"pinfail"}]]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* The owner applies the source's log; an entry already deleted makes it
\* load the latest snapshot (S >= truncated_below > the next entry).  Part
\* 3: a table that M-TABLE-PURGE removed stops it.
OpApply(o) ==
    /\ op[o].ph = "apply" /\ op[o].pos >= 0 /\ op[o].pos < Tip(SrcT(o))
    /\ (~LiveNodes \/ "NODE_NO_LOG_CHECK" \in Bugs \/ OpCurrent(o))
    /\ op' = [op EXCEPT ![o] = IF Exists(SrcT(o), op[o].pos)
                               THEN [@ EXCEPT !.pos = NextEnd(SrcT(o), op[o].pos),
                                             !.mem = IF LiveNodes
                                                     THEN @ \o SubSeq(log[SrcT(o)], Len(@) + 1, NextEnd(SrcT(o), op[o].pos) + 1)
                                                     ELSE @]
                               ELSE IF <<"snap", SrcT(o)>> \notin DOMAIN zk THEN [@ EXCEPT !.ph = "stopped"]
                               ELSE [@ EXCEPT !.pos = zk[<<"snap", SrcT(o)>>].d.S,
                                             !.mem = IF LiveNodes THEN LogAt(SrcT(o), zk[<<"snap", SrcT(o)>>].d.S) ELSE @,
                                             !.fl = @ \cup {"reload"}]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* The owner gives up before the commit applied: M-ABANDON-OWN(b') unless
\* GC abandoned it already.
OwnBlobsetAbandoned(o) ==
    IF BsSt(CopyBs(o)) = "writing" THEN Multi(AbandonOps(CopyBs(o)), zk, log[TgtT(o)]).zk ELSE zk

\* M-OP-ABANDON-OWN (9.5): set v<w> abandoned.  ZBADVERSION: GC abandoned it.
OpAbandonOwn(o, why) ==
    LET n   == OpRec(o)
        res == Multi(<< Op("set", n, op[o].w, [st |-> "abandoned", pin |-> op[o].P], "guard") >>,
                     OwnBlobsetAbandoned(o), log[SrcT(o)])
    IN /\ zk' = res.zk
       /\ op' = [op EXCEPT ![o] = [@ EXCEPT !.ph = IF res.ok THEN "done" ELSE "stopped",
                                            !.out = IF res.ok THEN why ELSE "abandoned",
                                            !.abAt = IF res.ok /\ zk[n].d.st = "running" /\ OW[o].t # "copy"
                                                     THEN Len(log[TgtT(o)]) ELSE @]]

\* The sources: the regular parts of partition q at the applied position,
\* once it is at or after the pin (the serving gate, 9.2; mutant OP_NO_GATE:
\* at any position).  Validation (9.2): no patch part of q above a source's
\* data version (I-PATCH) and no source below the last conversion layout
\* (I-LAYOUT, which the attached copies must satisfy); otherwise, or with
\* nothing to take, M-OP-ABANDON-OWN.
\* A move (9.9) comes here again after a conflict on the source, with b' still
\* writing: it takes only parts that go back to the first choice (minB <= 2 *
\* p0), references the blobsets it did not have, and commits.  It also refuses
\* a pending conversion of the sources, and a layout of the source other than
\* the one it compared with the target.
OpSelect(o) ==
    /\ op[o].ph = "apply" /\ op[o].pos >= 0
    /\ op[o].pos >= op[o].P \/ "OP_NO_GATE" \in Bugs
    /\ (~LiveNodes \/ "NODE_NO_LOG_CHECK" \in Bugs \/ OpCurrent(o))
    /\ LET S   == IF LiveNodes THEN StateAt(op[o].mem, op[o].pos) ELSE StateAtPos(SrcT(o), op[o].pos)
           mv  == OW[o].t = "move"
           again == op[o].p0 >= 0
           p0  == IF again THEN op[o].p0 ELSE op[o].pos
           src == {u \in RegAct(S) : S.act[u].q = OW[o].q /\ (mv => S.act[u].minB <= 2 * p0)}
           ok  == /\ src # {}
                  /\ DetachValid(S, src) \/ (mv /\ "MOVE_NO_PATCH_VALIDATION" \in Bugs)
                  /\ IF mv
                     THEN /\ \/ "MOVE_NO_CONVERSION_CHECK" \in Bugs
                             \/ ~\E m \in S.muts : m.conv /\ OW[o].q \in m.F /\ \E u \in src : m.v > DV(S.act[u])
                          /\ again => (S.lay = op[o].slay \/ "MOVE_NO_LAYOUT_RECHECK" \in Bugs)
                     ELSE \A u \in src : S.act[u].lay >= S.lastConv
           newB == Bss(Restrict(S.act, src)) \ {op[o].B[i] : i \in 1..Len(op[o].B)}
       IN IF ok
          THEN /\ op' = [op EXCEPT ![o] = [@ EXCEPT !.ph = IF newB = {} THEN "commit" ELSE "ref",
                                                     !.src = Restrict(S.act, src), !.sp = op[o].pos,
                                                     !.B = @ \o SeqOf(newB), !.k = Len(op[o].B) + 1,
                                                     !.bas = IF newB = {} THEN Basis(st[TgtT(o)]) ELSE @,
                                                     !.p0 = IF mv THEN p0 ELSE @,
                                                     !.sb = IF mv THEN [fen |-> S.fen, tf |-> S.tf, pfen |-> S.pfen] ELSE @,
                                                     !.slay = IF mv /\ ~again THEN S.lay ELSE @,
                                                     !.fl = @ \cup (IF LiveNodes /\ ~OpCurrent(o) THEN {"lost-select"} ELSE {})]]
               /\ UNCHANGED zk
          ELSE OpAbandonOwn(o, "refused")
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* M-OP-REF (9.3), batch k: check v<w>, create the batch record, create
\* refs/op-<o> for its blobset.  ZNONODE on the reference while the check
\* passed violates R3 for operations; the owner stops (fail closed).  The
\* basis of the final commit is taken after the last batch.
OpRefBatch(o) ==
    /\ op[o].ph = "ref"
    /\ (~LiveNodes \/ "NODE_NO_LOG_CHECK" \in Bugs \/ OpCurrent(o))
    /\ LET k    == op[o].k
           b    == op[o].B[k]
           ops  == (IF "OP_REF_NO_CHECK" \in Bugs THEN <<>> ELSE << Op("check", OpRec(o), op[o].w, "", "guard") >>)
                   \o << Op("create", <<"opbk", o, k>>, 0, [bss |-> {b}], "batch"),
                         Op("create", <<"ref", b, OpRef(o)>>, 0, "", "ref") >>
           res  == Multi(ops, zk, log[SrcT(o)])
           last == k = Len(op[o].B)
           nx   == CASE OW[o].t = "backup" -> "convert" [] OW[o].t = "copy" -> "cstart"
                      [] "reselect" \in op[o].fl -> "commit" [] OTHER -> "intent"
       IN /\ zk' = res.zk
          /\ op' = [op EXCEPT ![o] =
                       IF res.ok THEN [@ EXCEPT !.k = IF last THEN 1 ELSE k + 1, !.ph = IF last THEN nx ELSE "ref",
                                                !.bas = IF last /\ nx \in {"intent", "commit"} THEN Basis(st[TgtT(o)]) ELSE @,
                                                !.fl = @ \cup (IF LiveNodes /\ ~OpCurrent(o) THEN {"lost-write"} ELSE {})]
                       ELSE IF res.lb = "guard" THEN [@ EXCEPT !.ph = "stopped", !.out = "abandoned"]
                       ELSE [@ EXCEPT !.ph = "done", !.out = "violation", !.fl = @ \cup {res.lb}]]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* A copy of source part u: new UUID and row IDs, block number 2 * seq.  A
\* moved part keeps its row IDs: the invariants InvMoveOnce and InvMoveRows
\* follow the rows from one table to the other.
CopyRec(o, tag, u, s) ==
    [s EXCEPT !.uuid = <<o, tag, u>>, !.minB = -1, !.maxB = -1, !.mut = 0,
              !.rows = IF OW[o].t = "move" THEN @ ELSE [r \in {<<o, r2>> : r2 \in DOMAIN s.rows} |-> s.rows[r[2]]]]
Copies(o, tag) == LET us == SeqOf(DOMAIN op[o].src)
                  IN [i \in 1..Len(us) |-> CopyRec(o, tag, us[i], op[o].src[us[i]])]

\* The group of a commit applied to the applied state of table t at its tip.
ApplyNew(t, res, n0) ==
    IF Len(res.lg) > n0 THEN ApplyGroup(st[t], n0, res.lg[n0 + 1], SubSeq(res.lg, n0 + 2, Len(res.lg))) ELSE st[t]

\* M-INTENT of b' in the target table: the manifests of the new parts are
\* written into it (they refer to the objects of the sources).
OpIntent(o) ==
    /\ op[o].ph = "intent" /\ IntentOK(zk)
    /\ zk' = Intent(zk, CopyBs(o))
    /\ op' = [op EXCEPT ![o].ph = "commit"]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* M-OP-COMMIT-ATTACH / M-OP-COMMIT-REPLACE (9.4) on the basis bas of the
\* target: set the record v<w> committed (the guard), COMMIT-BLOBSET(b'),
\* LAYOUT-CHECK, FENCE-CHECK(q) (ATTACH) or FENCE-BUMP(q) (REPLACE), ADD-PART
\* of every copy with b' and its source's blobsets, the group (ATTACH;
\* DROP_RANGE of q with the copies as new parts).  Failures: the guard: GC
\* abandoned it, stop; COMMIT-BLOBSET: GC abandoned b', and LAYOUT-CHECK (the
\* manifests were written for the old layout): definitive; FENCE-*: retry on
\* a new basis of the same layout; ADD-PART: violation.  The copies are validated against the
\* basis (layout rule).
\* FENCE-CHECK(q) of ATTACH has no mutant: no invariant depends on it, since
\* the copies are numbered above every range drop before the group (design
\* 5.5) and the operation validates nothing that a fence version protects.
OpCommit(o) ==
    /\ op[o].ph = "commit" /\ OW[o].t # "move"
    /\ (~LiveNodes \/ "NODE_NO_LOG_CHECK" \in Bugs \/ OpCurrent(o))
    /\ LET q    == OW[o].q
           T    == TgtT(o)
           rep  == OW[o].t = "replace"
           bas  == op[o].bas
           b    == CopyBs(o)
           own  == Copies(o, "cp")
           recs == [i \in 1..Len(own) |-> [own[i] EXCEPT !.bss = {b} \cup @]]
           ok   == \A u \in DOMAIN op[o].src : op[o].src[u].lay >= bas.lastConv
           g    == IF "OP_COMMIT_ANY_VERSION" \in Bugs THEN -1 ELSE op[o].w
           ops  == << Op("set", OpRec(o), g, [st |-> "committed", pin |-> op[o].P], "guard") >>
                   \o (IF "OP_COMMIT_NO_BLOBSET" \in Bugs THEN <<>> ELSE [CommitBlobset(b) EXCEPT ![1].lb = "blobset"])
                   \o (IF "OP_NO_LAYOUT_CHECK" \in Bugs THEN <<>> ELSE LayoutCheck(T, bas.lay))
                   \o (IF rep THEN FenceBump(T, "fen", bas.fen, {q}, "fence") ELSE FenceCheck(T, bas.fen, bas.tf, {q}))
                   \o MapCat(recs, LAMBDA r : AddPart(r, IF "OP_COMMIT_NO_SOURCE_REFS" \in Bugs THEN {b} ELSE r.bss))
                   \o Group(T, IF rep THEN [HD EXCEPT !.type = "DROP_RANGE", !.cid = o, !.Q = {q},
                                                      !.fv = [x \in {q} |-> Bump(bas.fen[q])]]
                               ELSE [HD EXCEPT !.type = "ATTACH", !.cid = o], recs)
           res  == Multi(ops, zk, log[T])
           gone == IF DOMAIN op[o].src \subseteq DOMAIN st[SrcT(o)].act THEN {} ELSE {"srcgone"}
       IN IF ~ok THEN OpAbandonOwn(o, "refused") /\ UNCHANGED <<log, st>>
          ELSE /\ zk' = res.zk
               /\ log' = [log EXCEPT ![T] = res.lg]
               /\ st' = [st EXCEPT ![T] = ApplyNew(T, res, Len(log[T]))]
               /\ op' = [op EXCEPT ![o] =
                           IF res.ok THEN [@ EXCEPT !.ph = "release", !.w = @ + 1, !.k = 1, !.out = "applied",
                                                    !.fl = @ \cup gone \cup (IF LiveNodes /\ ~OpCurrent(o) THEN {"lost-write"} ELSE {})]
                           ELSE IF res.lb = "guard" THEN [@ EXCEPT !.ph = "stopped", !.out = "abandoned"]
                           ELSE IF res.lb = "fence"
                                THEN IF op[o].tries < MaxRetries /\ Basis(st[T]).lay = bas.lay
                                     THEN [@ EXCEPT !.tries = @ + 1, !.bas = Basis(st[T]), !.fl = @ \cup {res.lb}]
                                     ELSE [@ EXCEPT !.ph = "abandon", !.fl = @ \cup {res.lb}]
                           ELSE IF res.lb \in {"blobset", "attempt", "layout"}
                                THEN [@ EXCEPT !.ph = "abandon", !.fl = @ \cup {res.lb}]
                           ELSE [@ EXCEPT !.ph = "done", !.out = "violation", !.fl = @ \cup {res.lb}]]
    /\ UNCHANGED <<net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* M-OP-COMMIT-MOVE (9.9): the final commit of MOVE PARTITION q TO TABLE on
\* the bases bas of the target and sb of the source: the record, COMMIT-
\* BLOBSET(b'), LAYOUT-CHECK and FENCE-CHECK(q) of the target as for ATTACH;
\* in the source the removal of every source record at version 0,
\* FENCE-CHECK(q), PATCH-FENCE-BUMP(q); ADD-PART of the copies; one group in
\* each log.  Failures of the operations on the source ("srcpart",
\* "srcfence", "srcpfence"): the owner applies the source's log to its tip and
\* chooses the sources again; the others as for ATTACH.
Relabel(ops, lb) == [i \in 1..Len(ops) |-> [ops[i] EXCEPT !.lb = lb]]
OpCommitMove(o) ==
    /\ op[o].ph = "commit" /\ OW[o].t = "move"
    /\ (~LiveNodes \/ "NODE_NO_LOG_CHECK" \in Bugs \/ OpCurrent(o))
    /\ LET q    == OW[o].q
           X    == SrcT(o)
           T    == TgtT(o)
           bas  == op[o].bas
           sb   == op[o].sb
           b    == CopyBs(o)
           own  == Copies(o, "cp")
           \* Written for the layout of the target.
           recs == [i \in 1..Len(own) |-> [own[i] EXCEPT !.bss = {b} \cup @, !.lay = bas.lay]]
           ops  == << Op("set", OpRec(o), op[o].w, [st |-> "committed", pin |-> op[o].P], "guard") >>
                   \o [CommitBlobset(b) EXCEPT ![1].lb = "blobset"]
                   \o LayoutCheck(T, bas.lay)
                   \o FenceCheck(T, bas.fen, bas.tf, {q})
                   \o (IF "MOVE_NO_CONSUME" \in Bugs THEN <<>>
                       ELSE MapCat(SeqOf(DOMAIN op[o].src), LAMBDA u :
                              << Op("remove", <<"part", u>>, IF "MOVE_ANY_VERSION" \in Bugs THEN -1 ELSE 0, "", "srcpart") >>))
                   \o (IF "MOVE_NO_FENCE_CHECK" \in Bugs THEN <<>> ELSE Relabel(FenceCheck(X, sb.fen, sb.tf, {q}), "srcfence"))
                   \o (IF "MOVE_NO_PATCH_FENCE" \in Bugs THEN <<>> ELSE FenceBump(X, "pfen", sb.pfen, {q}, "srcpfence"))
                   \o MapCat(recs, LAMBDA r : AddPart(r, r.bss))
                   \o Group(X, IF "MOVE_NO_PATCH_FENCE" \in Bugs
                               THEN [HD EXCEPT !.type = "MOVE", !.cid = o, !.src = DOMAIN op[o].src, !.l = op[o].slay]
                               ELSE [HD EXCEPT !.type = "MOVE", !.cid = o, !.src = DOMAIN op[o].src, !.l = op[o].slay,
                                               !.Q = {q}, !.fv = [x \in {q} |-> Bump(sb.pfen[q])]], <<>>)
                   \o Group(T, [HD EXCEPT !.type = "ATTACH", !.cid = o], recs)
           res  == MultiLogs(ops, zk, log, T)
           new(t) == ApplyNew(t, [lg |-> res.lgs[t]], Len(log[t]))
       IN /\ zk' = res.zk
          /\ log' = res.lgs
          /\ st' = [st EXCEPT ![X] = new(X), ![T] = new(T)]
          /\ op' = [op EXCEPT ![o] =
                      IF res.ok THEN [@ EXCEPT !.ph = "release", !.w = @ + 1, !.k = 1, !.out = "applied",
                                               !.fl = @ \cup (IF LiveNodes /\ ~OpCurrent(o) THEN {"lost-write"} ELSE {})]
                      ELSE IF res.lb = "guard" THEN [@ EXCEPT !.ph = "stopped", !.out = "abandoned"]
                      ELSE IF res.lb \in {"srcpart", "srcfence", "srcpfence"} /\ op[o].tries < MaxRetries
                           THEN [@ EXCEPT !.ph = "apply", !.tries = @ + 1, !.pos = Tip(X),
                                          !.mem = IF LiveNodes THEN log[X] ELSE @, !.fl = @ \cup {res.lb, "reselect"}]
                      ELSE IF res.lb = "fence" /\ op[o].tries < MaxRetries /\ Basis(st[T]).lay = bas.lay
                           THEN [@ EXCEPT !.tries = @ + 1, !.bas = Basis(st[T]), !.fl = @ \cup {res.lb}]
                      ELSE IF res.lb \in {"fence", "blobset", "attempt", "layout", "srcpart", "srcfence", "srcpfence"}
                           THEN [@ EXCEPT !.ph = "abandon", !.fl = @ \cup {res.lb}]
                      ELSE [@ EXCEPT !.ph = "done", !.out = "violation", !.fl = @ \cup {res.lb}]]
    /\ UNCHANGED <<net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* Part 3, a copy across Keeper clusters (9.4): M-OP-START of the copy
\* record T_t/ops/<o'> and M-INTENT of the copy's blobset b' on the
\* target's cluster (each one multi that succeeds: new nodes), then the
\* data is copied while the source's references hold it.
OpCopyStart(o) ==
    /\ op[o].ph = "cstart" /\ IntentOK(zk)
    /\ zk' = Intent(zk @@ (<<"cop", o>> :> [v |-> 0, d |-> [st |-> "running", pin |-> -1], cz |-> 0]), CopyBs(o))
    /\ op' = [op EXCEPT ![o] = [@ EXCEPT !.ph = "ccommit", !.cw = 0, !.bas = Basis(st[TgtT(o)])]]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* M-ATTACH-COPY: set the copy record v<w'> committed (the guard),
\* COMMIT-BLOBSET(b'), LAYOUT-CHECK and FENCE-CHECK(q) (for REPLACE, "copyRep":
\* FENCE-BUMP(q)) on the target, ADD-PART of every copy with {b'}, the group
\* (ATTACH, or DROP_RANGE of q).  Failures: the guard: GC abandoned the copy,
\* stop; FENCE-*: retry on a new basis, as M-OP-COMMIT-*; COMMIT-BLOBSET and
\* LAYOUT-CHECK: definitive: the owner abandons b' (unless GC did), the copy
\* record, and the operation; 5: violation.
OpCopyCommit(o) ==
    /\ op[o].ph = "ccommit"
    /\ LET q    == OW[o].q
           T    == TgtT(o)
           b    == CopyBs(o)
           bas  == op[o].bas
           rep  == "copyRep" \in On
           recs == [i \in 1..Len(Copies(o, "cc")) |-> [Copies(o, "cc")[i] EXCEPT !.bss = {b}]]
           ops  == << Op("set", <<"cop", o>>, IF "OP_COPY_ANY_VERSION" \in Bugs THEN -1 ELSE op[o].cw,
                         [st |-> "committed", pin |-> -1], "guard") >>
                   \o [CommitBlobset(b) EXCEPT ![1].lb = "blobset"]
                   \o LayoutCheck(T, bas.lay)
                   \o (IF rep THEN FenceBump(T, "fen", bas.fen, {q}, "fence") ELSE FenceCheck(T, bas.fen, bas.tf, {q}))
                   \o MapCat(recs, LAMBDA r : AddPart(r, {b}))
                   \o Group(T, IF rep THEN [HD EXCEPT !.type = "DROP_RANGE", !.cid = o, !.Q = {q},
                                                      !.fv = [x \in {q} |-> Bump(bas.fen[q])]]
                               ELSE [HD EXCEPT !.type = "ATTACH", !.cid = o], recs)
           res  == Multi(ops, zk, log[T])
           giveUp == Multi((IF BsSt(b) = "writing" THEN AbandonOps(b) ELSE <<>>)
                           \o << Op("set", <<"cop", o>>, op[o].cw, [st |-> "abandoned", pin |-> -1], "guard") >>,
                           zk, log[T])
       IN IF res.ok
          THEN /\ zk' = res.zk
               /\ log' = [log EXCEPT ![T] = res.lg]
               /\ st' = [st EXCEPT ![T] = ApplyNew(T, res, Len(log[T]))]
               /\ op' = [op EXCEPT ![o] = [@ EXCEPT !.ph = "cdone", !.cw = @ + 1, !.out = "applied"]]
          ELSE /\ UNCHANGED <<log, st>>
               /\ IF res.lb = "guard" THEN /\ op' = [op EXCEPT ![o].ph = "stopped", ![o].out = "abandoned"]
                                           /\ UNCHANGED zk
                  ELSE IF res.lb = "fence" /\ op[o].tries < MaxRetries /\ Basis(st[T]).lay = bas.lay
                  THEN /\ op' = [op EXCEPT ![o].tries = @ + 1, ![o].bas = Basis(st[T]), ![o].fl = @ \cup {res.lb}]
                       /\ UNCHANGED zk
                  ELSE IF res.lb \in {"blobset", "attempt", "layout", "fence"}
                  THEN /\ zk' = IF giveUp.ok THEN giveUp.zk ELSE zk
                       /\ op' = [op EXCEPT ![o].ph = "abandon", ![o].fl = @ \cup {res.lb}]
                  ELSE /\ op' = [op EXCEPT ![o].ph = "done", ![o].out = "violation", ![o].fl = @ \cup {res.lb}]
                       /\ UNCHANGED zk
    /\ UNCHANGED <<net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* M-OP-DONE (9.5): set the source's record v<w> committed; then
\* M-OP-RELEASE and M-OP-FINISH.  ZBADVERSION: GC abandoned the operation
\* (harmless after the target's commit, which depends only on b'); stop.
OpDone(o) ==
    /\ op[o].ph = "cdone"
    /\ LET res == Multi(<< Op("set", OpRec(o), op[o].w, [st |-> "committed", pin |-> op[o].P], "guard") >>,
                        zk, log[SrcT(o)])
       IN /\ zk' = res.zk
          /\ op' = [op EXCEPT ![o] = IF res.ok THEN [@ EXCEPT !.ph = "release", !.w = @ + 1, !.k = 1]
                                     ELSE [@ EXCEPT !.ph = "stopped", !.fl = @ \cup {"donefail"}]]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* M-OP-FINISH of the copy record on the target's cluster: remove v<w'>.
\* ZBADVERSION or ZNONODE: GC abandoned it and cleans it up; stop.
OpCopyFinish(o) ==
    /\ op[o].ph = "cfinish"
    /\ LET res == Multi(<< Op("remove", <<"cop", o>>, op[o].cw, "", "guard") >>, zk, log[TgtT(o)])
       IN /\ zk' = res.zk
          /\ op' = [op EXCEPT ![o].ph = IF res.ok THEN "done" ELSE "stopped"]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* M-OP-RELEASE (9.5), per batch: check v<w'>, remove refs/op-<o>, remove the
\* batch, create the released record; then M-OP-FINISH: remove batches,
\* remove the record v<w'> (which releases the pin).  ZBADVERSION: GC
\* abandoned the operation and took over its cleanup.  The check has no
\* mutant: the removal of the batch already makes the owner's release and
\* GC's cleanup of a batch exclusive, so the check only stops the owner.  M-OP-FINISH fails
\* on its first operation if GC abandoned a committed operation and removed
\* its batches already: the owner reads the record, and stops if it is no
\* longer at v<w'> (any other failure is a violation).  A copy then
\* removes its copy record.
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
           res == Multi(ops, zk, log[SrcT(o)])
           mine == OpRec(o) \in DOMAIN zk /\ zk[OpRec(o)].v = op[o].w
       IN /\ zk' = res.zk
          /\ op' = [op EXCEPT ![o] =
                       IF res.ok THEN (IF fin THEN [@ EXCEPT !.ph = IF OW[o].t = "copy" THEN "cfinish" ELSE "done"]
                                       ELSE [@ EXCEPT !.k = k + 1])
                       ELSE IF res.lb = "guard" \/ ~mine THEN [@ EXCEPT !.ph = "stopped"]
                       ELSE [@ EXCEPT !.ph = "done", !.out = "violation", !.fl = @ \cup {res.lb}]]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* M-OP-BACKUP-CONVERT (9.7), per batch: check v<w>, create the backup batch,
\* create refs/backup-<id>, remove refs/op-<o>, remove the op batch.
OpConvert(o) ==
    /\ op[o].ph = "convert"
    /\ (~LiveNodes \/ "NODE_NO_LOG_CHECK" \in Bugs \/ OpCurrent(o))
    /\ LET k    == op[o].k
           b    == op[o].B[k]
           ops  == (IF "OP_CONVERT_NO_CHECK" \in Bugs THEN <<>> ELSE << Op("check", OpRec(o), op[o].w, "", "guard") >>)
                   \o << Op("create", <<"bkbk", o, k>>, 0, [bss |-> {b}], "batch"),
                      Op("create", <<"ref", b, BkRef(o)>>, 0, "", "ref"),
                      Op("remove", <<"ref", b, OpRef(o)>>, -1, "", "ref"),
                      Op("remove", <<"opbk", o, k>>, -1, "", "batch") >>
           res  == Multi(ops, zk, log[SrcT(o)])
           last == k = Len(op[o].B)
       IN /\ zk' = res.zk
          /\ op' = [op EXCEPT ![o] =
                       IF res.ok THEN [@ EXCEPT !.k = IF last THEN 1 ELSE k + 1,
                                                !.ph = IF last THEN "activate" ELSE "convert",
                                                !.fl = @ \cup (IF LiveNodes /\ ~OpCurrent(o) THEN {"lost-write"} ELSE {})]
                       ELSE IF res.lb = "guard" THEN [@ EXCEPT !.ph = "stopped", !.out = "abandoned"]
                       ELSE [@ EXCEPT !.ph = "done", !.out = "violation", !.fl = @ \cup {res.lb}]]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* M-BACKUP-ACTIVATE (9.7): set the record v<w> committed, set the backup v0
\* active (after the backup's metadata, with the catalog state at position
\* sp, was written); then M-OP-FINISH.
OpActivate(o) ==
    /\ op[o].ph = "activate"
    /\ (~LiveNodes \/ "NODE_NO_LOG_CHECK" \in Bugs \/ OpCurrent(o))
    /\ LET g   == IF "OP_ACTIVATE_ANY_VERSION" \in Bugs THEN -1 ELSE op[o].w
           res == Multi(<< Op("set", OpRec(o), g, [st |-> "committed", pin |-> op[o].P], "guard"),
                           Op("set", <<"bk", o>>, 0, [st |-> "active", by |-> ""], "backup") >>, zk, log[SrcT(o)])
       IN /\ zk' = res.zk
          /\ op' = [op EXCEPT ![o] =
                       IF res.ok THEN [@ EXCEPT !.ph = "bfinish", !.w = @ + 1, !.out = "applied",
                                                !.fl = @ \cup (IF LiveNodes /\ ~OpCurrent(o) THEN {"lost-write"} ELSE {})]
                       ELSE IF res.lb = "guard" THEN [@ EXCEPT !.ph = "stopped", !.out = "abandoned"]
                       ELSE [@ EXCEPT !.ph = "done", !.out = "violation", !.fl = @ \cup {res.lb}]]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* M-OP-FINISH of the backup operation: remove batches, remove the record.
\* ZBADVERSION: GC abandoned the committed operation and removes it; the
\* backup stays active.
OpBkFinish(o) ==
    /\ op[o].ph = "bfinish"
    /\ LET res == Multi(<< Op("remove", <<"opb", o>>, -1, "", "batches"),
                           Op("remove", OpRec(o), op[o].w, "", "guard") >>, zk, log[SrcT(o)])
       IN /\ zk' = res.zk
          /\ op' = [op EXCEPT ![o].ph = "backed"]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* M-OP-START (9.4) of the restore record, after reading the backup active
\* with version y; the basis of the restore is taken now.
OpRestoreStart(o) ==
    /\ op[o].ph = "backed" /\ "restore" \in On
    /\ IF <<"bk", o>> \in DOMAIN zk /\ zk[<<"bk", o>>].d.st = "active"
       THEN /\ zk' = Multi(<< Op("create", <<"rop", o>>, 0, [st |-> "running", batch |-> 0], "guard") >>,
                           zk, log[SrcT(o)]).zk
            /\ op' = [op EXCEPT ![o] = [@ EXCEPT !.ph = "restore", !.rw = 0, !.y = zk[<<"bk", o>>].v,
                                                 !.bas = Basis(st[SrcT(o)])]]
       ELSE /\ op' = [op EXCEPT ![o].ph = "restored", ![o].rout = "noBackup"]
            /\ UNCHANGED zk
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* Ends the restore record: M-OP-ABANDON-OWN, or M-OP-FINISH.
RestoreEnd(o, abandon) ==
    LET n   == <<"rop", o>>
        res == Multi(IF abandon
                     THEN << Op("set", n, op[o].rw, [st |-> "abandoned", batch |-> 0], "guard") >>
                     ELSE << Op("remove", n, op[o].rw, "", "guard") >>, zk, log[SrcT(o)])
    IN /\ zk' = res.zk
       /\ op' = [op EXCEPT ![o] = [@ EXCEPT !.ph = "restored",
                                            !.rabAt = IF abandon /\ res.ok THEN Len(log[SrcT(o)]) ELSE @]]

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
    /\ LET T    == SrcT(o)
           bas  == op[o].bas
           recs == Copies(o, "rs")
           ok   == \A u \in DOMAIN op[o].src : op[o].src[u].lay >= bas.lastConv
           g    == IF "RESTORE_ANY_VERSION" \in Bugs THEN -1 ELSE op[o].rw
           ops  == << Op("set", <<"rop", o>>, g, [st |-> "running", batch |-> 1], "guard") >>
                   \o (IF "RESTORE_NO_BACKUP_CHECK" \in Bugs THEN <<>>
                       ELSE << Op("check", <<"bk", o>>, op[o].y, "", "backup") >>)
                   \o LayoutCheck(T, bas.lay)
                   \o MapCat(recs, LAMBDA r : AddPart(r, r.bss))
                   \o Group(T, [HD EXCEPT !.type = "ATTACH", !.cid = "r" \o o], recs)
           res  == Multi(ops, zk, log[T])
       IN IF ~ok THEN /\ op' = [op EXCEPT ![o].ph = "rabandon", ![o].rout = "refused"]
                      /\ UNCHANGED <<log, st, zk>>
          ELSE /\ zk' = res.zk
               /\ log' = [log EXCEPT ![T] = res.lg]
               /\ st' = [st EXCEPT ![T] = ApplyNew(T, res, Len(log[T]))]
               /\ op' = [op EXCEPT ![o] =
                           IF res.ok THEN [@ EXCEPT !.ph = "rfinish", !.rw = @ + 1, !.rout = "applied"]
                           ELSE IF res.lb = "guard" THEN [@ EXCEPT !.ph = "restored", !.rout = "abandoned"]
                           ELSE IF res.lb \in {"backup", "layout"}
                                THEN [@ EXCEPT !.ph = "rabandon", !.rout = "failed", !.fl = @ \cup {res.lb}]
                           ELSE [@ EXCEPT !.ph = "restored", !.rout = "violation", !.fl = @ \cup {res.lb}]]
    /\ UNCHANGED <<net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* M-BACKUP-DELETE (9.7) by the backup's owner (adversary "bkdel": at any
\* time while it is active).
BkDelete(o) ==
    /\ "bkdel" \in On /\ <<"bk", o>> \in DOMAIN zk /\ zk[<<"bk", o>>].d.st = "active"
    /\ zk' = Multi(<< Op("set", <<"bk", o>>, zk[<<"bk", o>>].v, [st |-> "deleting", by |-> "owner"], "backup") >>,
                   zk, log[SrcT(o)]).zk
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, op, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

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
    /\ zk[<<"bk", o>>].d.by = "gc" => \E g \in GCs : GCRun(g)
    /\ LET n     == <<"bk", o>>
           yd    == zk[n].v
           g0    == CHOOSE g \in GCs : zk[n].d.by = "gc" => GCRun(g)
           fence == IF zk[n].d.by = "gc" THEN GCFence(g0) ELSE <<>>
       IN \E ops \in IF BkBatchNodes(o) # {}
                     THEN {fence \o BkReleaseOps(o, bn, n, yd) : bn \in BkBatchNodes(o)}
                     ELSE {fence \o << Op("remove", <<"bkb", o>>, -1, "", "batches"),
                                       Op("remove", n, yd, "", "backup") >>} :
             LET res == Multi(ops, zk, log[SrcT(o)])
             IN /\ zk' = res.zk
                /\ op' = IF res.ok \/ FenceFail(res) THEN op ELSE [op EXCEPT ![o].fl = @ \cup {"bkfail"}]
    /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* An owner that has pinned but not selected its sources finds the lost log and ends the operation; the command can
\* be retried. An owner that already selected them is protected by the operation record and the final commit checks.
OpLogCheck(o) ==
    /\ LiveNodes /\ "NODE_NO_LOG_CHECK" \notin Bugs /\ op[o].ph = "apply" /\ ~OpCurrent(o)
    /\ op' = [op EXCEPT ![o] = [@ EXCEPT !.ph = "stopped", !.out = "refused", !.fl = @ \cup {"logcheck"}]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

\* The CheckStat of the source entry in M-OP-REF, M-OP-BACKUP-CONVERT, M-BACKUP-ACTIVATE, or the final commit.
OpSourceGuard(o) ==
    /\ LiveNodes /\ "NODE_NO_LOG_CHECK" \notin Bugs /\ op[o].ph \in {"ref", "commit", "convert", "activate"}
    /\ ~OpCurrent(o)
    /\ op' = [op EXCEPT ![o] = [@ EXCEPT !.ph = "stopped", !.out = "refused", !.fl = @ \cup {"logcheck"}]]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>

OpNext(o) ==
    \/ OpPin(o) \/ OpApply(o) \/ OpSelect(o) \/ OpLogCheck(o) \/ OpSourceGuard(o) \/ OpRefBatch(o) \/ OpIntent(o) \/ OpCommit(o) \/ OpCommitMove(o) \/ OpRelease(o)
    \/ OpConvert(o) \/ OpActivate(o) \/ OpBkFinish(o) \/ OpRestoreStart(o) \/ OpRestore(o)
    \/ OpCopyStart(o) \/ OpCopyCommit(o) \/ OpDone(o) \/ OpCopyFinish(o)
    \/ /\ op[o].ph = "abandon"
       /\ OpAbandonOwn(o, "notApplied")
       /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>
    \/ /\ op[o].ph \in {"rfinish", "rabandon"}
       /\ RestoreEnd(o, op[o].ph = "rabandon")
       /\ UNCHANGED <<log, st, net, cl, lost, gc, rd, objs, del, ldel, dead, sc, ms, ks, hv, nd>>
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
    /\ "lostIntent" \in On /\ UsesBlobset(c) /\ W[c].t # "worker" /\ cl[c].ph = "init" /\ ~cl[c].li
    /\ net' = net @@ (<<c, 0>> :> IntentOps(<<c, 0>>))
    /\ cl' = [cl EXCEPT ![c].li = TRUE]
    /\ UNCHANGED <<log, st, zk, lost>>
    /\ UNCHANGED p2vars /\ UNCHANGED p3vars

\* The self-cleanup (8.3): the process abandons (M-ABANDON-OWN) a writing
\* attempt of its own that it does not track: the lost intent.
SelfClean(c) ==
    /\ "lostIntent" \in On /\ BsSt(<<c, 0>>) = "writing"
    /\ zk' = Multi(AbandonOps(<<c, 0>>), zk, log[TB(c)]).zk
    /\ cl' = [cl EXCEPT ![c].fl = @ \cup {"selfclean"}]
    /\ UNCHANGED <<log, st, net, lost>>
    /\ UNCHANGED p2vars /\ UNCHANGED p3vars

\* "zombie": a writer whose attempt was abandoned (or abandoned and removed)
\* goes on writing objects of it (recorded in the journal first, design 5.6).
ZombieWrite(c) ==
    /\ "zombie" \in On /\ UsesBlobset(c) /\ ~cl[c].zw /\ cl[c].bs # <<>>
    /\ BsSt(cl[c].bs) = "abandoned" \/ (BsSt(cl[c].bs) = "none" /\ ~InLog(c))
    /\ objs' = objs \cup {cl[c].bs}
    /\ cl' = [cl EXCEPT ![c].zw = TRUE]
    /\ UNCHANGED <<log, st, zk, net, lost, gc, rd, op, del, ldel, dead>>
    /\ UNCHANGED p3vars

-----------------------------------------------------------------------------
(***************************************************************************)
(* Part 3, adversary 5: Keeper restored from an older backup.  KBackup     *)
(* takes a backup of every Keeper node (the logs included) at any time;    *)
(* KRestore replaces Keeper with it later.  The requests in flight are     *)
(* lost (the old servers are gone) and every waiting client resolves its   *)
(* outcome; the processes keep their memory (GC its round, its w_gen, its  *)
(* applied positions).  The objects of the blobsets that only the lost     *)
(* history knows stay in the object storage without a node (objs).  Each   *)
(* configuration chooses where the restore point lies: "kA" before the    *)
(* last gc_generation bump, "kB" after it (in the last round or after     *)
(* it).  "kIdle" restricts the restore to times when no GC round is in     *)
(* progress (as when every GC process noticed the restore as a session    *)
(* loss and ended its round); "kQuiet" restricts kB to the restore points *)
(* that the snapshot check of 8.5 can detect (no GC round in progress, a  *)
(* snapshot beyond the restore point in the meta store, and no request in *)
(* progress, so no commit overtakes it); "kNoOpen" excludes the restore     *)
(* points at which a blobset was writing that the lost history committed;  *)
(* "kLatch" adds the runbook rule                                          *)
(* (P6.3: the operator creates the latch in the restored Keeper before GC *)
(* starts again).  Fields of ks:                                           *)
(*   ph    "none" | "taken" | "restored"; zk, log, st, ldel: the backup    *)
(*   gen   the generation at the backup                                    *)
(*   new   the blobsets committed at the restore that were not committed   *)
(*         at the backup: the data written after the restore point, which  *)
(*         design 5.6 keeps recoverable from the object storage once GC    *)
(*         stops                                                           *)
(*   dec   the blobsets whose deletion the lost history had decided        *)
(*         (deleting or abandoned) at the restore                          *)
(*   d0    the blobsets deleted before the restore                         *)
(*   inr   a GC round was in progress at the restore                       *)
(*   bir   a GC round was in progress at the backup (the restore point     *)
(*         lies inside a round)                                            *)
(*   car   "rec": the pairs <<row, blobset>> of the lost history: the      *)
(*         blobsets that held a row at the restore, their objects not     *)
(*         deleted (an update counts as the row <<"upd", client>>)         *)
(***************************************************************************)
KS0 == [ph |-> "none", zk |-> EmptyFcn, log |-> EmptyFcn, st |-> EmptyFcn, ldel |-> EmptyFcn, gen |-> 0,
        new |-> {}, dec |-> {}, d0 |-> {}, inr |-> FALSE, bir |-> FALSE, car |-> {}]
\* <<row, blobset>>: the active parts, and the blobsets of the committed
\* inserts, whose parts may be merged already.
InsRows(c) == UNION {{<<h, c>> : h \in cl[c].prm.parts[i].subs} : i \in 1..Len(cl[c].prm.parts)}
Carriers ==
    UNION {UNION {{<<r, b>> : r \in DOMAIN st[t].act[u].rows \cup (IF st[t].act[u].patch THEN {<<"upd", u[1]>>} ELSE {}),
                              b \in st[t].act[u].bss} : u \in DOMAIN st[t].act} : t \in Tables}
    \cup UNION {{<<r, cl[c].bs>> : r \in InsRows(c)} : c \in {x \in Clients : W[x].t = "insert" /\ InLog(x)}}
KBackup ==
    /\ "kbackup" \in On /\ ks.ph = "none"
    /\ "purgeMid" \in On => \E g \in GCs, t \in Tables : gc[g].pg[t] # -1 /\ DropSt(t) = "dropped"
    /\ ks' = [ks EXCEPT !.ph = "taken", !.zk = zk, !.log = log, !.st = st, !.ldel = ldel, !.gen = zk[<<"gen">>].d.g,
                        !.bir = \E g \in GCs : gc[g].rd = "round"]
    /\ UNCHANGED <<log, st, zk, net, cl, lost, gc, rd, op, objs, del, ldel, dead, sc, ms, hv, nd>>
KRestore ==
    /\ ks.ph = "taken"
    /\ "purgeMid" \in On => \E g \in GCs, t \in Tables : PurgeActive(g, t)
    /\ "kA" \in On => zk[<<"gen">>].d.g > ks.gen
    /\ "kB" \in On => zk[<<"gen">>].d.g = ks.gen
    /\ "kIdle" \in On \/ "kQuiet" \in On => \A g \in GCs : gc[g].rd = "idle"
    /\ "kNoOpen" \in On => \A b \in NodeBs : BsSt(b) = "committed" /\ <<"bs", b>> \in DOMAIN ks.zk
                                              => ks.zk[<<"bs", b>>].d.st # "writing"
    /\ "kQuiet" \in On => /\ \A c \in Clients : cl[c].ph = "done"
                         /\ \E t \in Tables : ms.snap[t] > Len(ks.log[t]) - 1
    /\ LET lostBs == {b \in NodeBs : <<"bs", b>> \notin DOMAIN ks.zk}
       IN /\ zk' = IF "kLatch" \in On THEN ks.zk @@ (<<"latch">> :> [v |-> 0, d |-> [why |-> "runbook"], cz |-> 0])
                   ELSE ks.zk
          /\ log' = ks.log
          /\ st' = ks.st
          /\ ldel' = ks.ldel
          /\ net' = EmptyFcn
          /\ cl' = [c \in Clients |-> IF cl[c].ph = "wait"
                                      THEN [cl[c] EXCEPT !.ph = "resolve", !.unk = @ \/ cl[c].rk \in {"commit", "claim"},
                                                         !.fl = @ \cup {"restore"}]
                                      ELSE cl[c]]
          /\ objs' = objs \cup lostBs
          /\ ks' = [ks EXCEPT !.ph = "restored",
                              !.new = {b \in NodeBs : BsSt(b) = "committed"
                                                     /\ ~(<<"bs", b>> \in DOMAIN ks.zk
                                                          /\ ks.zk[<<"bs", b>>].d.st = "committed")},
                              !.dec = {b \in NodeBs : BsSt(b) \in {"deleting", "abandoned"}},
                              !.d0 = del,
                              !.car = IF RecOn THEN {x \in Carriers : x[2] \notin del} ELSE {},
                              !.inr = \E g \in GCs : gc[g].rd = "round"]
          /\ rd' = IF LiveNodes THEN rd ELSE [x \in Readers |->
                      IF /\ rd[x].ph \in {"gate", "serve"} /\ rd[x].pos <= Len(ks.log[RT]) - 1
                         /\ RNode(x) \in DOMAIN ks.zk /\ SesAlive(x)
                      THEN rd[x]
                      ELSE [rd[x] EXCEPT !.ph = "off", !.pos = -1, !.qp = -1, !.qu = {}, !.qb = {}]]
          /\ op' = IF LiveNodes THEN op ELSE [o \in Ops |-> IF op[o].ph = "init" THEN [op[o] EXCEPT !.pos = 0]
                                  ELSE IF op[o].ph = "done" THEN op[o] ELSE [op[o] EXCEPT !.ph = "stopped"]]
    /\ UNCHANGED <<lost, gc, del, dead, sc, ms, hv, nd>>

\* Keeper processes a request in flight.  Bound (part 3): an M-TABLE-CREATE
\* that arrives after M-TABLE-PURGE removed its table (a replica replaying
\* the CREATE entry late) would start a second instance of the table, with
\* a new log from sequence number 0; the model has one instance per table,
\* so such a request is never delivered (11.4: the new catalog is empty,
\* and the DROP entry that follows purges it again).
Deliver(k) ==
    IF k[1] \in Clients THEN /\ ~(W[k[1]].t = "create" /\ TB(k[1]) \in hv.purged)
                             /\ DeliverC(k) /\ UNCHANGED p2vars /\ UNCHANGED <<sc, ms, ks, nd>>
    ELSE IF k[1] \in Readers THEN RdDeliver(k)
    ELSE IF k[1] \in GCs \cup Scheds THEN LDeliver(k)
    ELSE NodeDeliver(k)

-----------------------------------------------------------------------------
\* Keeper nodes of a table as M-TABLE-CREATE creates them (without the log
\* entry), and of the root as M-BOOTSTRAP does; the writer node's record.
TableNodes(t) ==
    [n \in {<<"meta", t>>, <<"lay", t>>, <<"mf", t>>, <<"tf", t>>, <<"logn", t>>} |-> [v |-> 0, d |-> "", cz |-> 0]]
    @@ (<<"attachments", t>> :> [v |-> 0, d |-> "", cz |-> 0])
    @@ (<<"attachment", t, "db">> :> [v |-> 0, d |-> "", cz |-> 0])
    @@ (<<"gch", t>> :> [v |-> 0, d |-> [pos |-> 0], cz |-> 0])
    @@ (<<"rdrs", t>> :> [v |-> 0, d |-> "", cz |-> 0])
    @@ (<<"snap", t>> :> [v |-> 0, d |-> [S |-> 0, T |-> 0], cz |-> 0])
    @@ (<<"aq", t>> :> [v |-> 0, d |-> [ctr |-> 0], cz |-> 0])
    @@ (<<"bmap", t>> :> [v |-> 0, d |-> [e |-> 1, hist |-> {}], cz |-> 0])
    @@ (<<"lead", SR(t)>> :> [v |-> 0, d |-> [ctr |-> 0], cz |-> 0])
    @@ (<<"T", t>> :> [v |-> 0, d |-> [by |-> "init"], cz |-> 0])
RootNodes ==
    (<<"cid">> :> [v |-> 0, d |-> [id |-> "init"], cz |-> 0])
    @@ (<<"gen">> :> [v |-> 0, d |-> [g |-> 0], cz |-> 0])
    @@ (<<"clock">> :> [v |-> 0, d |-> "", cz |-> 0])
    @@ (<<"lead", "gc">> :> [v |-> 0, d |-> [ctr |-> 0], cz |-> 0])
NodeNodes ==
    (NodeRec :> [v |-> 0, d |-> [inc |-> 1, p |-> 1], cz |-> 0]) @@ (<<"attc">> :> [v |-> 0, d |-> "", cz |-> 0])
InitTables == Tables \ Fresh
TablesNodes ==
    LET D == UNION {DOMAIN TableNodes(t) : t \in InitTables}
    IN [n \in D |-> TableNodes(CHOOSE t \in InitTables : n \in DOMAIN TableNodes(t))[n]]

HV0 == [top |-> [r \in {"gc"} \cup {SR(t) : t \in Tables} |-> -1], ovl |-> FALSE, gcw |-> {}, adone |-> {},
        dc |-> {}, lbad |-> {}, purged |-> {}]
MS0 == [cid |-> "", gen |-> -1, snap |-> [t \in Tables |-> 0], tomb |-> {}, rec |-> {}]

Init ==
    /\ log = [t \in Tables |-> IF t \in Fresh THEN <<>> ELSE << [HD EXCEPT !.type = "CREATE_TABLE", !.cid = "create"] >>]
    /\ st = [t \in Tables |-> IF t \in Fresh THEN Empty ELSE [Empty EXCEPT !.pos = 0]]
    /\ zk = (IF Unbooted THEN EmptyFcn ELSE RootNodes) @@ NodeNodes @@ TablesNodes
    /\ net = EmptyFcn
    /\ cl = [c \in Clients |-> CInit]
    /\ lost = 0
    /\ gc = [g \in GCs |-> GC0]
    /\ rd = [x \in Readers |-> RD0]
    /\ op = [o \in Ops |-> OP0]
    /\ objs = {}
    /\ del = {}
    /\ ldel = [t \in Tables |-> 0]
    /\ dead = {}
    /\ sc = [x \in GCs \cup Scheds |-> SC0]
    /\ ms = MS0
    /\ ks = KS0
    /\ hv = HV0
    /\ nd = ND0

Next ==
    \/ /\ \E c \in Clients : \/ Start(c) \/ MergeSend(c) \/ Resolve(c) \/ Retry(c) \/ Dedup(c) \/ AttachDbCheck(c)
                             \/ DedupClear(c) \/ ConnLoss(c) \/ WorkerCommit(c) \/ WorkerRelease(c)
       /\ UNCHANGED p2vars /\ UNCHANGED p3vars
    \/ \E c \in Clients : LostIntent(c) \/ SelfClean(c) \/ ZombieWrite(c) \/ RecWrite(c) \/ RecConfirm(c)
    \/ \E k \in DOMAIN net : Deliver(k)
    \/ \E g \in GCs : GCNext(g)
    \/ \E x \in Readers : RdNext(x)
    \/ \E n \in ReaderNodes(zk) : ReExpire(n)
    \/ \E o \in Ops : OpNext(o)
    \/ \E x \in GCs \cup Scheds : LeadNext(x)
    \/ \E n \in AllCands : ReExpireCand(n)
    \/ \E s \in Scheds : SchedNext(s)
    \/ NodeNext
    \/ KBackup \/ KRestore

Spec == Init /\ [][Next]_vars

StateConstraint == \A t \in Tables : Len(log[t]) <= MaxLog

\* Liveness (part 3): with the server closing a re-registered session again
\* (weak fairness of ReExpire), a reader node that a late registration of a
\* closed session created (K11) is eventually removed, so it cannot hold the
\* horizon back forever.
StaleNodes == {n \in ReaderNodes(zk) : <<n[2], zk[n].d.ses>> \in dead}
LSpec == Spec /\ WF_vars(\E n \in ReaderNodes(zk) : ReExpire(n))
LStaleRemoved == (StaleNodes # {}) ~> (StaleNodes = {})

-----------------------------------------------------------------------------
(***************************************************************************)
(* Invariants.  Each is checked in every reachable state.                 *)
(***************************************************************************)

\* I-LOG: the log of every table starts with CREATE_TABLE at 0 and is a
\* sequence of whole groups, a header followed by its k part nodes, created
\* by one multi each.
RECURSIVE WF(_, _)
WF(t, s) == IF s >= Len(log[t]) THEN TRUE
            ELSE LET h == log[t][s + 1] IN
                 /\ h.kind = "H"
                 /\ s + h.k <= Len(log[t]) - 1
                 /\ \A j \in 1..h.k : log[t][s + 1 + j].kind = "P"
                 /\ WF(t, s + h.k + 1)
InvLogWellFormed ==
    \A t \in Tables : log[t] # <<>> => log[t][1].kind = "H" /\ log[t][1].type = "CREATE_TABLE" /\ WF(t, 0)

\* Defense in depth never fires (5.3: "by the invariants of section 6 this
\* does not happen"): every REPLACE_PARTS and DETACH consumes active parts
\* (I-PART, I-FENCE), every group's versions follow from the applied state
\* (I-BASIS), no part UUID is added twice, P < s for every PATCH.
InvNoSkippedGroup == \A t \in Tables : st[t].skipped = 0

\* Keeper agrees with the applied state at the tip of every table that is
\* not being purged: fence and version nodes, and the part records: version
\* 0 while active (or covered by a range drop and not collected by GC yet),
\* version 1 while detached (I-PART).  Part records are named by UUID: the
\* records of table t are those of its parts.
FenceNodeOK(t, fam, f) ==
    \A q \in Partitions : IF f[q] = -1 THEN <<fam, t, q>> \notin DOMAIN zk
                          ELSE <<fam, t, q>> \in DOMAIN zk /\ zk[<<fam, t, q>>].v = f[q]
PartsOf(t) == DOMAIN st[t].act \cup DOMAIN st[t].det \cup st[t].cov \cup DOMAIN st[t].rem
InvKeeperCoupled ==
    \A t \in Tables : (Live(t) /\ ~Purging(t) /\ log[t] # <<>>) =>
        LET S == st[t] IN
        /\ zk[<<"meta", t>>].v = S.meta /\ zk[<<"lay", t>>].v = S.lay
        /\ zk[<<"mf", t>>].v = S.mf /\ zk[<<"tf", t>>].v = S.tf
        /\ FenceNodeOK(t, "fen", S.fen) /\ FenceNodeOK(t, "pfen", S.pfen)
        /\ {n[2] : n \in {m \in DOMAIN zk : m[1] = "part" /\ m[2] \in PartsOf(t) /\ zk[m].v = 0}}
           = DOMAIN S.act \cup (S.cov \ Col)
        /\ {n[2] : n \in {m \in DOMAIN zk : m[1] = "part" /\ m[2] \in PartsOf(t) /\ zk[m].v = 1}} = DOMAIN S.det

\* Exactly once: no commit is in the log twice; a committer reports "applied"
\* only for a commit in the log, and a commit it reported as not applied
\* never appears, now or later (the lost copies are still in flight).  Only
\* KILL_MUTATION, which has no guard, may repeat.  Part 3: a request that a
\* restarted process left behind has an unknown outcome to its user, who
\* retried it: its old attempt may still commit (once, deduplicated against
\* the retry); a zombie's request ends with an unknown outcome.
HeadersOfT(t, c) == {i \in 1..Len(log[t]) : log[t][i].kind = "H" /\ log[t][i].cid = c}
HeadersOf(c) == HeadersOfT(TB(c), c)
InvExactlyOnce ==
    \A c \in Clients :
        /\ W[c].t # "kill" => Cardinality(HeadersOf(c)) <= 1
        /\ cl[c].out = "applied" /\ W[c].t \notin {"tattach", "tmove", "tdrop", "tundrop", "dbremove", "dbrec", "dbcommit", "dbdetach",
                                                 "dbdrop", "dbgiveup", "boot", "rebalance"} => HeadersOf(c) # {}
        /\ cl[c].out \in {"notApplied", "dedup", "refused", "noop"} /\ ~cl[c].rs => HeadersOf(c) = {}

\* No committer met a failure that the invariants exclude ("violation").
InvNoViolation == \A c \in Clients : cl[c].out # "violation"

\* Block numbers (design 5.4, D10): blocks of regular parts are even, patch
\* versions 2P + 1 are odd, with P before the header; the active regular parts
\* of a partition have disjoint block ranges; mutation versions are even.
InvBlockNumbers ==
    \A t \in Tables : LET S == st[t] IN
    /\ \A u \in RegAct(S) : S.act[u].minB % 2 = 0 /\ S.act[u].maxB % 2 = 0 /\ S.act[u].minB <= S.act[u].maxB
    /\ \A u \in PatchAct(S) :
          IF S.act[u].lvl = 0 THEN S.act[u].minB = 2 * S.act[u].P + 1 /\ S.act[u].maxB = S.act[u].minB
          ELSE S.act[u].minB % 2 = 1 /\ S.act[u].maxB % 2 = 1 /\ S.act[u].minB < S.act[u].maxB
    /\ \A u1, u2 \in PatchAct(S) :
          u1 # u2 /\ S.act[u1].q = S.act[u2].q
          => S.act[u1].maxB < S.act[u2].minB \/ S.act[u2].maxB < S.act[u1].minB
    /\ \A u1, u2 \in RegAct(S) :
          u1 # u2 /\ S.act[u1].q = S.act[u2].q
          => S.act[u1].maxB < S.act[u2].minB \/ S.act[u2].maxB < S.act[u1].minB
    /\ \A m \in S.muts : m.v % 2 = 0
    /\ \A i \in 1..Len(log[t]) : log[t][i].kind = "H" /\ log[t][i].type = "PATCH" => log[t][i].P < i - 1

\* Derived property of 7.11: within a base partition, a patch committed after
\* another one has P at or after the end of the other's group, so committed
\* patch versions increase in commit order.
InvPatchOrder ==
    \A t \in Tables : \A i, j \in 1..Len(log[t]) :
        (/\ i < j
         /\ log[t][i].kind = "H" /\ log[t][i].type = "PATCH"
         /\ log[t][j].kind = "H" /\ log[t][j].type = "PATCH"
         /\ log[t][i].Q \cap log[t][j].Q # {})
        => log[t][j].P >= (i - 1) + log[t][i].k

\* P2.9 (7.2): no active patch part spans the data version of an active
\* regular part of its partition: a part has either all the updates of a
\* patch part or none.  Such a patch could be neither applied to the part nor
\* skipped (patchHasHigherDataVersion raises an exception).
InvPatchSpan ==
    \A t \in Tables : \A y \in PatchAct(st[t]), u \in RegAct(st[t]) :
        LET Y == st[t].act[y]
            X == st[t].act[u]
        IN Y.q = X.q /\ DV(Y) > DV(X) => Y.minB > DV(X)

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
              \cup Upd(S, {y \in PatchAct(S) : S.act[y].q = X.q /\ DV(S.act[y]) > DV(X)}, r)
InvRows ==
    \A t \in Tables :
    LET S == st[t]
        K == S.killed
        regs == RegAct(S)
    IN /\ \A u1, u2 \in regs : u1 # u2 => DOMAIN S.act[u1].rows \cap DOMAIN S.act[u2].rows = {}
       /\ \A d1, d2 \in DOMAIN S.det : d1 # d2 => DOMAIN S.det[d1].rows \cap DOMAIN S.det[d2].rows = {}
       /\ RowsIn(S.act, regs) = DOMAIN S.exp
       /\ RowsIn(S.det, DOMAIN S.det) = DOMAIN S.dexp
       /\ DOMAIN S.exp \cap DOMAIN S.dexp = {}
       /\ \A u \in regs : \A r \in DOMAIN S.act[u].rows : Eff(S, u, r) \ K = S.exp[r] \ K
       /\ \A d \in DOMAIN S.det : \A r \in DOMAIN S.det[d].rows :
              S.det[d].rows[r] \ K = S.dexp[r] \ K

\* I-LAYOUT: no active part (regular or patch) misses a conversion: if its
\* layout predates a committed conversion, the conversion is still pending for
\* it (above its data version, and never killed).
InvLayout ==
    \A t \in Tables : \A u \in DOMAIN st[t].act : \A cv \in st[t].convs :
        st[t].act[u].lay < cv.lay => (DV(st[t].act[u]) < cv.v /\ cv.cid \notin st[t].killed)

\* Deduplication (design 5.11): two inserts of the same sub-insert hash in a
\* partition are both in the log only if a range drop or a detach of that
\* partition that removed the first one lies between them (after which
\* M-DEDUP-CLEAR lets the same data be inserted again, as in
\* ReplicatedMergeTree; a detach removes what was committed up to its first
\* basis p0, and i - 1 is the position of the header log[t][i]), or (part 3) M-DEDUP-CLEANUP
\* removed the hash between them (the deduplication window).
GroupHashes(t, i) ==
    UNION {{<<log[t][i + j].rec.q, r[1]>> : r \in DOMAIN log[t][i + j].rec.rows} : j \in 1..log[t][i].k}
Clears(t, i, k, q) == /\ log[t][k].kind = "H"
                   /\ \/ log[t][k].type = "DROP_RANGE" /\ (log[t][k].tw \/ q \in log[t][k].Q)
                      \/ log[t][k].type \in {"DETACH", "MOVE"} /\ i - 1 <= log[t][k].p0
Cleaned(t, x, i, j) == \E e \in hv.dc : e[1] = t /\ <<e[2], e[3]>> = x /\ i <= e[4] /\ e[4] < j
InvDedup ==
    \A t \in Tables : \A i, j \in 1..Len(log[t]) :
        (/\ i < j
         /\ log[t][i].kind = "H" /\ log[t][i].type = "ADD_PARTS"
         /\ log[t][j].kind = "H" /\ log[t][j].type = "ADD_PARTS")
        => \A x \in GroupHashes(t, i) \cap GroupHashes(t, j) :
               (\E k \in (i + 1)..(j - 1) : Clears(t, i, k, x[1])) \/ Cleaned(t, x, i, j)

\* R1 and R2 (6), with GC: refs exists exactly while its blobset is writing or
\* committed; every active or detached part references only committed
\* blobsets, whose references to it exist; and every part record in Keeper
\* (a covered part included, until GC collects it) has its references.  The
\* one exception (part 3) is a table that M-TABLE-PURGE purges (11.4, step
\* 4 collects its active parts): there the second clause holds for the parts
\* whose record still exists, as M-GC-COLLECT-PART removes the record and
\* its references in one multi.
RecBss(u) == UNION {RecBssT(t, u) : t \in Tables}
PurgeException(t) == Purging(t) \/ \E g \in GCs : PurgeActive(g, t) /\ DropSt(t) # "live"
InvR1R2 ==
    /\ \A n \in DOMAIN zk : n[1] = "bs" =>
          ((<<"refs", n[2]>> \in DOMAIN zk) <=> zk[n].d.st \in {"writing", "committed"})
    /\ \A t \in Tables : \A u \in DOMAIN st[t].act \cup DOMAIN st[t].det :
          ((~PurgeException(t) /\ t \notin hv.purged) \/ <<"part", u>> \in DOMAIN zk) =>
              \A b \in RecBssT(t, u) : <<"ref", b, u>> \in DOMAIN zk /\ BsSt(b) = "committed"
    /\ \A n \in DOMAIN zk : n[1] = "part" => \A b \in RecBss(n[2]) : <<"ref", b, n[2]>> \in DOMAIN zk

\* The incrementally maintained st equals the fold of the log (for small
\* configurations; it validates the model, not the protocol).
InvStateIsFold == \A t \in Tables : log[t] # <<>> => st[t] = StateAt(log[t], Len(log[t]) - 1)

TypeOK ==
    /\ \A c \in Clients : cl[c].ph \in Phases
    /\ lost \in 0..MaxLost
    /\ \A x \in Readers : rd[x].ph \in {"off", "reg", "gate", "serve"}
    /\ \A o \in Ops : op[o].ph \in OpPhases
    /\ \A g \in GCs : \A t \in Tables : gc[g].hz[t].ph \in {"idle", "pass", "listed"} /\ gc[g].tr[t].ph \in {"idle", "pass", "listed", "delete"}
    /\ \A g \in GCs : gc[g].orph.ph \in {"idle", "listed", "cands"}

\* The bound on the log never cuts a behaviour short: with it, the bounded
\* configurations are explored completely (every client runs to its end).
InvLogBound == \A t \in Tables : Len(log[t]) < MaxLog

-----------------------------------------------------------------------------
(***************************************************************************)
(* Invariants of part 2: the blobset state machine, R3, I-BS1, I-H1, I-T1,  *)
(* I-OP (protocol specification 6), and the invariants of design 10.  Part *)
(* 3: after a Keeper restore, the deletions that count are those after the *)
(* restore that the lost history had not decided (DelNow); the others are  *)
(* the loss that restoring an older Keeper causes by definition.           *)
(***************************************************************************)
DelNow == IF ks.ph = "restored" THEN (del \ ks.d0) \ ks.dec ELSE del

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

\* No commit after abandonment (design 10, I-BS1): no part in a log reads a
\* blobset that is writing or abandoned, whichever order a commit and an
\* abandonment of the blobset were tried in.
InvNoCommitAfterAbandon ==
    \A t \in Tables : \A i \in 1..Len(log[t]) :
        log[t][i].kind = "P" => \A b \in log[t][i].rec.bss : BsSt(b) \notin {"writing", "abandoned"}

\* No blob deleted while reachable (design 10): no blobset whose objects were
\* deleted is read by an active or detached part of any table, is
\* referenced, or belongs to a backup that is writing or active.
Gone(t) == PurgeException(t) \/ t \in hv.purged     \* the exception of M-TABLE-PURGE (11.4, step 4)
LiveBss == UNION {Bss(st[t].act) \cup Bss(st[t].det) : t \in {t2 \in Tables : ~Gone(t2)}}
RefBss == {n[2] : n \in {m \in DOMAIN zk : m[1] = "ref"}}
BackupBss == UNION {zk[n].d.bss : n \in {m \in DOMAIN zk : m[1] = "bkbk"
                                          /\ zk[<<"bk", m[2]>>].d.st \in {"writing", "active"}}}
InvNoDeleteReachable == DelNow \cap (LiveBss \cup RefBss \cup BackupBss) = {}

\* No blob deleted while readable by a pinned reader (design 10): a part
\* removed after the horizon can still be read by a reader pinned at or
\* above it; a running query of a registered reader, and a pinning
\* operation that is not abandoned, read the parts of their positions.  A
\* reader whose node vanished is not pinned: its queries may fail (design
\* 5.9).  A table that M-TABLE-PURGE purges is the documented exception to
\* I-H2 (11.4, step 4).
PinnedBss == UNION {LET H == zk[<<"gch", t>>].d.pos
                    IN UNION {st[t].rem[u].bss : u \in {v \in DOMAIN st[t].rem : st[t].rem[v].r > H}} :
                    t \in {t2 \in Tables : TblOK(t2)}}
QueryBss == UNION {rd[x].qb : x \in {y \in Readers : rd[y].qp # -1 /\ Registered(y)}}
OpBss == UNION {Bss(op[o].src) : o \in {p \in Ops : op[p].ph \in {"ref", "intent", "commit", "convert", "activate", "cstart", "ccommit"}
                                                   /\ OpRec(p) \in DOMAIN zk
                                                   /\ zk[OpRec(p)].d.st # "abandoned"}}
InvNoDeleteReadable == DelNow \cap (PinnedBss \cup QueryBss \cup OpBss) = {}

\* I-H1, and no reader pinned below an acted-on gc_horizon (design 10): every
\* reader node and every pinning operation that is not abandoned has a pin
\* at or above H; H is the value the GC processes act on (one of them set
\* it last, the others act on lower values) and at most GC's applied
\* position.
InvH1 ==
    \A t \in Tables : TblOK(t) =>
        LET H == zk[<<"gch", t>>].d.pos
        IN /\ t = RT => \A n \in ReaderNodes(zk) : zk[n].d.pin >= H
           /\ \A n \in PinOps(zk, t) : zk[n].d.pin >= H
           /\ \A g \in GCs : gc[g].H[t] <= H
           /\ H > 0 => \E g \in GCs : gc[g].H[t] = H /\ H <= gc[g].pos[t]

\* I-T1: truncated_below is at most applied + 1 of every reader node, pinned
\* + 1 of every pinning operation that is not abandoned (not with
\* "truncFree", whose operations do not hold the log), and the snapshot
\* position; no entry at or above it is deleted (InvT1Log).  After a restore
\* the node of a reader can be older than the position that the reader
\* reported and GC listed, so the configurations that update reader nodes
\* and restore check InvT1Log, and InvNoServeTruncated for the position the
\* reader has (InvH1 is not checked after a restore for the same reason).
InvT1Log ==
    \A t \in Tables : TblOK(t) =>
        LET sn == zk[<<"snap", t>>].d
        IN ldel[t] <= sn.T /\ sn.T <= sn.S /\ sn.S <= Tip(t)
InvT1 ==
    /\ InvT1Log
    /\ \A t \in Tables : TblOK(t) =>
        LET sn == zk[<<"snap", t>>].d
        IN /\ t = RT => \A n \in ReaderNodes(zk) : sn.T <= zk[n].d.app + 1
           /\ "truncFree" \notin On => \A n \in PinOps(zk, t) : sn.T <= zk[n].d.pin + 1

\* No node serving a table below truncated_below (design 10): a registered
\* reader that serves or waits at its gate can apply the next group.
InvNoServeTruncated ==
    \A x \in Readers : rd[x].ph \in {"gate", "serve"} /\ Registered(x) => rd[x].pos + 1 >= zk[<<"snap", RT>>].d.T

\* With "liveNodes" readers and owners keep the log they applied across a restore. They must not start a query or
\* select operation sources from it after Keeper has another history. The flags record those actual reads, not the
\* interval before the tailer's check, so detection is allowed to be asynchronous.
InvNoLostState ==
    /\ \A x \in Readers : "lost-query" \notin rd[x].fl
    /\ \A o \in Ops : "lost-select" \notin op[o].fl /\ "lost-write" \notin op[o].fl

\* I-OP and no multi-step operation commit after abandonment (design 10): the
\* versions of the operation, restore, and copy records; each operation and
\* each restore commits at most once, and never after it (or its copy
\* record) was abandoned while running; no owner met a failure that the
\* protocol excludes.
RecVersionsOK(n) ==
    n \in DOMAIN zk =>
        LET r == zk[n]
        IN CASE r.d.st = "running" -> r.v = 0
             [] r.d.st = "committed" -> r.v = 1
             [] r.d.st = "abandoned" -> r.v \in {1, 2}
             [] OTHER -> FALSE
InvOps ==
    \A o \in Ops :
        /\ RecVersionsOK(OpRec(o)) /\ RecVersionsOK(<<"cop", o>>)
        /\ <<"rop", o>> \in DOMAIN zk =>
              LET r == zk[<<"rop", o>>]
              IN CASE r.d.st = "running" -> r.v \in {0, 1}
                   [] r.d.st = "abandoned" -> r.v \in {1, 2}
                   [] OTHER -> FALSE
        /\ Cardinality(HeadersOfT(TgtT(o), o)) <= 1 /\ Cardinality(HeadersOfT(SrcT(o), "r" \o o)) <= 1
        /\ op[o].abAt >= 0 => \A i \in HeadersOfT(TgtT(o), o) : i <= op[o].abAt
        /\ OW[o].t = "move" => Cardinality(HeadersOfT(SrcT(o), o)) = Cardinality(HeadersOfT(TgtT(o), o))
        /\ op[o].rabAt >= 0 => \A i \in HeadersOfT(SrcT(o), "r" \o o) : i <= op[o].rabAt
        /\ op[o].out # "violation" /\ op[o].rout # "violation"
        /\ "bkfail" \notin op[o].fl

\* I-MOVE (6): no row is in two tables, whether active or detached (the copies
\* of ATTACH, REPLACE and of a restore have row IDs of their own).
InvMoveOnce ==
    \A t1, t2 \in Tables : t1 # t2 =>
        LET rows(t) == RowsIn(st[t].act, RegAct(st[t])) \cup RowsIn(st[t].det, DOMAIN st[t].det)
        IN rows(t1) \cap rows(t2) = {}

\* No row is lost or comes back by a move, and none loses an update or a
\* conversion: the parts that the ATTACH group of a move adds have exactly the
\* rows that its MOVE group took out of the source, with the operations that
\* the source owed them, except pending mutations.
InvMoveRows ==
    \A o \in Ops : OW[o].t = "move" =>
        \A i \in HeadersOfT(TgtT(o), o) :
            LET S    == st[SrcT(o)]
                NA   == AsFcn([j \in 1..log[TgtT(o)][i].k |-> log[TgtT(o)][i + j].rec])
                R    == RowsIn(NA, DOMAIN NA)
            IN /\ {<<o, r>> : r \in R} = {x \in DOMAIN S.mexp : x[1] = o}
               /\ \A r \in R : NA[PartOfRow(NA, DOMAIN NA, r)].rows[r] \ S.killed = S.mexp[<<o, r>>].ops \ S.killed

\* GC never met a failure that the protocol excludes (M < H, a failed
\* collection or removal, a blobset node found by the orphan re-check, ...).
InvGCSound == \A g \in GCs : gc[g].viol = {}

-----------------------------------------------------------------------------
(***************************************************************************)
(* Invariants of part 3.                                                   *)
(***************************************************************************)

\* Leader terms never overlap (design 5.16, 11.2): the multis of a role that
\* Keeper applied carry non-decreasing candidate sequence numbers, so no
\* multi of an earlier leader applies after one of a later leader.
InvLeaderTerms == ~hv.ovl

\* No deletion after a Keeper restore loses data written after the restore
\* point (design 5.6: once a regression check fails, all deletion stops,
\* and that data is recoverable from the object storage).
InvRestoreSafe == ks.ph = "restored" => (del \ ks.d0) \cap ks.new = {}

\* "rec" (8.11): no deletion after a Keeper restore loses acknowledged data: a
\* row that a user was told is written, or is there already, is still in the
\* object storage: in a blobset that held it at the restore, or in a part of
\* the restored catalog.  This is weaker than InvRestoreSafe, which also
\* covers commits that were never acknowledged: those have no record.
AckedRows(c) ==
    IF cl[c].ph # "done" THEN {}
    ELSE (IF cl[c].out = "applied" /\ W[c].t = "insert" THEN InsRows(c) ELSE {})
         \cup (IF cl[c].out = "applied" /\ W[c].t = "update" THEN {<<"upd", c>>} ELSE {})
         \cup (IF cl[c].out \in {"applied", "dedup"} THEN cl[c].dr ELSE {})
InvAckedKept ==
    ks.ph = "restored" =>
        \A c \in Clients : \A r \in AckedRows(c) :
            LET B == {x[2] : x \in {y \in ks.car : y[1] = r}}
            IN \/ B = {} \/ ~(B \subseteq del)
               \/ \E x \in Carriers : x[1] = r /\ x[2] \notin del

\* GC finds a commit record on an abandoned blobset only after a restore.
InvLostCommitOnlyAfterRestore == ks.ph # "restored" => \A g \in GCs : "lostcommit" \notin gc[g].fl

\* The orphan scan reports a lost blobset only after a Keeper restore: in
\* every other history, a blobset without a node has a tombstone (8.9).
InvLostOnlyAfterRestore == ks.ph # "restored" => \A g \in GCs : "lostbs" \notin gc[g].fl

\* The table lifecycle (11.3, 11.4): one CREATE_TABLE per log, at position
\* 0 (a second M-TABLE-CREATE attaches to the catalog); M-TABLE-PURGE never
\* starts on a table that an UNDROP entry later than the DROP it acts on
\* made live (a lagging node never undoes a later entry).
InvLifecycle ==
    /\ \A t \in Tables : \A i \in 2..Len(log[t]) : ~(log[t][i].kind = "H" /\ log[t][i].type = "CREATE_TABLE")
    /\ hv.lbad = {}

\* A catalog with a registered owner is never marked dropped or purging.
InvAttachments ==
    \A t \in Tables : DropSt(t) \in {"dropped", "purging"} =>
        ~\E n \in DOMAIN zk : n[1] = "attachment" /\ n[2] = t

\* The last owner leaves a catalog only by marking it dropped: a live catalog
\* that had an owner has one, or nothing would ever drop it, and a drop by
\* another database would find no owner and mark a catalog in use dropped.
\* Checked where no UNDROP runs (an undropped catalog has no owner until its
\* table is activated again).
InvLastOwner ==
    \A t \in Tables :
        /\ Live(t) /\ DropSt(t) = "live"
        /\ t \notin Fresh \/ \E c \in Clients : W[c].t = "tattach" /\ TB(c) = t /\ cl[c].out = "applied"
        => AttachmentOwners(t) # {}

\* Once the cleanup of a removed Replicated database is done, the catalog has
\* no owner of the database, and no registration in flight can add one: nobody
\* would remove it (11.4).
InvRemovedDatabase ==
    \A c \in Clients : IsDbCleanup(c) /\ cl[c].ph = "done" => Owner(c) \notin AttachmentOwners(TB(c))

\* M-BUCKET-MAP (11.7): the epoch counts the map changes, each from the map
\* it read (no lost update); a rebalance reports applied exactly when its map
\* was written.
InvBucketMap ==
    \A t \in Tables : <<"bmap", t>> \in DOMAIN zk =>
        LET d == zk[<<"bmap", t>>].d
        IN /\ d.e = 1 + Cardinality(d.hist)
           /\ \A c \in Clients : W[c].t = "rebalance" /\ TB(c) = t =>
                 /\ cl[c].out = "applied" => c \in d.hist
                 /\ cl[c].out = "notApplied" => c \notin d.hist

\* M-BOOTSTRAP (11.3): R/cluster_id, once created, is the one the first
\* bootstrap wrote.
BootCids == {c \in Clients : W[c].t = "boot" /\ cl[c].out = "applied"}
InvBoot == /\ Cardinality(BootCids) <= 1
           /\ \A c \in BootCids : zk[<<"cid">>].d.id = c

\* Merge assignments (11.5), hygiene: an assignment whose merge was committed
\* is gone (the commit removed it), so no worker claims it again.  No other
\* invariant depends on the versions of M-CLAIM, M-REASSIGN, and M-CANCEL:
\* the consumption of the sources with version 0 keeps every duplicate or
\* stale assignment from committing twice.
InvAssign == \A e \in hv.adone : <<"asg", e[1], e[2]>> \notin DOMAIN zk

-----------------------------------------------------------------------------
(***************************************************************************)
(* Reachability witnesses.  Each states that an interesting situation      *)
(* never happens; the runner expects TLC to report it as violated, which   *)
(* shows that the configuration reaches the situation (the checks of the   *)
(* other invariants are not vacuous there).                                *)
(***************************************************************************)
Clients_(t) == {c \in Clients : W[c].t = t}
L1 == log[RT]
S1 == st[RT]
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
WitMutateCommitted == ~\E i \in 1..Len(L1) : L1[i].kind = "H" /\ L1[i].type = "REPLACE_PARTS" /\ L1[i].rk = "mutate"
\* An insert failed LAYOUT-CHECK after a layout-changing ALTER.
WitInsertLayoutConflict == ~\E c \in Clients_("insert") : "layout" \in cl[c].fl
\* A lightweight update conflicted (mutation, range drop, detach, or another
\* update after P) and was recomputed at a new P.
WitUpdateRecomputed == ~\E c \in Clients_("update") : cl[c].out = "applied" /\ cl[c].tries > 0
\* A merge or a mutation materialized a lightweight update into a part.
WitPatchMaterialized == ~\E u \in RegAct(S1) : \E r \in DOMAIN S1.act[u].rows :
                            \E c \in Clients_("update") : c \in S1.act[u].rows[r]
\* DETACH refused because of an unapplied patch (I-PATCH), or retried after a
\* lightweight update committed after its basis.
WitDetachRefused == ~\E c \in Clients_("detach") : cl[c].out = "refused"
WitDetachRechosen == ~\E c \in Clients_("detach") : W[c].whole /\ cl[c].out = "applied"
                                                     /\ log[TB(c)][CHOOSE i \in HeadersOf(c) : TRUE].src # cl[c].prm.D
WitDetachRetried == ~\E c \in Clients_("detach") : "pfence" \in cl[c].fl
\* ATTACH applied / refused by the layout rule.
WitAttachApplied == ~\E c \in Clients_("attach") : cl[c].out = "applied"
WitAttachRefused == ~\E c \in Clients_("attach") : cl[c].out = "refused"
\* A MUTATE result of a killed mutation was committed (7.9).
WitKilledButMutated == ~\E u \in RegAct(S1) : \E r \in DOMAIN S1.act[u].rows : S1.act[u].rows[r] \cap S1.killed # {}
\* An obsolete patch part was dropped.
WitObsoletePatchDropped == ~\E c \in Clients_("dropPart") : cl[c].out = "applied" /\ cl[c].prm.patch

\* Part 2.  The objects of a removed part's blobset were deleted (GC steps 1-2).
WitDeleted == del \cap Bss(S1.rem) = {}
\* An unknown outcome was resolved after GC had removed the committing blobset
\* (3.6, step 3 to step 4).
WitResolvedGone == ~\E c \in Clients : "gone" \in cl[c].fl
\* Truncation passed the pin of a running operation (only with "truncFree").
WitTruncPastOp == ~\E n \in PinOps(zk, RT) : zk[<<"snap", RT>>].d.T > zk[n].d.pin + 1
\* M-HORIZON-ADVANCE failed on gc_horizon's version (a registration or a pin
\* between GC's listing and its write: adversary 7).
WitHzRace == \A g \in GCs : "hzfail" \notin gc[g].fl
\* A registration failed on a same-value set, and was retried.
WitRegFailed == ~\E x \in Readers : "regfail" \in rd[x].fl
\* A reader node of a closed session exists: a late registration (K11).
WitStaleNode == StaleNodes = {}
\* A reader registered below the horizon, passed its serving gate, and served
\* (adversary 12).
WitGated == ~\E x \in Readers : "gated" \in rd[x].fl /\ rd[x].ph = "serve"
\* A reader found the log truncated past it and reloaded (10.6).
WitReload == ~\E x \in Readers : "reload" \in rd[x].fl
\* Log entries were deleted (M-LOG-DELETE).
WitTruncated == ldel[RT] = 0
\* M-TRUNCATE failed on the snapshot's version (adversary 13).
WitTrRace == \A g \in GCs : "trfail" \notin gc[g].fl
\* A running query of a registered reader reads a part that GC knows to be
\* removed: the pin holds it.
WitQueryHeld == ~\E x \in Readers : rd[x].qp # -1 /\ Registered(x)
                    /\ \E u \in rd[x].qu : u \in DOMAIN S1.rem /\ \E g \in GCs : S1.rem[u].r <= gc[g].pos[RT]
\* A reader whose node vanished (session closed by the server) still serves.
WitVanished == ~\E x \in Readers : rd[x].ph = "serve" /\ ~SesAlive(x)
\* GC abandoned a writing attempt (adversary 3: the owner goes on).
WitGCAbandoned == \A g \in GCs : "abandon" \notin gc[g].fl
\* A zombie writer wrote objects after its attempt was abandoned.
WitZombieWrote == ~\E c \in Clients : cl[c].zw
\* The orphan scan deleted objects after its re-check.
WitOrphanDeleted == \A g \in GCs : "orphan" \notin gc[g].fl
\* A process's self-cleanup abandoned its lost intent.
WitSelfClean == ~\E c \in Clients : "selfclean" \in cl[c].fl
\* A released record was handed to GC and removed (M-GC-RELEASED).
WitReleased == \A g \in GCs : "released" \notin gc[g].fl
\* A multi-step operation committed.
WitOpApplied == ~\E o \in Ops : op[o].out = "applied"
\* An operation committed copies of a source part removed after it was taken.
WitOpSourceGone == ~\E o \in Ops : "srcgone" \in op[o].fl
\* GC abandoned an operation whose owner went on and then stopped on its
\* version (adversary 8).
WitOpZombie == ~\E o \in Ops : op[o].ph = "stopped"
\* GC removed the references of an abandoned operation (M-GC-OP-CLEANUP).
WitOpCleanup == \A g \in GCs : "opcleanup" \notin gc[g].fl
\* An operation found its next entry deleted and loaded the snapshot.
WitOpReload == ~\E o \in Ops : "reload" \in op[o].fl
\* A final commit was retried on a new basis.
WitOpRetried == ~\E o \in Ops : op[o].tries > 0
\* A restore applied; a restore failed (the backup was being deleted, or an
\* ALTER); a backup's references were released.
WitRestored == ~\E o \in Ops : op[o].rout = "applied"
WitRestoreFailed == ~\E o \in Ops : op[o].rout = "failed"
WitBackupReleased == ~\E n \in RelNodes : n[2][1] = "bk"

\* Part 3.  Two GC processes each led a round whose fenced writes applied
\* (failover).
WitGCFailover == Cardinality(hv.gcw) < 2
\* A GC write failed on GC-FENCE (a zombie leader, a newer round, the latch,
\* or a restored Keeper).
WitGCFenced == \A g \in GCs : "fenced" \notin gc[g].fl
\* A late candidate create of a closed session exists (K11) while another
\* process holds the lowest candidate of the role (a newer leader took over).
LateCand(r) == {n \in CandNodes(r) : <<zk[n].d.p, zk[n].d.ses>> \in dead}
WitLateCandidate == ~\E r \in {"gc", SR(RT)} : \E n \in LateCand(r) :
                        \E m \in CandNodes(r) : zk[m].d.p # zk[n].d.p /\ m[3] < n[3] /\ sc[zk[m].d.p].ld
\* A commit of the interim path failed on SCHED-FENCE; one with a lost
\* response was resolved after its re-issue failed on SCHED-FENCE.
WitSchedFenced == ~\E c \in Clients : "sfence" \in cl[c].fl
WitSchedResolved == ~\E c \in Clients : {"sfence", "lost"} \subseteq cl[c].fl /\ cl[c].ph = "done"
\* A worker committed a merge of an assignment; a worker lost the race for
\* its assignment's sources after a reassignment (its commit failed on the
\* consumption); a worker skipped an assignment.
WitWorkerCommitted == ~\E c \in Clients_("worker") : cl[c].out = "applied"
WitWorkerLost == ~\E c \in Clients_("worker") : "consume" \in cl[c].fl
WitClaimSkipped == ~\E c \in Clients_("worker") : "claimskip" \in cl[c].fl
\* P2.9.  A merge of patch parts committed, and one was applied later; a
\* planner found another planner's assignment (the version of the queue);
\* DROP_PATCHES, a whole-part TTL drop, and a TTL merge without rows (its
\* blobset abandoned after the commit) committed; a stale assignment whose
\* sources are still active was cancelled under its worker; the local
\* executor lost its leadership; a metadata-only ALTER failed on
\* mutation_fence; a planned merge of regular parts while patch parts of the
\* partition are being merged.
Groups(t, k) == {i \in 1..Len(log[t]) : log[t][i].kind = "H" /\ log[t][i].type = "REPLACE_PARTS" /\ log[t][i].rk = k}
WitPatchesMerged == ~\E y \in PatchAct(S1) : S1.act[y].lvl > 0
WitMergedPatchApplied == ~\E i \in Groups(RT, "merge") : /\ L1[i].k = 1 /\ L1[i + 1].rec.patch
                                                        /\ \E u \in RegAct(S1) : S1.act[u].mut >= L1[i + 1].rec.maxB
WitQueueConflict == ~\E s \in Scheds : \E p \in Planners :
                        LET pl == sc[s].pl[p] IN pl.v # -1 /\ pl.pos # -1 /\ sc[s].ld /\ zk[<<"aq", RT>>].v > pl.v
WitPatchesDropped == ~\E c \in Clients_("worker") : cl[c].out = "applied" /\ cl[c].prm.dr /\ cl[c].prm.d.kind = "dropp"
WitTTLDropped == ~\E c \in Clients_("worker") : cl[c].out = "applied" /\ cl[c].prm.dr /\ cl[c].prm.d.kind = "ttl"
WitTTLEmpty == ~\E c \in Clients_("worker") : cl[c].out = "applied" /\ cl[c].prm.dr /\ cl[c].bs # <<>>
WitAssignmentGone == ~\E c \in Clients_("worker") : "asg" \in cl[c].fl
WitAlterMutationFence == ~\E c \in Clients_("alter") : W[c].kind = "meta" /\ "mfence" \in cl[c].fl
\* A restarted process's retry was deduplicated against its old attempt's
\* commit (adversary 6), or committed while the old attempt was abandoned.
WitRestartDedup == ~\E c \in Clients : cl[c].rs /\ cl[c].out = "dedup"
WitRestartCommitted == ~\E c \in Clients : cl[c].rs /\ cl[c].out = "applied"
\* A process found itself a zombie (M-NODE-HEARTBEAT); M-NODE-REMOVE applied;
\* M-NODE-START retried after a late heartbeat moved the version.
WitNodeZombie == nd.ph # "zombie"
WitNodeRemoved == \A g \in GCs : "noderm" \notin gc[g].fl
WitNodeRestarted == "retry" \notin nd.fl
\* After a Keeper restore, a regression check latched GC; a GC round was in
\* progress at the restore; the restore point lay inside a GC round.
WitRestoreLatched == ~(ks.ph = "restored" /\ <<"latch">> \in DOMAIN zk /\ \E g \in GCs : "latched" \in gc[g].fl)
\* The orphan scan latched GC on a blobset that Keeper forgot.
WitLostBlobset == \A g \in GCs : "lostbs" \notin gc[g].fl
\* The orphan scan deleted the objects of a zombie after a Keeper restore.
WitOrphanAfterRestore == \A g \in GCs : "orphanrst" \notin gc[g].fl
WitLostCommitLatched == \A g \in GCs : "lostcommit" \notin gc[g].fl
WitAckAfterRestore == ~(ks.ph = "restored" /\ \E c \in Clients : cl[c].ph = "confirm" /\ cl[c].rb \cap ks.new # {})
WitRestoreInRound == ~(ks.ph = "restored" /\ ks.inr)
WitBackupInRound == ~(ks.ph = "restored" /\ ks.bir)
\* A table was purged completely; a blobset it shared with another table
\* survived the purge, still referenced.
WitPurged == hv.purged = {}
WitPurgeShared == ~\E t \in hv.purged : \E b \in Bss(st[t].act) : b \in RefBss
\* M-OP-PIN failed on the log check: its source table is being purged.
WitPinPurged == ~\E o \in Ops : "pingone" \in op[o].fl
\* An UNDROP applied; a lagging DROP entry was ignored.
WitUndrop == ~\E c \in Clients_("tundrop") : cl[c].out = "applied"
WitLaggingDrop == ~\E c \in Clients_("tdrop") : "later" \in cl[c].fl
\* A move committed; a drop by the source won against a move that had read the
\* source; a move removed the source of a catalog that has its destination.
\* A registration that had asked for its database failed on the version of
\* T/attachments, and found the database removed when it asked again.
WitAttachDbRemoved == ~\E c \in Clients_("tattach") : "db" \in DOMAIN W[c] /\ cl[c].out = "refused"
                            /\ "attachments" \in cl[c].fl /\ DropSt(TB(c)) = "live"
\* The cleanup finds the catalog of a failed query, and that of a table that is
\* detached; a query fails after another replica gave up waiting for it.
WitCleanUncommitted == ~\E c \in Clients_("tdrop"), r \in Clients_("dbcommit") :
                            "list" \in DOMAIN W[c] /\ cl[c].out = "applied" /\ cl[r].out = "failed"
WitCleanDetached == ~\E c \in Clients_("tdrop"), r \in Clients_("dbdetach") :
                            "list" \in DOMAIN W[c] /\ cl[c].out = "applied" /\ cl[r].out = "applied" /\ <<"rec", TB(c)>> \in DOMAIN zk
WitAttachGivenUp == ~\E c \in Clients_("tattach") : GivenUp(c) /\ cl[c].out = "refused" /\ "attachments" \in cl[c].fl
                            /\ ~DbRemoved(c) /\ DropSt(TB(c)) = "live"
WitMoved == ~\E c \in Clients_("tmove") : cl[c].out = "applied"
WitMoveRefused == ~\E c \in Clients_("tmove") : cl[c].out = "refused" /\ "reread" \in cl[c].fl
WitMoveOver == ~\E c \in Clients_("tmove") : cl[c].out = "applied" /\ cl[c].ops # <<>>
                     /\ ~\E i \in 1..Len(cl[c].ops) : cl[c].ops[i].o = "create"
\* M-DEDUP-CLEANUP removed a hash and the same data was inserted again.
WitDedupCleaned == ~\E t \in Tables : \E i, j \in 1..Len(log[t]) :
                       i < j /\ log[t][i].kind = "H" /\ log[t][i].type = "ADD_PARTS"
                       /\ log[t][j].kind = "H" /\ log[t][j].type = "ADD_PARTS"
                       /\ GroupHashes(t, i) \cap GroupHashes(t, j) # {}
\* An insert that rewrote its part without a duplicated sub-insert (P1.10) is
\* committed by a copy of its multi from before that: the hash was removed in
\* between.
WitDedupOldCopy == ~\E c \in Clients_("insert") :
    /\ "dedup" \in cl[c].fl /\ cl[c].out = "applied"
    /\ \E i \in 1..Len(L1) : L1[i].kind = "P" /\ L1[i].rec.uuid[1] = c /\ L1[i].rec.uuid[2] < cl[c].att
\* A rebalance failed on the version of T/bucket_map (a concurrent one).
WitBmapConflict == ~\E c \in Clients_("rebalance") : cl[c].out = "notApplied"
\* A second M-BOOTSTRAP or M-TABLE-CREATE found it done by another node.
WitBootRace == ~\E c \in Clients_("boot") : cl[c].out = "noop"
WitCreateRace == ~\E c \in Clients_("create") : cl[c].out = "noop"
\* A cross-table operation committed in its target; a copy across Keeper
\* clusters committed (M-ATTACH-COPY) and its source operation ended
\* (M-OP-DONE).
WitPartitionMoved == ~\E o \in Ops : OW[o].t = "move" /\ op[o].ph = "done" /\ op[o].out = "applied"
WitMovedAfter(lb) == ~\E o \in Ops : OW[o].t = "move" /\ op[o].out = "applied" /\ lb \in op[o].fl
WitMovedMerged == WitMovedAfter("srcpart")
\* A range drop that the commit meets has removed every part up to p0: nothing is left to choose.
WitMoveDropped == ~\E o \in Ops : OW[o].t = "move" /\ op[o].out = "refused" /\ "srcfence" \in op[o].fl
WitMovedAfterUpdate == WitMovedAfter("srcpfence")
WitPartitionMoveRefused == ~\E o \in Ops : OW[o].t = "move" /\ op[o].out = "refused" /\ "reselect" \in op[o].fl
WitMoveMutationLost == ~\E o \in Ops : OW[o].t = "move" /\ op[o].out = "applied" /\ st[SrcT(o)].muts # {}
WitCrossCommitted == ~\E o \in Ops : SrcT(o) # TgtT(o) /\ HeadersOfT(TgtT(o), o) # {}
WitCopyDone == ~\E o \in Ops : OW[o].t = "copy" /\ op[o].ph = "done" /\ op[o].out = "applied"
\* Both readers serve at once.
WitTwoReaders == Cardinality({x \in Readers : rd[x].ph = "serve"}) < 2

=============================================================================
