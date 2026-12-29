#pragma once

#include <base/types.h>

namespace DB::SharedCatalog
{

/// Every Keeper write of `design/clickhouse-on-ceph-protocol.md` sections 7-11 (work items `P0.1`, `P0.8`, `P1.21`).
///
/// Format: `M(EnumName, "M-PROTOCOL-NAME", scmt_m_protocol_name)`
/// Every entry automatically has `ONCE(scmt_m_<name>_before)` and `ONCE(scmt_m_<name>_after)` failpoints registered
/// in `src/Common/FailPoint.cpp` and triggered by `CatalogKeeper` (`catalogTryMulti`, `catalogMulti`, `catalogTrySet`,
/// `catalogTryRemove`).
#define APPLY_FOR_SCMT_PROTOCOL_WRITES(M) \
    /* Section 7: Commits */ \
    M(MInsert, "M-INSERT", scmt_m_insert) \
    M(MMerge, "M-MERGE", scmt_m_merge) \
    M(MPartDrop, "M-PART-DROP", scmt_m_part_drop) \
    M(MDetach, "M-DETACH", scmt_m_detach) \
    M(MDropDetached, "M-DROP-DETACHED", scmt_m_drop_detached) \
    M(MAttachDetached, "M-ATTACH-DETACHED", scmt_m_attach_detached) \
    M(MDropRange, "M-DROP-RANGE", scmt_m_drop_range) \
    M(MMutation, "M-MUTATION", scmt_m_mutation) \
    M(MKillMutation, "M-KILL-MUTATION", scmt_m_kill_mutation) \
    M(MAlter, "M-ALTER", scmt_m_alter) \
    M(MPatch, "M-PATCH", scmt_m_patch) \
    /* Section 8: Blobsets and garbage collection */ \
    M(MIntent, "M-INTENT", scmt_m_intent) \
    M(MAbandonOwn, "M-ABANDON-OWN", scmt_m_abandon_own) \
    M(MRelease, "M-RELEASE", scmt_m_release) \
    M(MGcCollectPart, "M-GC-COLLECT-PART", scmt_m_gc_collect_part) \
    M(MGcDelete, "M-GC-DELETE", scmt_m_gc_delete) \
    M(MGcRemoveBlobset, "M-GC-REMOVE-BLOBSET", scmt_m_gc_remove_blobset) \
    M(MGcAbandon, "M-GC-ABANDON", scmt_m_gc_abandon) \
    M(MGcOrphanRecheck, "M-GC-ORPHAN-RECHECK", scmt_m_gc_orphan_recheck) \
    M(MGcReleased, "M-GC-RELEASED", scmt_m_gc_released) \
    M(MGcOpAbandon, "M-GC-OP-ABANDON", scmt_m_gc_op_abandon) \
    M(MGcOpCleanup, "M-GC-OP-CLEANUP", scmt_m_gc_op_cleanup) \
    M(MGcGeneration, "M-GC-GENERATION", scmt_m_gc_generation) \
    M(MGcLatch, "M-GC-LATCH", scmt_m_gc_latch) \
    M(MGcClock, "M-GC-CLOCK", scmt_m_gc_clock) \
    /* Section 9: Multi-step operations, backup and restore */ \
    M(MOpPin, "M-OP-PIN", scmt_m_op_pin) \
    M(MOpStart, "M-OP-START", scmt_m_op_start) \
    M(MOpRef, "M-OP-REF", scmt_m_op_ref) \
    M(MOpCommitAttach, "M-OP-COMMIT-ATTACH", scmt_m_op_commit_attach) \
    M(MOpCommitReplace, "M-OP-COMMIT-REPLACE", scmt_m_op_commit_replace) \
    M(MOpCommitMove, "M-OP-COMMIT-MOVE", scmt_m_op_commit_move) \
    M(MOpRelease, "M-OP-RELEASE", scmt_m_op_release) \
    M(MOpFinish, "M-OP-FINISH", scmt_m_op_finish) \
    M(MOpDone, "M-OP-DONE", scmt_m_op_done) \
    M(MOpAbandonOwn, "M-OP-ABANDON-OWN", scmt_m_op_abandon_own) \
    M(MOpBackupConvert, "M-OP-BACKUP-CONVERT", scmt_m_op_backup_convert) \
    M(MBackupActivate, "M-BACKUP-ACTIVATE", scmt_m_backup_activate) \
    M(MBackupDelete, "M-BACKUP-DELETE", scmt_m_backup_delete) \
    M(MBackupRelease, "M-BACKUP-RELEASE", scmt_m_backup_release) \
    M(MBackupFinish, "M-BACKUP-FINISH", scmt_m_backup_finish) \
    M(MAttachCopy, "M-ATTACH-COPY", scmt_m_attach_copy) \
    M(MRestoreAttach, "M-RESTORE-ATTACH", scmt_m_restore_attach) \
    /* Section 10: Snapshots, truncation, readers and horizon */ \
    M(MSnapshotPublish, "M-SNAPSHOT-PUBLISH", scmt_m_snapshot_publish) \
    M(MTruncate, "M-TRUNCATE", scmt_m_truncate) \
    M(MLogDelete, "M-LOG-DELETE", scmt_m_log_delete) \
    M(MReaderRegister, "M-READER-REGISTER", scmt_m_reader_register) \
    M(MReaderUpdate, "M-READER-UPDATE", scmt_m_reader_update) \
    M(MReaderUnregister, "M-READER-UNREGISTER", scmt_m_reader_unregister) \
    M(MGcPass, "M-GC-PASS", scmt_m_gc_pass) \
    M(MHorizonAdvance, "M-HORIZON-ADVANCE", scmt_m_horizon_advance) \
    /* Section 11: Nodes, leaders, bootstrap, table lifecycle, assignments, dedup, bucket map */ \
    M(MNodeStart, "M-NODE-START", scmt_m_node_start) \
    M(MNodeHeartbeat, "M-NODE-HEARTBEAT", scmt_m_node_heartbeat) \
    M(MNodeRemove, "M-NODE-REMOVE", scmt_m_node_remove) \
    M(MLeaderCandidate, "M-LEADER-CANDIDATE", scmt_m_leader_candidate) \
    M(MBootstrap, "M-BOOTSTRAP", scmt_m_bootstrap) \
    M(MTableCreate, "M-TABLE-CREATE", scmt_m_table_create) \
    M(MTableDrop, "M-TABLE-DROP", scmt_m_table_drop) \
    M(MTableUndrop, "M-TABLE-UNDROP", scmt_m_table_undrop) \
    M(MTablePurge, "M-TABLE-PURGE", scmt_m_table_purge) \
    M(MAssign, "M-ASSIGN", scmt_m_assign) \
    M(MClaim, "M-CLAIM", scmt_m_claim) \
    M(MReassign, "M-REASSIGN", scmt_m_reassign) \
    M(MCancel, "M-CANCEL", scmt_m_cancel) \
    M(MDedupCleanup, "M-DEDUP-CLEANUP", scmt_m_dedup_cleanup) \
    M(MDedupClear, "M-DEDUP-CLEAR", scmt_m_dedup_clear) \
    M(MBucketMap, "M-BUCKET-MAP", scmt_m_bucket_map) \
    M(MBucketMapSharedCreate, "M-BUCKET-MAP-SHARED-CREATE", scmt_m_bucket_map_shared_create)

enum class CatalogWriteId : UInt8
{
#define DEFINE_SCMT_WRITE_ID(ENUM_NAME, PROTO_NAME, FP_PREFIX) ENUM_NAME,
    APPLY_FOR_SCMT_PROTOCOL_WRITES(DEFINE_SCMT_WRITE_ID)
#undef DEFINE_SCMT_WRITE_ID
};

}
