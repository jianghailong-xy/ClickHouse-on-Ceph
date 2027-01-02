# The object storages that the integration tests of `SharedCatalogMergeTree` run on (work item `P3.4` of
# `design/clickhouse-on-ceph-plan.md`): a module has one cluster per storage, and its tests run on each of them.
#
# - `minio`: `s3` disks in MinIO.
# - `rados`: `rados` disks in a Ceph cluster, through `librados`. There is no S3 service: no MinIO, no RADOS Gateway, and no S3 disk or
#   endpoint in the configuration of a server. It needs a glibc build with `ENABLE_RADOS`, and its tests are skipped in the others.

import base64
import os
import subprocess

import pytest
from minio.error import S3Error

# What GC keeps for itself in the meta store: its state, the tombstones, and the lists of the orphan scan.
GC_DIRECTORIES = ("gc_state/", "tombstones/", "orphans/")

CEPH_DATA_POOL = "clickhouse-data"
CEPH_META_POOL = "clickhouse-meta"


# The only storage to test, for a job that is about one. By default a module runs on all of its storages.
SELECTED_STORAGE = os.environ.get("SHARED_CATALOG_TEST_STORAGE")


def storages(*names):
    """The parameters of the fixture that starts the cluster of a module."""
    return [name for name in names if SELECTED_STORAGE in (None, name)]


def skip_without_rados(cluster):
    """Skips the tests, before anything is started, if the server is built without the `rados` disk. It is an error in a job that is
    about this disk."""
    use_rados = subprocess.run(
        [cluster.server_bin_path, "local", "--tmp", "--query", "SELECT value FROM system.build_options WHERE name = 'USE_RADOS'"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    if use_rados != "1":
        assert SELECTED_STORAGE != "rados", "The server is built without the rados disk (USE_RADOS)"
        pytest.skip("The server is built without the rados disk (USE_RADOS)")


class MinioStorage:
    """`disks`: disk name -> bucket. The blobs are at the root of the bucket, and the meta store is below `data/`, the path in the
    endpoint of the disk."""

    name = "minio"
    instance_options = {"with_minio": True}
    # The check of the storage at the creation of a table writes an object, which a killed server leaves (`probes/`).
    has_probes = True
    # Profile events of reads.
    read_events = ["DiskS3GetObject", "S3GetObject", "ReadBufferFromS3Bytes"]
    META_PREFIX = "data/scmt/meta/"

    def __init__(self, cluster, disks):
        self.cluster = cluster
        self.disks = disks

    def _keys(self, disk, prefix=""):
        objects = self.cluster.minio_client.list_objects(self.disks[disk], prefix=prefix, recursive=True)
        return [obj.object_name for obj in objects]

    def _list(self, disk):
        """(is it of the meta store, key) of every object of a disk."""
        for key in self._keys(disk):
            if key.startswith(self.META_PREFIX):
                yield True, key[len(self.META_PREFIX) :]
            else:
                yield False, key

    def _read_meta(self, disk, key):
        """None if the object does not exist."""
        try:
            return self.cluster.minio_client.get_object(self.disks[disk], self.META_PREFIX + key).read()
        except S3Error as e:
            assert e.code == "NoSuchKey", e
            return None

    def _list_orphan_lists(self, disk):
        prefix = self.META_PREFIX + "orphans/"
        return [key[len(self.META_PREFIX) :] for key in self._keys(disk, prefix)]

    def objects(self):
        """All objects of the disks, except those that GC keeps for itself: `<disk>:<key>` of a blob, `<disk>:meta/<key>` of an object of
        the meta store."""
        return {
            f"{disk}:{'meta/' if is_meta else ''}{key}"
            for disk in self.disks
            for is_meta, key in self._list(disk)
            if not (is_meta and key.startswith(GC_DIRECTORIES))
        }

    def orphan_candidates(self, disk):
        """What each recorded orphan scan found (protocol specification, appendix A): scan -> names as in `objects`."""
        scans = {}
        for name in self._list_orphan_lists(disk):
            directory, chunk = name.rsplit("/", 1)
            if chunk == "done":
                continue
            data = self._read_meta(disk, name)
            if data is None:
                # The grace of this scan has passed, and its candidates are deleted.
                continue
            keys = scans.setdefault(directory, set())
            position = 1
            while position < len(data):
                # The place, the length of the key in one byte (all keys are shorter than 128), and the key.
                place, length = data[position : position + 1], data[position + 1]
                assert place in (b"B", b"M") and length < 128
                key = data[position + 2 : position + 2 + length].decode()
                keys.add(f"{disk}:{'meta/' if place == b'M' else ''}{key}")
                position += 2 + length
        return scans

    def check_requests(self, node):
        """The server used this storage, and only this one."""
        assert node.query("SELECT sum(value) FROM system.events WHERE startsWith(event, 'Rados')") == "0\n", node.name


class RadosStorage(MinioStorage):
    """`disks`: disk name -> namespace, which the disk has in the data pool and in the meta pool. A blob is one RADOS object per stripe."""

    name = "rados"
    instance_options = {"with_ceph": True}
    has_probes = False
    read_events = ["RadosReadRequests", "RadosReadBytes"]

    def __init__(self, cluster, disks):
        skip_without_rados(cluster)
        super().__init__(cluster, disks)

    def _rados(self, disk, pool, *args):
        return self.cluster.exec_in_ceph(["rados", "-p", pool, "-N", self.disks[disk], *args])

    def _list(self, disk):
        for pool in (CEPH_DATA_POOL, CEPH_META_POOL):
            for key in self._rados(disk, pool, "ls").splitlines():
                # The object with the stripe size of the namespace.
                if not key.startswith("."):
                    yield pool == CEPH_META_POOL, key

    def clear(self):
        """Removes everything. No server may use the disks."""
        for namespace in self.disks.values():
            for pool in (CEPH_DATA_POOL, CEPH_META_POOL):
                command = 'rados -p "$1" -N "$2" ls | xargs -r -d "\\n" rados -p "$1" -N "$2" rm'
                self.cluster.exec_in_ceph(["bash", "-c", command, "bash", pool, namespace])

    def _read_meta(self, disk, key):
        command = 'rados -p "$1" -N "$2" get "$3" /tmp/object && base64 -w 0 /tmp/object || rados -p "$1" -N "$2" stat "$3" 2>&1'
        answer = self.cluster.exec_in_ceph(
            ["bash", "-c", command, "bash", CEPH_META_POOL, self.disks[disk], key], nothrow=True
        )
        if "No such file or directory" in answer:
            return None
        return base64.b64decode(answer, validate=True)

    def _list_orphan_lists(self, disk):
        return [key for is_meta, key in self._list(disk) if is_meta and key.startswith("orphans/")]

    def check_requests(self, node):
        events = "SELECT countIf(startsWith(event, 'Rados')) > 0, groupArrayIf(event, event LIKE '%S3%') FROM system.events WHERE value > 0"
        assert node.query(events) == "1\t[]\n", node.name


def create_storage(name, cluster, disks):
    """`disks`: disk name -> {storage name -> bucket or namespace}."""
    storage_class = {"minio": MinioStorage, "rados": RadosStorage}[name]
    return storage_class(cluster, {disk: place[name] for disk, place in disks.items()})
