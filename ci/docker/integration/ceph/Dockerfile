# docker build -t clickhouse/ceph-single-host .
#
# A single-host Ceph cluster for the tests of the `rados` disk (plan item P1R.2): `start_ceph.sh` bootstraps a monitor,
# a manager, one BlueStore OSD on a sparse file and a RADOS Gateway in this one container.
#
# It is built from the official Ceph image, which is maintained with every point release. The all-in-one
# `quay.io/ceph/demo` image is not used: its last tags were pushed on 2024-12-10 (checked on 2026-12-05), and the
# `ceph-container` project that produced it no longer publishes it. MicroCeph needs snapd, and `cephadm bootstrap`
# starts the daemons as containers of its own, so neither runs inside a compose service.
#
# The default is Reef (18.2), the minimum Ceph release of the `rados` disk. Build with
# `--build-arg CEPH_IMAGE=quay.io/ceph/ceph:<tag>` to test another release.
ARG CEPH_IMAGE=quay.io/ceph/ceph:v18.2.8
FROM ${CEPH_IMAGE}

COPY start_ceph.sh /usr/local/bin/start_ceph.sh
RUN chmod +x /usr/local/bin/start_ceph.sh

# Monitor (msgr2) and RADOS Gateway. The OSD and the manager use 6800-7300, not listed: `docker inspect` (27.0) fails
# on a container with an exposed port range.
EXPOSE 3300 8080

ENTRYPOINT ["/usr/local/bin/start_ceph.sh"]
