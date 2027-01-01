# docker build -t clickhouse/stateless-test-ceph .
#
# The image of the stateless jobs on the `rados` disk (`functional_tests_rados_jobs`): `clickhouse/stateless-test` with
# `librados2`, which the glibc builds with `ENABLE_RADOS` load with `dlopen`, and the Ceph daemons, which
# ci/jobs/scripts/functional_tests/setup_ceph.sh starts inside the job's container. It is an image of its own, so that the
# other stateless jobs do not carry Ceph.
#
# The packages are those of Ubuntu 24.04 (Squid 19.2): ceph.com has no Reef packages for this release. Reef (18.2), the
# minimum release of the `rados` disk, is what the integration tests use (ci/docker/integration/ceph).
ARG FROM_TAG=latest
FROM clickhouse/stateless-test:$FROM_TAG

RUN apt-get update -y \
    && env DEBIAN_FRONTEND=noninteractive \
        apt-get install --yes --no-install-recommends \
            ceph-common \
            ceph-mgr \
            ceph-mon \
            ceph-osd \
            librados2 \
            radosgw \
            uuid-runtime \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* /var/cache/debconf /tmp/* \
    && ceph-mon --version
