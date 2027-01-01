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

# `python3` of the base image is newer than that of Ubuntu, which the packages `python3-rados` and `python3-ceph-argparse` are
# built for, so the `ceph` command gets the interpreter of Ubuntu. Both interpreters search /usr/lib/python3/dist-packages, and
# `urllib3` imports the package `OpenSSL` if it is there, which does not load in the newer one: the scripts of the job could not
# use `boto3`. In Ceph only the HTTPS modules of the manager need it, which the test cluster does not enable.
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
    && sed -i '1s|^#!.*$|#!/usr/bin/python3.12|' /usr/bin/ceph \
    && rm -r /usr/lib/python3/dist-packages/OpenSSL \
    && ceph --version \
    && python3 -c 'import boto3, requests, yaml'
