# Cephx credentials for ClickHouse on RADOS

Use one namespace per tenant in both the data pool and the replicated metadata pool.
For a disk with `namespace_prefix = prod` and `tenant = alice`, the cap must name the
literal namespace `prod/alice`. With no prefix the namespace is just `alice`.
Without an explicit tenant, ClickHouse uses `default`.

Provision the identities as a Ceph administrator. This example assumes dedicated
`clickhouse-data` and `clickhouse-meta` pools. Run it in a private directory and
distribute each keyring only to the service that needs it.

```bash
umask 077
ceph auth get-or-create client.clickhouse-alice-reader mon 'allow r' \
  osd 'allow r pool=clickhouse-data namespace="prod/alice", allow r pool=clickhouse-meta namespace="prod/alice"' \
  -o ceph.client.clickhouse-alice-reader.keyring
ceph auth get-or-create client.clickhouse-alice-writer mon 'allow r' \
  osd 'allow rw pool=clickhouse-data namespace="prod/alice", allow rw pool=clickhouse-meta namespace="prod/alice"' \
  -o ceph.client.clickhouse-alice-writer.keyring
ceph auth get-or-create client.clickhouse-gc mon 'allow r' \
  osd 'allow rw pool=clickhouse-data, allow rw pool=clickhouse-meta' \
  -o ceph.client.clickhouse-gc.keyring
```

- Use the reader key on read-only query nodes. Set the disk's `client_name` to
  `client.clickhouse-alice-reader`, set `keyring` to its keyring's absolute path,
  set `namespace_prefix` and `tenant` as above, and set `readonly` to `true`.
  The OSD rejects deletion even if a client bypasses the ClickHouse disk.
- Use the tenant writer key on nodes that insert or merge for that tenant.
  Ceph's `w` permission includes deletion. Ceph prevents the writer from
  deleting objects in other namespaces, but does not prevent a direct RADOS
  client with that key from deleting within its own namespace. The catalog
  engine must keep physical deletion on the GC path. This is not a protection
  against a compromised writer in its own tenant.
- Keep the GC key separate from the writer key and off query nodes. Its pool-wide
  caps are for the orphan scanner, which lists across tenant namespaces. Give
  the key only to nodes eligible to run GC, and use it only on the GC path.
  Wiring this credential into catalog GC is plan item `P3.2`.

Do not give ordinary clients the Ceph admin key. For a plain `MergeTree` disk
using `metadata_type = local`, omit the metadata pool grant if it is unused.
A writable local-metadata disk performs its own object removal and is not covered
by the catalog engine's GC separation.

See [Ceph user management](https://docs.ceph.com/en/reef/rados/operations/user-management/)
for capability syntax and key rotation.
