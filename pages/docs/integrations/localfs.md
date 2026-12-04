---
title: Local directory
icon: lucide/folder
summary: Object storage in a directory on the machine — the storage contracts with no object store to run
---

`forze[localfs]` implements object storage in a directory on the machine the app runs on — the
same storage contracts as [S3](s3.md) and [GCS](gcs.md), for an app that has no object store:
a single-host install, an air-gapped site, an operator console.

It is **POSIX only**, and **not over NFS**: every write serializes on `flock`, which Windows
does not have and NFS does not honor reliably. Tests use the mock, not this: `MockDepsModule`
registers the same storage keys in memory.

## Install

```bash
uv add 'forze[localfs]'
```

The extra installs nothing; the package is standard library only.

## The client

```python
from forze_localfs import LocalFsClient

localfs = LocalFsClient(root="/var/lib/app/storage")
```

The root must be an absolute path to an existing directory the app can write. The client
refuses a relative root when it is built, and a platform without POSIX locks the same way.

## Wire it

Each storage route names a **bucket**, a directory under the root, keyed by `StorageSpec.name`:

```python
from forze.application.execution import DepsRegistry, LifecyclePlan
from forze_localfs import (
    LocalFsClient,
    LocalFsDepsModule,
    LocalFsStorageConfig,
    localfs_lifecycle_step,
)

localfs = LocalFsClient(root="/var/lib/app/storage")

deps = DepsRegistry.from_modules(
    LocalFsDepsModule(
        client=localfs,
        storages={"assets": LocalFsStorageConfig(bucket="assets")},
    ),
)
lifecycle = LifecyclePlan.from_steps(localfs_lifecycle_step())
```

At startup the step checks the root is a writable directory and reaps the files a crashed write
left behind. Bucket names follow S3's rules, 3–63 characters from `a-z 0-9 . -`; anything else is
refused before it touches the filesystem. Create bucket directories yourself, as you would
provision S3 buckets: listing a missing one is a `configuration` error.

A bucket, and every directory the store makes inside it, must be a real directory. A symlink at
any of those levels is refused with `configuration` (`localfs_not_a_directory`), so nothing the
store writes, reads or reaps lands outside the root. To keep the store on another disk, point
the root there: the root itself may be a symlink.

## What it provides

| Contract | Operations | Keyed by |
|----------|-----------|----------|
| Storage query | `download`, `download_stream`, `download_range`, `download_if_changed`, `head`, `list` | `StorageSpec.name` (`storages`) |
| Storage command | `upload`, `upload_stream`, `overwrite_stream`, `delete`, `copy`, `move`, `put_object_tags` | `StorageSpec.name` (`storages`) |

The full method surface is the [storage contract](../reference/contracts/stores.md#storage).

Presigned URLs need something answering HTTP, so a presign call fails with
`localfs_presign_unsupported`. A spec with `direct_transfer=True`, which marks ports that hand
out presigned URLs or upload sessions, is refused at wiring with
`localfs_direct_transfer_unsupported`. Streamed writes still work: the store implements the
multipart steps they run on.

## Notes

- **A write is all or nothing.** An object is a JSON record named by the SHA-256 of its key and
  an immutable blob beside it; the write lands the blob, then replaces the record. A crash leaves
  the old object or the new one, never a mix, plus an orphan file the next startup reaps.
- **Reads never wait for writes, and never find an object missing mid-overwrite.** Blobs are
  never changed in place, so a read whose blob was just replaced reads the newer record instead.
  `download_stream` reads in ranges pinned to the first ETag, so an object replaced mid-stream
  fails the next read with `conflict`, as on S3 and GCS.
- **The root can be shared.** The startup step touches only files under bucket-named
  directories that carry the names this store gives its own files.
- **Keys are never paths.** `a/./b` and `a/b`, `Report` and `report`, `a` and `a/b` are distinct
  objects, and no key reaches outside the root.
- **The ETag is the quoted SHA-256** of the stored bytes, so it changes exactly when they do.
- **Tenancy goes up to `namespace`**, a bucket directory per tenant: give `bucket` a callable of
  the tenant id. There is no client per tenant, so a `dedicated` floor is refused at wiring.
- **`encrypt=True` works as on S3 and GCS**: the files hold ciphertext. There is no
  server-side encryption.
- **Listing reads every record in the bucket**, then filters, sorts and pages. That is fine for
  thousands of objects and slow for millions; past that, use an object store.
