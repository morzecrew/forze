# Unit 66 · RFC 0097 P3 — object storage in a local directory (#1082)

Branch `feat/localfs-storage`, PR #1082. §12's P3: §5.4, the battery seat, the crash cases and the
localfs page. None of P3's rows (16 to 24) was `OPEN`, so none is settled here. No `LOCKED` row
was departed from.

**Drift count: 1.** Seventeen entries, D-602 to D-618: fourteen `spec-gap`, two `discovery`,
one `drift`. The drift is row 18's shared lock for readers, dropped because `flock` let a stream of
readers hold off every writer (D-614). One `discovery` is a window the sweep rule leaves between a
writer creating its temp file and locking it (D-604); the other is a sweep that reaped files the
store never wrote (D-606). An independent review of the branch found both D-606 and D-614, and
a review of the PR found symlinks that led writes and the sweep out of the root (D-616) and
upload files whose directory entries were never fsynced (D-617), and a naive
`if_modified_since` that raised `TypeError` here and in the mock (D-618). Most
of the gaps are names and lifetimes for files the RFC implies but does not name: the lock file,
the temp files and the upload directory's contents. Seventy-one deliberate breaks, one per
behaviour, each failed a test: sixty-nine of `src/forze_localfs` and two of the mock's
conditional read. Eleven of them pin the failure and race paths a coverage run found no test
reached: a write that fails mid-way leaves nothing behind, a lock file replaced while a writer
waits is taken again, and a record whose blob is gone reads as a damaged store.

## D-602 — The lock file sits beside the record, and delete removes it

- **Touches:** row 17 (`LOCKED`): names the record and the blobs only; row 19 (`ASSUMED`): writes
  serialize per object on `flock`; §5.4 ("`fcntl.flock` over a lock file").
- **Built:** `<digest>.lock` beside the record, created `0600` by a writer or the sweep; readers
  never touch it (D-614), and a tag update or delete that finds none has no object. The record cannot be
  the lock, because `os.replace` swaps its inode; locking the `<hh>` directory would serialize every
  key sharing those two characters, not one object. Delete unlinks the lock file while holding it,
  so a deleted key leaves no file, and `_lock` checks after every `flock` that the path still names
  the inode it locked, taking the lock again on the file there now if not. The sweep unlinks the
  lock file of an object it finds with no record.
- **Evidence:** `tests/unit/test_forze_localfs/test_localfs_client.py::test_delete_leaves_no_file_behind`;
  `test_localfs_crash.py::test_two_processes_racing_a_conditional_overwrite_one_wins` (with the
  lock replaced by a descriptor on `/dev/null`, both processes won).
- **Class:** `spec-gap`: §5.4 names a lock file, and neither the section nor row 17 says where it
  lives or when it goes away.
- **Proposed row:** new, `ASSUMED` — beside an object's record, `<digest>.lock` is the file its
  writers and readers `flock`; delete unlinks it under the lock, and every locker re-checks the
  inode. An addition beside row 17's names, not a change to them.

## D-603 — Temp files are named after what they become

- **Touches:** row 17 (`LOCKED`); row 18 (`ASSUMED`): blob and record each land by temp file.
- **Built:** a blob's temp is `<digest>.<blob id>.tmp` and a record's `<digest>.json.<id>.tmp`,
  both in the object's directory, so the rename never crosses a directory. Ids are `uuid7` hex.
  Both are created `O_EXCL | O_NOFOLLOW`. The sweep reaps both kinds; a record temp is written only
  under the object's lock, so the sweep, which takes that lock before reaping, never reaps one a
  live writer is about to replace.
- **Evidence:** `test_localfs_client.py::test_the_sweep_reaps_only_orphans` (a blob temp and a
  record temp left behind are reaped, the live object kept).
- **Class:** `spec-gap`.
- **Proposed row:** fold into D-602's new row: `<name>.tmp` beside the record is a file still
  landing.

## D-604 — A writer checks its temp survived until its own `flock`

- **Touches:** row 18 (`ASSUMED`): a writer holds its blob's `flock` until the record commits, and
  the sweep reaps a file once it takes that lock without waiting and finds no record naming it.
- **Built:** a temp exists, unlocked, between its `O_CREAT` and its writer's `flock`. A sweep in
  that instant takes the free lock, finds no record naming the file and reaps it; the writer then
  streams into an unlinked inode and fails at the rename. After taking the lock the writer checks
  `st_nlink` and, at zero, closes the file and creates another.
- **Evidence:** `test_localfs_crash.py::test_a_temp_reaped_before_its_writer_locks_it_is_replaced`
  reaps the temp at the first `flock`; without the check the write fails with `FileNotFoundError`
  at the rename.
- **Class:** `discovery`: the rule is sound once a writer holds the lock, and the window before it
  shows only in the order of the system calls.
- **Proposed row:** 18 amendment `ASSUMED` — a writer that finds its temp unlinked once it holds the
  lock starts another.

## D-605 — The sweep waits on no lock

- **Touches:** row 18 (`ASSUMED`): the sweep takes the file's `flock` without waiting, then reads
  the record "under the object's lock".
- **Built:** the object's lock is taken without waiting too. An object another process is writing
  is skipped and left for the next startup, so startup never blocks on a write in flight.
- **Evidence:** `test_localfs_crash.py::test_a_sweep_skips_a_writer_parked_between_rename_and_record`,
  the `_land_record` cases: a writer parked holding the object's lock, and a sweep that returns at
  once, reaping nothing.
- **Class:** `spec-gap`: the row says how the file's lock is taken and not how the object's is.
- **Proposed row:** 18 amendment `ASSUMED` — the sweep takes the object's lock without waiting as
  well, and skips the object if it is held.

## D-606 — The sweep touches only files the store named

- **Touches:** row 18 (`ASSUMED`): "the startup sweep"; row 22 (`ASSUMED`): the root is any
  absolute, existing, writable directory.
- **Built:** `LocalFsClient.startup()`, run by `localfs_lifecycle_step`, checks the root, then
  sweeps and logs the count at `info`. The sweep first reaped every file under
  `<dir>/objects/<x>/` that was not a record or a lock file, and created a lock file beside each.
  A git checkout's loose objects (`.git/objects/<hh>/<38 hex>`) have that shape, so a root
  pointed at one lost them. It now walks only directories with a valid bucket name, and only
  files named `<digest>.<blob id>`, `<digest>.<blob id>.tmp` or `<digest>.json.<id>.tmp` in the
  `<hh>` directory their digest names. A file it cannot open is skipped rather than failing
  startup. Upload directories are left alone: an unfinished multipart upload is its caller's to
  complete or abort, as on S3, and nothing here expires it. A blob left by a write that failed
  without a crash, such as a full disk at the record, also waits for the next startup.
- **Evidence:** `test_localfs_client.py::test_the_sweep_touches_only_files_it_named` (a loose git
  object, another app's `media/objects/photos/holiday.jpg`, a non-bucket directory, a blob outside
  its digest's directory, a foreign name and an upload part all survive, and no lock file is
  created); restoring the old filter, or dropping the bucket-name or directory check, fails it.
  The review's reproduction deleted three git objects and a JPEG and left `git fsck` failing.
  `test_localfs_wiring.py::test_the_startup_step_checks_the_root_and_sweeps`.
- **Class:** `discovery`, from a review of the branch: the RFC's sweep rule says when a file may
  go, and is silent on which files it may consider at all.
- **Proposed row:** 18 amendment `ASSUMED` — the sweep considers only files with the store's own
  names, under bucket-named directories, in their digest's directory. 20 amendment `ASSUMED` — an
  abandoned upload stays until it is aborted; the sweep does not expire uploads.

## D-607 — The record holds the quoted ETag; `head` returns it bare

- **Touches:** row 23 (`ASSUMED`): ETag is the quoted SHA-256 of the stored bytes.
- **Built:** the record stores `"<sha256 hex>"`. `head_object` strips the quotes, as the S3 and GCS
  clients do, because `ObjectStorageHead.etag` is unquoted and the generated download routes add
  them back. Every comparison (`if_match` on writes and ranges, `if_none_match`) strips quotes on
  both sides.
- **Evidence:** `test_localfs_client.py::test_etag_is_the_quoted_sha256_of_the_bytes` and
  `test_the_etag_survives_a_multipart_write`.
- **Class:** `spec-gap`.
- **Proposed row:** 23 amendment `ASSUMED` — the record stores the quoted form; `head` returns it
  unquoted, as every client does.

## D-608 — The POSIX check sits in the client

- **Touches:** row 19 (`ASSUMED`): POSIX only, refused at wiring elsewhere.
- **Built:** `LocalFsClient` refuses to be built without `fcntl` (`configuration`,
  `localfs_posix_required`), and refuses a relative root (`localfs_root_invalid`). An app builds
  the client when it wires the module, so both surface at wiring. The import is guarded as in
  `forze_mock`'s persistence, so the package still imports elsewhere.
- **Evidence:** `test_localfs_client.py::test_a_platform_without_posix_locks_is_refused` (with
  `fcntl`'s absence simulated) and `test_the_root_must_be_absolute`.
- **Class:** `spec-gap`.
- **Proposed row:** none; row 19 holds.

## D-609 — Which refusal fires where

- **Touches:** row 20 (`ASSUMED`): presigning and upload sessions are refused by refusing a
  `direct_transfer=True` spec; §5.4: presign calls on the kernel raise `configuration`.
- **Built:** one factory class serves the query, command and upload-session keys, and each refuses
  a `direct_transfer=True` spec with `localfs_direct_transfer_unsupported`. A spec without the flag
  resolves on all three; its presign calls reach the client, which refuses with
  `localfs_presign_unsupported`, while `begin_upload`, `complete_upload` and `abort_upload` work.
- **Evidence:** `test_localfs_wiring.py::test_a_direct_transfer_spec_is_refused` (all three
  accessors), `test_localfs_client.py::test_presigned_urls_are_refused`; the battery's
  `check_aborting_an_upload_twice_is_a_no_op` runs a session on the command port.
- **Class:** `spec-gap`: the codes.
- **Proposed row:** 20 amendment `ASSUMED` — the two codes; a presign on a spec without the flag is
  refused when it is called.

## D-610 — The upload directory, and when content type binds

- **Touches:** row 20 (`ASSUMED`): the kernel implements the multipart primitives; §5.4: parts are
  files under `<bucket>/uploads/<upload id>/`.
- **Built:** the directory holds `upload.json` (`{"key": ...}`) and one file per part number,
  replaced when the part is sent again. The upload id is `uuid7` hex; an id of any other shape, or
  one opened for another key, answers `not_found`, so no id reaches a path. Content type and
  metadata bind at completion, as on GCS, which is where the shared adapter passes them. Completion
  concatenates the parts in part-number order into a new blob, commits it like any write, with
  `if_match` or `create_only`, and removes the directory. A part never sent fails with
  `validation`.
- **Evidence:** `test_localfs_client.py::test_multipart_sessions`,
  `test_the_etag_survives_a_multipart_write` (parts given out of order),
  `test_conditional_writes`.
- **Class:** `spec-gap`.
- **Proposed row:** 20 amendment `ASSUMED` — content type and metadata bind at completion.

## D-611 — Which of S3's bucket rules apply

- **Touches:** row 22 (`ASSUMED`): bucket names are checked against S3's bucket rules.
- **Built:** 3–63 characters from `a-z 0-9 . -`, a letter or digit at each end, no `..`, not an
  IPv4 address: the rules that bear on a directory name. S3's reserved prefixes and suffixes
  (`xn--`, `sthree-`, `-s3alias`, `--ol-s3`) are not checked. A static name is checked when
  `LocalFsStorageConfig` is built, a resolved one on every call, before either touches the
  filesystem (`localfs_bucket_name_invalid`).
- **Evidence:** `test_localfs_client.py::test_a_bucket_name_outside_the_rules_never_reaches_the_filesystem`.
- **Class:** `spec-gap`.
- **Proposed row:** 22 amendment `ASSUMED` — the subset above.

## D-612 — A failed file operation is `infrastructure`

- **Touches:** none; row 21 names the classes of a missing bucket and a missing object only.
- **Built:** any other `OSError` from a file operation is re-raised as `infrastructure`,
  `localfs_io_failed`, with the cause chained, as `forze_sqlite` does for its store.
- **Evidence:** `test_localfs_client.py::test_a_failed_file_operation_is_an_infrastructure_error`
  (a bucket made read-only).
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-613 — The shared adapter as it is, no settings model

- **Touches:** row 16 (`ASSUMED`): an `ObjectStorageClientPort` kernel under the shared adapter.
- **Built:** the factory returns `ObjectStorageAdapter` itself, with no subclass: content type
  comes from the file name, since `python-magic` is not standard library. The client takes only a
  root, so there is no settings model; the integrations index now counts four packages without
  one.
- **Evidence:** the storage battery through the module (`test_localfs_storage_conformance.py`),
  `test_localfs_client.py::test_wired_ports_round_trip`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-614 — Reads take no lock

- **Touches:** row 18 (`ASSUMED`): a reader reads the record and opens its blob under the shared
  lock; §5.4 ("the lock is held for that open only ... so a long upload never blocks reads").
- **Built:** first as the row says. Linux `flock` grants a new shared lock while an exclusive
  locker waits, so overlapping readers of one key held its overwrites, deletes and tag updates
  off: with 64 concurrent readers an overwrite took 5–7 s to land, and with 200 it had not landed
  after 10 s; each blocked writer also holds a worker thread. A read now takes no lock. It reads
  the record and opens the blob it names; if the blob is gone, an overwrite or delete committed in
  between, because a blob is unlinked only after its record is replaced or removed, so it reads
  the record again and opens the newer blob, or answers `not_found`. A record naming a missing
  blob it was not replaced from is a damaged store and fails with `localfs_io_failed`. Record
  replace and the old blob's unlink still run under the object's exclusive lock. `head`,
  `object_exists` and listing read records the same way; a listing carries each object's tags
  whether or not they were asked for, since they are in the record it already read.
- **Evidence:** `test_localfs_crash.py::test_a_read_does_not_wait_for_a_writer` (a read
  completes while the test holds the object's exclusive lock; with a shared lock taken first it
  is still waiting after 10 s); `test_readers_racing_overwrites_never_find_the_blob_missing`
  (without the re-read, a reader finds the blob gone within the test's 1.5 s run). The timings are the
  review's, on 16 cores.
- **Class:** `drift`, from a review of the branch: row 18 names the reader's shared lock, and
  the built store reads without it.
- **Proposed row:** 18 amendment `ASSUMED` — a reader takes no lock: it reads the record, opens
  the blob, and reads the record again if the blob is gone. Writers alone take the object's lock.

## D-615 — Files are the owner's alone, and new directories are durable

- **Touches:** row 18 (`ASSUMED`): blob and record land with a directory `fsync`.
- **Built:** directories are created `0700` and files `0600`, with `O_NOFOLLOW`, as in
  `forze_sqlite`. The root's own mode is the operator's. A directory the store creates (a bucket,
  `objects/`, `objects/<hh>/`, `uploads/`, an upload) is `fsync`ed into its parent, so the first
  object under a new `<hh>` survives a power loss as well as the rest.
- **Evidence:** `test_localfs_client.py::test_files_are_private_to_the_owner`. No test reaches
  the directory `fsync`, which only a power loss would show.
- **Class:** `spec-gap`; the directory `fsync` was raised by a review of the branch.
- **Proposed row:** none.

## D-616 — No symlink below the root

- **Touches:** row 17 (`LOCKED`): no key reaches outside the root; row 22 (`ASSUMED`): the root is
  an absolute, existing, writable directory; D-606.
- **Built:** a bucket was accepted by `is_dir()`, which follows symlinks, and `_mkdir` reused
  whatever already stood at a path. A symlink at `<bucket>`, `objects/`, `objects/<hh>/`,
  `uploads/` or an upload's directory therefore sent writes outside the root, and the sweep, which
  walked with `iterdir` and `glob`, reaped store-named files wherever such a link pointed. Every
  directory level below the root is now checked with `lstat` and refused unless it is a real
  directory: `configuration`, `localfs_not_a_directory`, on writes, reads, tag updates, deletes and
  uploads alike, and `_mkdir` refuses an existing symlink instead of reusing it. Records, blobs and
  parts open with `O_NOFOLLOW`, so a symlinked file fails with `localfs_io_failed` rather than
  serving another file's bytes. Listing and the sweep walk with `os.scandir` and never follow a
  link; a symlinked `<hh>` is skipped by both. The sweep also skips a directory it cannot read,
  as `glob` did, so another user's directory in a shared root cannot fail startup. A listing
  that meets one now fails with `localfs_io_failed`; `glob` skipped it and answered short. The
  root itself may be a symlink, which is how a store goes on another disk.
- **Evidence:** `test_localfs_client.py::test_a_symlinked_bucket_is_refused`,
  `test_a_symlinked_directory_inside_a_bucket_is_refused_on_write` (`objects`, `<hh>`, `uploads`),
  `test_reads_never_follow_a_symlink` and `test_the_sweep_never_descends_through_a_symlink` all
  failed before the change: the bucket was reported present, the writes landed in the link's
  target, the read returned the target's bytes, and the sweep reaped three files behind links.
  `test_every_call_refuses_a_directory_moved_behind_a_symlink` covers reads, tag updates,
  deletes, listings and every upload call at each level. `test_the_sweep_skips_what_it_cannot_read`
  passed on the `glob` walk and failed on the first `scandir` one, which raised
  `PermissionError`.
- **Class:** `spec-gap`, from a review of the PR: the RFC checks the root and is silent on what
  stands below it.
- **Proposed row:** 22 amendment `ASSUMED` — every directory below the root must be a real
  directory; a symlink there is refused with `configuration`. The root may be a symlink.

## D-617 — Every file lands the same way, upload files included

- **Touches:** row 18 (`ASSUMED`): blob and record land by temp file, `fsync`, rename, then a
  directory `fsync`; D-610 (the upload directory).
- **Built:** records landed that way, but an upload's `upload.json` was written in place, its
  bytes fsynced and its directory entry not, and a part was renamed into place with no directory
  `fsync`. A host crash after `create_multipart_upload` or `upload_multipart_part` returned could
  lose the upload or the part, and a manifest torn mid-write would have failed every
  `list_multipart_uploads` in the bucket with a JSON error. One helper now lands records,
  manifests and parts alike: a temp file beside the target, `fsync`, `os.replace`, then an
  `fsync` of the directory. Nothing else writes a file in place.
- **Evidence:** `test_localfs_crash.py::test_an_upload_and_its_parts_are_durable_once_acknowledged`
  records each directory `fsync` with the entries present at that moment; before the change no
  `fsync` of the upload's directory followed either the manifest or the part.
- **Class:** `spec-gap`, from a review of the PR: row 18 says how a blob and a record land, and
  D-610 added files that did not follow it.
- **Proposed row:** 20 amendment `ASSUMED` — an upload's manifest and parts land as a record does.

## D-618 — A naive `if_modified_since` is UTC

- **Touches:** the battery seat (§12's P3); the conditional download contract.
- **Built:** the localfs client and the mock compared the stored, aware modification time with
  the caller's `if_modified_since`, so a naive one raised `TypeError`. botocore stamps a naive
  header datetime as UTC (`parse_to_aware_datetime` sets `tzinfo=tzutc()`), and the GCS client's
  `_http_date` does the same, so both read it as UTC wall time. Localfs and the mock now do too,
  the port's docstring says so, and the shared battery pins it on every leg: the mock, localfs,
  S3 (RustFS and floci) and GCS.
- **Evidence:** `storage_conformance.py::check_a_naive_if_modified_since_reads_as_utc` failed on
  the mock and localfs legs with `TypeError: can't compare offset-naive and offset-aware
  datetimes`, and passed on S3 and GCS before any change.
- **Class:** `spec-gap`, from a review of the PR: the contract never said what a naive time
  means. The mock fix is user-facing, so it has a changelog entry.
- **Proposed row:** none; the port's docstring carries the rule.

## Close-out: `LOCKED` rows

- **Row 3, honored.** `LocalFsDepsModule` derives each storage's tier through
  `ObjectStorageDepsModule`, as S3 and GCS do. A localfs storage has no client of its own and the
  module's client is never routed, so no storage reaches `dedicated`:
  `test_localfs_wiring.py::test_a_dedicated_floor_is_refused`, and a `namespace` floor passes only
  with a bucket per tenant (`test_a_namespace_floor_needs_a_bucket_per_tenant`).
- **Row 17, honored.** Records are `<root>/<bucket>/objects/<hh>/<digest>.json` and blobs
  `<digest>.<blob id>` beside them, where `<digest>` is the SHA-256 of the key and the key is a
  record field. No key reaches a path component: `test_no_key_reaches_outside_the_bucket` writes
  `../../escape`, `/etc/passwd` and others and finds every file under `objects/`, and no symlink
  below the root is followed (D-616). The lock file and temp files (D-602, D-603) sit beside
  those names without changing them.
- **Row 24, honored.** P3 was built after P2 (#1070) shipped.
- **Rows 1 and 13** are not touched: a directory store has no credentials and no endpoint.

---
