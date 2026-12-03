"""Opening a store's database file: created ``0600``, in a directory only this user can write."""

import os
import sqlite3
import stat
import threading
from pathlib import Path
from typing import Final

from forze.base.exceptions import exc

# ----------------------- #

STORE_BUSY_CODE: Final = "sqlite_store_busy"
"""A store another process, or another client in this one, holds."""

# The open files, by device and inode, so a hard link or a bind mount names the same file.
# ponytail: a client dropped without closing keeps its file refused until the process exits;
# tie the entry to the connection's lifetime if that ever bites.
_open_files: dict[tuple[int, int], sqlite3.Connection] = {}
_open_files_lock: Final = threading.Lock()

# ....................... #


def _refuse_a_shared_directory(directory: Path) -> None:
    """Refuse a directory another user could write to: they could swap a store file for a
    symlink between its check and SQLite's open."""

    info = os.stat(directory)
    owner = getattr(os, "getuid", None)

    if info.st_mode & (stat.S_IWGRP | stat.S_IWOTH) or (
        owner is not None and info.st_uid != owner()
    ):
        raise exc.configuration(
            f"SQLite store directory {directory} is writable by another user; use a directory "
            "only this process's user can write to",
            code="sqlite_directory_not_private",
        )


# ....................... #


def _refuse_a_case_alias(path: Path) -> None:
    # Another client, or a run before this one, may have created the store under another
    # spelling: on a case-insensitive filesystem both names open that one file.
    name = path.name

    for entry in os.listdir(path.parent):
        if entry != name and entry.casefold() == name.casefold():
            raise exc.configuration(
                f"SQLite store {name!r} differs only in case from {entry!r} in "
                f"{path.parent}; on a case-insensitive filesystem both are one file",
                code="sqlite_store_name_case_clash",
            )


# ....................... #


def open_private_database(path: Path, *, timeout: float = 5.0) -> sqlite3.Connection:
    """A connection to the database at *path* in autocommit mode, its file created ``0600``.
    Close it with :func:`close_private_database`.

    The directory is created ``0700`` when missing and refused when another user can write to
    it. The file is created before SQLite opens it, never through a symlink, and a wider mode
    is narrowed.

    One connection per file in a process: closing any descriptor of a file drops every POSIX
    lock this process holds on it, so a second opening of the file, under any name, is refused
    before it opens a descriptor.

    :raises CoreException: ``unavailable`` (``sqlite_store_busy``) for a file this process has
        open already; ``configuration`` for a shared directory, a name differing only in case
        from another file there, a path that is not a regular file, or a file swapped while it
        was opened.
    :raises OSError: when the directory or the file cannot be created.
    :raises sqlite3.Error: when SQLite cannot open the file.
    """

    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    _refuse_a_shared_directory(path.parent)
    _refuse_a_case_alias(path)

    # Held through the open, so no other opening in this process runs between the check and
    # the registration.
    with _open_files_lock:
        try:
            info = os.lstat(path)

        except FileNotFoundError:
            info = None

        if info is not None and (info.st_dev, info.st_ino) in _open_files:
            raise exc.unavailable(
                f"SQLite store {path} is open in this process already; one client holds a store",
                code=STORE_BUSY_CODE,
                details={"path": str(path)},
            )

        conn, key = _open(path, timeout)
        _open_files[key] = conn

        return conn


# ....................... #


def close_private_database(conn: sqlite3.Connection) -> None:
    """Close *conn*, opened by :func:`open_private_database`, and let its file be opened
    again."""

    try:
        conn.close()

    finally:
        with _open_files_lock:
            for key in [key for key, held in _open_files.items() if held is conn]:
                del _open_files[key]


# ....................... #


def _open(path: Path, timeout: float) -> tuple[sqlite3.Connection, tuple[int, int]]:
    # Created 0600 before SQLite opens it, so the file is never readable by others, and never
    # through a symlink, which could point the store's writes at another file.
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)

    try:
        opened = os.fstat(fd)

        if not stat.S_ISREG(opened.st_mode):
            raise exc.configuration(
                f"SQLite store {path} is not a regular file",
                code="sqlite_store_not_a_file",
            )

        # The mode applies only to a file this call creates: narrow one made wider.
        if stat.S_IMODE(opened.st_mode) != 0o600:
            os.fchmod(fd, 0o600)

        conn = sqlite3.connect(path, isolation_level=None, timeout=timeout)

        try:
            # The path must still name the file checked above. In a private directory nobody
            # else can swap it; this catches a swap the directory check missed.
            now = os.lstat(path)

            if (now.st_dev, now.st_ino) != (opened.st_dev, opened.st_ino):
                raise exc.configuration(
                    f"SQLite store {path} changed while it was opened",
                    code="sqlite_store_swapped",
                )

        except BaseException:
            conn.close()
            raise

    finally:
        os.close(fd)

    return conn, (opened.st_dev, opened.st_ino)
