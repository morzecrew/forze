"""Opening a store's database file: created ``0600``, in a directory only this user can write."""

import os
import sqlite3
import stat
from pathlib import Path

from forze.base.exceptions import exc

# ----------------------- #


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

    The directory is created ``0700`` when missing and refused when another user can write to
    it. The file is created before SQLite opens it, never through a symlink, and a wider mode
    is narrowed.

    :raises CoreException: ``configuration`` for a shared directory, a name differing only in
        case from another file there, a path that is not a regular file, or a file swapped
        while it was opened.
    :raises OSError: when the directory or the file cannot be created.
    :raises sqlite3.Error: when SQLite cannot open the file.
    """

    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    _refuse_a_shared_directory(path.parent)
    _refuse_a_case_alias(path)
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

    return conn
