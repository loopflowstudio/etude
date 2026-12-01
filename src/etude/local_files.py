"""Read a changing local tree without following symlinks."""

import errno
import os
import stat
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import BinaryIO


@contextmanager
def open_directory(path: Path) -> Iterator[int]:
    """Pin each directory while opening its child."""
    anchor, *parts = path.absolute().parts
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    with ExitStack() as opened:
        parent = os.open(anchor, flags)
        opened.callback(os.close, parent)
        try:
            for part in parts:
                parent = os.open(part, flags, dir_fd=parent)
                opened.callback(os.close, parent)
        except OSError as error:
            if error.errno in (errno.ELOOP, errno.ENOTDIR):
                raise FileNotFoundError(path) from None
            raise
        yield parent


@contextmanager
def open_regular_file(path: Path) -> Iterator[BinaryIO]:
    """Refuse links and special files on the same open used for the read."""
    with open_directory(path.parent) as parent:
        try:
            fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        except OSError as error:
            if error.errno == errno.ELOOP:
                raise FileNotFoundError(path) from None
            raise
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise FileNotFoundError(path)
        with os.fdopen(fd, "rb", closefd=False) as stream:
            yield stream
    finally:
        os.close(fd)
