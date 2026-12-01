"""Where bodies over the size threshold go. Ciphertext only. LocalBlobStore is a FAKE of an object store
(S3, GCS, MinIO) with the same small interface; keys are `<tenant>/<session>/<seq>-<attempt>`."""
import os
import tempfile
from pathlib import Path
from typing import Protocol


class BlobStore(Protocol):
    def put(self, key: str, data: bytes) -> None: ...

    def get(self, key: str) -> bytes: ...

    def delete(self, key: str) -> None:
        """Deletes one blob; a missing one is not an error."""

    def delete_prefix(self, prefix: str) -> int:
        """Deletes every blob whose key starts with `prefix` (a plain string prefix, as in an object store);
        returns how many."""


class LocalBlobStore:
    def __init__(self, root: str):
        self._root = Path(root).resolve()
        self._root.mkdir(parents=True, exist_ok=True)

    def _path(self, key: str) -> Path:
        path = (self._root / key).resolve()
        if self._root not in path.parents:  # keys come from checked ids, but never trust that here
            raise ValueError(f"blob key {key!r} is outside the store")
        return path

    def put(self, key: str, data: bytes) -> None:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=path.parent)  # write then rename: a reader never sees half a blob
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
            os.replace(tmp, path)
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise

    def get(self, key: str) -> bytes:
        return self._path(key).read_bytes()

    def delete(self, key: str) -> None:
        self._path(key).unlink(missing_ok=True)

    def delete_prefix(self, prefix: str) -> int:
        start = self._path(prefix.rsplit("/", 1)[0]) if "/" in prefix else self._root  # the deepest folder the prefix names
        if not start.is_dir():
            return 0
        doomed = [p for p in start.rglob("*") if p.is_file() and p.relative_to(self._root).as_posix().startswith(prefix)]
        for p in doomed:
            p.unlink(missing_ok=True)
        return len(doomed)
