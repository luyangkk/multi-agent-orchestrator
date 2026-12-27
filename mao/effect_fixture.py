"""Local effect journal used by the fixture executors."""

import hashlib
import json
import os
from pathlib import Path
import stat
import sys
from tempfile import NamedTemporaryFile


def record_path(root, key):
    return root / hashlib.sha256(key.encode()).hexdigest()


_MAX_RECORD_BYTES = 8192


def read(root, request):
    path = record_path(root, request["idempotency_key"])
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return {**request, "state": "unknown"}
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ValueError("Fixture record must be a regular file")
        raw = stream.read(_MAX_RECORD_BYTES + 1)
    if len(raw) > _MAX_RECORD_BYTES:
        raise ValueError("Fixture record exceeds size limit")
    return json.loads(raw)


def apply(root, request, state):
    path = record_path(root, request["idempotency_key"])
    record = {
        **request, "state": state,
        "audit_id": hashlib.sha256(("audit:" + request["idempotency_key"]).encode()).hexdigest(),
    }
    with NamedTemporaryFile(dir=root, delete=False) as stream:
        temp_path = stream.name
        try:
            stream.write(json.dumps(record).encode())
            stream.flush()
            os.fsync(stream.fileno())
            try:
                os.link(temp_path, path)
            except FileExistsError:
                if read(root, request) != record:
                    raise ValueError("Fixture key has another binding")
            fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        finally:
            os.unlink(temp_path)
    return record


if __name__ == "__main__":
    request = json.load(sys.stdin)
    if sys.argv[1:] == ["apply"]:
        result = apply(Path("/effect"), request, "applied")
    elif sys.argv[1:] == ["readback"]:
        result = read(Path("/effect"), request)
    else:
        sys.exit(2)
    print(json.dumps(result))
