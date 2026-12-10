import contextlib
import json
import os
import select
import signal
import socket
import subprocess
import sys
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal, NoReturn
from urllib.parse import urlsplit

from lakelog.actions import Txn
from lakelog.errors import VersionExists
from lakelog.store import LocalStore, ObjectInfo, ObjectStore, S3Store
from lakelog.table import Table
from tests.chaos.harness import ROOT, batch, s3_at

When = Literal["before", "mid", "after"]
REPO = Path(__file__).parents[2]
KILLED = -signal.SIGKILL


def die() -> NoReturn:
    os.kill(os.getpid(), signal.SIGKILL)
    raise AssertionError("survived SIGKILL")


def raises(error: Exception) -> Callable[[], None]:
    def act() -> None:
        raise error

    return act


class Fault:
    def __init__(
        self,
        inner: ObjectStore,
        part: str | None = None,
        when: When = "before",
        act: Callable[[], object] = die,
    ) -> None:
        self.inner, self.part, self.when, self.act = inner, part, when, act
        self.calls: list[tuple[str, str, str]] = []
        self.fired = 0

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    def claims(self) -> list[tuple[str, str]]:
        return [(key, outcome) for op, key, outcome in self.calls if op == "put_if_absent"]

    def gets(self) -> list[str]:
        return [key for op, key, _ in self.calls if op == "get"]

    def get(self, key: str) -> bytes:
        self.calls.append(("get", key, "sent"))
        return self.inner.get(key)

    def list(self, prefix: str) -> list[ObjectInfo]:
        return self.inner.list(prefix)

    def delete(self, key: str) -> None:
        self.inner.delete(key)

    def put(self, key: str, data: bytes) -> None:
        self._send("put", self.inner.put, key, data)

    def put_if_absent(self, key: str, data: bytes) -> None:
        self._send("put_if_absent", self.inner.put_if_absent, key, data)

    def _send(self, op: str, send: Callable[[str, bytes], None], key: str, data: bytes) -> None:
        hit = self.part is not None and self.part in key
        if hit:
            self.part = None
            self.fired += 1
        if hit and self.when == "before":
            self.act()
        try:
            send(key, data)
        except VersionExists:
            self.calls.append((op, key, "412"))
            raise
        self.calls.append((op, key, "ok"))
        if hit and self.when == "after":
            self.act()


class DroppingProxy:
    def __init__(self, lands: bool, on_drop: Callable[[], object] = lambda: None) -> None:
        url = urlsplit(os.environ.get("LAKELOG_S3_ENDPOINT", "http://localhost:9000"))
        self.upstream = (url.hostname or "localhost", url.port or (443 if url.scheme == "https" else 80))
        self.lands, self.on_drop = lands, on_drop
        self.dropped = 0
        self._armed = threading.Lock()
        self.server = socket.create_server(("127.0.0.1", 0))
        self.endpoint = f"http://127.0.0.1:{self.server.getsockname()[1]}"
        threading.Thread(target=self._accept, daemon=True).start()

    def __enter__(self) -> "DroppingProxy":
        return self

    def __exit__(self, *exc: object) -> None:
        self.server.close()

    def _accept(self) -> None:
        while True:
            try:
                client, _ = self.server.accept()
            except OSError:
                return
            threading.Thread(target=self._relay, args=(client,), daemon=True).start()

    def _drop(self) -> None:
        self.dropped += 1
        self.on_drop()

    def _relay(self, client: socket.socket) -> None:
        with contextlib.suppress(OSError), client, socket.create_connection(self.upstream) as up:
            hit = False
            while True:
                for sock in select.select([client, up], [], [])[0]:
                    data = sock.recv(1 << 16)
                    if not data:
                        return
                    if sock is up:
                        if hit and not data.startswith(b"HTTP/1.1 100"):
                            return self._drop()
                        client.sendall(data)
                        continue
                    head = data.split(b"\r\n", 1)[0]
                    if (
                        head.startswith(b"PUT ")
                        and head.endswith(b".json HTTP/1.1")
                        and b"/_log/" in head
                        and self._armed.acquire(blocking=False)
                    ):
                        hit = True
                        if not self.lands:
                            return self._drop()
                    up.sendall(data)


def spec_of(store: ObjectStore, part: str | None, when: When, action: str) -> str:
    where: dict[str, str]
    if isinstance(store, LocalStore):
        where = {"local": str(store.root)}
    else:
        assert isinstance(store, S3Store)
        where = {"bucket": store.bucket, "endpoint": store.client.meta.endpoint_url}
    return json.dumps({**where, "part": part, "when": when, "action": action})


def start_writer(store: ObjectStore, action: str, part: str | None = None, when: When = "before") -> Any:
    argv = [sys.executable, "-m", "tests.chaos.faults", spec_of(store, part, when, action)]
    return subprocess.Popen(argv, cwd=REPO, stderr=subprocess.PIPE, text=True)


def reap(writer: Any) -> None:
    writer.kill()
    writer.wait()
    writer.stderr.close()


def killed(store: ObjectStore, action: str, part: str, when: When) -> None:
    writer = start_writer(store, action, part, when)
    try:
        _, stderr = writer.communicate(timeout=90)
    finally:
        reap(writer)
    assert writer.returncode == KILLED, f"writer exited {writer.returncode}, not by SIGKILL:\n{stderr}"


def die_publishing(part: str, publish: Callable[[Any, Any], None]) -> Callable[[Any, Any], None]:
    def torn(src: Any, dst: Any) -> None:
        if part in str(dst):
            die()
        publish(src, dst)

    return torn


def main(spec: dict[str, Any]) -> None:
    inner: ObjectStore = (
        LocalStore(Path(spec["local"])) if "local" in spec else s3_at(spec["bucket"], spec["endpoint"])
    )
    part, when = spec["part"], spec["when"]
    if part is not None and when == "mid":
        for publish in ("link", "replace"):
            setattr(os, publish, die_publishing(part, getattr(os, publish)))
        part = None
    table = Table.open(Fault(inner, part, when), ROOT)
    if spec["action"] == "checkpoint":
        table.checkpoint()
    else:
        table.append(batch("k", 0), txn=Txn("k", 0))


if __name__ == "__main__":
    main(json.loads(sys.argv[1]))
