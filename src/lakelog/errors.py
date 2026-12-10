from typing import Literal


class LakelogError(Exception):
    pass


class NotFound(LakelogError):
    pass


class VersionExists(LakelogError):
    pass


class CorruptTable(LakelogError):
    pass


class UnsupportedProtocol(LakelogError):
    pass


class SchemaMismatch(LakelogError):
    pass


ConflictKind = Literal[
    "ConcurrentAppend",
    "ConcurrentDeleteRead",
    "ConcurrentDeleteDelete",
    "MetadataChanged",
    "ProtocolChanged",
    "ConcurrentTransaction",
]


class Conflict(LakelogError):
    def __init__(self, kind: ConflictKind, version: int | None = None, path: str | None = None) -> None:
        super().__init__(f"{kind}: version {version}, path {path}")
        self.kind, self.version, self.path = kind, version, path
