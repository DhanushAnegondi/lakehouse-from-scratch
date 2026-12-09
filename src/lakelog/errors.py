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
