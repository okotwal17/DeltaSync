"""The project's own error types, shared by the rest of the code."""


class ChunkNotFound(KeyError):
    """Raised by a store's get() when it has no chunk with that hash."""


class SyncError(Exception):
    """A request made by the client failed (our server or cloud storage returned an error)."""


class IntegrityError(SyncError):
    """Downloaded data doesn't match what the manifest says it should be."""
