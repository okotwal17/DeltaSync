"""Builds the FastAPI server. The endpoints themselves are in endpoints.py."""

from __future__ import annotations

from fastapi import FastAPI

from deltasync.endpoints import direct_router, router
from deltasync.metadata import MetadataDB
from deltasync.store import ChunkStore, DirectTransferStore


def create_app(
    store: ChunkStore,
    db: MetadataDB,
    verify_uploads: bool = True,
    direct_transfers: bool = False,
) -> FastAPI:
    """Build the app around a given store and database (tests pass temp ones).

    verify_uploads=False skips the SHA-256 check on chunk upload. It exists
    only so a benchmark can measure what the check costs; never turn it off
    for real use.

    direct_transfers=True hands clients signed URLs so chunk bytes go straight
    to and from storage instead of through this server. Needs a DirectTransferStore. The
    uploads are still verified: at manifest commit, before they become chunks.
    """
    if direct_transfers and not isinstance(store, DirectTransferStore):
        raise ValueError(f"{type(store).__name__} does not support direct transfers")
    app = FastAPI(title="DeltaSync")
    # Endpoints read these through request.app.state.
    app.state.store = store
    app.state.db = db
    app.state.verify_uploads = verify_uploads
    app.state.direct_transfers = direct_transfers

    app.include_router(router)
    if direct_transfers:
        app.include_router(direct_router)
    return app
