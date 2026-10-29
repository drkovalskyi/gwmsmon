"""Helpers for fork-based worker pools."""

import contextlib
import gc


@contextlib.contextmanager
def frozen_heap():
    """Keep the parent's heap out of forked children's garbage collection.

    Fork shares the parent's heap copy-on-write, but a full collection
    in a child writes to the GC header of every inherited container
    and so copies most of the heap into that child. With a ~14 GB
    parent, 8 state.update workers did that at once and the collector
    was OOM-killed on every cycle (2026-10-29). gc.freeze() moves all
    tracked objects to the permanent generation, which collections in
    the children skip. Wrap the fork and the children's lifetime.
    """
    gc.freeze()
    try:
        yield
    finally:
        gc.unfreeze()
