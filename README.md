# Durable build graph collection

A build cache stores content-addressed objects with immutable child references. A build root keeps its full transitive closure available through `walk()`. A writer can publish a root or remove it and run `sweep()` in one SQLite WAL transaction. A sweep removes unreachable objects and preserves any shared child still reachable from a surviving root. Concurrent publication takes the write lock before looking up its object. The baseline holds up to 4,096 objects and collects the entire unreachable set per sweep.

Python 3.11 with SQLite supporting WAL and `RETURNING`. In the synthetic demo a child exits during a sweep. The reopened store has both published builds intact, and a committed sweep removes just the obsolete build while keeping its shared runtime.

## Fixed build views

`GraphStore.open_view(name)` captures the complete committed `digest -> payload` closure of root `name` and returns a unique, never-reused string view id. The snapshot is materialized in a companion view store (`<path>.views`), so it is independent of the main graph's write lock: if another builder's transaction has repointed `name` but not committed, the old view is still captured.

- `GraphStore.walk_view(view_id)` returns the same `{digest: payload}` mapping format as `walk(name)`. It stays unchanged across process restarts, root replacement/removal and main-graph reclamation.
- `GraphStore.close_view(view_id)` releases a view; closing an unknown or already closed id is a no-op, and a later `walk_view` raises `KeyError`.
- Opening a missing root raises `KeyError`. At most four unclosed views per library are allowed; a fifth `open_view` raises `ValueError` (the cap is durable across processes).
- A view is a private snapshot: it does not pin main-graph slots and does not let callers reference or republish digests that `sweep`/`sweep_step` later reclaims from the main `objects` table.

## Incremental collection

`Editor.sweep_step(limit)` runs inside the existing `batch()` transaction and reclaims at most `limit` unreachable main-graph objects (`limit` must be an integer in `1..32`, otherwise `ValueError`), returning the sorted tuple of reclaimed digests. The selection is a parent-before-child prefix of the unreachable DAG, so every committed step leaves roots, their dependencies and all surviving `links` references intact. While unreachable objects exist each step removes at least one; with a stable root set and no new objects, repeated steps drain the unreachable set to empty. Each committed deletion frees one slot of the original 4,096-object budget; a crash before the outer `batch()` commit rolls the deletions back.

`Editor.sweep()` remains the full one-shot collection entry point and likewise never touches the materialized fixed views.

```sh
python3 -B -m unittest -v
python3 -B demo.py
python3 -B acceptance_check.py   # end-to-end choreography from the task spec
```
