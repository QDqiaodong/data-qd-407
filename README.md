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

## In-place compact storage

A library can be switched, on the original path, from the row-per-object
layout to a compressed layout that keeps every object digest, reference and
the 4,096-object budget unchanged.  Objects are deflate-compressed in the
`cobjects` table; `walk`, `add`, `publish`, `sweep`/`sweep_step` and the fixed
views keep the same interface and object identity.

- `prepare_compaction()` snapshots the committed graph into staged compressed
  tables and installs journaling triggers.  The original tables remain
  authoritative, so a pre-change client keeps reading and writing — including
  adding objects, repointing or removing roots and committing `sweep()`.
  Exiting after a prepare leaves a library a pre-change client can still use.
- `finish_compaction()` replays only the digests touched since the snapshot and
  commits the switch in one short write transaction (bounded I/O regardless of
  cache size).  If the newest committed root set is copied in full, uncommitted
  legacy transactions never leak partial state, and deleted objects stay
  deleted.  Afterwards every mutation through the old layout is rejected with an
  exception — including writes on a connection opened before the switch that
  holds no lock.  The switch can be resumed by another process; reads through
  a new client work immediately, before reclamation.
- `reclaim_compaction()` drops the obsolete row tables (leaving reject-triggered
  guard tables), then vacuums and truncates the WAL, shrinking every regular
  file in the cache directory to a small fraction of the original.  It is
  resumable, and repeating it never changes the graph.

Both `finish_compaction()` without a successful prepare and
`reclaim_compaction()` before a successful switch raise `RuntimeError`.
`prepare_compaction()`, `finish_compaction()` and `reclaim_compaction()` are
idempotent once their step is done; they never re-switch or alter the graph.

## Integrity protection and local repair

A library that has completed `reclaim_compaction()` can additionally enable
integrity protection with `GraphStore.enable_protection()`.  Protection covers
every object present at enable time and every object committed afterwards.
The flag is durable across reopen, repeated calls are no-ops, and any other
layout state raises `RuntimeError`.  If an existing object cannot already be
authenticated, the call raises `ValueError` and leaves no half-enabled
library behind.  Unprotected libraries keep their original read/write
semantics exactly.

Protection material lives in a dedicated `protection/` companion directory
and never occupies an object slot: a per-object length and SHA-256 record plus
one global XOR parity blob over every stored Deflate body (widened to the
widest body).

- On a protected library `walk(name)` returns the same digest-to-payload
  closure as before, but every member is authenticated: an incomplete Deflate
  stream, output above 64 KiB, trailing bytes after end-of-stream, or a body
  that fails to reproduce the object's digest from its payload and direct
  child digests makes the whole call raise `ValueError`.  Other, healthy
  builds stay fully readable.
- `Editor.publish()` verifies the entire closure before moving a root, so a
  build containing such an object (even only as an indirect dependency) is
  rejected as a whole with `ValueError` and the target root keeps its previous
  value.
- `Editor.repair_object(digest)`, available inside `batch()` on a protected
  library, recovers the single damaged object when its stored Deflate body
  suffered an equal-length replacement of one contiguous span of at most
  4096 bytes and every other object, reference and the protection material are
  intact.  It returns `True` after a repair and `False` when the object is
  already healthy; an unknown digest raises `KeyError` and any unsafe recovery
  raises `ValueError` without changing anything.  The repair commits or rolls
  back with the outer `batch()`, and digest, links, roots and the object
  budget are unchanged.  Calling it without protection raises `RuntimeError`.
- Damage does not block ordinary collection: `sweep_step()` and `sweep()` keep
  reclaiming unreachable objects under the same ordering and limits, and a
  surviving damaged object stays repairable afterwards.
- `GraphStore.fixture_body(digest, replacement=None)` is a test hook for
  compact libraries: it returns the raw stored Deflate bytes, or with an
  equal-length `bytes` argument replaces them in place (keys, links, roots and
  protection material untouched) and returns the previous bytes.

A dedicated library holding 256 incompressible 64 KiB objects plus at most
four objects of 64 bytes or less grows to at most 125% of its pre-enable
on-disk size after `enable_protection()` and a clean close; once reduced to
three retained objects of at most 64 KiB and reclaimed again, the whole
library directory is at most 4 MiB.

## Ordered build feed

A library that has completed `reclaim_compaction()` can expose an ordered,
acknowledged delivery stream for one root:

- `GraphStore.enable_feed(name)` subscribes the library to root `name` using
  the same name rules as `Editor.publish()` (a 1..64 character string; the
  root may not exist yet).  Subscription starts with the next successful
  batch: builds already committed at enable time are not backfilled.  The
  same `name` enabled again is a side-effect-free no-op; enabling a different
  root, or enabling on any layout other than `reclaimed`, raises
  `RuntimeError` (an invalid name raises `ValueError`).  The subscription and
  all acknowledgement progress are durable across reopen.
- Every successful `batch()` produces at most one delivery: when the
  subscribed root exists at batch end and its digest differs from the digest
  captured at batch entry, the final root and its complete closure are stored
  as the next sequence number.  Deleting the root, ending back at the entry
  digest (delete-and-recreate or a ping-pong repoint), republishing the same
  digest or changing only other roots produces no delivery.  Sequence numbers
  start at 1 and stay contiguous.
- `GraphStore.peek_feed()` returns the earliest unacknowledged
  `(seq, root_digest, objects)` with `objects` in the same
  `{digest: payload}` format as `walk()`, or `None` for an empty queue; the
  read does not consume.  `GraphStore.ack_feed(seq)` confirms only that head
  entry: the first confirmation returns `True`, replaying an already confirmed
  number returns `False`, and any other number raises `ValueError`.  Both
  entry points raise `RuntimeError` before the feed is enabled.
- The queue holds at most two unacknowledged deliveries.  A batch that would
  add a third while both are still unacked raises `OverflowError` as the batch
  body exits and rolls back every change in that batch (repoint, adds and
  sweeps included).  Acknowledgements are committed in the companion
  `<path>.feed` store independently of the publisher's transaction, so another
  process can peek and ack the committed head within seconds while the
  publisher holds the main write lock and is paused inside its batch; an ack
  committed before the body ends counts toward that batch's admission and is
  not undone by the publisher's rollback or exit.
- Delivery records and their materialized (decoded) closure bytes live in the
  main database and commit in the same transaction as the graph change, so a
  crash never leaks an uncommitted delivery or loses/duplicates a committed
  one.  The copied bytes remain deliverable after `sweep_step()`/`sweep()`
  reclaim the original `cobjects` slots (the original 4,096 budget is
  unaffected by feed rows); reclaimed digests can neither be republished nor
  referenced as new dependencies.  The feed uses no fixed-view slot and
  `walk(name)` always reads the current root.

## Durable draft builds

After `reclaim_compaction()`, a builder can continue from one committed build in a durable draft and save objects across calls, processes and exits:

- `GraphStore.fork_draft(name)` freezes the complete committed closure of root `name` in the companion `<path>.drafts` database and returns a unique, never-reused `draft_id`. A missing root raises `KeyError`; a library that already has one unfinished draft raises `ValueError`. A writer paused in an uncommitted repoint/reclamation cannot alter the snapshot because the fork reads only committed main-graph state.
- `GraphStore.add_draft(draft_id, payload, children=())` uses the same payload validation, canonical child set and content digest as `Editor.add()`. It may reference only the frozen closure and objects already saved in the draft; an unknown dependency raises `KeyError`. Re-adding the same digest is deduplicated. Frozen plus added objects are capped at 4,096 distinct objects; exceeding the cap raises `ValueError`. Each successful add is committed immediately and the draft is usable from another process after the creator exits.
- `GraphStore.walk_draft(draft_id, digest)` returns the selected digest's complete draft closure in the same `{digest: payload}` format as `walk()`. An unknown or ended draft raises `KeyError(draft_id)`; an unknown closure digest raises `KeyError(digest)`.
- `GraphStore.drop_draft(draft_id)` ends and removes a draft. The first successful drop returns `True`; a repeated, unknown or already ended id returns `False`.
- Draft storage is separate from the main graph's 4,096 object slots and does not use one of the four fixed-view slots. Drafts do not pin main-graph objects: `sweep()` and `sweep_step()` may delete main objects also used by a draft and free their slots, while the materialized draft closure remains readable. Ordinary `Editor.add()` still cannot reference digests reclaimed from the main graph or objects that exist only in a draft.
- `Editor.publish_draft(draft_id, digest, name)` runs inside an ordinary `batch()`. It copies only the selected closure's missing objects back into the main graph using `Editor.add()` identity and dependency ordering, reuses objects still present, and calls ordinary `publish(name, digest)` (including protected-closure verification and root-name validation). Capacity is checked from the current main object count plus unreleased build reservations; insufficient capacity raises `OverflowError` without changing the batch, and the same draft can be retried after space is freed. The draft is completed in the same ambient transaction via the ATTACHed draft database, so it ends only when the outer batch commits. A rollback, feed admission failure or process exit before commit leaves the old root, main graph, feed and draft unchanged. The normal feed hook still creates at most one delivery for the published root at commit.

## Cross-process build reservations

Two builders that need the same missing artifact would otherwise compile it
independently and discover the duplicate only when `Editor.add()` returns an
existing digest.  Worse, a dependency they both rely on may be reclaimed while
they compile, and a finished build may find no object slot left to land in.
A reclaimed compact library therefore lets local build processes of the same
user reserve compile rights before they start.

- `GraphStore.claim_build(recipe, children=())` takes a build identity formed
  by `recipe` (1..256 `bytes`) and the canonicalized set of direct child
  digests (the same validation and deduplication `Editor.add()` applies).  On
  a non-reclaimed layout it raises `RuntimeError`; an invalid recipe raises
  `ValueError`; a first claim whose direct children are not all stored raises
  `KeyError`.
- Each unreleased claim reserves exactly one of the original 4096 object
  slots (for the build's future root) and pins its direct children and their
  transitive dependencies against both `sweep()` and `sweep_step()`.
- When the same identity already has an unreleased claim, `claim_build`
  returns `None` even if no slot remains, letting a bumped builder wait for
  the holder instead of recompiling.  Otherwise, with a free slot, it returns
  a fresh, never-reused ticket string; with no free slot it raises
  `OverflowError`.  Compiling happens after the claim returns.
- Ordinary `add()` still returns the digest of an already-stored object.  A
  genuinely new object is admitted only if a slot remains beyond the
  unreleased reservations; otherwise the original `ValueError` budget rule
  applies.  A claim released by a process that exits frees its slot.
- Claims never block unrelated work: while a claiming process sits between
  claim and commit (or is merely slow), a duplicate claim, an ordinary write
  batch and a reclamation all complete within five seconds without waiting
  for that process.  Unrooted, unpinned objects are still reclaimed normally.

`Editor.finish_build(ticket, name, payload)` runs inside the ordinary
`GraphStore.batch()`.  It stores `payload` with the claimed children using
`Editor.add()`'s object identity, publishes the resulting digest under `name`
with `Editor.publish()`'s rules, and returns the digest.  The ticket is
consumed and the reservation released only when the outer batch commits: a
rollback (including a feed-queue `OverflowError` or a protection verification
failure) keeps the previous root and the claim so the same process can retry.
A ticket owned by another process, or one already consumed/cancelled, raises
`KeyError`.  Called on any other layout state, `finish_build` raises
`RuntimeError`.

`GraphStore.cancel_build(ticket)` lets the claiming process abandon its own
claim: the first successful cancel returns `True`, while a repeated, unknown
or foreign ticket returns `False`.  `GraphStore.reap_builds()` releases the
claims whose owning process has exited (including a zombie not yet reaped by
its parent) and returns those tickets in lexical order; a live but paused or
slow owner keeps its claim.  Repeating a reap, or replaying an old ticket,
never affects a newer claim of the same recipe.

```sh
python3 -B -m unittest -v
python3 -B test_draft.py                 # durable draft lifecycle, capacity and rollback tests
python3 -B demo.py
python3 -B acceptance_check.py            # end-to-end choreography from the task spec
python3 -B acceptance_check.py --compact  # compact-storage choreography with the real legacy client
python3 -B protection_check.py          # protection, damage, reject and repair choreography
python3 -B feed_check.py                 # ordered feed delivery, overflow, cross-process ack and crash replay
python3 -B reservation_check.py          # cross-process build reservations and reaping
python3 -B draft_check.py                # durable draft fork/add, WAL truncate, capacity, crash and retry
```
