# Durable build graph collection

A build cache stores content-addressed objects with immutable child references. A build root keeps its full transitive closure available through `walk()`. A writer can publish a root or remove it and run `sweep()` in one SQLite WAL transaction. A sweep removes unreachable objects and preserves any shared child still reachable from a surviving root. Concurrent publication takes the write lock before looking up its object. The baseline holds up to 4,096 objects and collects the entire unreachable set per sweep.

Python 3.11 with SQLite supporting WAL and `RETURNING`. In the synthetic demo a child exits during a sweep. The reopened store has both published builds intact, and a committed sweep removes just the obsolete build while keeping its shared runtime.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```
