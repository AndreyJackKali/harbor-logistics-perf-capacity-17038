# Mutation Testing Report

- **Generated (UTC):** `2026-12-26T01:31:31.921926+00:00`
- **Kill Rate:** `24/24` (`100.0%`, threshold `95%`)
- **Invalid Mutants:** `0` | **Overall:** `PASS`

| ID | Milestone | File | Description | Status | Trigger |
|---|---|---|---|---|---|
| `MUT-01` | `M1` | `environment/app/fleetscale/db.py` | Omit the tariff lane index (correlated lookups degrade to full scans) | `KILLED` | `E               AssertionError: SCAN t <-` |
| `MUT-02` | `M1` | `environment/app/fleetscale/db.py` | Keep the rollback journal instead of WAL | `KILLED` | `E       AssertionError: assert 'delete' == 'wal'` |
| `MUT-03` | `M1` | `environment/app/fleetscale/repository.py` | Pick the oldest id among tariff versions with the same effective minute | `KILLED` | `E       AssertionError: assert [{'dest_regio...13, ...}, ...] == [{'dest_regio...13, ...},` |
| `MUT-04` | `M1` | `environment/app/fleetscale/repository.py` | Inner join drops parcels whose destination warehouse is missing | `KILLED` | `E           AssertionError: assert 58 == 60` |
| `MUT-05` | `M2` | `environment/app/fleetscale/matcher.py` | Skip the western neighbour cells of the spatial grid | `KILLED` | `E       AssertionError: assert ([(49, 'V0001...67, 138, ...]) == ([(49, 'V0001...67, 138, ` |
| `MUT-06` | `M2` | `environment/app/fleetscale/matcher.py` | Miss vehicles whose shift starts in the parcel's last time slot | `KILLED` | `E       AssertionError: assert ([(49, 'V0001...67, 138, ...]) == ([(49, 'V0001...67, 138, ` |
| `MUT-07` | `M2` | `environment/app/fleetscale/matcher.py` | Collapse the time index so only spatial pruning remains | `KILLED` | `E           AssertionError: (600, 16687)` |
| `MUT-08` | `M2` | `environment/app/fleetscale/matcher.py` | Drop distance from the tie-break order | `KILLED` | `E       AssertionError: assert ([(164, 'V000...22, 134, ...]) == ([(164, 'V000...22, 134, ` |
| `MUT-09` | `M3` | `environment/app/fleetscale/allocator.py` | Conditional claim allows one bay beyond physical capacity | `KILLED` | `E       AssertionError: assert Counter({'FUL...ESERVED': 21}) == {'FULL': 52, 'RESERVED': ` |
| `MUT-10` | `M3` | `environment/app/fleetscale/allocator.py` | Compute the slow dock plan inside the write transaction | `KILLED` | `E       AssertionError: [BrokenBarrierError(), BrokenBarrierError()]` |
| `MUT-11` | `M3` | `environment/app/fleetscale/allocator.py` | Do not re-check the reference inside the transaction | `KILLED` | `E       AssertionError: [IntegrityError('UNIQUE constraint failed: bay_reservations.ref'),` |
| `MUT-12` | `M3` | `environment/app/fleetscale/allocator.py` | Give up on the first lock timeout without retrying | `KILLED` | `tests/test_outputs.py:657: AssertionError` |
| `MUT-13` | `M4` | `environment/app/fleetscale/cache.py` | Enforce only the entry bound, not the byte bound | `KILLED` | `E       AssertionError: peak=26396653` |
| `MUT-14` | `M4` | `environment/app/fleetscale/cache.py` | Evict in FIFO order instead of LRU | `KILLED` | `E       AssertionError: assert ['a'] == []` |
| `MUT-15` | `M4` | `environment/app/fleetscale/cache.py` | Serve an entry whose age equals the TTL | `KILLED` | `tests/test_outputs.py:742: AssertionError` |
| `MUT-16` | `M4` | `environment/app/fleetscale/cache.py` | Disable single-flight coalescing | `KILLED` | `E       AssertionError: assert (['cold', 'col..., 'cold', ...] == ['cold']` |
| `MUT-17` | `M5` | `environment/app/fleetscale/importer.py` | Forget to subtract the old weight when a parcel is overwritten | `KILLED` | `E       AssertionError: assert {'H000': (25,...2': (28, 281)} == {'H000': (25,...02': (28,` |
| `MUT-18` | `M5` | `environment/app/fleetscale/importer.py` | Materialise the whole manifest before the first commit | `KILLED` | `E       AssertionError: assert (60 == 60 and [0, 0, 0] == [0, 20, 40]` |
| `MUT-19` | `M5` | `environment/app/fleetscale/importer.py` | Overwrite parcels that were already dispatched | `KILLED` | `E           AssertionError: assert {'conflicts':...updated': 146} == {'conflicts':...'upda` |
| `MUT-20` | `M5` | `environment/app/fleetscale/importer.py` | Commit the valid prefix of a chunk that contains a bad record | `KILLED` | `tests/test_outputs.py:985: AssertionError` |
| `MUT-21` | `M6` | `environment/app/fleetscale/capacity.py` | Remove the token reserve that protects urgent tiers from STANDARD | `KILLED` | `E       AssertionError: assert (True, 200, '...TED', None, 0) == (False, 429, ...'TOKENS',` |
| `MUT-22` | `M6` | `environment/app/fleetscale/capacity.py` | Let non-EXPRESS traffic occupy the EXPRESS warehouse slots | `KILLED` | `E       AssertionError: assert [(True, 200, ...S', 750), ...] == [(False, 429,...S', 750),` |
| `MUT-23` | `M6` | `environment/app/fleetscale/engine.py` | Process the admitted queue in FIFO order | `KILLED` | `tests/test_outputs.py:1132: AssertionError` |
| `MUT-24` | `M6` | `environment/app/fleetscale/engine.py` | Leave EXPRESS/PRIORITY lanes stale after a STANDARD fallback tariff is published | `KILLED` | `E       AssertionError: STANDARD is the fallback of EXPRESS` |
