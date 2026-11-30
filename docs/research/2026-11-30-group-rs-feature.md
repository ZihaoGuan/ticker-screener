# Daily industry / sector RS feature

Implemented locally on 2026-11-30; not deployed or enabled in production.

- New Run/Schedules action: `build_group_rs` (`scripts/build_group_rs.py`), full-universe only.
- Authenticated page `/group-rs`, sidebar Industry RS, API `/api/group-rs?asOfDate=YYYY-MM-DD`.
- Shared scanner RS functions, 253 aligned bars ending on exact session. Industry/sector means, medians, breadth, coverage and same-day saved TT rates. Five members required for rank; small groups remain inspectable without rank.
- Independent 0–99 average-rank percentiles per level, ties preserved. Raw RS >600 flags retained for review. Exact prior 1/5/20 benchmark sessions, version + RS algorithm hash + benchmark guarded comparisons. Membership and universe changes marked.
- `group_rs_snapshots` persists full versioned JSON including constituents, classifications, source fingerprints and exclusions. Upsert per session/version; portable artifact copy. Read requests do not initiate scans. TT unavailable is null, not zero.
- Existing stock scanner catalog and unrelated local changes preserved. Not a stock-hit scanner; registered as a runnable/schedulable snapshot job and classified admin_sync so group rows are not persisted as ticker hits.

## Verification

- 10 new calculation, storage failure/idempotency, CLI, scheduler and API/auth tests passed.
- Existing RunService 76, ScheduledJobService 35, dispatcher 9 tests passed: 130 total focused tests.
- Frontend TypeScript/Vite production build passed. Existing large-bundle warning remains.
- Chrome smoke check: full saved input, industry/sector counts, search, small-group toggle, member expansion, narrow viewport and no uncaught JavaScript errors. Uses isolated local server and fixture API; this is frontend behavior validation, not a deployed system test.
- Frozen 2026-11-27 input: 2,655 eligible of 2,932, 277 excluded. All 2,655 member ratings and all 107 industry means/percentiles match the earlier offline research output; 12 ranked sectors. No production queries or writes.
- Artifacts: `artifacts/output/group-rs-feature-check-2026-11-30/api-response.json`, `verification.json`, `page.png`.
- No real PostgreSQL integration instance was used. Connection-failure behavior tested; live migration/upsert and remote-worker flow remain deployment checks.

## Install / schedule

See `docs/examples/group_rs_schedule.md` and disabled `group_rs_schedule.json`. Deploy the code, register the schedule with actual daily TT/technical-rating dependency IDs, then enable. Same-timezone price-reload dependency is enforced automatically. No production schedule was changed by this work. Historical rank changes remain unavailable until exact baseline snapshots exist.

Test dependencies were installed only under `/tmp/group-rs-test-deps` to avoid changing project requirements or the existing virtualenv. Test command: `PYTHONPATH=/tmp/group-rs-test-deps .venv-openbb312/bin/python -m unittest discover -s tests -p 'test_group_rs*.py'`. Frontend smoke: `PLAYWRIGHT_CHANNEL=chrome node frontend/scripts/check_group_rs.mjs artifacts/output/group-rs-feature-check-2026-11-30/api-response.json artifacts/output/group-rs-feature-check-2026-11-30/page.png` (after `npm --prefix frontend run build`).

Before push, isolated the feature onto codex/industry-sector-rs from updated origin/main (fda2e45), preserving the original workspace. Revalidated 10 feature/API tests, 36 scheduler service tests, 81 RunService tests, 9 dispatcher tests (136 total), and frontend production build on that base.
