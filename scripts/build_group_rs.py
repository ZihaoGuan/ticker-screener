#!/usr/bin/env python3
"""Build full-universe daily industry/sector RS snapshots from saved database bars."""
from __future__ import annotations

import argparse
import datetime as dt
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import load_app_config
from src.group_rs import build_group_rs_snapshot
from src.market_data_access import load_many_ticker_windows
from src.universe import load_universe
from src.webapp.config import load_webapp_config
from src.webapp.repositories.group_rs_repository import GroupRsRepository
from src.webapp.services.screener_history_service import ScreenerHistoryService


def saved_tt_members(history, day: dt.date, universe_count: int):
    """Do not treat a missing, partial or manual subset TT run as complete breadth."""
    runs = history.list_runs(strategy_id='trend_template', start_date=day, end_date=day, limit=50)
    for run in runs:
        summary = run.get('result_summary_json') or {}
        if isinstance(summary, str):
            summary = json.loads(summary)
        if int(summary.get('total_tickers') or 0) < universe_count * .9:
            continue
        detail = history.get_run(run['id'], include_hits=True, hit_limit=max(universe_count*2, 10000))
        if detail is None:
            continue
        # History includes failed rows as well as passed hits.
        passed = [r for r in detail.get('hits', []) if r.get('passed') is True]
        if len(passed) != int(run['hit_count']):
            continue
        return {r['ticker'] for r in passed}, int(run['id'])
    return None, None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', default=str(PROJECT_ROOT/'config/market_config.json'))
    parser.add_argument('--as-of-date', help='Exact exchange session; no stale-price fallback.')
    args = parser.parse_args(argv)
    config = load_app_config(args.config)
    web = load_webapp_config()
    if not web.database_url:
        raise RuntimeError('Database configuration required for full-universe Group RS job')
    requested = dt.date.fromisoformat(args.as_of_date) if args.as_of_date else dt.datetime.now(ZoneInfo('America/New_York')).date()
    universe = load_universe(config)
    frames = load_many_ticker_windows([t.symbol for t in universe]+[config.benchmark_ticker], requested, 320, database_url=web.database_url)
    benchmark = frames.get(config.benchmark_ticker)
    if benchmark is None or benchmark.empty:
        raise RuntimeError('Benchmark unavailable; snapshot not saved')
    day = requested if args.as_of_date else benchmark.index[-1].date()
    if (requested-day).days > 7:
        raise RuntimeError('Latest benchmark session is stale; snapshot not saved')
    history = ScreenerHistoryService(database_url=web.database_url, artifacts_dir=web.artifacts_dir)
    tt, tt_run_id = saved_tt_members(history, day, len(universe))
    snapshot = build_group_rs_snapshot(universe, frames, as_of_date=day, benchmark_ticker=config.benchmark_ticker, tt_tickers=tt, tt_run_id=tt_run_id)
    if snapshot['valid_count'] < .5*len(universe):
        raise RuntimeError('Less than 50% full-universe RS coverage; snapshot not saved')
    GroupRsRepository(database_url=web.database_url, artifacts_dir=web.artifacts_dir).save(snapshot)
    status = dict(status='success', session=snapshot['session'], model_version=snapshot['model_version'],
        universe_count=len(universe), valid_count=snapshot['valid_count'], excluded_count=snapshot['excluded_count'],
        tt_available=snapshot['tt_available'], groups=len(snapshot['groups']), persisted_to_db=True)
    path = web.artifacts_dir/'status/build_group_rs.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(status, indent=2)+'\n')
    print(json.dumps(status))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
