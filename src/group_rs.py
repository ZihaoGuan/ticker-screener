"""Equal-weight industry/sector leadership; descriptive, not an IBD rating."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
import inspect
from collections import defaultdict

import pandas as pd

from .rs_rating_screen import RS_RATING_REPLAY_THRESHOLDS, _attribute_percentile, approximate_rs_rating, compute_weighted_rs_score
from .universe import UniverseTicker

MODEL_VERSION = 'group_rs_v1'
MIN_MEMBERS = 5
RS_ALGORITHM_HASH = hashlib.sha256((''.join(inspect.getsource(f) for f in (compute_weighted_rs_score, _attribute_percentile, approximate_rs_rating))+repr(RS_RATING_REPLAY_THRESHOLDS)).encode()).hexdigest()


def _classification(value: str | None) -> str | None:
    value = (value or '').strip()
    return None if value.lower() in {'', 'n/a', 'na', 'unknown', 'none'} else value


def build_group_rs_snapshot(universe: list[UniverseTicker], frames: dict[str, pd.DataFrame], *,
                            as_of_date: dt.date, benchmark_ticker: str = 'SPY',
                            tt_tickers: set[str] | None = None, tt_run_id: int | None = None) -> dict:
    """Use a single exact session, full 253 aligned bars and the scanner's RS mapping."""
    day = pd.Timestamp(as_of_date)
    benchmark = frames.get(benchmark_ticker)
    if benchmark is None or benchmark.empty:
        raise ValueError('Benchmark history unavailable')
    benchmark = benchmark.loc[:day, 'Close'].dropna().sort_index()
    if benchmark.empty or benchmark.index[-1] != day:
        raise ValueError('Benchmark has no bar for the requested session')
    if len(benchmark) < 253 or not benchmark.index.is_unique:
        raise ValueError('Benchmark needs 253 unique sessions')
    symbols = [x.symbol.upper() for x in universe]
    if len(set(symbols)) != len(symbols):
        raise ValueError('Duplicate universe symbols')
    members, excluded = [], []
    inputs = []
    for item in universe:
        symbol = item.symbol.upper()
        f = frames.get(symbol)
        error = None
        if f is None or f.empty or 'Close' not in f:
            error = 'history_unavailable'
        else:
            close = pd.to_numeric(f.loc[:day, 'Close'], errors='coerce').dropna().sort_index()
            if not close.index.is_unique:
                error = 'duplicate_sessions'
            elif close.empty or close.index[-1] != day:
                error = 'missing_target_session'
            else:
                aligned = pd.concat([close.rename('stock'), benchmark.rename('benchmark')], axis=1, join='inner').dropna()
                if len(aligned) < 253:
                    error = 'short_history'
                elif not aligned.tail(253).apply(lambda x: x.map(lambda v: math.isfinite(v) and v > 0)).all().all():
                    error = 'invalid_prices'
        if error:
            excluded.append({'ticker': symbol, 'reason': error})
            continue
        score = float(compute_weighted_rs_score(close, benchmark).iloc[-1])
        rating = approximate_rs_rating(score)
        if rating is None or not math.isfinite(score):
            excluded.append({'ticker': symbol, 'reason': 'rs_unavailable'})
            continue
        row = dict(ticker=symbol, sector=_classification(item.sector), industry=_classification(item.industry),
                   rs_score=score, rs_rating=float(rating), tt_pass=symbol in tt_tickers if tt_tickers is not None else None,
                   extreme_raw_rs=score > 600)
        members.append(row)
        inputs.append([symbol, row['sector'], row['industry'], *aligned.tail(253).to_numpy().tolist()])
    if not members:
        raise ValueError('No eligible stock histories; snapshot not saved')
    groups = []
    for level in ('industry', 'sector'):
        buckets = defaultdict(list)
        totals = defaultdict(int)
        for item in universe:
            key = _classification(getattr(item, level))
            if key:
                totals[key] += 1
        for member in members:
            if member[level]:
                buckets[member[level]].append(member)
        level_rows = []
        for name, group_members in buckets.items():
            ratings = pd.Series([m['rs_rating'] for m in group_members])
            n = len(group_members)
            level_rows.append(dict(level=level, name=name, n=n, universe_n=totals[name], coverage_pct=100*n/totals[name],
                mean_rs_rating=float(ratings.mean()), median_rs_rating=float(ratings.median()),
                mean_rs_score=sum(m['rs_score'] for m in group_members)/n,
                rs70_pct=100*float((ratings >= 70).mean()), rs90_pct=100*float((ratings >= 90).mean()),
                tt_pct=100*sum(bool(m['tt_pass']) for m in group_members)/n if tt_tickers is not None else None,
                extreme_raw_rs_count=sum(m['extreme_raw_rs'] for m in group_members),
                eligible=n >= MIN_MEMBERS, rank=None, rs_percentile=None, members=sorted(m['ticker'] for m in group_members),
                leaders=[m['ticker'] for m in sorted(group_members, key=lambda m: (-m['rs_rating'], m['ticker']))[:3]]))
        eligible = [r for r in level_rows if r['eligible']]
        if eligible:
            values = pd.Series([r['mean_rs_rating'] for r in eligible])
            ranks = values.rank(method='average', ascending=False)
            for i, r in enumerate(eligible):
                r['rank'] = float(ranks.iloc[i])
                r['rs_percentile'] = float((len(eligible)-r['rank'])/(len(eligible)-1)*99) if len(eligible)>1 else None
        groups.extend(sorted(level_rows, key=lambda r: (not r['eligible'], -r['mean_rs_rating'], r['name'])))
    return dict(model_version=MODEL_VERSION, rs_algorithm_hash=RS_ALGORITHM_HASH, session=as_of_date.isoformat(), benchmark=benchmark_ticker,
        min_members=MIN_MEMBERS, universe_count=len(universe), valid_count=len(members), excluded_count=len(excluded),
        tt_run_id=tt_run_id, tt_available=tt_tickers is not None, members=members, excluded=excluded, groups=groups,
        comparison_dates={str(n):str(benchmark.index[-1-n].date()) for n in (1,5,20)},
        universe_hash=hashlib.sha256(json.dumps(sorted((x.symbol,x.sector,x.industry) for x in universe)).encode()).hexdigest(),
        input_hash=hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest(),
        methodology='Equal-weight mean member RS rating; average-rank percentile 0-99 within each level, min 5 members. Fixed scanner RS thresholds, not official IBD.',
        limitations=['Current configured universe and classifications; no common-stock/share-class reclassification.',
                     'Raw RS >600 flagged, not automatically excluded. Prices use stored Close without extra adjustment.'])


def add_group_rs_changes(snapshot: dict, history: dict[str, dict]) -> dict:
    """Compare exact benchmark-session offsets with the same model and benchmark only."""
    snapshot = json.loads(json.dumps(snapshot))
    for row in snapshot['groups']:
        row['changes'] = {}
        for offset, date in snapshot['comparison_dates'].items():
            old = history.get(date)
            if not old or old['model_version'] != snapshot['model_version'] or old['benchmark'] != snapshot['benchmark'] or old.get('rs_algorithm_hash') != snapshot.get('rs_algorithm_hash'):
                row['changes'][offset] = None
                continue
            previous = next((r for r in old['groups'] if r['level']==row['level'] and r['name']==row['name']), None)
            if previous is None or previous['rank'] is None or row['rank'] is None:
                row['changes'][offset] = None
                continue
            row['changes'][offset] = dict(session=date, rank_improvement=previous['rank']-row['rank'],
                mean_rs_change=row['mean_rs_rating']-previous['mean_rs_rating'],
                membership_changed=previous['members']!=row['members'], universe_changed=old['universe_hash']!=snapshot['universe_hash'])
    return snapshot
