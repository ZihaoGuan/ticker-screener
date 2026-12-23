from __future__ import annotations

from dataclasses import asdict, dataclass
import json
import logging
import os
from pathlib import Path
import tempfile
import time
from typing import Iterable

import requests

from .config import AppConfig, project_root
from .ticker_filters import filter_universe_tickers, load_excluded_tickers


NASDAQ_HEADERS = {
    "authority": "api.nasdaq.com",
    "accept": "application/json, text/plain, */*",
    "user-agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/87.0.4280.141 Safari/537.36"
    ),
    "origin": "https://www.nasdaq.com",
    "sec-fetch-site": "same-site",
    "sec-fetch-mode": "cors",
    "sec-fetch-dest": "empty",
    "referer": "https://www.nasdaq.com/",
    "accept-language": "en-US,en;q=0.9",
}

logger = logging.getLogger(__name__)
UNIVERSE_CACHE_TTL_SECONDS = 3600


@dataclass(frozen=True)
class UniverseTicker:
    symbol: str
    sector: str | None = None
    industry: str | None = None
    exchange: str | None = None


def _is_supported_symbol(symbol: str) -> bool:
    return bool(symbol) and "." not in symbol and "^" not in symbol


def fetch_exchange_universe(exchange: str, timeout_seconds: int) -> list[UniverseTicker]:
    response = requests.get(
        "https://api.nasdaq.com/api/screener/stocks",
        headers=NASDAQ_HEADERS,
        params={
            "tableonly": "true",
            "limit": "10000",
            "offset": "0",
            "download": "true",
            "exchange": exchange,
        },
        timeout=timeout_seconds,
    )
    response.raise_for_status()
    rows = response.json().get("data", {}).get("rows", [])
    tickers: list[UniverseTicker] = []
    for row in rows:
        symbol = str(row.get("symbol", "")).upper()
        if not _is_supported_symbol(symbol):
            continue
        sector = row.get("sector")
        industry = row.get("industry")
        tickers.append(
            UniverseTicker(
                symbol=symbol,
                sector=sector if isinstance(sector, str) and sector.strip() else None,
                industry=industry if isinstance(industry, str) and industry.strip() else None,
                exchange=exchange.upper(),
            )
        )
    return tickers


def dedupe_tickers(tickers: Iterable[UniverseTicker]) -> list[UniverseTicker]:
    deduped: dict[str, UniverseTicker] = {}
    for ticker in tickers:
        deduped.setdefault(ticker.symbol, ticker)
    return list(deduped.values())


def universe_cache_path(exchanges: tuple[str, ...]) -> Path:
    artifacts = Path(os.environ.get("TICKER_SCREENER_ARTIFACTS_DIR", str(project_root() / "artifacts")))
    return artifacts / "cache" / f"nasdaq-universe-{'-'.join(exchanges)}.json"


def _read_universe_cache(path: Path) -> tuple[list[UniverseTicker], float]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        tickers = [UniverseTicker(**item) for item in payload["tickers"]]
        if not tickers or not all(_is_supported_symbol(item.symbol) for item in tickers):
            raise ValueError("Empty or invalid exchange universe cache")
        return tickers, float(payload["fetched_at"])
    except (OSError, ValueError, TypeError, KeyError):
        return [], 0.0


def _write_universe_cache(path: Path, tickers: list[UniverseTicker]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False, encoding="utf-8") as handle:
        temporary = Path(handle.name)
        try:
            json.dump({"fetched_at": time.time(), "tickers": [asdict(item) for item in tickers]}, handle)
            handle.close()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def _database_universe(exchanges: tuple[str, ...]) -> list[UniverseTicker]:
    from .market_data_access import load_active_universe_from_db

    tickers = load_active_universe_from_db()
    by_exchange = {
        exchange: [item for item in tickers if (item.exchange or "").lower() == exchange
                   and _is_supported_symbol(item.symbol)]
        for exchange in exchanges
    }
    if not all(by_exchange.values()):
        return []
    return dedupe_tickers(item for exchange in exchanges for item in by_exchange[exchange])


def load_universe(config: AppConfig, limit: int | None = None) -> list[UniverseTicker]:
    cache_path = universe_cache_path(config.exchanges)
    cached, fetched_at = _read_universe_cache(cache_path)
    deduped = cached
    if not cached or time.time() - fetched_at >= UNIVERSE_CACHE_TTL_SECONDS:
        try:
            collected: list[UniverseTicker] = []
            for exchange in config.exchanges:
                tickers = fetch_exchange_universe(exchange=exchange, timeout_seconds=config.request_timeout_seconds)
                if not tickers:
                    raise ValueError(f"Empty Nasdaq universe for {exchange}")
                collected.extend(tickers)
            deduped = dedupe_tickers(collected)
        except (requests.RequestException, ValueError, TypeError, AttributeError) as error:
            if cached:
                logger.warning("Nasdaq universe fetch failed (%s); using %d cached tickers (age %.1f hours)",
                               error, len(cached), (time.time() - fetched_at) / 3600)
            else:
                deduped = _database_universe(config.exchanges)
                if not deduped:
                    raise
                logger.warning("Nasdaq universe fetch failed (%s); using %d active database tickers", error, len(deduped))
        else:
            try:
                _write_universe_cache(cache_path, deduped)
            except OSError:
                logger.warning("Could not save Nasdaq universe cache at %s", cache_path, exc_info=True)
    deduped = filter_universe_tickers(deduped, load_excluded_tickers(config))
    final_limit = limit if limit is not None else config.max_tickers
    if final_limit is not None:
        return deduped[:final_limit]
    return deduped
