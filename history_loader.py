"""Shared helpers: which history files exist (FinMind shards + TWSE daily gap-fill files)."""
import json
from pathlib import Path

HISTORY = Path(__file__).parent / 'data/history'
DAILY_MANIFEST = HISTORY / 'daily_manifest.json'


def _read(path):
    try:
        return json.loads(Path(path).read_text(encoding='utf-8'))
    except Exception:
        return {}


def daily_parts():
    """Monthly files written by cloud_gap_fill.py; later files override earlier rows for the same stock/date."""
    parts = [p for p in _read(DAILY_MANIFEST).get('parts', []) if (HISTORY / p['file']).exists()]
    return sorted(parts, key=lambda p: p['file'])


def non_trading_dates():
    return set(_read(DAILY_MANIFEST).get('non_trading_dates', []))


def all_parts(manifest):
    """Shards first, then daily files, so newer official daily data wins on overlap."""
    return list(manifest.get('parts', [])) + daily_parts()
