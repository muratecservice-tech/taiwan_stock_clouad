#!/usr/bin/env python3
"""Fill gaps in the TWSE daily history using only FREE official data (TWSE RWD MI_INDEX).

Why this exists
- data/latest.json holds a single day and is overwritten every day; the FinMind shards stop at the date they were built.
  Every day between the shard end and the latest snapshot was therefore lost, and ranking indicators were computed
  across holes.  This script keeps those days in data/history/daily/YYYY-MM-DD.jsonl.gz.
- It also repairs days that the shards hold only partially (e.g. a shard downloaded right after the close).

What it does on each run
1. Appends the validated latest.json day to the monthly daily files.
2. Finds weekdays after the shard end (and partially-filled days) that are missing, and fetches each one from
   MI_INDEX (one request per day, no API key, no quota).
3. Remembers confirmed non-trading days (holidays) so they are not probed again.
Exit code 1 means some day could not be filled (the workflow keeps going; ranking.json reports the gap).
"""
import gzip, hashlib, json, re, statistics, sys, time
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import cloud_update as cu

ROOT = Path(__file__).parent
HISTORY = ROOT / 'data/history'
DAILY = HISTORY / 'daily'
MANIFEST = HISTORY / 'manifest.json'
DAILY_MANIFEST = HISTORY / 'daily_manifest.json'
LATEST = ROOT / 'data/latest.json'

COMPLETE_RATIO = 0.90      # a day counts as complete when it has >= 90% of the typical stock count
LOOKBACK_DAYS = 90         # window used to learn the typical stock count and to spot partial days
MAX_FETCH_PER_RUN = 40     # TWSE courtesy limit; leftovers are filled on the next run
REQUEST_GAP_SECONDS = 3.5  # TWSE allows about 3 requests / 5 s per IP
NO_DATA_HINTS = ('沒有符合條件', '無符合', '查無', 'No data')
DATE_RE = re.compile(r'"date":"(\d{4}-\d{2}-\d{2})')
SID_RE = re.compile(r'"stock_id":"([^"]+)"')


def log(msg):
    cu.log(msg)


def read_json(path, default):
    try:
        return json.loads(Path(path).read_text(encoding='utf-8'))
    except Exception:
        return default


def weekdays(start, end):
    """Mon-Fri dates in [start, end] as ISO strings."""
    d = start
    while d <= end:
        if d.weekday() < 5:
            yield d.isoformat()
        d += timedelta(days=1)


def collect_presence(paths, since):
    """date -> set(stock_id) for dates >= since (unique per stock, so a day split across files is not double counted)."""
    present = defaultdict(set)
    for p in paths:
        with gzip.open(p, 'rt', encoding='utf-8') as f:
            for line in f:
                m = DATE_RE.search(line)
                if not m or m.group(1) < since:
                    continue
                s = SID_RE.search(line)
                if s:
                    present[m.group(1)].add(s.group(1))
    return present


def parse_mi_index(payload, day):
    for t in payload.get('tables') or []:
        fields = [str(x).strip() for x in (t.get('fields') or [])]
        if '證券代號' in fields and '收盤價' in fields and '開盤價' in fields:
            ix = {k: i for i, k in enumerate(fields)}
            need = ['證券代號', '證券名稱', '開盤價', '最高價', '最低價', '收盤價']
            if any(k not in ix for k in need):
                return None
            rows = []
            for item in t.get('data') or []:
                if len(item) <= max(ix.values()):
                    continue
                sid = str(item[ix['證券代號']]).strip()
                name = str(item[ix['證券名稱']]).strip()
                if not cu.keep_stock(sid, name):
                    continue
                row = cu.make_row(sid, name, day, item[ix['開盤價']], item[ix['最高價']], item[ix['最低價']], item[ix['收盤價']],
                                  item[ix['成交股數']] if '成交股數' in ix else None,
                                  item[ix['成交金額']] if '成交金額' in ix else None)
                if row:
                    rows.append(row)
            return rows
    return None


def fetch_day(day):
    """Return ('ok', rows) | ('holiday', None) | ('error', message)."""
    url = f"{cu.SECONDARY_URL}?date={day.replace('-', '')}&type=ALLBUT0999&response=json"
    last = 'unknown error'
    for attempt in range(1, 4):
        try:
            payload = cu.get_json(url, timeout=20)
        except Exception as e:  # network error, HTTP error, HTML rate-limit page ...
            last = f'{type(e).__name__}: {e}'
            time.sleep(REQUEST_GAP_SECONDS * attempt * 2)
            continue
        stat = str(payload.get('stat') or '')
        if stat != 'OK':
            if any(h in stat for h in NO_DATA_HINTS):
                return 'holiday', None
            last = f'stat={stat!r}'
            time.sleep(REQUEST_GAP_SECONDS * attempt * 2)
            continue
        rows = parse_mi_index(payload, day)
        if rows is None:
            last = 'all-stock OHLC table not found'
        elif len(rows) < cu.MIN_STOCKS:
            last = f'only {len(rows)} valid rows'
        else:
            rows.sort(key=lambda r: r['stock_id'])
            return 'ok', rows
        time.sleep(REQUEST_GAP_SECONDS * attempt * 2)
    return 'error', last


def read_month(path):
    out = {}
    if path.exists():
        with gzip.open(path, 'rt', encoding='utf-8') as f:
            for line in f:
                try:
                    r = json.loads(line)
                    out[(r['date'], r['stock_id'])] = r
                except Exception:
                    continue
    return out


def write_month(path, rows):
    """Write deterministic gzip; return (sha1, row_count, dates, changed)."""
    ordered = [rows[k] for k in sorted(rows)]
    text = ''.join(json.dumps(r, ensure_ascii=False, separators=(',', ':')) + '\n' for r in ordered)
    sha = hashlib.sha1(text.encode('utf-8')).hexdigest()
    dates = sorted({r['date'] for r in ordered})
    changed = True
    if path.exists():
        with gzip.open(path, 'rt', encoding='utf-8') as f:
            changed = hashlib.sha1(f.read().encode('utf-8')).hexdigest() != sha
    if changed:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix('.tmp')
        with tmp.open('wb') as raw, gzip.GzipFile(fileobj=raw, mode='wb', mtime=0) as gz:
            gz.write(text.encode('utf-8'))
        tmp.replace(path)
    return sha, len(ordered), dates, changed


def main():
    latest = read_json(LATEST, None)
    if not latest or not latest.get('rows'):
        raise SystemExit('data/latest.json missing or empty; run cloud_update.py first')
    latest_date = str(latest.get('trade_date') or '')[:10]
    latest_rows = [r for r in latest['rows'] if str(r.get('date') or '')[:10] == latest_date]
    if not latest_date or len(latest_rows) < cu.MIN_STOCKS:
        raise SystemExit(f'latest snapshot unusable: date={latest_date!r}, rows={len(latest_rows)}')

    dm = read_json(DAILY_MANIFEST, {})
    parts = {p['file']: p for p in dm.get('parts', [])}
    non_trading = set(dm.get('non_trading_dates', []))
    shard_manifest = read_json(MANIFEST, {'parts': []})
    shard_files = [HISTORY / p['file'] for p in shard_manifest.get('parts', []) if (HISTORY / p['file']).exists()]
    daily_files = [HISTORY / p['file'] for p in dm.get('parts', []) if (HISTORY / p['file']).exists()]

    today = date.fromisoformat(latest_date)
    since = (today - timedelta(days=LOOKBACK_DAYS)).isoformat()
    present = collect_presence(shard_files + daily_files, since)
    counts = {d: len(s) for d, s in present.items()}
    recent = [counts[d] for d in sorted(counts)[-25:]]
    typical = statistics.median(recent) if recent else cu.MIN_STOCKS
    threshold = COMPLETE_RATIO * typical
    shard_end = str(shard_manifest.get('end_date') or (max(counts) if counts else since))[:10]
    log(f'latest={latest_date} shard_end={shard_end} typical_stocks/day={typical:.0f} complete>={threshold:.0f}')

    needed = set()
    for d, c in counts.items():                       # partially stored days
        if 0 < c < threshold and d < latest_date:
            needed.add(d)
    start = date.fromisoformat(shard_end) + timedelta(days=1)
    for d in weekdays(start, today - timedelta(days=1)):   # days after the shards that are absent
        if counts.get(d, 0) < threshold and d not in non_trading:
            needed.add(d)
    todo = sorted(needed)
    deferred = todo[MAX_FETCH_PER_RUN:]
    todo = todo[:MAX_FETCH_PER_RUN]
    log(f'days to fetch from MI_INDEX: {todo or "none"}' + (f' (deferred {len(deferred)})' if deferred else ''))

    fetched, errors = {}, {}
    for i, d in enumerate(todo):
        if i:
            time.sleep(REQUEST_GAP_SECONDS)
        status, payload = fetch_day(d)
        if status == 'ok':
            fetched[d] = payload
            log(f'{d}: {len(payload)} stocks')
        elif status == 'holiday' and counts.get(d, 0) == 0:
            non_trading.add(d)
            log(f'{d}: market closed (no data published)')
        else:
            errors[d] = payload if status == 'error' else 'no-data reply for a day that already has partial data'
            log(f'{d}: NOT FILLED ({errors[d]})')

    # One small file per trading day: git history grows by ~40 KB/day instead of rewriting a monthly blob every day.
    by_day = defaultdict(list)
    for d, rows in fetched.items():
        by_day[d].extend(rows)
    by_day[latest_date].extend(latest_rows)

    changed_any = False
    for day, rows in sorted(by_day.items()):
        rel = f'daily/{day}.jsonl.gz'
        path = HISTORY / rel
        store = read_month(path)
        for r in rows:
            store[(str(r['date'])[:10], str(r['stock_id']))] = {k: r.get(k) for k in
                ('stock_id', 'stock_name', 'date', 'open', 'max', 'min', 'close', 'Trading_Volume', 'Trading_money')}
        sha, n, dates, changed = write_month(path, store)
        old = parts.get(rel, {})
        if changed or old.get('sha1') != sha:
            parts[rel] = {'file': rel, 'date': day, 'rows': n, 'sha1': sha,
                          'updated_at': datetime.now(timezone.utc).replace(microsecond=0).isoformat()}
            changed_any = True
            log(f'wrote {rel}: {n} rows')

    unresolved = sorted(set(errors) | set(deferred))
    new_dm = {'version': '1.9.16', 'source': 'TWSE RWD MI_INDEX (free official, no API key) + latest.json',
              'parts': [parts[k] for k in sorted(parts)],
              'non_trading_dates': sorted(non_trading)[-400:],
              'checked_through': latest_date, 'unresolved_dates': unresolved}
    if new_dm != dm:
        DAILY_MANIFEST.parent.mkdir(parents=True, exist_ok=True)
        DAILY_MANIFEST.write_text(json.dumps(new_dm, ensure_ascii=False, indent=2), encoding='utf-8')
    log(f'done: filled={sorted(fetched)} closed={sorted(set(non_trading) & set(todo))} unresolved={unresolved or "none"}')
    if unresolved:
        print(f'::warning::History gaps not filled: {", ".join(unresolved)}')
        sys.exit(1)


if __name__ == '__main__':
    main()
