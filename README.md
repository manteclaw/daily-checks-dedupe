# daily-checks-dedupe

One shared seen-registry so a finding reported by one scheduled daily
check isn't re-reported as new by another: sha256 of normalised
title+URL, URL-only and specific-title-only matching, tracking-param
stripping, TTL prune, atomic check-record mode.

For solo devs/operators running many overlapping cron checks, scanners,
or alert jobs. Alert fatigue is the bug; this is the gate.

## Usage

```sh
python3 daily_checks_dedupe.py check-record --title "Thing" --url https://example.com/x --source my-check
# exit 0 = NEW (report it), 10 = SEEN (skip it), 1 = error
python3 daily_checks_dedupe.py check  --title T [--url U] [--strict]
python3 daily_checks_dedupe.py record --title T [--url U] --source CHECK [--ttl-days 90]
echo '[{"title":"A","url":"https://e.com/1"}]' | python3 daily_checks_dedupe.py filter --source CHECK [--record]
python3 daily_checks_dedupe.py list | stats | prune [--days 90]
```

Registry: `--registry PATH` or `$DAILY_CHECKS_REGISTRY`
(default `./.daily-checks-seen.json`; ship/use an empty registry).

## Matching

- Identity: sha256(normalised title + normalised URL).
- Also matches on exact normalised URL alone (reworded title, same
  link) or exact normalised title alone when specific (>=3 words,
  >=12 chars). `--strict` matches only the title+URL hash.
- URL normalisation drops scheme/www/trailing slash/fragment and
  tracking params (utm_*, ref, fbclid, gclid, ...).
- Entries expire after `--ttl-days` (default 90). Writes are
  flock-guarded and atomic, so concurrent checks cannot corrupt the
  registry. A corrupt registry fails loudly, never silently resets
  (a reset would re-report everything as new).

## Tests

```sh
python3 -m pytest test_daily_checks_dedupe.py
```

Python 3 standard library only (POSIX flock).
