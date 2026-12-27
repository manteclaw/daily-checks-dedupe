#!/usr/bin/env python3
"""Shared cross-check dedupe for scheduled daily checks.

One seen-registry so a finding reported by one scheduled check is not
re-reported as new by another overlapping check, scanner, or alert job.
Per-check seen-lists can stay as-is; this is an additional shared gate
consulted before reporting.

Registry: --registry PATH or $DAILY_CHECKS_REGISTRY
(default ./.daily-checks-seen.json).

Identity: sha256(normalized_title + "\\n" + normalized_url). A check also
matches on exact normalized URL alone (reworded titles, same link) or on
exact normalized title alone when it is specific (>=3 words and >=12 chars;
different links, same finding). Use --strict to match only the title+url
hash. URL normalization drops scheme/www/trailing slash/fragment and
tracking params (utm_*, ref, fbclid, gclid, ...); title normalization
lowercases and strips punctuation/extra whitespace.

CLI (exit 0 = NEW / report it, exit 10 = SEEN / skip it, exit 1 = error):
  daily_checks_dedupe.py check        --title T [--url U] [--strict]
  daily_checks_dedupe.py record       --title T [--url U] --source CHECK [--note N] [--ttl-days 90]
  daily_checks_dedupe.py check-record --title T [--url U] --source CHECK [--note N]
      # atomic: records only if new. Preferred in cron bodies.
  daily_checks_dedupe.py filter --source CHECK [--record] [--strict]
      # stdin: JSON array or JSON-lines of {"title":..., "url":...};
      # stdout: JSON array of only the NEW items (each + "_dedupe_hash").
  daily_checks_dedupe.py list [--source CHECK] | stats | prune [--days 90]

Output for check/record/check-record is one JSON object:
  {"status":"new"|"seen","hash":...,"match":"hash"|"url"|"title"|null,
   "first_seen":...,"first_source":...,"sources":[...]}

Entries expire after --ttl-days (default 90); an expired entry checks as
new again and is refreshed on record. Writes are flock-guarded and atomic
(tmp + rename), so concurrent daily checks cannot corrupt the registry.
Local state only.
"""
import argparse
import fcntl
import hashlib
import json
import os
import re
import sys
import tempfile
from datetime import date, datetime, timedelta, timezone
from urllib.parse import parse_qsl, urlencode, urlparse

DEFAULT_REGISTRY = os.environ.get("DAILY_CHECKS_REGISTRY",
                                  ".daily-checks-seen.json")
TRACKING = {"ref", "referrer", "source", "fbclid", "gclid", "mc_cid",
            "mc_eid", "igshid", "si", "feature"}


def norm_title(title):
    return " ".join(re.sub(r"[^a-z0-9 ]+", " ", (title or "").lower()).split())


def norm_url(url):
    u = (url or "").strip()
    if not u:
        return ""
    if "://" not in u:
        u = "https://" + u
    p = urlparse(u)
    host = (p.hostname or "").lower()
    if host.startswith("www."):
        host = host[4:]
    if p.port and p.port not in (80, 443):
        host = f"{host}:{p.port}"
    path = re.sub(r"/+$", "", p.path or "")
    query = urlencode(sorted(
        (k, v) for k, v in parse_qsl(p.query)
        if not k.lower().startswith("utm_") and k.lower() not in TRACKING))
    return host + path + (("?" + query) if query else "")


def entry_hash(ntitle, nurl):
    return hashlib.sha256(f"{ntitle}\n{nurl}".encode()).hexdigest()


def today():
    return datetime.now(timezone.utc).date()


def empty_registry():
    return {"version": 1, "created": today().isoformat(),
            "entries": {}}


def load(path):
    try:
        with open(path) as f:
            d = json.load(f)
        if not isinstance(d, dict) or not isinstance(d.get("entries"), dict):
            raise ValueError("registry has no entries object")
        return d
    except FileNotFoundError:
        return empty_registry()
    # Corrupt registry must fail loudly (exit 1), never silently reset:
    # a reset would re-report everything as new.


def save(path, data):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(os.path.abspath(path)),
                               prefix=".daily-checks-seen.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(data, f, indent=1, sort_keys=True)
            f.write("\n")
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


class Locked:
    """Exclusive flock on <registry>.lock for the whole read-modify-write."""
    def __init__(self, path):
        self.path = path
        self.fh = None

    def __enter__(self):
        os.makedirs(os.path.dirname(os.path.abspath(self.path)), exist_ok=True)
        self.fh = open(self.path + ".lock", "w")
        fcntl.flock(self.fh, fcntl.LOCK_EX)
        return self

    def __exit__(self, *exc):
        fcntl.flock(self.fh, fcntl.LOCK_UN)
        self.fh.close()
        return False


def find_match(entries, ntitle, nurl, strict):
    """Return (hash, entry, match_kind) or (hash, None, None). Expired
    entries do not match. Exact hash first, then URL, then title."""
    h = entry_hash(ntitle, nurl)
    now = today().isoformat()
    live = {k: v for k, v in entries.items() if v.get("expires", "9999") >= now}
    if h in live:
        return h, live[h], "hash"
    if strict:
        return h, None, None
    if nurl:
        for k, v in live.items():
            if v.get("norm_url") == nurl:
                return k, v, "url"
    if len(ntitle) >= 12 and len(ntitle.split()) >= 3:
        for k, v in live.items():
            if v.get("norm_title") == ntitle:
                return k, v, "title"
    return h, None, None


def result(status, h, entry, match):
    out = {"status": status, "hash": h, "match": match}
    if entry:
        out.update(first_seen=entry.get("first_seen"),
                   first_source=entry.get("first_source"),
                   sources=entry.get("sources", []),
                   title=entry.get("title"), url=entry.get("url"))
    return out


def do_record(entries, title, url, source, note, ttl_days):
    ntitle, nurl = norm_title(title), norm_url(url)
    h = entry_hash(ntitle, nurl)
    now = today()
    e = entries.get(h)
    if e is None:
        e = {"title": title, "url": url or "", "norm_title": ntitle,
             "norm_url": nurl, "first_seen": now.isoformat(),
             "first_source": source, "sources": [], "count": 0}
        entries[h] = e
    e["last_seen"] = now.isoformat()
    e["expires"] = (now + timedelta(days=ttl_days)).isoformat()
    e["count"] = e.get("count", 0) + 1
    if source and source not in e["sources"]:
        e["sources"].append(source)
    if note:
        e["note"] = note
    return h, e


def require_identity(title, url):
    if not norm_title(title) and not norm_url(url):
        print(json.dumps({"status": "error",
                          "error": "need a non-empty --title or --url"}))
        return False
    return True


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--registry",
                    default=os.environ.get("DAILY_CHECKS_REGISTRY",
                                           DEFAULT_REGISTRY))
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("check", "record", "check-record"):
        p = sub.add_parser(name)
        p.add_argument("--title", default="")
        p.add_argument("--url", default="")
        p.add_argument("--source", default="")
        p.add_argument("--note", default="")
        p.add_argument("--ttl-days", type=int, default=90)
        p.add_argument("--strict", action="store_true")
    p = sub.add_parser("filter")
    p.add_argument("--source", default="")
    p.add_argument("--record", action="store_true",
                   help="record the new items as reported")
    p.add_argument("--ttl-days", type=int, default=90)
    p.add_argument("--strict", action="store_true")
    p = sub.add_parser("list")
    p.add_argument("--source", default="")
    sub.add_parser("stats")
    p = sub.add_parser("prune")
    p.add_argument("--days", type=int, default=90,
                   help="drop entries expired or last seen > N days ago")
    x = ap.parse_args(argv)
    path = os.path.expanduser(x.registry)

    try:
        if x.cmd in ("check", "record", "check-record"):
            if not require_identity(x.title, x.url):
                return 1
            if x.cmd != "check" and not x.source:
                print(json.dumps({"status": "error",
                                  "error": "--source is required to record"}))
                return 1
            with Locked(path):
                reg = load(path)
                entries = reg["entries"]
                ntitle, nurl = norm_title(x.title), norm_url(x.url)
                h, entry, match = find_match(entries, ntitle, nurl, x.strict)
                if x.cmd == "check":
                    print(json.dumps(result(
                        "seen" if entry else "new", h, entry, match)))
                    return 10 if entry else 0
                if x.cmd == "check-record" and entry:
                    # Note the extra sighting without refreshing expiry:
                    # re-seeing is not re-reporting.
                    if x.source not in entry.get("sources", []):
                        entry.setdefault("sources", []).append(x.source)
                        save(path, reg)
                    print(json.dumps(result("seen", h, entry, match)))
                    return 10
                h2, e = do_record(entries, x.title, x.url, x.source,
                                  x.note, x.ttl_days)
                save(path, reg)
                print(json.dumps(result("new" if not entry else "seen",
                                        h2, e, match)))
                return 0

        if x.cmd == "filter":
            raw = sys.stdin.read().strip()
            if not raw:
                items = []
            elif raw.startswith("["):
                items = json.loads(raw)
            else:
                items = [json.loads(line) for line in raw.splitlines()
                         if line.strip()]
            if x.record and not x.source:
                print(json.dumps({"status": "error",
                                  "error": "--source required with --record"}),
                      file=sys.stderr)
                return 1
            new_items = []
            with Locked(path):
                reg = load(path)
                entries = reg["entries"]
                for it in items:
                    title = str(it.get("title") or it.get("name") or "")
                    url = str(it.get("url") or it.get("link") or "")
                    if not norm_title(title) and not norm_url(url):
                        continue
                    h, entry, _ = find_match(entries, norm_title(title),
                                             norm_url(url), x.strict)
                    if entry:
                        continue
                    if x.record:
                        h, _e = do_record(entries, title, url, x.source,
                                          "", x.ttl_days)
                    new_items.append({**it, "_dedupe_hash": h})
                if x.record and new_items:
                    save(path, reg)
            print(json.dumps(new_items, indent=1))
            return 0

        with Locked(path):
            reg = load(path)
            entries = reg["entries"]
            if x.cmd == "stats":
                now = today().isoformat()
                live = [e for e in entries.values()
                        if e.get("expires", "9999") >= now]
                by_source = {}
                for e in live:
                    by_source[e.get("first_source", "?")] = \
                        by_source.get(e.get("first_source", "?"), 0) + 1
                print(json.dumps({"registry": path, "entries": len(entries),
                                  "live": len(live), "by_first_source": by_source},
                                 indent=1))
                return 0
            if x.cmd == "list":
                for h, e in sorted(entries.items(),
                                   key=lambda kv: kv[1].get("first_seen", "")):
                    if x.source and x.source not in e.get("sources", []):
                        continue
                    print(f"{e.get('first_seen')} [{e.get('first_source')}] "
                          f"{e.get('title')} {e.get('url')} ({h[:12]})")
                return 0
            if x.cmd == "prune":
                cutoff = (today() - timedelta(days=x.days)).isoformat()
                before = len(entries)
                reg["entries"] = {
                    k: v for k, v in entries.items()
                    if v.get("expires", "9999") >= today().isoformat()
                    and v.get("last_seen", "9999") >= cutoff}
                save(path, reg)
                print(json.dumps({"pruned": before - len(reg["entries"]),
                                  "remaining": len(reg["entries"])}))
                return 0
    except (OSError, ValueError, json.JSONDecodeError) as e:
        print(json.dumps({"status": "error", "error": str(e)}), file=sys.stderr)
        return 1
    return 1


if __name__ == "__main__":
    sys.exit(main())
