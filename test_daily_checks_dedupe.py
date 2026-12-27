import json, subprocess, sys

def run(reg, *args, inp=None):
    return subprocess.run([sys.executable, "daily_checks_dedupe.py",
                           "--registry", str(reg), *args],
                          input=inp, capture_output=True, text=True)

def test_check_record_then_seen(tmp_path):
    reg = tmp_path / "r.json"
    a = ("check-record", "--title", "Big Finding Here",
         "--url", "https://www.example.com/x/?utm_source=z",
         "--source", "check-a")
    assert run(reg, *a).returncode == 0
    # same URL, reworded title, other check -> seen
    r = run(reg, "check", "--title", "Different Words Entirely",
            "--url", "https://example.com/x")
    assert r.returncode == 10
    assert json.loads(r.stdout)["match"] == "url"

def test_filter(tmp_path):
    reg = tmp_path / "r.json"
    items = json.dumps([{"title": "One Finding", "url": "https://e.com/1"},
                        {"title": "Two Finding", "url": "https://e.com/2"}])
    r = run(reg, "filter", "--source", "c", "--record", inp=items)
    assert len(json.loads(r.stdout)) == 2
    r = run(reg, "filter", "--source", "c", inp=items)
    assert json.loads(r.stdout) == []
