"""F116 (code loop 2026-12-01): a review-list 'accept' that met a running scan waits on pending_items.json and is started by the
scheduler once no scan runs (the message promised 'written with the next scan', but the next scan only takes books that are due).
Run: python -m pytest tests/test_webui_pending.py"""
import os, sys, tempfile

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, ROOT)
import webui.core as C  # noqa: E402


def test_pending_books_start_when_no_scan_runs(monkeypatch):
    started = []
    monkeypatch.setattr(C.RUNNER, 'running', lambda: True)
    monkeypatch.setattr(C.RUNNER, 'start', lambda kind, **kw: (started.append((kind, kw)) or ('r1', None)))
    C.pend_items(['L_a']); C.pend_items(['L_a', 'L_b'])
    assert C.start_pending() is None and started == []  # a scan runs: they wait
    monkeypatch.setattr(C.RUNNER, 'running', lambda: False)
    assert C.start_pending() == 'r1'
    kind, kw = started[0]
    assert kind == 'item' and kw['only_items'] == ['L_a', 'L_b'] and kw['dry_run'] is False
    assert C._load_json(C.PENDING_FILE, None) == [] and C.start_pending() is None


def test_pending_books_stay_when_the_start_fails(monkeypatch):
    monkeypatch.setattr(C.RUNNER, 'running', lambda: False)
    monkeypatch.setattr(C.RUNNER, 'start', lambda kind, **kw: (None, 'A scan is already running.'))
    C._save_json(C.PENDING_FILE, []); C.pend_items(['L_c'])
    C.start_pending()
    assert C._load_json(C.PENDING_FILE, None) == ['L_c']
