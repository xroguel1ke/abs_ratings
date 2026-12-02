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
    assert len(C._load_json(C.PENDING_FILE, None)) == 1 and kw.get('pending_key')  # F224: the job leaves the file when its run ENDS


def test_pending_books_stay_when_the_start_fails(monkeypatch):
    monkeypatch.setattr(C.RUNNER, 'running', lambda: False)
    monkeypatch.setattr(C.RUNNER, 'start', lambda kind, **kw: (None, 'A scan is already running.'))
    C._save_json(C.PENDING_FILE, []); C.pend_items(['L_c'])
    C.start_pending()
    p = C._load_json(C.PENDING_FILE, None)
    assert len(p) == 1 and p[0]['kw']['only_items'] == ['L_c']


def test_saved_decisions_wait_as_jobs(monkeypatch):
    """F117: title / ISBN / authors / series-removal applies and bulk jobs whose decision is saved wait too (they were lost)."""
    started = []
    C._save_json(C.PENDING_FILE, [])
    monkeypatch.setattr(C.RUNNER, 'running', lambda: False)
    monkeypatch.setattr(C.RUNNER, 'start', lambda kind, **kw: (started.append((kind, kw)) or ('r2', None)))
    C.pend_job('apply', {'undo_args': ['--run', 'review-1', '--apply'], 'label': 'Title from the review list: X'})
    C.pend_items(['L_d']); C.pend_items(['L_e'])
    assert C.start_pending() == 'r2'
    kind, kw = started[0]
    assert kind == 'apply' and kw['undo_args'][1] == 'review-1' and 'after' not in kw
    rest = C._load_json(C.PENDING_FILE, [])  # F200/F224: all wait in the file; the started one leaves it at its run end
    assert len(rest) == 2 and rest[1]['kind'] == 'item' and rest[1]['kw']['only_items'] == ['L_d', 'L_e']


def test_merge_undo_and_review_writes_use_the_waiting_list():
    """F117 / F118: every place that saves a decision before starting its job falls back to pend_job / pend_items."""
    src = open(os.path.join(ROOT, 'webui', 'app.py'), encoding='utf-8').read()
    assert src.count('core.pend_job(') >= 4 and src.count('core.pend_items(') >= 2
    assert "core.pend_job('undo', job_)" in src


def test_chain_rest_waits_when_its_start_fails(monkeypatch):
    """F119: RunManager._wait started the next chained job and ignored an error (another script running) - the chain was lost."""
    import inspect
    src = inspect.getsource(C.RunManager._wait)
    assert "res_ = self.start(k_, after=after[1:], **kw_)" in src and "pend_job(k2_, kw2_)" in src


def test_start_pending_does_not_hold_the_file_lock(monkeypatch):
    """F124: RUNNER.start takes RUNNER.lock and then _lock - start_pending called it while holding _lock (lock order inverted)."""
    seen = []
    C._save_json(C.PENDING_FILE, [])
    monkeypatch.setattr(C.RUNNER, 'running', lambda: False)
    def fake_start(kind, **kw):
        seen.append(C._lock._is_owned() if hasattr(C._lock, '_is_owned') else None)  # held by this thread right now?
        return 'r9', None
    monkeypatch.setattr(C.RUNNER, 'start', fake_start)
    C.pend_items(['L_z']); C.pend_job('apply', {'undo_args': ['--run', 'x', '--apply'], 'label': 'X'})
    assert C.start_pending() == 'r9'
    assert seen == [False] or seen == [None]
    assert len(C._load_json(C.PENDING_FILE, None)) == 2  # F224: a started job leaves the file only when its run ends


def test_stopped_run_drops_its_chain(monkeypatch):
    """F224: Stop also stops the follow-up jobs (F200 kept them in the pending file and started them 20 s later)."""
    C._save_json(C.PENDING_FILE, [{'kind': 'apply', 'kw': {'undo_args': ['--run', 'x', '--apply'], 'label': 'X'}, 'chain': 'R1'},
                                   {'kind': 'item', 'kw': {'only_items': ['L_q'], 'label': 'Y'}, 'chain': 'OTHER'}])
    import inspect
    assert "run['status'] == 'stopped' and j.get('chain') and j.get('chain') == run.get('chain')" in inspect.getsource(C.RunManager._wait)
