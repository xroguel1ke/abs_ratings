"""Review round 84: F546 a review entry you already decided (review_decisions.json; review_queue.json still says 'open') no longer blocks
EMBED_NEW_BOOKS - a discard keeps the ABS value, an accept blocks until its change is written (journal / ABS value); F547 a book-page
'apply' / 'retry' that meets a running scan waits in pending_items.json. Offline (fakes, Flask test client). Run: python -m pytest tests/test_behaviour_r84.py"""
import json, os, sys, tempfile, time
from datetime import datetime, timedelta, timezone
cfg = tempfile.mkdtemp(prefix='r84_')
os.environ['CONFIG_DIR'] = cfg
os.environ.update(DATA_DIR=cfg, ABS_URL='http://127.0.0.1:1', API_TOKEN='x', DRY_RUN='false')
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
json.dump({'must_change_password': False}, open(os.path.join(cfg, 'settings.json'), 'w'))
import embed_new as EN  # noqa: E402
import abs_ratings as A  # noqa: E402
from webui import app as W, core  # noqa: E402

KEY, IID = 'lib_i1', 'i1'
ENTRY = {'key': KEY, 'kind': 'title', 'candidate': 'New Title', 'reason': 'Audible title differs', 'status': 'open'}
QID = 'title|lib_i1|New Title'


class R:
    def __init__(self, js): self._js, self.status_code = js, 200
    def json(self): return self._js


def item(title='Old Title', asin='B000000001'):
    return {'id': IID, 'addedAt': int((time.time() - 3600) * 1000), 'path': '/x',
            'media': {'size': 1000, 'duration': 3600.0, 'metadata': {'title': title, 'asin': asin}, 'audioFiles': []}}


def state(decision=None, journal=(), queue=(ENTRY,)):
    """review queue (entry still 'open'), your decision 10 min ago (local time like set_queue_decision), journal lines"""
    for f in ('embedded.json', 'cache/embed_tries.json', 'changes.jsonl', 'review_decisions.json', 'pending_items.json'):
        try: os.remove(os.path.join(cfg, f))
        except OSError: pass
    json.dump(list(queue), open(os.path.join(cfg, 'review_queue.json'), 'w'))
    if decision:
        ts = (datetime.now() - timedelta(minutes=10)).isoformat(timespec='seconds')
        json.dump({QID: {'action': decision, 'ts': ts}}, open(os.path.join(cfg, 'review_decisions.json'), 'w'))
    with open(os.path.join(cfg, 'changes.jsonl'), 'w', encoding='utf-8') as f:
        for mins, src, extra in journal:
            f.write(json.dumps(dict({'run': 'r', 'ts': (datetime.now(timezone.utc) - timedelta(minutes=mins)).isoformat(timespec='seconds'), 'item': IID,
                                     'key': KEY, 'title': 'Old Title', 'field': 'title', 'old': 'Old Title', 'new': 'New Title', 'source': src,
                                     'dry_run': False}, **extra)) + '\n')


def poll(monkeypatch, it=None):
    """web UI quick mode: does it start the embed run for the checked new book?"""
    started = []
    monkeypatch.setattr(core.RUNNER, 'running', lambda: False)
    monkeypatch.setattr(core.RUNNER, 'start', lambda kind, **kw: (started.append((kind, kw.get('only_items'))), ('id', None))[1])
    monkeypatch.setattr(core.EN, 'listening1795', lambda *a, **k: set())  # F1851: nobody listens
    monkeypatch.setattr(core, 'full_items3612', lambda s, ids: {i: {'id': i} for i in ids}); monkeypatch.setattr(core.EN, 'place_why_not3612', lambda *a, **k: None)  # F3612
    monkeypatch.setattr(core, 'abs_get', lambda s, path, timeout=10: R({'tasks': [], 'queuedTaskData': {}} if path == '/api/tasks' else {'results': [it or item()]}))
    monkeypatch.setattr(EN, 'LOCK_FILE', os.path.join(cfg, 'lock'))
    monkeypatch.setitem(core._quick, 'embed', {})
    json.dump({KEY: 'x'}, open(os.path.join(cfg, 'rating_history.json'), 'w'))  # checked already
    core._quick['t'] = 0
    core.quick_poll({'QUICK_MODE_MINUTES': 5, 'LIBRARY_IDS': 'lib', 'DRY_RUN': False, 'EMBED_NEW_BOOKS': True, 'MATCH_CHAPTERS': False})
    return started


def script_why(monkeypatch, it=None):
    """abs_ratings side (end of a quick run): embed_why_not reads the same files"""
    monkeypatch.setattr(A, 'SCRIPT_DIR', cfg)
    monkeypatch.setattr(A, 'REVIEW_FILE', os.path.join(cfg, 'review_queue.json'))
    monkeypatch.setattr(A, 'CHANGES_FILE', os.path.join(cfg, 'changes.jsonl'))
    return A.embed_why_not(KEY, it or item())


# ---------------------------------------------------------------- F546
def test_open_undecided_entry_still_blocks(monkeypatch):
    state()
    assert poll(monkeypatch) == []
    assert script_why(monkeypatch) == ('open review entry (title)', False)


def test_rejected_entry_no_longer_blocks(monkeypatch):
    state('reject')
    assert poll(monkeypatch) == [('full', [KEY])]
    assert script_why(monkeypatch) is None


def test_keep_like_decisions_no_longer_block():
    for act in ('keep', 'remove'):
        assert EN.open_blocks([ENTRY], KEY, {QID: {'action': act, 'ts': '2026-12-06T10:00:00'}}) == []
    # an unknown decision stays blocking (safe side)
    assert EN.open_blocks([ENTRY], KEY, {QID: {'action': 'maybe', 'ts': '2026-12-06T10:00:00'}}) == ['title']


def test_accept_not_written_yet_still_blocks(monkeypatch):
    state('accept')
    assert poll(monkeypatch) == []
    why = script_why(monkeypatch)
    assert why[1] is False and 'accepted, not written yet' in why[0]


def test_accept_written_before_decision_or_dry_or_other_source_still_blocks(monkeypatch):
    state('accept', journal=[(20, 'applied:review-1', {}),                     # before your decision: an older write
                             (5, 'applied:review-2', {'dry_run': True}),       # a test run wrote nothing
                             (5, 'audible', {}),                               # the script's own write, not your accepted change
                             (5, 'applied:review-3', {'field': 'subtitle'}),   # another field
                             (5, 'applied:review-4', {'key': 'lib_i2'})])      # another book
    assert poll(monkeypatch) == []
    assert script_why(monkeypatch)[1] is False


def test_accept_applied_allows_embed(monkeypatch):
    state('accept', journal=[(5, 'applied:review-20261206-100500-1', {})])
    assert poll(monkeypatch) == [('full', [KEY])]
    assert script_why(monkeypatch) is None


def test_accept_value_already_in_abs_allows_embed(monkeypatch):
    state('accept')
    it = item(title='New Title')
    assert poll(monkeypatch, it) == [('full', [KEY])]
    assert script_why(monkeypatch, it) is None


def test_accepted_asin_written_by_the_override_run(monkeypatch):
    e = dict(ENTRY, kind='asin', candidate='B0NEWASIN1')
    dec = {'asin|lib_i1|B0NEWASIN1': {'action': 'accept', 'ts': (datetime.now() - timedelta(minutes=10)).isoformat(timespec='seconds')}}
    state(queue=[e])
    jp = os.path.join(cfg, 'changes.jsonl')
    assert EN.open_blocks([e], KEY, dec, item(), jp) == ['asin: accepted, not written yet']
    with open(jp, 'w') as f:
        f.write(json.dumps({'ts': datetime.now(timezone.utc).isoformat(timespec='seconds'), 'key': KEY, 'field': 'asin', 'source': 'manual', 'dry_run': False}) + '\n')
    assert EN.open_blocks([e], KEY, dec, item(), jp) == []
    assert EN.open_blocks([e], KEY, dec, item(asin='B0NEWASIN1'), None) == []  # ABS holds it already


# ---------------------------------------------------------------- F547
def client():
    c = W.app.test_client()
    with c.session_transaction() as s: s['auth'] = True
    return c


def _problem(monkeypatch, action, form):
    state()
    json.dump({KEY: {'title': 'Book', 'status': 'not_found'}}, open(os.path.join(cfg, 'results.json'), 'w'))
    monkeypatch.setattr(core.RUNNER, 'running', lambda: True)
    monkeypatch.setattr(core.RUNNER, 'start', lambda kind, **kw: (None, 'A scan is already running.'))
    c = client()
    r = c.post(f'/problem/{KEY}', data=dict(form, action=action))
    assert r.status_code in (302, 303)
    with c.session_transaction() as s: msgs = [m for _, m in s.get('_flashes', [])]
    pend = json.load(open(os.path.join(cfg, 'pending_items.json'))) if os.path.exists(os.path.join(cfg, 'pending_items.json')) else []
    return msgs, [k for j in pend for k in j.get('kw', {}).get('only_items', [])]


def test_f547_apply_while_scan_runs_waits(monkeypatch):
    msgs, pend = _problem(monkeypatch, 'apply', {'asin': 'B0ABCDEF12'})
    assert core.overrides()[KEY]['asin'] == 'B0ABCDEF12'
    assert pend == [KEY]
    assert any('written after the running scan' in m or 'nach dem laufenden Scan' in m for m in msgs)


def test_f547_retry_while_scan_runs_waits(monkeypatch):
    msgs, pend = _problem(monkeypatch, 'retry', {})
    assert pend == [KEY]


def test_f547_test_run_is_not_queued(monkeypatch):
    msgs, pend = _problem(monkeypatch, 'test', {'asin': 'B0ABCDEF12'})
    assert pend == [] and any('already running' in m or 'läuft' in m for m in msgs)
