"""Round 78: F543 torn jsonl lines (a crash mid-write) - a line cut inside a multi-byte char skips only that line (UnicodeDecodeError
used to stop the whole reader), undone.jsonl appends start a fresh line, run review / dashboard skip bad lines."""
import json, os, sys, tempfile
cfg = tempfile.mkdtemp(prefix='r78_')
os.environ['CONFIG_DIR'] = cfg
os.environ.update(DATA_DIR=cfg, ABS_URL='http://127.0.0.1:1', API_TOKEN='x', DRY_RUN='false')
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
json.dump({'must_change_password': False}, open(os.path.join(cfg, 'settings.json'), 'w'))
import abs_ratings as A  # noqa: E402
import abs_undo as U  # noqa: E402
from webui import app as W, core  # noqa: E402


def _e(i, field='title', new='Neu'):
    return {'run': 'R1', 'ts': f'2026-12-06T10:00:0{i}+00:00', 'item': f'it{i}', 'key': f'L_k{i}', 'title': 'Bücher',
            'field': field, 'old': 'Alt', 'new': new, 'source': 'audible_meta', 'dry_run': False}


def _torn(path, before, after):
    """jsonl with a line cut inside the 2-byte 'ü' (killed mid-write) between full lines"""
    with open(path, 'wb') as f:
        for e in before: f.write(json.dumps(e, ensure_ascii=False).encode() + b'\n')
        f.write(json.dumps(_e(8), ensure_ascii=False).encode().split('\xfc'.encode())[0] + '\xfc'.encode()[:1] + b'\n')
        for e in after: f.write(json.dumps(e, ensure_ascii=False).encode() + b'\n')


def test_journal_last_sees_lines_after_torn(monkeypatch):
    p = os.path.join(tempfile.mkdtemp(), 'changes.jsonl')
    _torn(p, [_e(1)], [_e(2, 'asin', 'B0NEW'), dict(_e(3, 'cover', '/c.jpg'))])
    monkeypatch.setattr(A, 'CHANGES_FILE', p)
    for n in ('_JOURNAL_LAST', '_UNDONE_VAL', '_OWN_TS', '_BLOCK_KEYS', '_UNDONE_TAGS'): monkeypatch.setattr(A, n, {})
    monkeypatch.setattr(A, 'SCRIPT_DIR', os.path.dirname(p))
    assert (A.journal_last('L_k2', 'asin') or {}).get('new') == 'B0NEW'
    assert A._OWN_TS.get('L_k3')
    A._UNDONE_VAL.clear()
    assert A.cover_undone('L_k3') is False  # read without a crash


def test_undo_load_and_append_after_torn(monkeypatch):
    d = tempfile.mkdtemp(); p = os.path.join(d, 'changes.jsonl')
    _torn(p, [_e(1)], [_e(2)])
    assert [e['item'] for e in U.load(p)] == ['it1', 'it2']
    up = os.path.join(d, 'undone.jsonl')
    open(up, 'wb').write(b'{"id": "R1|it1|title|x"}\n{"id": "R1|it\xc3')  # torn last line, no newline
    U.append_jsonl(up, {'id': 'R1|it2|title|y'})
    ids = {e['id'] for e in U.load(up)}
    assert ids == {'R1|it1|title|x', 'R1|it2|title|y'}


def test_undone_mark_done_fresh_line(monkeypatch):
    """abs_undo's two undone.jsonl writers (settled + written) go through the shared helper"""
    import inspect
    src = inspect.getsource(U.main)
    assert "open(UNDONE_FILE, 'a'" not in src and src.count('append_jsonl(UNDONE_FILE') == 2


def test_webui_history_readers_torn():
    _torn(os.path.join(cfg, 'changes.jsonl'), [_e(1)], [_e(2)])
    core._HISTORY_CACHE.update(sig=None, out=None)
    h = core.history()
    assert h and h[0]['changes'] == 2
    out, total = core.history_search()
    assert total == 2
    assert [e['item'] for e in core.run_changes('R1')] == ['it1', 'it2']


def _client():
    c = W.app.test_client()
    with c.session_transaction() as s: s['auth'] = True
    return c


def test_run_review_torn_planned(monkeypatch):
    rid = '20261206-100000'
    monkeypatch.setattr(core.RUNNER, 'get', lambda run_id: {'id': rid, 'dry_run': True, 'status': 'ok', 'kind': 'full'})
    pp = os.path.join(core.REPORT_DIR, f'planned_changes_{rid}.jsonl')
    os.makedirs(core.REPORT_DIR, exist_ok=True)
    _torn(pp, [_e(1)], [_e(2, 'genres', ['Fantasy'])])
    with open(pp, 'ab') as f: f.write(b'5\n{"run": "R1", "ti')  # non-dict line + torn tail (plain ascii)
    r = _client().get(f'/run/{rid}/review')
    assert r.status_code == 200, r.status_code
    body = r.get_data(as_text=True)
    assert 'Fantasy' in body


def test_dashboard_counters_skip_non_dict():
    with open(os.path.join(cfg, 'changes.jsonl'), 'w', encoding='utf-8') as f:
        f.write(json.dumps(_e(1)) + '\n5\nnull\n' + json.dumps(_e(2)) + '\n')
    r = _client().get('/api/whatsnew?since=2026-12-01T00:00:00Z')
    assert r.status_code == 200 and r.get_json()['changes'] == 2
