"""Round 56 (review 2026-12-06): F509 scan page chapters follow-up keeps the own selection without metadata; F510 history 'undo all
shown' undoes exactly the shown entries; F511 an accepted 'authors' review entry keeps 'Robert Downey, Jr.' as ONE author."""
import json, os, re, sys, tempfile
import html as _html
cfg = tempfile.mkdtemp(prefix='r56_')
os.environ['CONFIG_DIR'] = cfg
os.environ.update(DATA_DIR=cfg, ABS_URL='http://127.0.0.1:1', API_TOKEN='x', DRY_RUN='false')
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
json.dump({'must_change_password': False}, open(os.path.join(cfg, 'settings.json'), 'w'))
from webui import app as W, core  # noqa: E402
import pytest  # noqa: E402


def client():
    c = W.app.test_client()
    with c.session_transaction() as s: s['auth'] = True
    return c


@pytest.fixture
def started(monkeypatch):
    out = []
    monkeypatch.setattr(core.RUNNER, 'running', lambda: False)
    monkeypatch.setattr(core.RUNNER, 'start', lambda kind, after=None, **kw: (out.append((kind, kw, after)), ('run-x', None))[1])
    return out


# ---------------------------------------------------------------- F509
def _scan(c, **extra):
    form = {'action': 'start', 'task_series': 'on', 'task_chapters': 'on', 'dry': 'on'}
    form.update(extra)
    return c.post('/runs', data=form)


def test_f509_series_plus_chapters_with_own_selection(started, monkeypatch):
    calls = []
    monkeypatch.setattr(core, 'select_items', lambda s, mode, text='', limit=300: (calls.append((mode, text)), (['L_a', 'L_b'], '2 books'))[1])
    r = _scan(client(), custom='1', selection='list', list='L_a\nL_b')
    assert r.status_code in (302, 303)
    kind, kw, after = started[-1]
    assert kind == 'series' and kw.get('only_items') is None  # the series/author task stays library-wide
    assert after and after[0][0] == 'chapters' and after[0][1]['only_items'] == ['L_a', 'L_b'], after
    assert calls == [('list', 'L_a\nL_b')]


def test_f509_empty_selection_starts_nothing(started, monkeypatch):
    monkeypatch.setattr(core, 'select_items', lambda s, mode, text='', limit=300: ([], 'nothing'))
    _scan(client(), custom='1', selection='problems')
    assert not started


def test_f509_all_books_keeps_whole_library(started, monkeypatch):
    monkeypatch.setattr(core, 'select_items', lambda *a, **k: pytest.fail('no selection for "all"'))
    _scan(client(), custom='1', selection='all')
    _scan(client())  # no own options at all
    assert [s[2][0][1]['only_items'] for s in started] == [None, None]


def test_f509_metadata_run_unchanged(started, monkeypatch):
    monkeypatch.setattr(core, 'select_items', lambda s, mode, text='', limit=300: (['L_m'], '1 book'))
    _scan(client(), task_meta='on', custom='1', selection='list', list='L_m', BATCH_SIZE='10', REFRESH_DAYS='5')
    kind, kw, after = started[-1]
    assert kind == 'full' and kw['only_items'] == ['L_m'] and after[0][1]['only_items'] == ['L_m']


# ---------------------------------------------------------------- F510
def _journal(entries):
    with open(os.path.join(cfg, 'changes.jsonl'), 'w', encoding='utf-8') as f:
        for e in entries: f.write(json.dumps(e) + '\n')


def _e(n, title='Dune'):
    return {'run': 'r1', 'item': f'i{n}', 'field': 'title', 'ts': f'2026-12-0{n}T10:00:00', 'title': title, 'old': 'a', 'new': 'b', 'key': f'L_i{n}'}


def test_f510_undo_exactly_the_shown_entries(started):
    _journal([_e(1), _e(2), _e(3, 'Other')])
    open(os.path.join(cfg, 'undone.jsonl'), 'w').write(json.dumps({'id': core.entry_id(_e(1))}) + '\n')
    c = client()
    page = c.get('/history/search?q=dune').get_data(as_text=True)
    m = re.search(r'name="ids" value="([^"]*)"', page)
    assert m, 'hidden ids field missing'
    shown = json.loads(_html.unescape(m.group(1)))
    assert shown == [core.entry_id(_e(2))]  # entry 1 already undone, entry 3 does not match
    with open(os.path.join(cfg, 'changes.jsonl'), 'a', encoding='utf-8') as f: f.write(json.dumps(_e(4)) + '\n')  # newer match after the page was shown
    r = c.post('/history/search', data={'q': 'dune', 'ids': json.dumps(shown + [core.entry_id(_e(1))])})
    assert r.status_code in (302, 303)
    kind, kw, _ = started[-1]
    assert kind == 'undo'
    p = kw['undo_args'][kw['undo_args'].index('--ids-file') + 1]
    assert json.load(open(p)) == [core.entry_id(_e(2))]  # not the newer entry 4, not the already undone entry 1


def test_f510_post_without_ids_undoes_nothing(started):
    _journal([_e(1), _e(2)])
    open(os.path.join(cfg, 'undone.jsonl'), 'w').close()
    c = client()
    c.post('/history/search', data={'q': 'dune'})
    c.post('/history/search', data={'q': 'dune', 'ids': '{"a": 1}'})
    assert not started
    assert c.post('/history/search', data={'ids': 'not json'}).status_code == 400


# ---------------------------------------------------------------- F511
def test_f511_review_authors_split():
    ra = core.review_authors
    assert ra({'candidate': 'Robert Downey, Jr.'}) == ['Robert Downey, Jr.']
    assert ra({'candidate': 'Robert Downey, Jr., Jane Doe'}) == ['Robert Downey, Jr.', 'Jane Doe']
    assert ra({'candidate': 'A Smith, III, B Jones, PhD, C, M.D.'}) == ['A Smith, III', 'B Jones, PhD', 'C, M.D.']
    assert ra({'candidate': 'Jr., Anna'}) == ['Jr.', 'Anna']  # never an empty author: a leading suffix stays a name
    assert ra({'candidate': 'Mark Lawrence, Juniper Smith'}) == ['Mark Lawrence', 'Juniper Smith']
    assert ra({'candidate': 'X, Y', 'ctx': {'authors': ['X, Y']}}) == ['X, Y']  # the stored list wins
    assert ra({'candidate': 'X, Y', 'ctx': {'authors': []}}) == ['X', 'Y']


class _Resp:
    def __init__(self, md): self.md = md
    def json(self): return {'media': {'metadata': self.md}}


def _planned(rid_args):
    rid = rid_args[rid_args.index('--run') + 1]
    return [json.loads(l) for l in open(os.path.join(core.REPORT_DIR, f'planned_changes_{rid}.jsonl'), encoding='utf-8')]


def _entry_from_script(cand_list):
    """the real abs_ratings.add_review path (real run) writes the review entry the web UI reads"""
    import abs_ratings as A
    for f in ('review_queue.json', 'review_decisions.json'):
        if os.path.exists(os.path.join(cfg, f)): os.remove(os.path.join(cfg, f))
    A.DRY_RUN = False
    A.add_review('lib_9', 'Some Book', 'authors', ', '.join(cand_list), 'Audible names other authors', ctx={'authors': list(cand_list)})
    return next(x for x in core.open_queue() if x['key'] == 'lib_9')


def test_f511_add_review_call_stores_the_list():
    src = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    i = src.index("add_review(key, title, 'authors', ', '.join(aud_auth)")
    assert "ctx={'authors': list(aud_auth)}" in src[i:i + 300]


def test_f511_accept_single_entry(started, monkeypatch):
    monkeypatch.setattr(core, 'abs_get', lambda s, path, *a, **k: _Resp({'authors': [{'name': 'Wrong Guy'}]}))
    x = _entry_from_script(['Robert Downey, Jr.', 'Jane Doe'])
    assert x['ctx']['authors'] == ['Robert Downey, Jr.', 'Jane Doe']
    r = client().post(f"/queue/{x['id']}/accept")
    assert r.status_code in (302, 303)
    kind, kw, _ = started[-1]
    assert kind == 'apply'
    assert _planned(kw['undo_args'])[0]['new'] == [{'name': 'Robert Downey, Jr.'}, {'name': 'Jane Doe'}]


def test_f511_accept_via_queue_decide_old_entry(started, monkeypatch):
    monkeypatch.setattr(core, 'abs_get', lambda s, path, *a, **k: _Resp({'authors': [{'name': 'Wrong Guy'}]}))
    x = _entry_from_script(['Robert Downey, Jr.'])
    q = json.load(open(os.path.join(cfg, 'review_queue.json')))
    for e in q: e.pop('ctx', None)  # an entry from before F511: no stored list
    json.dump(q, open(os.path.join(cfg, 'review_queue.json'), 'w'))
    r = client().post('/queue-decide', data={'accept': json.dumps([x['id']]), 'reject': '[]'})
    assert r.status_code in (302, 303)
    kind, kw, _ = started[-1]
    assert kind == 'apply' and _planned(kw['undo_args'])[0]['new'] == [{'name': 'Robert Downey, Jr.'}]
