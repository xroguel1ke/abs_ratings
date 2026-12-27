"""F950 - F956: the run after an import (pure functions from memory, one listing for all passes, the report every few hours, no search in vain in every run)."""
import difflib, json, logging, os, random, re, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pytest, requests
import abs_ratings as A, abs_series as S, ebook_meta as E, stock_check as C
from test_f828_review_package13 import _World, _state, _yit
E.A = A
TEXTS = ['', None, 0, 7, 'The Wheel of Time (Volume 5): A Tale', 'Williams, Tad', 'J. R. R. Tolkien', 'Kurmaić', 'Stac\\xedo', '花澤香菜', 'A' * 900, ' 03 - Der Turm: Teil 2 ', 'Tower (Web Novel)', 'vs. The Books of X',
         '/data/media/books/ebooks/Ann Lee/Red Tower/02 - Fire {Bo Ray} (1)', '/x/y']


# ---- F950
@pytest.mark.parametrize('f', [E.fold, E.core_title, E.surname, E.series_key732, E.folder_key739, S.fold_accents, S.author_key, A.fold_accents, A.fold849])
def test_f950_the_same_answer_from_memory(f):
    for _ in range(2):
        for t in TEXTS: assert f(t) == f.__wrapped__(t), (f.__name__, t)


def test_f950_common_letters_are_quick_ratio():
    rnd = random.Random(5); names = [' '.join(''.join(rnd.choice('abcdeé花 1') for _ in range(rnd.randint(1, 9))) for _ in range(rnd.randint(1, 4))) for _ in range(120)] + ['a' * 40, 'dark tower', 'the dark towers']
    for a in names:
        for b in names[::3]: assert S._quick950(a, b) == difflib.SequenceMatcher(None, a, b).quick_ratio(), (a, b)


def _rec(i, series, authors=('Ann Lee',), **k):
    return {'id': i, 'lib': 'L', 'title': f'Book {i}', 'series': [{'name': n, 'sequence': q} for n, q in series], 'authors': list(authors), 'tags': set(), 'genres': [], 'narrators': [], **k}


def test_f950_your_decision_holds_in_both_directions():
    recs = [_rec('1', [('Realm of Ash', '1')]), _rec('2', [('Realm of Ash', '2')]), _rec('3', [('Realms of Ash', '3')])]
    assert [m['members'][0].name for m in S.find_merges(recs, {'series|L|Other->Name': {'action': 'keep'}})[0]] == ['Realms of Ash']
    for i in ('series|L|Realms of Ash->Realm of Ash', 'series|L|Realm of Ash->Realms of Ash'): assert not S.find_merges(recs, {i: {'action': 'keep'}})[0]


def test_f950_a_collection_without_an_order_stays_unnumbered():
    row = lambda i, q, au=(): (i, [('Cosmos', q)], list(au), [], None)
    assert E.number_plan859([row('1', ''), row('2', ''), row('3', ''), row('4', '', [('Cosmos', '4')])]) == {}
    assert E.number_plan859([row('1', '1'), row('2', '2'), row('3', ''), row('4', '', [('Cosmos', '4')])]) == {'4': [('Cosmos', '4')]}


# ---- F953
def test_f953_a_refused_genre_is_no_change(caplog):
    caplog.set_level('INFO'); wrote = []
    ctx = {'abs_update': lambda *a, **k: wrote.append(a[3]) or True, 'dry_run': False, 'genre_max': 6, 'genre_ladders': {}, 'genre_blocked': lambda g, lib: g == 'Birthdays'}
    recs = lambda *extra: [_rec(str(n), [('Dragons', str(n))], genres=['Fantasy', 'Humorous', *extra]) for n in (1, 2, 3)] + [_rec('4', [('Dragons', '4')], genres=['Fantasy', 'Humorous'])]
    S.series_genre_fill({**ctx, 'genre_blocked': None}, recs('Birthdays')); assert wrote == [{'genres': ['Fantasy', 'Humorous', 'Birthdays']}]; wrote.clear(); caplog.clear()  # the series' majority
    S.series_genre_fill(ctx, recs('Birthdays')); assert not wrote and 'GENRES' not in caplog.text
    S.series_genre_fill(ctx, recs('Birthdays', 'Epic Fantasy')); assert [set(x['genres']) for x in wrote] == [{'Fantasy', 'Humorous', 'Epic Fantasy'}] and '+Epic Fantasy (series' in caplog.text


# ---- F951
@pytest.fixture
def abs_(monkeypatch):
    calls, w = [], {'v': 1, 'code': 200, 'during': None}
    def req(self, method, url, **k):
        calls.append((method.upper(), url.split('/api/')[1], dict(k.get('params') or {}))); r = requests.Response(); r.status_code = w['code']; r._content = json.dumps({'results': [{'id': 'a', 'v': w['v']}]}).encode()
        if w['during']: f, w['during'] = w['during'], None; f()
        return r
    monkeypatch.setattr(requests.Session, 'request', req); A.lists_forget951()
    s = A.TimeoutSession(); w['s'], w['calls'] = s, calls
    w['list'] = lambda lib='L', **p: s.get(f'http://abs/api/libraries/{lib}/items', params=p or None).json()['results']
    yield w
    A.lists_forget951()


def test_f951_one_listing_until_something_is_written(abs_):
    x = abs_['list'](limit=0); x[0]['v'] = 'changed by a pass'
    assert abs_['list']() == [{'id': 'a', 'v': 1}] and len(abs_['calls']) == 1  # every caller has its own copy
    abs_['list']('M'); assert len(abs_['calls']) == 2
    for m, u in (('patch', 'items/a/media'), ('post', 'items/a/cover'), ('delete', 'authors/x/image'), ('patch', 'series/s')):
        abs_['v'] += 1; getattr(abs_['s'], m)(f'http://abs/api/{u}'); assert abs_['list']()[0]['v'] == abs_['v']
    n = len(abs_['calls']); abs_['s'].post('http://abs/api/items/batch/get', json={}); abs_['list'](); assert len(abs_['calls']) == n + 1  # a read


def test_f951_other_questions_are_always_asked(abs_):
    for _ in range(2):
        abs_['list'](limit=3, sort='addedAt'); abs_['list'](minified=1)
        for u in ('libraries', 'libraries/L', 'libraries/L/series', 'items/a'): abs_['s'].get(f'http://abs/api/{u}')
    assert len(abs_['calls']) == 12


def test_f951_old_failed_or_overtaken_listings_are_not_kept(abs_, monkeypatch):
    abs_['code'] = 500; abs_['list'](); abs_['code'] = 200; abs_['list'](); assert len(abs_['calls']) == 2
    t = time.monotonic(); monkeypatch.setattr(A.time, 'monotonic', lambda: t + A.LIST_KEEP951 + 1); abs_['list'](); assert len(abs_['calls']) == 3
    A.lists_forget951(); abs_['during'] = lambda: abs_['s'].patch('http://abs/api/items/a/media'); abs_['list'](); abs_['v'] = 9  # another thread wrote while it was loaded
    assert abs_['list']()[0]['v'] == 9


def test_f951_after_a_scan_and_before_the_fingerprints(abs_, monkeypatch):
    monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A.time, 'sleep', lambda s: naps.append(s)); naps = []; state = iter([[{'action': 'library-scan', 'isFinished': False}]] * 2 + [[]] * 9)
    real = A.abs_session
    class T:
        def get(self, u, **k): return type('R', (), {'json': lambda s: {'tasks': next(state)}})() if u.endswith('/tasks') else real.get(u, **k)
    monkeypatch.setattr(A, 'abs_session', T()); n = A._LISTS951['n']
    A.wait_for_abs_scan('x'); assert A._LISTS951['n'] == n + 1 and naps == [2, 2]  # F956
    A.wait_for_abs_scan('x'); assert A._LISTS951['n'] == n + 1


def test_f951_empty_or_cut_answers_are_asked_again(abs_, monkeypatch):
    for body in (b'{"results": [], "total": 0}', b'{"results":[{"id":"a"', b''):
        monkeypatch.setattr(requests.Response, 'content', property(lambda r, b=body: b)); n = len(abs_['calls'])
        for _ in range(2): abs_['s'].get('http://abs/api/libraries/L/items')
        assert len(abs_['calls']) == n + 2, body


def test_f951_a_book_that_is_gone_ends_the_kept_listing(abs_):
    abs_['list'](); abs_['s'].get('http://abs/api/items/a'); abs_['list'](); assert len(abs_['calls']) == 2
    abs_['code'] = 404; abs_['s'].get('http://abs/api/items/a/cover'); abs_['code'] = 200; abs_['list'](); assert len(abs_['calls']) == 3  # no cover = the book is there
    abs_['code'] = 404; abs_['s'].get('http://abs/api/items/a'); abs_['code'] = 200; abs_['v'] = 2; assert abs_['list']()[0]['v'] == 2


def test_f951_the_series_task_never_starts_from_a_kept_listing(abs_, monkeypatch):
    """A book deleted since the listing was loaded does not load: the whole task stopped for it."""
    abs_['list'](); abs_['v'] = 2; got = []; monkeypatch.setattr(S, 'load_full_items', lambda s, u, items, w: got.extend(items) or [])
    S.collect_records({'session': abs_['s'], 'abs_url': 'http://abs', 'library_ids': ['L']}); assert [i['v'] for i in got] == [2]


def test_f951_readers_and_writers_in_parallel(abs_):
    bad, stop = [], time.monotonic() + 1.5
    def read():
        while time.monotonic() < stop:
            try: abs_['list']()
            except Exception as e: bad.append(repr(e)); return
    def forget():
        while time.monotonic() < stop: A.lists_forget951()
    old = sys.getswitchinterval(); sys.setswitchinterval(1e-6)
    try: ts = [threading.Thread(target=f) for f in (read, read, read, forget, forget)]; [t.start() for t in ts]; [t.join() for t in ts]
    finally: sys.setswitchinterval(old)
    assert not bad


def test_f950_shared_descriptions_promise_nothing_for_ebooks(caplog):
    caplog.set_level('INFO'); recs = [_rec(str(n), [], description='One and the same text. ' * 12, asin=f'B{n}') for n in (1, 2)]
    S.shared_descriptions({'dry_run': True, 'summary_index': {}}, recs); assert 'the text stays' in caplog.text and 'Audible summary' not in caplog.text
    S.shared_descriptions({'dry_run': True, 'summary_index': {'B9': ['x', 'y']}}, recs); assert 'its own Audible summary' in caplog.text


# ---- F952
def test_f952_the_report_after_an_import(monkeypatch, tmp_path):
    p = str(tmp_path / 'c.json'); put = lambda v: A.rw_json(p, v); monkeypatch.setattr(A, 'ONLY_ITEMS', ['L_a'])
    assert C.due(A, p)
    put({'at': time.time() - 60}); assert not C.due(A, p)
    put({'at': time.time() - C.EVERY_H * 3600 - 5}); assert C.due(A, p)
    for bad in ({'at': None}, {'at': 'x'}, {'at': time.time() + 9999}, ['x']): put(bad); assert C.due(A, p), bad
    put({'at': time.time() - 60}); monkeypatch.setattr(A, 'ONLY_ITEMS', []); assert C.due(A, p)


def test_f952_the_new_book_is_done_the_report_waits(monkeypatch, tmp_path):
    w = _World(monkeypatch, tmp_path, [_yit('a', publishedYear='2000'), _yit('b', publishedYear='2000')], {}); _state(tmp_path, 'a'); made = []; monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setitem(sys.modules, 'stock_check', C); monkeypatch.setattr(C, 'run', lambda *a, **k: made.append(1) or A.rw_json(a[4], {'at': time.time()})); monkeypatch.setattr(A, 'ONLY_ITEMS', ['AU_x'])
    w.run(); assert w.done == ['b'] and made == [1]  # b is new; no report yet
    w.its['c'] = _yit('c', publishedYear='2000')[1]; w.run(); assert w.done == ['c'] and made == [1]  # the next new book at once, no second report
    monkeypatch.setattr(A, 'ONLY_ITEMS', []); w.run(); assert not w.done and made == [1, 1]  # a run over the library


# ---- F954
def test_f954_a_listed_cover_searched_in_vain_waits(monkeypatch, tmp_path):
    w = _World(monkeypatch, tmp_path, [_yit('a', publishedYear='2000'), _yit('b', publishedYear='2000')], {}); _state(tmp_path, 'ab'); looked = []
    A.rw_json(str(tmp_path / E.COVER_CHECK763), {'L_a': {'code': 'WRONG', 'why': 'x'}}); real = _REAL_CHECK
    monkeypatch.setattr(E, 'cover_check763', lambda lid, it, *a, **k: looked.append(it['id']) or real(lid, it, *a, **k))
    monkeypatch.setattr(E, 'shown_cover857', lambda m: False); monkeypatch.setattr(E, '_file_cover763', lambda i: None); monkeypatch.setattr(E, 'best_cover765', lambda *a, **k: (None, '')); monkeypatch.setitem(E._HCF760, 'failed', False); monkeypatch.setitem(E._APPLE750, 'stopped', None)
    monkeypatch.setattr(E, '_MUTE2362', type('M', (dict,), {'__setitem__': lambda self, k, v: None})(n=0))  # F2370: the sources this test does not play count as answered
    st = lambda: A.rw_json(str(tmp_path / 'state.json'))['a'].get('cl')
    monkeypatch.setitem(E._APPLE750, 'stopped', 'HTTP 403'); w.run(); assert looked == ['a'] and not st()  # a source did not answer: again next run
    monkeypatch.setitem(E._APPLE750, 'stopped', None); w.run(); assert looked == ['a'] * 2 and st()[1] == 1
    w.run(); w.run(); assert looked == ['a'] * 2
    s = A.rw_json(str(tmp_path / 'state.json')); s['a']['cl'][0] -= 86401; A.rw_json(str(tmp_path / 'state.json'), s); w.run(); assert looked == ['a'] * 3 and st()[1] == 2  # after a day, then after 7
    s = A.rw_json(str(tmp_path / 'state.json')); s['a']['cl'][0] -= 86401; A.rw_json(str(tmp_path / 'state.json'), s); w.run(); assert looked == ['a'] * 3
    assert 'L_a|cover' in A.rw_json(str(tmp_path / 'ebook_review.json'))  # the entry stays on the review list meanwhile
    A.rw_json(str(tmp_path / E.COVER_CHECK763), {'L_a': {'code': 'WRONG', 'why': 'another reason'}}); w.run(); assert looked == ['a'] * 4 and st()[1] == 1  # a new entry: at once
    A.HC_CACHE['L_a'] = {'id': 5}; w.run(); assert looked == ['a'] * 5  # another Hardcover book: at once
    w.its['a']['size'] = 777; E._HCF760['failed'] = False; w.run(); w.run(); assert looked == ['a'] * 6  # the file was replaced: at once, once
    monkeypatch.setattr(E, 'folder_key739', lambda p: 'k'); E._AUDIO_BY750.clear(); due = lambda: E.cover_list_due954(A.rw_json(str(tmp_path / 'state.json'))['a'], 'L_a', w.its['a'])
    assert not due(); E._AUDIO_BY750[('__folder__', 'k')] = ('AU', {'id': 'neu'}); assert due(); E._AUDIO_BY750.clear()  # its audiobook came: its artwork is a source


_REAL_CHECK = E.cover_check763


# ---- F955
def test_f955_the_series_search_is_kept(monkeypatch, tmp_path):
    eb = [{'id': 'e1', 'media': {'metadata': {'title': 'The Goblin Horde', 'seriesName': 'Tower of Power #2', 'authorName': 'Ivan Kal', 'language': 'English'}}}]; asked, ans = [], {'v': 'S1'}
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); A.rw_json(str(tmp_path / 'ebook_only_series.json'), ['Tower of Power'])
    monkeypatch.setattr(E, 'items', lambda lid: eb if lid == 'EB' else []); monkeypatch.setattr(E, 'find_series_asin730', lambda n, b, h: asked.append(h) or ans['v'])
    monkeypatch.setattr(A, 'series_members_full', lambda h, sa, c: [{'num': '1', 'title': 'Guild Master', 'asin': 'X1', 'release': '2020-01-01', 'language': 'English', 'author': 'Ivan Kal'}] if sa == 'S1' else None)
    cache = {}; run = lambda: E.ebook_series_gaps730(A, ['EB'], ['AU'], cache); one = run()
    assert asked == ['api.audible.com'] and run() == one and len(one[0]) == 1 and len(asked) == 1
    key = next(iter(cache)); assert not key.startswith('v2|'); cache[key]['t'] -= A.SERIES_LIST_DAYS * 86400 + 5; assert run() == one and len(asked) == 2  # as old as Audible's lists may be
    eb.append(json.loads(json.dumps(eb[0]).replace('Goblin Horde', 'Grand Tournament').replace('#2', '#3'))); run(); assert len(asked) == 3  # a new volume asks at once
    ans['v'] = None; cache.clear(); a = run(); assert a[1]['no_audible'] == 1 and run() == a and len(asked) == 5  # both shops, once
    ans['v'] = ''; cache.clear(); run(); run(); assert len(asked) == 9 and not cache  # no answer is not kept
