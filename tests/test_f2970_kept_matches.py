"""F2970 - F2973: the kept Hardcover matches of the audiobooks under the rules of today; own names of a volume; franchise e-books read once."""
import json, os, sqlite3, sys, zlib
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import abs_ratings as A, ebook_content as C, ebook_meta as E, kept_matches as K
from test_f1000_ebook_content import w  # noqa: F401 (fixture)
from test_f849_sibling_match import env, _it as _it849, _e  # noqa: F401 (fixture)

AU = 'Ada Quill'


def _it(i, t, ser='', au=AU, lang='English', at=1): return {'id': i, 'path': f'/x/{au}/{t}', 'addedAt': at, 'media': {'metadata': {'title': t, 'authorName': au, 'seriesName': ser, 'language': lang}}}


@pytest.fixture
def k(monkeypatch, tmp_path):
    s = monkeypatch.setattr; s(A, 'SCRIPT_DIR', str(tmp_path)); s(A, 'HARDCOVER_ENABLED', True); s(A, 'DRY_RUN', False); s(A, 'ONLY_ITEMS', None); s(A, 'hc_backlog_used', lambda: False); s(E, 'A', A); s(E, 'program1291', lambda: 'p1')
    for n in ('HC_CACHE', 'SOURCE_STATE', 'OVERRIDES', 'SIB849', 'SERIES_BOOKS'): s(A, n, {})
    s(A, 'HC_STATE', {**A.HC_STATE, 'disabled': None}); s(K, 'NOW', {}); s(A, 'LIB_SERIES_NAMES', {'L': None})
    def keep(*rows):
        with sqlite3.connect(tmp_path / 'hardcover_answers.sqlite') as c:
            c.execute('CREATE TABLE IF NOT EXISTS a (k TEXT PRIMARY KEY, until REAL, v BLOB)')
            for i, t, eds in rows: c.execute('INSERT OR REPLACE INTO a VALUES (?,0,?)', (f'aut871:x:{i}', zlib.compress(json.dumps({'b': [t, [AU]]}).encode()))); c.execute('INSERT OR REPLACE INTO a VALUES (?,0,?)', (f'eds:x:{i}', zlib.compress(json.dumps({'editions': [{'title': e} for e in eds]}).encode())))
    keep.state = lambda: A.rw_json(str(tmp_path / K.FILE)) or {}; return keep


def test_f2970_only_the_doubtful_match_is_asked_again(k, monkeypatch):
    k((1, 'The Glass Harbour', []), (2, 'The Iron Tide: Special Edition', []), (3, 'The Dwarf Hill', []), (4, 'Pale Orchard', ['The Orchard of Bones']))
    items = [_it('a', 'The Glass Harbour'), _it('b', 'The Iron Tide', 'Tarn #18'), _it('c', 'Der Hügel der Zwerge', lang='German'), _it('d', 'The Orchard of Bones'), _it('e', 'Nobody Knows It')]
    A.HC_CACHE.update({'L_a': {'id': 1}, 'L_b': {'id': 2, 'sp': ['tarn', 18.0]}, 'L_c': {'id': 3}, 'L_d': {'id': 4}, 'L_e': {'id': 99}})
    K.plan(A, 'L', items); assert K.NOW == {'L_b': 2}   # a translation, an edition of our title and a record nobody has kept are no suspicion
    A.LOOKUP_HITS['hardcover'] = None; K.done(A, 'L_b'); assert K.NOW; A.LOOKUP_HITS['hardcover'] = 0; K.done(A, 'L_b'); assert not K.NOW and not k.state()['due']; monkeypatch.setattr(E, 'program1291', lambda: 'p2'); K.plan(A, 'L', items); assert not K.NOW   # the same doubt once, also after the next release


def test_f2970_bounds(k, monkeypatch):
    k((2, 'Quite Another Thing', [])); items = [_it(f'i{n}', f'The Iron Tide Number {chr(65 + n)}', at=n) for n in range(26)]; A.HC_CACHE.update({f'L_i{n}': {'id': 2} for n in range(26)})
    monkeypatch.setattr(A, 'ONLY_ITEMS', ['L_i1']); K.plan(A, 'L', items); assert not K.NOW and not k.state(); monkeypatch.setattr(A, 'ONLY_ITEMS', None)
    K.plan(A, 'L', items); assert len(K.NOW) == K.PER_RUN and 'L_i25' in K.NOW and 'L_i0' not in K.NOW   # the newest first
    K.NOW.clear(); monkeypatch.setattr(A, 'hc_backlog_used', lambda: True); K.plan(A, 'L', items); assert not K.NOW


KEPT = {'id': 2, 'title': 'The Iron Tide: a Short Story', 'source': 'cache', 'count': 9, 'authors': [AU]}


@pytest.mark.parametrize('new, wins', [(None, 0), ({'id': 2, 'source': 'search', 'count': 50}, 0), ({'id': 7, 'title': 'The Iron Tide', 'source': 'search', 'count': 8, 'authors': [AU]}, 0),
    ({'id': 7, 'title': 'The Iron Tide', 'source': 'search', 'count': 50, 'authors': [AU]}, 1), ({'id': 7, 'title': 'A Pale Orchard', 'source': 'search', 'count': 50, 'authors': [AU]}, 0)])
def test_f2970_the_kept_match_stays_without_a_better_one(k, monkeypatch, new, wins):
    K.NOW['L_b'] = 2; A.SOURCE_STATE['L_b'] = {'aud': {'title_raw': 'The Iron Tide', 'authors_raw': [AU]}}; r = []; monkeypatch.setattr(A, 'remember849', lambda *a, **kw: r.append(a[2])); A.HC_CTX.clear(); A.HC_CTX['kin'] = {5}
    def ask(): A.HC_CTX['kin'].add(6); A.LOOKUP_HITS['hardcover'] = 3; return new
    A.LOOKUP_HITS['hardcover'] = 0; assert K.second(A, 'L_b', KEPT, ask) is (new if wins else KEPT) and not r and (wins or A.HC_CTX['kin'] == {5} and A.LOOKUP_HITS['hardcover'] == 0)


def test_f2970_nobody_else_is_searched_twice(k): assert K.second(A, 'L_x', KEPT, lambda: 1 / 0) is KEPT and K.second(A, 'L_x', None, lambda: 1 / 0) is None


def test_f2971_a_book_without_a_match(k):
    k((5, 'The Glass Harbour', []), (6, 'A Pale Orchard', [])); K.plan(A, 'L', [_it('a', 'The Glass Harbour'), _it('b', 'A Pale Orchard', au='Nell Farrow')]); assert K.NOW == {'L_a': ''}


def _hc(t, s, q): return {'id': 1, 'title': t, 'ratings_count': 500, 'contributions': [{'author': {'name': AU}}], 'featured_series': {'position': q, 'series': {'name': s}}}


@pytest.mark.parametrize('ours, ser, at_one, hc, ok', [
    ('Tarnhelm', [('Tarnhelm', '3')], 'Prelude to Tarnhelm', _hc('Tarnhelm', 'Tarnhelm', 1), 1), ('Tarnhelm', [('Tarnhelm', '2')], 'Tarnhelm', _hc('Tarnhelm', 'Tarnhelm', 1), 0), ('Tarnhelm', [('Tarnhelm', '3')], None, _hc('Tarnhelm', 'Tarnhelm', 1), 0),
    ('Tales of the Pale Harbour', [('The Pale Harbour', '3')], None, _hc('Tales of the Pale Harbour', 'The Pale Harbour', 2.5), 1), ('Tarnhelm 3', [('Tarnhelm', '3')], 'Prelude to Tarnhelm', _hc('Tarnhelm', 'Tarnhelm', 1), 0)])
def test_f2972_a_volume_called_like_its_series(k, ours, ser, at_one, hc, ok):
    if at_one: A.SERIES_BOOKS[('L', ser[0][0].lower())] = [{'key': 'L_1', 'num': '1', 'title': at_one, 'lang': 'English'}]
    A.SOURCE_STATE['L_z'] = {'aud': {'title_raw': ours}}; A.HC_CTX.clear(); A.HC_CTX.update(key='L_z', title=ours, lang='English'); assert A.hc_acceptable([ours], [AU], hc, 0.85, ser, pure=True)[0] == bool(ok)
    A.SOURCE_STATE['L_z'] = {'aud': {'title_raw': 'The Second Hill'}}; assert not A.hc_acceptable([ours], [AU], hc, 0.85, ser, pure=True)[0]; A.SOURCE_STATE.clear(); assert not A.hc_acceptable([ours], [AU], hc, 0.85, ser, pure=True)[0]   # a lost title


def test_f2973_a_franchise_title_is_read_once_at_night(w):
    w.go(); s = w.json(C.FILE); e = s['books']['L_new']; e.pop('bj', None); e.pop('dg', None); s['open'] = {'v': 'old', 'n': 0}; A.rw_json(str(w.tmp / C.FILE), s); w.its['new']['media']['metadata']['title'] = 'Star Wars: The Glass Harbour'
    c = C.Check(A, E, [('L', w.its['new'])], [], False); assert c.due('L_new') == 'several' and C.open_work(s); w.go(); assert not w.read()   # not by day
    c.books['L_new']['bj'] = C.BRANDS2973; assert c.due('L_new') != 'several'; c.books['L_new'].pop('bj'); w.its['new']['media']['metadata']['title'] = 'The Glass Harbour'; assert c.due('L_new') != 'several'


REAL = dict(id=2, slug='kept', title='The Iron Tide', ratings_count=20000, rating=4.5, contributions=[{'author': {'name': AU}, 'contribution': None}], book_mappings=[], editions=[], release_year=1999)


def _ask(key='L_b'): return A.get_hardcover_data(key, ['The Iron Tide'], [AU], None, None, abs_series=[], lang='English', abs_title='The Iron Tide')


def _state(k): p = os.path.join(A.SCRIPT_DIR, K.FILE); A.rw_json(p, {'due': {'L_b': [2, 'x', 1]}, 'fp': {'L': 'p1'}}); K.NOW['L_b'] = 2; A.HC_CACHE['L_b'] = {'id': 2}


def test_f2970_no_answer_to_the_second_search_is_not_noted_as_asked(k, monkeypatch):
    _state(k); monkeypatch.setattr(A, 'hc_query', lambda q, v=None: {'books': [REAL]} if 'id:{_eq' in q else None); d, st = _ask(); assert k.state()['due']


def test_f2970_a_stub_with_one_rating_does_not_replace_twenty_thousand(k, monkeypatch):
    _state(k); stub = {**REAL, 'id': 7, 'slug': 'stub', 'ratings_count': 1}
    def q(q, v=None):
        if 'search(' in q: return {'search': {'results': {'hits': [{'document': dict(stub, id='7', author_names=[AU])}]}}}
        return {'books': [REAL if (v or {}).get('id') == 2 else stub]} if 'books(' in q else {'editions': []}
    monkeypatch.setattr(A, 'hc_query', q); d, st = _ask(); assert d['id'] == 2


def test_f2970_a_discarded_book_does_not_replace_the_kept_one(k, monkeypatch):
    K.NOW['L_b'] = 2; monkeypatch.setattr(A, 'hc_rejected', lambda key, url: 'stub' in str(url)); kept = {'id': 2, 'title': 'The Iron Tide', 'source': 'cache', 'count': 9, 'authors': [AU]}
    assert K.second(A, 'L_b', kept, lambda: {**kept, 'id': 7, 'source': 'search', 'url': 'https://hardcover.app/books/stub', 'count': 50}) is kept


def test_f2970_locked_books_hold_no_place(k):
    k((2, 'Quite Another Thing', [])); items = [_it(f'i{n}', f'The Iron Tide Number {chr(65 + n)}', at=n) for n in range(26)]; A.HC_CACHE.update({f'L_i{n}': {'id': 2} for n in range(26)})
    for it in items[6:]: it['media']['tags'] = ['lock_all']
    for run in range(3): K.NOW.clear(); K.plan(A, 'L', items)
    assert any(f'L_i{n}' in K.NOW for n in range(6))


def test_f2970_a_cut_file_is_not_read_every_night(w, monkeypatch):
    w.go(); s = w.json(C.FILE); s['books']['L_new'].pop('bj', None); s['books']['L_new'].pop('dg', None); A.rw_json(str(w.tmp / C.FILE), s); w.its['new']['media']['metadata']['title'] = 'Star Wars: The Glass Harbour'
    c = C.Check(A, E, [('L', w.its['new'])], [], False); assert c.due('L_new') == 'several'; r = C.read; n = []
    monkeypatch.setattr(C, 'read', lambda f, *a: (n.append(1), {**r(f, *a), 'cut': True})[1])
    for _ in range(4):
        if c.due('L_new') == 'several': c.look('L_new')
    assert len(n) == 1


def test_f2970_a_file_that_cannot_be_read(w, monkeypatch):
    w.go(); s = w.json(C.FILE); s['books']['L_new'].pop('bj', None); s['books']['L_new'].pop('dg', None); A.rw_json(str(w.tmp / C.FILE), s); w.its['new']['media']['metadata']['title'] = 'Star Wars: The Glass Harbour'
    c = C.Check(A, E, [('L', w.its['new'])], [], False); n = []
    def bad(*a): n.append(1); raise OSError('no')
    monkeypatch.setattr(C, 'fetch', bad)
    for _ in range(6):
        if c.due('L_new') == 'several': c.look('L_new')
        if 'mw' in c.books['L_new']: c.books['L_new']['mw'] -= 90000
    assert len(n) == 3 and c.books['L_new']['v'] == 'right'


def test_f2970_given_up_after_three_runs(k):
    k((2, 'Quite Another Thing', [])); A.HC_CACHE['L_a'] = {'id': 2}; r = []
    for _ in range(5): K.NOW.clear(); K.plan(A, 'L', [_it('a', 'The Iron Tide')]); r.append(len(K.NOW))
    assert r == [1, 1, 1, 0, 0]


def test_f2970_the_file_is_in_the_image():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); assert all(' kept_matches.py ' in open(os.path.join(root, f)).read() for f in ('Dockerfile', '.github/workflows/docker.yml'))


OLD, NEW = _e(2, 'The Iron Tide Special Edition'), _e(7, 'The Iron Tide')
BLK = lambda s: f'─── Ratings & Infos ───<br>Hardcover (9):<br><a href="https://hardcover.app/books/{s}" target="_blank">x</a> 4.0 / 5 - Rating<br>───────────────<br>'


def _replaced(env, monkeypatch):
    """second() has replaced record 2 by 7 (same work), then the run for the pairs of one folder. Both say 1999 and 'A Novel of the Sea'."""
    a = _it849('a', 'The Iron Tide', [], 'English', '/media/books/audiobooks/A B/The Iron Tide', publishedYear='1999', subtitle='A Novel of the Sea', description=BLK('the-iron-tide')); b = _it849('b', 'The Iron Tide', [], 'English', '/media/books/ebooks/A B/The Iron Tide', publishedYear='1999', description=BLK(OLD['slug']))
    j = [{'key': 'L_a', 'field': f, 'old': None, 'new': v, 'source': s, 'ts': '2026-11-20T10:00:00+00:00'} for f, v, s in (('publishedYear', '1999', 'book_year'), ('subtitle', 'A Novel of the Sea', 'hardcover_subtitle'), ('description', BLK(OLD['slug']), 'ratings'))]
    A.HC_CTX.clear(); monkeypatch.setattr(K, 'NOW', {'L_a': 2}); monkeypatch.setitem(A.SOURCE_STATE, 'L_a', {}); A.HC_CACHE['L_a'] = dict(OLD); A.LOOKUP_HITS['hardcover'] = 1
    new = K.second(A, 'L_a', {**KEPT, 'title': OLD['t'], 'authors': ['A B']}, lambda: {**KEPT, 'id': 7, 'title': 'The Iron Tide', 'source': 'search', 'count': 50, 'authors': ['A B']}); assert new['id'] == 7
    return a, b, env.run([a], [b], hc={'L_a': {**NEW, 'y': 1999, 'su': 'A Novel of the Sea'}, 'E_b': dict(OLD)}, journal=j)


def test_f2970_a_value_the_new_record_confirms_stays(env, monkeypatch): a, b, _ = _replaced(env, monkeypatch); m = a['media']['metadata']; assert m['publishedYear'] == '1999' and m['subtitle'] == 'A Novel of the Sea' and not A.HC_WRONG849


def test_f2970_the_e_book_keeps_its_own_match(env, monkeypatch): a, b, gone = _replaced(env, monkeypatch); assert not gone and OLD['slug'] in b['media']['metadata']['description']
