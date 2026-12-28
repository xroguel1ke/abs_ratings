"""F3050: a book cover on an audiobook is squared at once, without the day's share of searches; F3051: the genres of a drama of another house beside its ordinary edition."""
import json, os, sys, time
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
pytest.importorskip('PIL')
import abs_ratings as A, ebook_meta as E, graphic_audio as G
from test_f896_side_bars import LIB, art, aud, jpg, world  # noqa: F401
from test_f2710_dramas_of_other_houses import want

sq = lambda d: E.squared3020(d)
NAMES = ['Berlin', 'Crete', 'Kursk', 'Stalingrad', 'Verdun']


def shelf(W, monkeypatch, searches=0, n=2, **kw):
    """All searched in vain an hour ago, by day; so many repeats are allowed. -> the pictures as they were"""
    monkeypatch.setattr(E, 'REPEAT1047', searches); monkeypatch.setattr(E, 'night1047', lambda: False); st = {}; now = int(time.time())
    for i, t in enumerate(NAMES[:n]): c = jpg(art(600, 900, i + 1)); W['add'](t[0], t, c, **kw); st[t[0]] = {'h': E.md5_1032(c), 'v': 'portrait', 'sig': f'1|/metadata/items/{t[0]}/cover.jpg', 'w': 2, 'tb': E.TB2270, 'cp': 2, 't': now - 3600, 'n': 1, 'sr': E.SOURCES2276, 'ts': now - 3600, 'lm': None}
    json.dump(st, open(W['tmp'] / E.STATE853, 'w')); return dict(W['cov'])


def test_all_at_once_without_a_question(world, monkeypatch):  # noqa: F811
    W = world; old = shelf(W, monkeypatch, n=5); t = W['state']()['B']['t']; r = W['run'](); assert r['squared'] == 5 and not r.get('set') and not W['asked'] and sorted(W['posts']) == sorted(old) and all(W['cov'][i] == sq(old[i]) for i in old)
    s = W['state']()['B']; assert (s['v'], s['n'], s['t'], s['sw'], s['sd']) == ('side bars', 1, t, [600, 900], s['h'])      # the date of the next search is the old one
    for _ in range(2): r = W['run'](); assert not W['posts'] and not W['asked'] and not r.get('squared')
    monkeypatch.setattr(E, 'REPEAT1047', 9); W['age']('B', 8); d = W['shop']('audiobook', 'Berlin', art(1000, 1000, 9)); W['run'](); assert W['cov']['B'] == d and W['posts'] == ['B']


def test_what_is_searched_in_the_same_run_gets_one_cover(world, monkeypatch):  # noqa: F811
    W = world; old = shelf(W, monkeypatch, searches=1); d = [W['shop']('audiobook', t, art(1000, 1000, 8 + i)) for i, t in enumerate(NAMES[:2])]; r = W['run'](); assert r['set'] == 1 and r['squared'] == 1 and sorted(W['posts']) == ['B', 'C']
    assert sorted((W['cov']['B'] == d[0], W['cov']['C'] == d[1])) == [False, True] and {W['cov']['B'], W['cov']['C']} & {sq(old['B']), sq(old['C'])}


def test_so_many_per_run_and_a_test_run_writes_nothing(world, monkeypatch):  # noqa: F811
    W = world; old = shelf(W, monkeypatch, n=3); monkeypatch.setattr(A, 'DRY_RUN', True); r = W['run'](dry=True); assert r['squared'] == 3 and not W['posts'] and W['state']()['B']['v'] == 'portrait'; monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(E, 'SQUARE3050', 2); r = W['run'](); assert r['squared'] == 2 and r['square later'] == 1 and len(W['posts']) == 2; r = W['run'](); assert r['squared'] == 1 and len(W['posts']) == 1 and all(W['cov'][i] == sq(old[i]) for i in old)


@pytest.mark.parametrize('case', ['brake', 'undone', 'lock', 'by hand', 'listed', 'other picture', 'switch', 'on its way'])
def test_what_is_left_alone(world, monkeypatch, case):  # noqa: F811
    W = world; shelf(W, monkeypatch, n=1, tags=['lock_cover'] if case == 'lock' else ())
    if case == 'brake': monkeypatch.setattr(A, 'brake922', lambda *a: True)
    if case == 'undone': monkeypatch.setattr(A, 'cover_undone', lambda k: True)
    if case == 'by hand': monkeypatch.setattr(E, 'by_hand853', lambda *a: True)
    if case == 'listed': json.dump({f'{LIB}_B': {'why': 'x', 'code': 'WRONG'}}, open(W['tmp'] / E.COVER_CHECK763, 'w')); monkeypatch.setattr(E, 'SEARCH853', 0)
    if case == 'other picture': W['cov']['B'] = jpg(art(600, 900, 9))
    if case == 'switch': monkeypatch.setattr(A, 'UPDATE_COVERS', False)
    if case == 'on its way': monkeypatch.setattr(A, 'COVER_RETRY', {f'{LIB}_B': {'n': 1}})
    c = W['cov']['B']; W['run'](); assert W['cov']['B'] == c and not W['posts']


def test_a_backup_and_audibles_token(world, monkeypatch):  # noqa: F811
    W = world; old = shelf(W, monkeypatch, n=1, asin='B0AAAAAAAA'); A.COVER_STATE['B'] = 'B0AAAAAAAA'; s = W['state'](); s['B']['a'] = 'B0AAAAAAAA'; json.dump(s, open(W['tmp'] / E.STATE853, 'w'))
    assert W['run']()['squared'] == 1 and A.COVER_STATE['B'] == A.cover_token('B0AAAAAAAA'); j = [json.loads(x) for x in open(W['tmp'] / 'changes.jsonl')][-1]; assert open(j['old'], 'rb').read() == old['B'] and j['source'] == E.COVER_SOURCE853
    for _ in range(2): W['run'](); assert not W['posts'] and W['cov']['B'] == sq(old['B'])


def test_the_front_is_compared_with_the_book_cover_inside_our_square(monkeypatch):
    im = art(400, 600, 4); cur = jpg(im); big = jpg(im.resize((1000, 1500))); monkeypatch.setattr(E, '_square_cover896', lambda b, *a: b.update(held={'front': big}) or (None, True)); mine = sq(cur); s = {'sd': E.md5_1032(mine), 'sw': [400, 600]}
    assert E.square_cover896({}, cur)[0] == big and E.square_cover896({}, mine)[0] is None and E.square_cover896({}, mine, core=E.core3020(mine, s))[0] == big
    other = jpg(art(1000, 1500, 9)); monkeypatch.setattr(E, '_square_cover896', lambda b, *a: b.update(held={'front': other}) or (None, True)); w = jpg(art(700, 1000, 4)); m = sq(w); assert E.square_cover896({}, m, core=E.core3020(m, {'sd': E.md5_1032(m), 'sw': [700, 1000]}))[0] is None


# ---------------------------------------------------------------- F3051
def test_genres_beside_the_ordinary_edition():
    w = lambda *g: {'title': 'Zero Hill', 'authors': ['A B'], 'series': [], 'genres': list(g), 'year': '', 'sub': '', 'cast': [], 'publisher': ''}; f = lambda own, *g: want({'genres': own}, w=w(*g))['genres']
    book = ('Fantasy', 'Short Stories', 'Epic Fantasy'); assert f(['Action & Adventure', 'Short Stories'], *book) == list(book) == f(list(book), *book)         # no main genre in common; the same in the next run
    assert f(['Classics'], 'Classics', 'Fantasy', 'Animal Fiction') == ['Fantasy', 'Classics', 'Animal Fiction']                                                # only a part of the book's
    for own, g in ((['Fantasy', 'Dark Fantasy'], ('Fantasy', 'Epic Fantasy')), (['Epic Fantasy', 'Fantasy'], ('Fantasy', 'Epic Fantasy')), (['Horror'], ('Short Stories',)), (['Horror'], ())): assert set(f(own, *g)) == set(own)   # its own stay


def test_genres_you_chose_stay():
    b = {'title': 'T', 'path': 'x', 'folder': 'T', 'album': '', 'tags': {'tagGenre': 'Adventure'}, 'authors': []}; c = lambda has, last: G.changes(A, b, {'genres': has}, set(), {'genres': ['Fantasy', 'Epic Fantasy']}, last, {})
    assert 'genres' not in c(['Mystery'], {'genres': 'adventure'}) and c(['Adventure'], {'genres': 'adventure'})['genres'] == ['Fantasy', 'Epic Fantasy']
