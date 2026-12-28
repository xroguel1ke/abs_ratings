"""F3100 - F3103: the import of a classic as an audio drama on 2026-12-28: a call to the reader as subtitle, Science Fiction against the readers' votes, its theme tag, the searches of the stock before the embedding. Made-up books."""
import os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault('CONFIG_DIR', '/tmp/f3100')
import abs_ratings as A, abs_series as S, ebook_meta as E, main_fields as MF
from tests.test_f983_genres import lib  # noqa: F401
E.A = A


@pytest.mark.parametrize('sub', ['Rediscover The Magic!', 'Discover the Magic', 'Experience the Adventure Again!', 'Enter a New Adventure', 'Relive the Legend!'])
def test_a_call_is_no_subtitle(sub):
    assert S.marketing_subtitle(sub) and MF.clean_subtitle(sub, 'The Lamp of Tarn', ['Tarn']) == ''
    assert A.hc_subtitle_fill666({'title': 'The Lamp of Tarn', 'subtitle': sub, '_cc_ok': True}, 'The Lamp of Tarn', [], 'English') is None


@pytest.mark.parametrize('sub', ['Discover Your Strengths', 'Uncovering the Harbour Tarn Built', 'Enter Marrow', 'Oh! My Useless Lantern!', 'Making Friends After the Flood!', 'A Monster Evolution LitRPG Adventure!', 'Discover the Magic of Bread', 'The Magic', 'Join the Army'])
def test_these_say_something(sub): assert not S.RE_CALL3100.fullmatch(sub) and MF.clean_subtitle(sub, 'The Lamp of Tarn', ['Tarn']) == sub


def test_votes_against_audible():
    f = S.fantasy3101; v = [['Fantasy', 8], ['Classics', 5], ['Science Fiction', 2]]
    assert f(['Classics', 'Science Fiction'], v) == ['Classics', 'Fantasy'] and f(['Science Fiction', 'Space Opera', 'Adventure'], {'Fantasy': 17, 'Science Fiction': 0}) == ['Fantasy', 'Adventure']
    for g, w in ((['Classics', 'Science Fiction'], [['Fantasy', 8], ['Science Fiction', 3]]), (['Science Fiction'], [['Fantasy', 4]]), (['Science Fiction', 'Fantasy'], v), (['Classics'], v), (['Fantasy'], [['Science Fiction', 9]]), (['Science Fiction'], None), (['Science Fiction'], [['Fantasy', None], ['x']])): assert f(g, w) is None


SF = [['Literature & Fiction', 'Classics'], *(['Science Fiction & Fantasy', 'Science Fiction', x] for x in ('Adventure', 'First Contact'))]


def fill(genres=('Classics', 'Science Fiction'), votes=(('Fantasy', 8), ('Science Fiction', 2)), tags=(), **k):
    out = []; r = {'id': '1', 'lib': 'l', 'title': 'The Lamp of Tarn', 'subtitle': '', 'description': '', 'duration': 20000, 'genres': list(genres), 'tags': set(tags), 'series': [{'name': 'Tarn', 'sequence': '1'}], 'authors': ['A Quill'], 'year': '1900', 'added': 0, 'path': '', 'narrators': ['N']}
    ctx = {'abs_update': lambda i, k, t, up, em, src, tags=None, old_tags=None, **kw: out.append((src, tags if tags is not None else up['genres'])) or True, 'dry_run': False, 'genre_drops': {}, 'genre_series_drops': {}, 'genre_ladders': {'l_1': SF}, 'genre_votes984': {}, 'genre_votes1167': {'l_1': [list(x) for x in votes]}, 'genre_max': 6, **k}
    S.series_genre_fill(ctx, [r]); first = list(out); out.clear(); S.series_genre_fill(ctx, [r]); assert not out; return first, ctx, r, out


def test_the_stock_and_the_mark():
    got, ctx, r, out = fill(); assert len(got) == 1 and got[0][0] == 'genre_series' and [g for g in got[0][1] if g != 'Dramatized'] == ['Classics', 'Fantasy'] and S.no_sf3102(ctx['genre_series_drops'], 'l_1')
    assert 'sciencefiction' in S.series_drops1450(ctx['genre_series_drops'], 'l_1', SF)
    r['media_tags'] = ['First Contact', 'Dragons', 'mine']; r['tags'] = set(); S.manage_tags(ctx, [r]); assert out == [('tag_cleanup', ['Dragons', 'mine'])]
    assert fill(votes=[('Fantasy', 3), ('Science Fiction', 2)])[0] == [] and fill(tags=['lock_genres'])[0] == [] and fill(genre_drops={'l_1': ['fantasy']})[0] == []


def test_the_tag_stays_on_science_fiction():
    _, ctx, r, out = fill(votes=[('Science Fiction', 9)]); r['media_tags'] = ['First Contact']; r['tags'] = set(); S.manage_tags(ctx, [r]); assert out == []


def test_an_ebook_without_an_audiobook(lib, monkeypatch):
    mk, out = lib; monkeypatch.setattr(A, 'HC_CACHE', {}); b = [mk('1', 'Lamp', ['Classics', 'Science Fiction']), mk('2', 'Other', ['Science Fiction'])]; k = {i['id']: f"{l}_{i['id']}" for l, i in b}
    A.HC_CACHE[k['1']] = {'id': 5, 'gva': [['Fantasy', 17]]}; A.HC_CACHE[k['2']] = {'id': 6, 'gva': [['Science Fiction', 7]]}
    E.genre_pass985(b, False, {}); assert [(i, sorted(g)) for i, g, _ in out] == [('1', ['Classics', 'Fantasy'])]; out.clear(); E.genre_pass985(b, False, {}); assert out == []


def test_the_stock_waits_for_an_import(monkeypatch):
    done = []; monkeypatch.setattr(E, 'cover_step742', lambda *a, **k: done.append(1)); monkeypatch.setattr(A, 'embed_waits1330', lambda: True)
    st = {'a': {'cv': [0, 1], 'ch': 300}}; b = [('e', {'id': 'a', 'media': {'coverPath': '/metadata/x.jpg', 'metadata': {'title': 'T'}}})]
    assert E.small_covers2362(b, st, False, {}) == 0 and not done and st == {'a': {'cv': [0, 1], 'ch': 300}} and E.stock_waits3103()
    monkeypatch.setattr(A, 'embed_waits1330', lambda: False); assert not E.stock_waits3103()


def rows(n, ladders, marked=False, extra='Thriller'):
    """a series of n volumes; the readers call the first one Fantasy"""
    out = []; rs = [{'id': str(i), 'lib': 'l', 'title': f'Tarn {i}', 'subtitle': '', 'description': '', 'duration': 20000, 'genres': ['Science Fiction', extra], 'tags': set(), 'series': [{'name': 'Tarn', 'sequence': str(i)}], 'authors': ['A Quill'], 'year': '2020', 'added': 0, 'path': '', 'narrators': ['N']} for i in range(1, n + 1)]
    if marked: rs[0]['genres'] = ['Fantasy', extra]
    ctx = {'abs_update': lambda i, k, t, up, em, src, **kw: out.append(i) or True, 'dry_run': False, 'genre_drops': {}, 'genre_series_drops': {S.HCFIX_PREFIX + 'l_1': sorted(S.NO_SF3101)} if marked else {}, 'genre_ladders': {f'l_{i}': ladders if i > 1 else SF3 for i in range(1, n + 1)}, 'genre_votes984': {},
           'genre_votes1167': {'l_1': [['Fantasy', 8], ['Science Fiction', 2]], **{f'l_{i}': [['Science Fiction', 9]] for i in range(2, n + 1)}}, 'genre_max': 6}
    S.series_genre_fill(ctx, rs); S.series_genre_fill(ctx, rs); out.clear(); S.series_genre_fill(ctx, rs); assert not out; return [g for g in rs[0]['genres'] if g in ('Fantasy', 'Science Fiction')]


SF3 = [['Science Fiction & Fantasy', 'Science Fiction', 'Adventure'], ['Mystery, Thriller & Suspense', 'Thriller & Suspense']]; FA3 = [['Science Fiction & Fantasy', 'Fantasy', 'Epic'], ['Mystery, Thriller & Suspense', 'Thriller & Suspense']]


@pytest.mark.parametrize('n', [2, 3, 5])
def test_never_neither_of_the_two(n):
    assert rows(n, SF3) == ['Science Fiction'] and rows(n, SF3, marked=True) == ['Fantasy'] and rows(n, FA3) == ['Fantasy']


def test_the_mark_against_the_readers_own_names():
    d = {S.HCFIX_PREFIX + 'k': sorted(S.NO_SF3101)}
    assert S.no_sf3102(d, 'k', ['Fantasy']) and not S.no_sf3102(d, 'k', ['Fantasy', 'Science Fiction']) and not S.no_sf3102(d, 'other', ['Fantasy']) and not S.no_sf3102({S.HCFIX_PREFIX + 'k': ['horror']}, 'k')
    assert 'spaceopera' in S.hcfix3101(d, 'k') and S.hcfix3101(None, 'k') == set()
    src = open(A.__file__, encoding='utf-8').read(); assert src.count('SF_THEMES3102]') == 2 and "| __import__('abs_series').hcfix3101(GENRE_SERIES_DROPS, key)" in src  # both ways into the tags, the one into the genres
