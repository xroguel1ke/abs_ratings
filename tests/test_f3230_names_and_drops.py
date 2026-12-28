"""F3230 - F3232: the sign in a name, a genre you took off, two readers without a comma. Made-up names."""
import itertools, os, sys, types
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_series as S, ebook_content as C, graphic_audio as G
from test_f1000_ebook_content import book


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    monkeypatch.setattr(G, '_WRITE2831', {}); monkeypatch.setattr(G, '_KNOWN3232', {G.name(x): x for x in ('Tom Quill', 'Andy Marsh', 'Tia Rowe Lane', 'Rob Hale')})


def test_one_sign_from_the_first_book_on():
    assert G.one_spelling2831(['Mary O\u2019Dell Reed', 'W. Reed']) == ["Mary O'Dell Reed", 'W. Reed'] and G.one_spelling2831(["Mary O'Dell Reed", 'Mary O\u2019Dell Reed']) == ["Mary O'Dell Reed"]


@pytest.mark.parametrize('x, want', [
    ('Tom Quill andy Marsh', ['Tom Quill', 'Andy Marsh']), ('Tom Quill Rob Hale', ['Tom Quill', 'Rob Hale']), ('Tia Rowe Lane andy Marsh', ['Tia Rowe Lane', 'Andy Marsh']),
    ('Tom Quill Ann Moor', ['Tom Quill Ann Moor']), ('Leya Ben Mora Castel', ['Leya Ben Mora Castel']), ('Tia Rowe Lane', ['Tia Rowe Lane']), ('Full Cast', ['Full Cast'])])
def test_two_readers_without_a_comma(x, want): assert G.apart3232([x]) == want


def test_one_reader_of_audible_stays_one(monkeypatch):
    monkeypatch.setitem(G._KNOWN3232, G.name('Tom Quill Rob Hale'), 'Tom Quill Rob Hale'); assert G.apart3232(['Tom Quill Rob Hale', 'Tom Quill andy Marsh']) == ['Tom Quill Rob Hale', 'Tom Quill', 'Andy Marsh']


@pytest.mark.parametrize('off, lvl, new, want', [
    ((), None, ['Science Fiction', 'Adventure'], ['Science Fiction', 'Adventure']), (('sciencefiction',), None, ['Science Fiction', 'Adventure'], None), (('sciencefiction',), None, ['Science Fiction', 'Thriller'], ['Thriller']),
    (('sciencefiction',), ['Thriller'], None, None), (('adventure', 'sciencefiction'), None, ['Science Fiction', 'Adventure'], None)])
def test_the_row_brings_back_no_genre_you_took_off(monkeypatch, off, lvl, new, want):
    e = {'w': {'genres': ['Adventure']}, 'kind': 'ga', 'own_g': ['Science Fiction', 'Adventure'], **({'lvl': lvl} if lvl else {})}; st, out = {'books': {'L_a': e}}, []
    A = types.SimpleNamespace(OVERRIDES={}, MANUAL_FIELDS={}, DRY_RUN=False, user_dropped=lambda k, f: set(off), listing_value=lambda f, v: sorted(str(x).lower() for x in v or []), abs_update=lambda i, k, t, c, m, s, written=None: out.append(c['genres']) or written.update(c) or True)
    monkeypatch.setattr(G, 'level2832', lambda st: {'L_a': new} if new else {}); monkeypatch.setattr(G, 'facts', lambda it: {'title': 'T'}); monkeypatch.setattr(G, 'mine', lambda *a: False)
    G.genres_follow2832(A, types.SimpleNamespace(full=lambda i: {'media': {'tags': [], 'metadata': {'genres': ['Adventure']}}}), S, st, ['L'])
    assert (out[0] if out else None) == want and e.get('lvl') == new and G.genres_follow2832(A, None, S, st, ['L']) == 0  # asked once only


def test_a_volume_of_a_part_is_our_own_count():
    f = lambda t, sub='', folder='', rec='Part 4 - Avatar of the Quay Volume 4': C.record_volume3212({'opf': rec, 'opf_d': ['Volume 4 of Rise of a Baker.']}, book('z', t, 'Ada Quill', [('Rise of a Baker', '16')]) | {'sub': sub, 'folder': folder})
    assert f('Rise of a Baker: Part 4, Volume 4') is None and f('Rise of a Baker', 'Part 4, Volume 4') is None and f('Rise of a Baker', folder='16 - Rise of a Baker - Part 4, Volume 4') is None and f('Hearth') == 4 and f('Rain, Volume 3', rec='Rise of a Baker, Volume 4') == 4


def test_nobody_twice(): assert G.apart3232(['Rob Hale', 'Tom Quill Rob Hale', 'Andy Marsh']) == ['Rob Hale', 'Tom Quill', 'Andy Marsh'] and G.apart3232(None) == []


def test_a_genre_you_took_off_comes_back_from_no_shelf():
    lads = [[['Science Fiction & Fantasy', 'Fantasy', 'Epic']], [['Science Fiction & Fantasy', 'Science Fiction', 'Space Opera']], []]
    for lad, cur, off in itertools.product(lads, (['Epic Fantasy'], ['Space Opera'], ['Epic Fantasy', 'Adventure'], ['Fantasy', 'Epic Fantasy']), ('fantasy', 'sciencefiction', 'epicfantasy')):
        got = S.rebuild_genres(cur, lad, 6, {off}); assert off not in {S.genre_key(g) for g in got}, (lad, cur, off, got)
        assert S.rebuild_genres(got, lad, 6, {off}) == got
    assert S.rebuild_genres(['Epic Fantasy'], lads[0], 6) == ['Fantasy', 'Epic Fantasy'] and S.rebuild_genres(['Epic Fantasy'], lads[0], 6, {'fantasy'}) == ['Epic Fantasy']
