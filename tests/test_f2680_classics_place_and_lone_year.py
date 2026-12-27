"""F2680: 'Classics' of a modern book takes no place in the genre list; F2681: Open Library's year alone, of another book with the same short title."""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import pytest
import abs_ratings as A
import abs_series as S
import year_source as Y

LADS = [["Literature & Fiction", "Classics"], ["Literature & Fiction", "Genre Fiction", "Literary Fiction"], ["Literature & Fiction", "Genre Fiction", "War & Military"], ["Literature & Fiction", "Historical Fiction", "Ancient"], ["Science Fiction & Fantasy", "Fantasy", "Fairy Tales"]]
FIVE = ['Literary Fiction', 'Historical Fiction', 'Fantasy', 'Ancient', 'Fairy Tales']
VOTES = [["Fantasy", 13], ["Mythology", 7], ["Historical Fiction", 7], ["Literary Fiction", 5], ["Classics", 5], ["greek mythology", 3], ["Adventure", 2]]


def fill(genres, year='2018', hc_year=2018, tags=(), lads=LADS):
    out = []; r = {'id': 'c', 'lib': 'L', 'title': 'Circe', 'genres': list(genres), 'tags': set(tags), 'series': [], 'year': year}
    ctx = {'abs_update': lambda *a, **k: out.append(a[3]['genres']) or True, 'dry_run': False, 'genre_max': 6, 'genre_ladders': {'L_c': lads}, 'genre_drops': {}, 'genre_series_drops': {}, 'classics_years646': {'L_c': ('2018-04-10', hc_year)}}
    S.series_genre_fill(ctx, [r]); return r['genres'], out, ctx['genre_series_drops']


def test_circe_both_steps_agree():
    add = A.hc_fill_genres(FIVE, VOTES, 6, 'English', None, LADS); assert add == ['Mythology']   # the book step
    g, out, drops = fill(FIVE + add); assert g == FIVE + ['Mythology'] and out == [] and 'classics' in drops['L_c']   # the series step
    assert fill(FIVE)[1] == [] and fill(FIVE + ['Classics'])[0] == FIVE


def test_classics_where_it_belongs():
    assert 'Classics' in fill(FIVE, '1925', 1925)[0]   # an old book
    assert fill(['Classics'], lads=[["Literature & Fiction", "Classics"]])[0]   # never without a genre
    assert fill(FIVE + ['Classics'], tags=['lock_genres'])[1] == []


@pytest.mark.parametrize('title,sub,genres,ol,doubt', [
    ('Stephen Hawking', 'His Life and Work', ['Biographies & Memoirs'], 'Stephen Hawking', True), ('Stephen Hawking: His Life and Work', '', ['Biografien & Erinnerungen'], 'Stephen Hawking', True),
    ('The White Wolf', 'The Dreamthief’s Daughter, The Skrayling Tree', ['Fantasy'], "The White Wolf's Son", True), ("The White Wolf's Son", '', ['Fantasy'], "The White Wolf's Son", False),
    ('Stephen Hawking', '', ['Biographies & Memoirs'], 'Stephen Hawking', False), ('Path of Destruction', '', ['Fantasy'], 'Path of Destruction : Star Wars Legends', False), ('Chaos', 'Making a New Science', ['Science'], 'Chaos', False),
    ('Free Will Explained', 'How Science and Philosophy Converge', ['Philosophy'], 'Free Will Explained', False), ('Stephen Hawking', 'His Life and Work', ['Biographies & Memoirs'], 'Stephen Hawking: His Life and Work', False)])
def test_doubt(title, sub, genres, ol, doubt): assert bool(Y.ol_doubt2681(title, sub, genres, {'y': 1991, 't': ol})) is doubt


@pytest.mark.parametrize('sub,hc_year,weak,decided,new', [('His Life and Work', 2019, '0 ratings', False, None), ('His Life and Work', None, '0 ratings', False, None), ('', 2019, '0 ratings', True, '1991'), ('His Life and Work', 1991, '0 ratings', True, '1991')])
def test_year_step(monkeypatch, sub, hc_year, weak, decided, new):
    """The last one: Hardcover says the same year, then Open Library is not alone."""
    monkeypatch.setattr(Y, 'ENABLED', True); monkeypatch.setattr(Y, 'lookup', lambda *a, **k: ({'wd': [], 'ol': {'y': 1991, 't': 'Stephen Hawking'}}, None)); monkeypatch.setattr(A, 'user_year666', lambda *a, **k: False); w = []
    m = {'title': 'Stephen Hawking', 'subtitle': sub, 'publishedYear': '2012', 'genres': ['Biographies & Memoirs', 'Physics']}
    got = A.year690('i', 'L_f2681', 'Stephen Hawking', m, [], ['Stephen Hawking'], ['Kitty Ferguson'], 2012, hc_year, True, update=lambda *a, **k: w.append(a[3]['publishedYear']) or True, hc_weak=weak)
    assert bool(got) is decided and w == ([new] if new else []) and ('L_f2681' in A.UNCLEAR840) is not decided; A.UNCLEAR840.discard('L_f2681')


SUB = 'The Dreamthief’s Daughter, The Skrayling Tree, and The White Wolf’s Son'
OL = {'y': 2005, 't': "The White Wolf's Son"}


@pytest.mark.parametrize('src,old,hc,ol,want', [('year_ol697', '2022', 2022, OL, '2022'), ('year_ol697', '2022', None, OL, None), ('year_ol697', '2021', 2022, OL, None), ('year_wikidata', '2022', 2022, OL, None), ('manual', '2022', 2022, OL, None),
                                                ('year_ol697', '2022', 2022, {'y': 2005, 't': 'The White Wolf'}, None), ('year_ol697', None, 2022, OL, None), ('year_ol697', '2022', 2022, {'y': 2004, 't': "The White Wolf's Son"}, None)])
def test_f2682_the_refused_year_goes_back(monkeypatch, src, old, hc, ol, want):
    """902e27b0: 2022 -> 2005 on 2026-12-17 by Open Library alone. Both ways to the year: the book's own step and the pass over the library, and once is enough."""
    k = 'L_f2682'; j = {'source': src, 'old': old, 'new': '2005'}; monkeypatch.setattr(A, 'journal_last', lambda key, f: j if key == k and f == 'publishedYear' else None); monkeypatch.setattr(A, 'HC_CACHE', {k: {'y': hc, 'ey': [hc] if hc else []}})
    monkeypatch.setattr(Y, 'ENABLED', True); monkeypatch.setattr(Y, 'lookup', lambda *a, **q: ({'wd': [], 'ol': ol}, None)); monkeypatch.setattr(A, 'user_year666', lambda *a, **q: False); monkeypatch.setattr(A, 'hand_only2243', lambda *a, **q: False); w = []
    def up(iid, key, title, u, meta, source): w.append((u['publishedYear'], source)); return True
    m = {'title': 'The White Wolf', 'subtitle': SUB, 'publishedYear': '2005', 'genres': ['Fantasy']}; A.year690('i', k, 'The White Wolf', m, [], ['The White Wolf'], ['Michael Moorcock'], None, hc, True, update=up, hc_weak='2 ratings')
    assert [x for x in w if x[1] == 'year_ol_refused2682'] == ([(want, 'year_ol_refused2682')] if want else [])
    if want: j.update(source='year_ol_refused2682', old='2005', new='2022'); n = len(w); A.year690('i', k, 'The White Wolf', m, [], ['The White Wolf'], ['Michael Moorcock'], None, hc, True, update=up, hc_weak='2 ratings'); assert len(w) == n and m['publishedYear'] == '2022'
    j.update(source=src, old=old, new='2005'); w.clear(); monkeypatch.setattr(Y, 'wd_backfill809', lambda *a: 0); monkeypatch.setattr(Y, 'cached', lambda key: {'wd_ts': 1}); monkeypatch.setattr(Y, 'save', lambda *a: None); monkeypatch.setattr(A, 'DONE690', set()); monkeypatch.setattr(A, 'RESULTS', {})
    monkeypatch.setattr(A, 'LISTING690', {k: {'id': 'i', 'title': 'The White Wolf', 'subtitle': SUB, 'year': '2005', 'tags': [], 'authors': ['Michael Moorcock'], 'added': 0, 'genres': ['Fantasy'], 'language': 'English'}}); A.year_backfill690(up)
    assert [x for x in w if x[1] == 'year_ol_refused2682'] == ([(want, 'year_ol_refused2682')] if want else [])


def test_f2682_no_guard_stops_it(monkeypatch):
    monkeypatch.setattr(A, 'journal_last', lambda *a: {'source': 'year_ol697', 'new': '2005'}); monkeypatch.setattr(A, 'LIBRARY_IDS', ['L']); monkeypatch.setattr(A, 'RESULTS', {'L_x': {'status': 'ok'}}); monkeypatch.setattr(A, 'SOURCE_STATE', {'L_x': {'aud': {'release': '2021-01-01'}}})
    assert not A.year_later1573('L_x', '2005', '2022', 'year_ol_refused2682', {'title': 'The White Wolf'})
