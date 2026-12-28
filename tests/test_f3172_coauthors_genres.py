"""F3172 - F3175: another work of one of the authors, a thin ordinary edition, the main genre first, the author's own press. Made-up books."""
import os, sys, tempfile
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
import abs_ratings as A, abs_series as S, graphic_audio as G, main_fields as MF, year_source as YS


def w(q, y, na=None, l=True, **k): return {'q': q, 'l': l, 'y': [y], 's': [], 'dy': 0, 'lb': ['the lamp road'], **({} if na is None else {'na': na}), **k}
def e(*ws, who='quill tarn'): return {'sig': 'the lamp road | ' + who, 'wd': list(ws)}


@pytest.mark.parametrize('x, year', [
    (e(w('Q1', 1985, 1), w('Q2', 2005, 3)), 2005), (e(w('Q1', 1985), w('Q2', 2005)), 1985),        # not counted yet: as before
    (e(w('Q1', 1985, 1), w('Q2', 2005, 1)), 1985), (e(w('Q1', 1985, 2), w('Q2', 2005, 3)), 1985),
    (e(w('Q1', 1985, 1)), 1985),                                                                  # alone it stays
    (e(w('Q1', 1985, 1), w('Q2', 2005, 3), who='quill'), 1985),                                   # one author
    (e(w('Q1', 1985, 1), w('Q2', 2005, 3, l=False)), 1985)])
def test_the_work_without_the_coauthors(x, year): assert YS.wd_year(YS.own_work3172(x)['wd'])[0] == year


def test_the_authors_are_counted_later(monkeypatch):
    c = lambda *ids: {'claims': {'P50': [{'mainsnak': {'datavalue': {'value': {'id': i}}}} for i in ids]}}
    monkeypatch.setattr(YS, '_get', lambda *a, **k: {'entities': {'Q1': c('Q7'), 'Q2': c('Q7', 'Q8', 'Q9')}}); monkeypatch.setattr(YS, 'ENABLED', True); monkeypatch.setattr(YS, 'SIMULATED', False)
    x, one = e(w('Q1', 1985), w('Q2', 2005)), e(w('Q3', 1990)); monkeypatch.setattr(YS, 'CACHE', {'a': x, 'b': one})
    assert YS.wd_backfill809() == 2 and [z['na'] for z in x['wd']] == [1, 3] and 'na' not in one['wd'][0] and x['wd'][0]['lb'] == ['the lamp road'] and YS.wd_backfill809() == 0


@pytest.mark.parametrize('g, want', [
    (['Space Opera', 'Science Fiction', 'Adventure'], ['Science Fiction', 'Space Opera', 'Adventure']),
    (['Adventure', 'Epic Fantasy', 'Fantasy', 'High Fantasy'], ['Fantasy', 'Adventure', 'Epic Fantasy', 'High Fantasy']),
    (['Fantasy', 'Epic Fantasy'], None), (['Space Opera'], None), (['Horror', 'Space Opera', 'Fantasy'], None), ([], None), (None, None)])
def test_the_main_genre_first(g, want): assert S.main_first3174(g) == (want or g) and (not g or S.places_last1245(g) == (want or g))


@pytest.mark.parametrize('work, own, want', [
    (['Fantasy'], ['Romance', 'Fantasy', 'Paranormal'], ['Fantasy', 'Romance', 'Paranormal']), (['Fantasy'], ['Romance', 'Young Adult'], ['Fantasy']),
    (['Fantasy', 'Romance'], ['Romance', 'Fantasy', 'Paranormal'], ['Fantasy', 'Romance']), (['Fantasy'], ['Fantasy'], ['Fantasy']), ([], ['Fantasy'], [])])
def test_a_thin_edition(monkeypatch, work, own, want):
    monkeypatch.setattr(G, 'ladders', lambda *a: []); monkeypatch.setattr(S, 'rebuild_genres', lambda *a: own); assert G.thin3173(A, S, work, [{}]) == want


@pytest.mark.parametrize('p, a, want', [
    ('Ann Quill', ['Ann Osiris Quill'], 'Ann Osiris Quill'), ('Ann O. Quill', ['Ann Quill'], 'Ann Quill'), ('Ann Quill', ['Ann Quill'], ''), ('Ann Quill', ['Bo Quill'], ''),
    ('Quill', ['Ann Quill'], ''), ('Ann Quill Books', ['Ann Quill'], ''), ('Ann May Quill', ['Ann Osiris Quill'], '')])
def test_the_authors_own_press(p, a, want): assert MF.own_press3175(p, a) == want


def test_audible_does_not_write_it_back(): assert MF.audible_publisher1585(A, 'k', 'Ann Osiris Quill', 'Ann Quill', ['Ann Osiris Quill']) == ''


def test_the_cache_keeps_both(monkeypatch): x = e(w('Q1', 1985, 1), w('Q2', 2005, 3)); monkeypatch.setattr(YS, 'CACHE', {'a': x}); assert [z['q'] for z in YS.cached('a')['wd']] == ['Q2'] and len(YS.CACHE['a']['wd']) == 2 and YS.cached('b') == {}


@pytest.mark.parametrize('ws, cur, want', [((w('Q1', 1985, 1), w('Q2', 2005, 3)), '1985', 2005), ((w('Q1', 1985, 1), w('Q2', 2005, 3)), '2006', None), ((w('Q1', 1985, 1), w('Q2', 2005, 3)), '2005', None),
    ((w('Q1', 1985), w('Q2', 2005)), '1985', None), ((w('Q1', 1985, 1), w('Q2', 1985, 3), w('Q3', 2005, 3)), '1985', None)])
def test_a_year_taken_over_earlier(monkeypatch, ws, cur, want): monkeypatch.setattr(YS, 'CACHE', {'a': e(*ws)}); assert YS.moved3172('a', cur) == want and YS.moved3172('b', cur) is None


def test_the_second_pass_changes_nothing():
    f = lambda g: S.places_last1245(S.GO.tidy(S.main_first3174(g), (), None, 6)); one = f(['Epic Fantasy', 'Science Fiction', 'Fantasy', 'Space Opera']); assert f(one) == one


def test_a_row_puts_no_sub_genre_in_front():
    st = {'books': {f'g_{i}': {'kind': 'other', 'own_g': x, 'hit': {'kind': 'other', 'pages': [], 'aud': [{'authors': [{'name': 'Ann Quill'}], 'series': [{'title': 'Tarn Hill', 'sequence': str(i)}]}]}} for i, x in enumerate((['Epic Fantasy', 'Adventure'], ['Fantasy', 'Epic Fantasy'], ['Fantasy', 'Epic Fantasy']), 1)}}
    assert G.level2832(st) == {}


@pytest.mark.parametrize('ey, want', [([1985] * 6, None), ([1985] * 6 + [2005] * 2, None), ([2005] * 6, 2005), ([1985, 2005], 2005), ([], 2005)])
def test_the_stored_year_goes_unless_hardcover_has_it(monkeypatch, ey, want): monkeypatch.setattr(YS, 'CACHE', {'a': e(w('Q1', 1985, 1), w('Q2', 2005, 2))}); assert YS.moved3172('a', '1985', {'ey': ey}) == want
