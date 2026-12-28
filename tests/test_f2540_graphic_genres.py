"""F2540-F2542: a series name without the shop's explanation, 'Classics' only for old books. All books are made up."""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_ratings as A, abs_series as S, ebook_meta as E, graphic_audio as G


def test_aside():
    assert G.aside('The Tarn Trilogy (Grey Ops Prequel)') == 'The Tarn Trilogy' and G.aside('Harry Potter (Full-Cast Editions)') == 'Harry Potter (Full-Cast Editions)' and G.aside('(Prequel)') == '(Prequel)'
    assert G.series_of({'kind': 'ga', 'label': {'series': 'The Tarn Trilogy (Grey Ops Prequel)', 'no': '1'}}) == ('The Tarn Trilogy', '1', 'publisher')


def _want(year, sure, kind='ga', genres=('Classics', 'Fantasy')):
    b = {'title': 'Tarn', 'authors': ['A B'], 'readers': [], 'genres': [], 'series': [], 'folder': 'Tarn', 'path': 'A B/Tarn', 'text': '', 'sub': '', 'album': ''}
    w = {'title': 'Tarn', 'authors': ['A B'], 'series': [], 'genres': list(genres), 'year': year, 'sub': '', 'cast': [], 'publisher': ''}
    return G.want(A, S, b, {'kind': kind, 'pages': [], 'aud': [{'asin': 'B1', 'title': 'Tarn', 'publisher_name': 'X', 'narrators': [], 'authors': [], 'language': 'english', 'publisher_summary': '', 'series': []}] if kind != 'ga' else [], 'part': None, 'of': 1, 'label': {}}, w, {'book': {'y': year, 'sure': sure}}, {'pages': {}, 'audible': {}, 'books': {}, 'people': {}})[0].get('genres')


def test_classics_only_for_old_books():
    assert _want('2013', False) == ['Fantasy'] and _want('1908', True) == ['Fantasy', 'Classics'] and _want('1988', True) == ['Fantasy', 'Classics'] and _want('', False) == ['Fantasy', 'Classics']
    assert _want('2013', True, genres=['Classics']) == ['Classics']
    assert _want('2013', False, kind='other') == ['Fantasy', 'Classics'] and _want('2013', True, kind='other') == ['Fantasy']   # another house: a new translation's (C) says nothing


def test_lent_classics(monkeypatch):
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'HC_CACHE', {'k': {'y': 1990}}); f = E.lent_classics2542; g = ['Classics', 'Fantasy']
    assert f('x', {'publishedYear': '2015'}, g) and not f('x', {'publishedYear': '1985'}, g) and not f('k', {'publishedYear': '2018'}, g) and not f('x', {'publishedYear': '2015'}, ['Classics']) and not f('x', {'publishedYear': '2015'}, ['Fantasy'])


def _hit(label, no, aud, au='A B'):
    return {'kind': 'ga', 'label': {'series': label, 'no': no, 'title': 'T'}, 'pages': [{'series': label, 'title': 'T', 'authors': [au]}], 'aud': [{'series': [{'title': n, 'sequence': q} for n, q in aud], 'authors': [{'name': au}]}]}


def test_one_row_with_two_names():
    one, half = _hit('Nekrotown', '1', [('Max Rott', '1, Dramatized Adaptation')]), _hit('Nekrotown', None, [('Max Rott', '2.5, Dramatized Adaptation')]); st = lambda *h: G.aliases({'books': {str(i): {'hit': x} for i, x in enumerate(h)}})
    try:
        st(half); assert G.series_of(half)[:2] == ('Max Rott', '2.5')   # nothing links the two names yet
        st(one, half); assert G.series_of(half) == ('Nekrotown', '2.5', 'publisher + Audible') and G.series_of(one) == ('Nekrotown', '1', 'publisher')
        st(one, half, _hit('Other Row', '4', [('Max Rott', '4')])); assert G.series_of(half)[0] == 'Max Rott'
        st(_hit('Nekrotown', '1', [('Max Rott', '4')]), half); assert G.series_of(half)[0] == 'Max Rott'   # numbered apart: a wider row
        st(_hit('Nekrotown', '1', [('Max Rott', '1')], 'C D'), half); assert G.series_of(half)[0] == 'Max Rott'   # another author
    finally: G._ALIAS.clear()


def test_a_number_as_a_word():
    assert G.series_of(_hit('Long Road', None, [('Long Road', 'Volume 2')]))[:2] == ('Long Road', '2') and G.series_of(_hit('Long Road', None, [('Long Road', '1-3')]))[1] == '' and G.series_of(_hit('Long Road', None, [('Long Road', '')]))[1] == ''


def _series(label, aud, own=(), path='A B/T'):
    b = {'title': 'T', 'authors': ['A B'], 'readers': [], 'genres': [], 'series': list(own), 'folder': path.split('/')[-1], 'path': path, 'text': '', 'sub': '', 'album': ''}
    h = _hit(label, None, aud); h['aud'][0].update(asin='B1', title='T', publisher_name='GraphicAudio', narrators=[], language='english', publisher_summary='', host='api.audible.com'); h['pages'][0].update(cast=[], genre='', text='', isbn=''); h.update(part=None, of=1)
    return G.want(A, S, b, h, None, {}, {'pages': {}, 'audible': {}, 'books': {}, 'people': {}, 'wiki': {}})[0].get('series')


def test_a_series_without_a_number():
    assert _series('Hex Holmes', [('Hex Holmes [Dramatized]', '')]) == [{'name': 'Hex Holmes', 'sequence': None}]
    assert not _series('Hex Holmes', []) and not _series('Hex Holmes', [('Something Else', '')]) and not _series('Hex Holmes', [('Hex Holmes', '')], own=[('Hex Holmes', '2')])   # one source is not enough; a number that stands there stays


def test_what_stands_there_already_is_looked_at_once():
    e = lambda label='Row', aud=(('Row', ''),), y='2013', **w: {'kind': 'ga', 'w': {'title': 't', **w}, 'hit': _hit(label, None, aud), 'years': {'book': {'y': y, 'sure': False}}}; f = G.old_values
    assert f(e(genres='classics, fantasy', series='row')) and not f(e(genres='classics, fantasy', series='row', y='1988')) and not f(e(genres='fantasy', series='row'))
    assert f(e(series='the tarn trilogy (grey ops prequel) #1')) and not f(e(series='harry potter (full-cast editions) #1')) and f(e()) and not f(e(aud=()))
    assert not f({**e(), 'vals': G.VALUES2545}) and not f({}) and not f({**e(), 'kind': 'other'})
