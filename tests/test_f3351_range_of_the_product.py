"""F3351: the range Audible names for exactly this dramatized product ('Just Add Water, Money Back Guarantee and Optical Delusion', 'Mail Order Massacres' #1-3) takes the place of the file's first number."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import graphic_audio as G, abs_ratings as A, abs_series as S


def _hit(aud=(('Mail Order Massacres', '1-3'),), n=1, **kw):
    p = {'asin': 'B1', 'title': 'Three Tales [Dramatized Adaptation]', 'publisher_name': 'GraphicAudio', 'narrators': [], 'language': 'english', 'publisher_summary': '', 'host': 'api.audible.com', 'authors': [{'name': 'A B'}],
         'series': [{'title': s, 'sequence': q} for s, q in aud]}
    return {'kind': 'ga', 'part': None, 'of': 1, 'pages': [], 'aud': [p] * n, 'why': 'its ASIN', 'label': {'series': None, 'no': None, 'title': 'Three Tales', 'part': None, 'of': None, 'pages': {}}, **kw}


def _series(own, h=None, path='A B/Mail Order Massacres/01-03 - Three Tales'):
    b = {'title': 'Three Tales', 'authors': ['A B'], 'readers': [], 'genres': [], 'series': list(own), 'folder': path.split('/')[-1], 'path': path, 'text': '', 'sub': '', 'album': ''}
    return G.want(A, S, b, h or _hit(), None, {}, {'pages': {}, 'audible': {}, 'books': {}, 'people': {}, 'wiki': {}})[0].get('series')


M = 'Mail Order Massacres'; R = {'name': M, 'sequence': '1-3'}


def test_the_range_replaces_the_first_number():
    assert _series([(M, '1')]) == [R] and _series([(M, '')]) == [R] and _series([(M, '1'), ('Other', '7')]) == [R, {'name': 'Other', 'sequence': '7'}]
    assert _series([(M, '1')], _hit([(M + ' [Dramatized]', '1 – 3')])) == [R]
    assert _series([(M, '1')], path='A B/Three Tales') == [R]   # its row alone is enough


def test_what_is_left_alone():
    for own, h in (([(M, '2')], None), ([(M, '1')], _hit([(M, '1')])), ([(M, '1')], _hit(n=2)), ([(M, '1')], _hit(part=1, of=2)), ([(M, '1')], _hit([(M, '1-3'), ('Other', '4-6')])), ([(M, '1')], _hit([(M, '3-1')])), ([(M, '1')], _hit([(M, '1-3, 8')]))):
        assert {'name': M, 'sequence': '1-3'} not in (_series(own, h) or []), (own, h)
    assert not G.range3351({**_hit(), 'kind': 'other'}) and not _series([('Another Row', '1')], path='A B/Three Tales')


def test_an_older_answer_is_looked_at_once():
    e = lambda **k: {'kind': 'ga', 'vals': 3, 'w': {'title': 't', 'genres': 'classics', 'series': ''}, 'years': {'book': {'y': '2013'}}, 'hit': _hit(**k)}
    assert G.old_values(e()) and not G.old_values({**e(), 'vals': G.VALUES2545}) and not G.old_values(e(aud=[(M, '1')]))


@__import__('pytest').mark.parametrize('own, row, want', [('mail order massacres #1-3', M, [R]), ('mail order massacres #4', M, None), ('another row #7', 'Another Row', None)])
def test_the_name_of_the_row_keeps_the_range(monkeypatch, own, row, want):  # rows_follow would write the row without a number
    seen = {}; monkeypatch.setattr(G, 'row_name', lambda *a: row); monkeypatch.setattr(A, 'listing_value', lambda f, x: seen.setdefault('s', x)); monkeypatch.setattr(G, 'aliases', lambda st: None)
    class E:
        full = staticmethod(lambda i: {})
    G.rows_follow(A, E, S, {'books': {'l_1': {'kind': 'ga', 'w': {'series': own}, 'hit': _hit(), 'size': [1, 1, 'A B/T']}}}, ['l'])
    assert seen.get('s') == want


def test_audiobooks_are_untouched():  # decided 2026-12-29: volume 3 of 'Osten Ard' (3-4 counts the halves of the paperback), volume 1 of the omnibus edition
    from test_f2660_final_check import ask, src
    t, m = 'To Green Angel Tower', 'Memory, Sorrow & Thorn'
    assert ask(t, [('Osten Ard', '3'), (m, '3')], [src('audible', t, [(m, '3-4')])], folder={'t': t, 'no': '03', 'ser': m})[0] == {}
    e = 'Elric of Melniboné'; assert ask(e, [('The Elric Saga', '1')], [src('audible', e, [('Elric Saga', '1-3, 8')])], folder={'t': e, 'no': '01', 'ser': 'Elric Saga'})[0] == {}
    assert not G.range3351({**_hit([(m, '3-4')]), 'kind': 'other'}) and not G.range3351(_hit([('Elric Saga', '1-3, 8')]))
