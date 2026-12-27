"""F2844: the review of F2830 - F2843: a longer name that counts like the library's row keeps its number; 'Companion' is a novel, too. The series are made up."""
import pytest
import abs_ratings as A, ebook_meta as E, final_check as F, graphic_audio as G
from test_f2660_final_check import ask, src
from test_f2830_rows_and_dramas import fix, hc, level

L, S = 'Dragon Riders of Tarn Hill', 'Tarn Hill'


@pytest.fixture(autouse=True)
def clean(): E._COUNT2844.clear(); yield; E._COUNT2844.clear()


def rows(*nos): E.note2844([([(L.lower(), f'{a}.0')], [(S, b)]) for a, b in nos])


def test_the_library_shows_how_a_row_counts():
    assert fix(L, '5', S) == [(S, '')]                                                      # nothing known: another row
    rows(('1', '1'), ('2', '2')); assert fix(L, '5', S) == [(S, '5')] and fix(L + ' (Omnibus)', '5', S) == [(S, '')]
    rows(('1', '1'), ('1', '1')); assert fix(L, '5', S) == [(S, '')]                         # one volume in both libraries is one proof
    rows(('1', '1'), ('2', '2'), ('3', '17')); assert fix(L, '5', S) == [(S, '')]            # a row inside it
    rows(('1', '1'), ('2', '2'), ('2.5', '9'), ('4', '')); assert fix(L, '5', S) == [(S, '5')]  # stories and books without a number say nothing


def test_only_the_author_or_the_kind_beside_the_name():
    for n in ("Ann Author's Tarn Hill", 'Detective Tarn Hill', 'Tarn Hill Thrillers', "Tarn Hill's Saga"): assert fix(n, '5', 'Tarn Hill') == [('Tarn Hill', '5')], n
    for n in ('Adventures of Tarn Hill', 'The Tarn Hill Novellas', 'Heritage of Tarn Hill', 'Tarn Hill: The Wizards', "Bo Else's Tarn Hill", 'New Tarn Hill', 'Tarn Hill Stories', 'Tarn Hill: New Tales', 'The Tarn Hill Adventures'): assert fix(n, '5', 'Tarn Hill') == [('Tarn Hill', '')], n


def test_what_the_sources_say_is_read_from_the_listing(monkeypatch):
    bk = lambda i, q: ('l', {'id': i, 'media': {'metadata': {'title': f'T{i}', 'authorName': 'Ann Author', 'seriesName': f'{S} #{q}'}}})
    monkeypatch.setattr(A, 'HC_CACHE', {'l_1': {'id': 1, 'sp': [L.lower(), 1.0]}, 'l_3': {'id': 3, 'ro': 1, 'sp': [L.lower(), 9.0]}}); monkeypatch.setattr(A, 'SOURCE_STATE', {'l_2': {'aud': {'meta_raw': {'series': [{'name': L, 'sequence': '2'}]}}}, 'l_3': {'aud': None}})
    E.siblings1320([bk('1', '1')], [bk('2', '2'), bk('3', '3')]); k = (E.series_key732(L), E.series_key732(S)); assert E._COUNT2844[k] == ({'1', '2'}, set()) and fix(L, '5', S) == [(S, '5')]; E.siblings1320([])


def test_a_novel_called_companion():
    f = lambda ours, h: A.hc_acceptable([ours], ['SuperNotes'], h, 0.8, pure=True)[0]
    for t in ('The Companion', 'Notes', 'Journal', 'Poems'): assert f(t, hc(t)), t
    assert not f('Notes', hc('Notes: Dungeon Carl')) and not f('Workbook', hc('Workbook')) and not f('Companion', hc('Companion to Dungeon Carl'))


@pytest.mark.parametrize('sub, au, want', [("bell hooks' essays", 'bell hooks', {}), ('bell and candle', 'bell hooks', {}), ('the essays of a life', 'bell hooks', {'subtitle': 'The essays of a life'}), ('iPhone and I', 'Ann Author', {}), ('k.d. sings', 'Ann Author', {}), ('eBay for All', 'Ann Author', {})])
def test_names_written_small(sub, au, want): assert {k: v for k, v in ask(t='Hill Road', sub=sub, au=[au])[0].items() if k == 'subtitle'} == want or want and ask(t='Hill Road', sub=sub, au=[au])[0]['subtitle'].startswith('The')


def test_the_order_of_the_volumes_does_not_matter():
    FA, RO, SF = 'Fantasy', 'Romance', 'Science Fiction'
    assert level([RO, FA], [RO, FA], [RO, FA], [FA]) == {'k0': [FA, RO], 'k1': [FA, RO], 'k2': [FA, RO]} and level([FA], [RO, FA], [RO, FA], [RO, FA]) == {'k1': [FA, RO], 'k2': [FA, RO], 'k3': [FA, RO]}  # the genre all have, none is added
    assert level([FA], [FA], [SF], [SF]) == {} and level([FA], [FA], [SF], [SF], [FA, SF]) == {'k2': [FA, SF], 'k3': [FA, SF]}


def two_writers(turn):
    """One name of a row, two writers, a volume both have written: the same answer in either order of the state."""
    e = lambda t, g, *au: {'kind': 'ga', 'own_g': g, 'row': 'Hill Row', 'hit': {'key': t, 'pages': [{'authors': list(au)}]}}
    b = {'a1': e('1', ['Fantasy'], 'Ann A'), 'a2': e('2', ['Fantasy'], 'Ann A'), 'a3': e('3', ['Fantasy'], 'Ann A'), 'b1': e('4', ['Horror'], 'Bo B'), 'b2': e('5', ['Horror'], 'Bo B'), 'b3': e('6', ['Horror'], 'Bo B'), 'x': e('7', ['Drama'], 'Ann A', 'Bo B')}
    return G.level2832({'books': dict(reversed(b.items())) if turn else b})


def test_two_writers_of_one_row(): assert two_writers(0) == two_writers(1) == {'x': ['Fantasy']}


def test_an_answer_without_a_list_is_none(monkeypatch):
    st = {}; G._RATE_AWAY.clear(); monkeypatch.setattr(G, 'fetch', lambda *a, **k: '{"error": "busy"}'); assert G.novel2843(A, st, 'Hill-Man: Inferno', 'Ada Quill') is None and not st['novels']; G._RATE_AWAY.clear()
