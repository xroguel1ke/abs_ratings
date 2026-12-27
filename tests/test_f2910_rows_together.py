"""F2910 - F2912 (2026-12-27): a renamed row reaches the dramas in the same run, two writers of one name, 'The ... Series'."""
import pytest
import abs_ratings as A, franchise_place as F, graphic_audio as G
from test_f1970_graphic_audio import w  # noqa: F401
from test_f2190_names import two, ser, ed, vol, _b, _n, T1, T2  # noqa: F401
from test_f2800_the_of_the_series import shelf, _it, E  # noqa: F401


def test_f2910_the_article_waits_for_nothing(two):
    two.other = [ed(2, T2, 'Coven Hill')]; two.run(); assert ser(two, 'c') == [('Coven Hill', '1')]
    two.other = [ed(2, T2, 'The Coven Hill')]; two.wrote.clear(); two.run(); assert ser(two, 'c') == [('The Coven Hill', '1')] and ser(two, 'r') == [('The Coven Hill', '2')]
    two.wrote.clear(); two.run(); assert not two.wrote
    two.other = [ed(2, T2, 'Quite Different')]; two.run(); assert ser(two, 'c') == [('The Coven Hill', '1')]  # another name still waits a day


def test_f2911_series_at_the_end_does_not_swing(two):
    two.other = [ed(2, T2, 'The Coven Series')]; two.run(); a = ser(two, 'c'); two.wrote.clear(); two.run(); two.run()
    assert not [u for _, u in two.wrote if 'series' in u] and ser(two, 'c') == a == [('The Coven', '1')]


@pytest.mark.parametrize('a, b, same', [('Elm', 'The Elm', 1), ('The Elm Series', 'The Elm', 1), ('Elm', 'Elm Saga', 0), ('The', 'Series', 0), ('', '', 0), ('Elm', 'Oak', 0)])
def test_f2910_alike(a, b, same): assert G.alike2910(a, b) == bool(same)


def test_f2910_the_publishers_own_the():
    ix = lambda s, a='B': [{'authors': [a], 'series': [(s, '3')]}]; h = lambda s, k='ga': {'kind': k, 'label': {'series': s}}; au = {G.name('B')}; f = lambda *x: G.with_the2910(*x)
    assert f('Tarn Tales', h('The Tarn Tales'), au, ix('The Tarn Tales')) == 'The Tarn Tales'
    for x in (('Tarn Tales', h('The Tarn Tales'), au, ix('The Tarn Tales', 'Z')), ('Tarn Tales', h('The Tarn Tales'), au, []), ('Tarn Tales', h('Tarn Tales'), au, ix('The Tarn Tales')), ('Tarn Tales', h('The Tarn Tales', 'audible'), au, ix('The Tarn Tales')), ('Tarn Tales', {'kind': 'ga'}, au, ix('The Tarn Tales'))): assert f(*x) == 'Tarn Tales'


def test_f2912_the_belonged_to_series(shelf, monkeypatch):
    objs, calls = shelf; objs.clear(); objs['x'] = ('EB', 'The Elm'); monkeypatch.setattr(F, 'NO_THE2912', {'elm': ('Elm', 'Ann Author')}); A.SERIES_ALIASES['EB'] = {'Elm': 'The Elm'}
    st = lambda n, a='Ann Author', **k: [_it(str(i), f'{n} #{i}', 'EB', a, **k) for i in (1, 2, 3)]
    assert E.series_spelling788(st('The Elm', 'Bo Other'), {}) == 0 and not calls  # another author's row of that name
    assert E.series_spelling788(st('The Elm', tags=['lock_series']), {}) == 0 and not calls
    assert E.series_spelling788(st('The Elm'), {}) == 1 and calls == [('The Elm', 'Elm')] and A.SERIES_ALIASES['EB'] == {'The Elm': 'Elm'}
    A.HC_CACHE.clear(); A.HC_CACHE.update({f'EB_{i}': {'sp': ['The Elm', float(i)], 'sn': 3} for i in (1, 2, 3)}); assert E.series_spelling788(st('Elm'), {}) == 0 and len(calls) == 1  # Hardcover's name does not bring it back


def test_f2911_a_row_of_the_same_name_by_another_author(shelf, monkeypatch):
    objs, calls = shelf; objs.clear(); objs['x'] = ('EB', 'Elm'); st = [_it(str(i), f'Elm #{i}', 'EB', 'Ann Author') for i in (1,)]
    hc = {'EB_1': {'sp': ['The Elm', 1.0], 't': 'T1', 'sn': 3}}; run = lambda au: (A.HC_CACHE.clear(), A.HC_CACHE.update({**hc, 'EB_9': {'sp': ['Elm', 1.0]}}), E.series_spelling788(st + [_it('9', 'Elm Nine #1', 'EB', au)], {}))[2]
    assert run('Ann Author') == 0 and run('Bo Other') == 1 and calls == [('Elm', 'The Elm')]


# ---- F2914 - F2917: the first full run of pkg301
def test_f2914_the_proven_number_stays(monkeypatch):
    J = {}; monkeypatch.setattr(E, 'A', A, raising=False); monkeypatch.setattr(A, 'journal_last', lambda k, f: J if f == 'series' else None); monkeypatch.setattr(E, 'lib_series_names732', lambda l: None)
    s = lambda q, n='Salt Saga': [{'name': n, 'sequence': q}]; J.update(source='series_proofs1610', new=s('6')); em = {'title': 'Sand', 'language': 'English', 'series': s('6'), 'authors': [{'name': 'Ann Author'}]}
    assert E.proven2914('l_a', em, s('2')) == s('6') and E.proven2914('l_a', em, s(None)) == s('6') and E.proven2914('l_a', em, s('2') + s('1', 'World')) == s('6') + s('1', 'World') and E.proven2914('l_a', em, s('2', 'Other Row')) == s('2', 'Other Row')
    monkeypatch.setattr(E, 'ebook_updates', lambda *a, **k: ({'series': s('2')}, [])); monkeypatch.setattr(E, 'other_count2858', lambda *a: s(None)); go = lambda: E.twin_up1092('l', {'id': 'a', 'media': {'tags': []}}, em, {'title': 'Sand', 'series': s('2')}, 'x_b', {})[0]
    assert 'series' not in go()
    J['source'] = 'ebook_twin725'; assert go()['series'] == s(None)
    J['source'] = 'series_proofs1610'; em['series'] = s('5'); assert go()['series'] == s(None)  # changed since by somebody else


def test_f2915_only_these_covers_again():
    import cover_text as T
    assert T.again2915('Iron Man: Steel') == T.again2915('The Avengers') == 'a' and T.again2915('Ironmaster') == T.again2915('') == T.again2915(None) == ''


V = lambda g, row, au: E.Vol2916(g, row, {'authorName': au})


def test_f2916_genres_of_the_own_row(monkeypatch):
    monkeypatch.setattr(E, 'A', A, raising=False); k = E.series_key732('Elm'); m = {'authorName': 'Ann Author'}; vs = {k: [V(['Fantasy', 'Steampunk'], 'Elm', 'Bo Other')] * 3}
    g = lambda n, au='Ann Author': E.series_genres761([n], vs, m={'authorName': au})
    assert k == E.series_key732('The Elm Series') and g('The Elm Series') == [] and g('Elm') == g('The Elm Series', 'Bo Other') == g('The Elm Series', '') == ['Fantasy', 'Steampunk']  # one name: a franchise with many writers
    assert E.series_genres761(['The Elm Series'], {k: [['Fantasy']]}, m=m) == ['Fantasy'] and E.vols2916('The Elm Series', {'authors': [{'name': 'Ann Author'}]}, vs) == []


def test_f2916_dramas_and_what_was_lent(monkeypatch):
    it = lambda i, t, ser, au, g: {'id': i, 'path': f'/x/{i}', 'media': {'tags': [], 'metadata': {'title': t, 'authorName': au, 'seriesName': ser, 'genres': g, 'language': 'English'}}}
    lent = ['Fantasy', 'Steampunk']; a, b, c = it('a', 'Leaf', 'The Elm Series #2', 'Ann Author', list(lent)), it('b', 'Twig', 'Oak #2', 'Cy Third', []), it('c', 'Root', 'Ash #2', 'Di Fourth', [])
    dr = [it('d', 'Bark', 'The Elm #3', 'Ann Author', ['Romance', 'Fantasy']), it('e', 'Bough', 'Oak #1', 'Cy Third', ['Mystery']), it('f', 'Stem', 'Ash #1', 'Somebody Else', ['Horror'])]; its = {x['id']: x for x in (a, b, c)}; wrote = []
    def upd(i, k, t, up, *z, **q): wrote.append((i, up['genres'])); its[i]['media']['metadata'].update(up); return True
    J = {'l_a': {'source': 'ebook_series_genres761', 'new': list(lent)}}
    for n, v in dict(GRAPHIC_AUDIO_LIBRARY_IDS=['ga'], LIBRARY_IDS=['au'], EBOOK_LIBRARY_IDS=['l'], HC_CACHE={}, MANUAL_FIELDS={}, GENRE_SERIES_DROPS={}, DRY_RUN=False, abs_update=upd, votes1167=lambda: {}, journal_last=lambda k, f: J.get(k) if f == 'genres' else None, yours981=lambda *z, **q: False, user_dropped=lambda *z: set(),
                     genre_blocked756=lambda *z: False, library_fiction756=lambda l: True).items(): monkeypatch.setattr(A, n, v)
    for n, v in dict(A=A, items=lambda l: dr if l == 'ga' else [], lib_series_names732=lambda l: None, full=lambda i: its[i], _AUDIO_BY750={}, _DRAMA2916=[None], _SER_GENRES_EB2916={}, _SER_GENRES761={E.series_key732('Elm'): [V(lent, 'Elm', 'Bo Other')] * 3}).items(): monkeypatch.setattr(E, n, v, raising=False)
    go = lambda: (wrote.clear(), E.genre_pass985([('l', x) for x in (a, b, c)], False, {}))[0] or dict(wrote)
    assert go() == {'a': ['Romance', 'Fantasy'], 'b': ['Mystery']} and go() == {}  # 'Ash' of another author lends nothing
    a['media']['metadata']['genres'] = list(lent); E._SER_GENRES761[E.series_key732('Elm')].append(V(lent, 'The Elm', 'Ann Author')); assert go() == {}  # a volume of her own has them, too


def test_f2917_the_label_comes_back():
    import final_check as C
    src = lambda q, t='The Salt Trials': [{'by': 'hc', 't': t, 'sub': '', 'au': [], 'ser': [('Salt Academy', q)] if q else []}]
    f = lambda n='2', raw='The Salt Trials, Book 2', out=src('1'): (C.title_names_nothing(C.Book(t='The Salt Trials', ser=[('Salt Academy', n)], raw={'title': raw}, lang='english', out=out)) or (0, ''))[1]
    assert f() == 'The Salt Trials, Book 2' and not any((f(out=[]), f(out=src('2')), f(out=src('')), f(out=src('1') + src('2')), f(raw='The Salt Trials, Book 3'), f('1', 'The Salt Trials, Book 1'), f(raw='The Salt Trials, Book 2 and More')))
    b = C.Book(t='The Salt Trials', ser=[('Salt Academy', '2')], raw={'title': 'The Salt Trials, Book 2'}, lang='english', out=src('1'), folder={'au': '', 'ser': 'Salt Academy', 'no': '2', 't': 'The Salt Trials, Book 2'})
    assert C.look(b)[0] and b.t == 'The Salt Trials, Book 2' and C.look(b) == ([], [])  # no other question takes it off again
    b = C.Book(t='Lover Unbound, Book 5', ser=[('Dagger', '5')], raw={'title': 'Lover Unbound, Book 5'}, lang='english', out=[{'by': 'hc', 't': 'Lover Unbound', 'sub': '', 'au': [], 'ser': [('Dagger', '5')]}]); C.look(b); assert b.t == 'Lover Unbound'


# ---- F2918
LEN = [61, 300, 412, 255, 610, 199, 333, 480, 275, 520, 390, 445, 367, 900, 92]
AUD = [(sum(LEN[:i]), n, f'C{i}') for i, n in enumerate(LEN)]
own = lambda k=13, d=0.9, move=0: [{'start': 0 if not i else s + d * (i % 3 - 1) + move} for i, (s, _, _) in enumerate(AUD[:k])]


@pytest.mark.parametrize('marks, dur, aud, ok', [
    (own(), AUD[12][0] + 367 + 80, AUD, 1), (own(), AUD[12][0] + 367, AUD, 1), (own(), AUD[12][0] + 300, AUD, 0), (own(), AUD[12][0] + 367 + 400, AUD, 0),  # the last chapter is cut; more behind it than the closing words
    (own(move=21), AUD[12][0] + 367, AUD, 0), (own(d=0), AUD[12][0] + 367, AUD, 0), (own(d=4), AUD[12][0] + 367, AUD, 0), (own(8), AUD[7][0] + 480, AUD, 0), (own(15), sum(LEN) - 1, AUD, 0), ([], 1000, AUD, 0), (own(), None, AUD, 0), (own(), 5000, None, 0),
    ([{'start': i * 300 + (i % 2)} for i in range(12)], 3600, [(i * 300, 300, '') for i in range(14)], 0)])
def test_f2918_only_the_end_is_missing(marks, dur, aud, ok): assert A.cut_end2918(marks, dur, aud) == bool(ok)


def test_f2918_in_the_book_step(monkeypatch):
    import test_behaviour_r114 as B
    marks, dur = own(), AUD[12][0] + 367 + 80; total = sum(LEN); asked = []; init = B._FakeABS.__init__
    def with_file(self, items):
        for i in items.values(): i['media'].update(chapters=[{'id': n, 'title': f'{n + 1:03}', 'end': dur, **c} for n, c in enumerate(state['m'])], duration=dur); i['media']['metadata'].update(publisher=state['p'], publishedYear=None)
        init(self, items)
    monkeypatch.setattr(B._FakeABS, '__init__', with_file); monkeypatch.setattr(A, 'audible_chapters', lambda a, d: asked.append(a) or (AUD, 0.0, 0.0)); state = {'m': marks, 'p': None}
    go = lambda: B.last(B.run_book('Salt Road', None, 'Salt', '1', B._product('B0SALT0001', 'Salt Road', None, [('Salt', '1')], minutes=round(total / 60) + (0 if total % 60 < 30 else 0)), recent=False), 'publisher')
    assert total / 60 - dur / 60 > A.EDITION_FILL_MIN and go() == 'Podium Audio'
    state['m'] = own(move=21); assert go() is None
    state.update(m=marks, p='Podium Audio'); asked.clear(); go(); a = len(asked); state['p'] = 'Other House'; asked.clear(); go(); assert len(asked) == a  # with a publisher nothing more is asked for
