"""F3150 - F3154: rows, titles and genres of the dramas imported in the night to 2026-12-28. Made-up books."""
import os, sys, tempfile
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
import abs_ratings as A, abs_series as S, graphic_audio as G, chapter_audio as CA


@pytest.fixture(autouse=True)
def clean():
    yield; G.aliases({'books': {}})


def hit(lab, no, aud, q, t='The Lamp'): return {'kind': 'ga', 'label': {'series': lab, 'no': no, 'title': t}, 'pages': [{'authors': ['Ann Quill'], 'series': lab}] if lab else [], 'aud': [{'asin': 'B0', 'title': t, 'authors': [{'name': 'Ann Quill'}], 'series': [{'title': aud, 'sequence': q}]}]}
def st(*hs): return {'books': {f'g_{i}': {'hit': h} for i, h in enumerate(hs)}}


LONG = 'Hill Kingdom Saga: Mo and Tarn'


def test_one_name_for_the_row():
    hs = [hit(None, None, 'Mo & Tarn', '1'), hit(LONG, '2', 'Mo & Tarn', '2'), hit(LONG, '5', 'Mo & Tarn', '5')]; G.aliases(st(*hs))
    assert [G.series_of(h) for h in hs] == [('Mo & Tarn', '1', 'Audible'), ('Mo & Tarn', '2', 'publisher + Audible'), ('Mo & Tarn', '5', 'publisher + Audible')]
    x = hit(LONG, '3', 'Mo & Tarn', '3'); x['aud'] = []; assert G.series_of(x)[0] == 'Mo & Tarn'  # not at Audible: its sisters say it


@pytest.mark.parametrize('hs, want', [
    ([hit(LONG, '2', 'Mo & Tarn', '2'), hit(LONG, '3', 'Mo & Tarn', '7')], LONG),                             # numbered apart: another row
    ([hit('Mo Hill: Early Years', '1', 'Mo Hill: Early Years', '1')], 'Mo Hill: Early Years'),                # called so at Audible, too
    ([hit('Hill Saga', '1', 'Mo & Tarn', '1')], 'Hill Saga')])                                                # F2543: two names, the publisher's counts
def test_the_publishers_name_stays(hs, want): G.aliases(st(*hs)); assert G.series_of(hs[0])[0] == want


def test_f2543_still_works():
    hs = [hit('Mo Tarn', '2', 'The Lampworld', '2'), hit('Mo Tarn', None, 'The Lampworld', '1')]; G.aliases(st(*hs)); assert G.series_of(hs[1]) == ('Mo Tarn', '1', 'publisher + Audible')


ROWS = [('The Sunken', '2')]


@pytest.mark.parametrize('t, want', [('Ann Quill - The Sunken 02 - Lamps in the Fog', 'Lamps in the Fog'), ('The Sunken 2: Lamps in the Fog', 'Lamps in the Fog'), ('The Sunken, Book 2: Lamps in the Fog', 'Lamps in the Fog'),
    ('The Sunken 3: Lamps in the Fog', None), ('The Risen 2: Lamps in the Fog', None), ('The Sunken 2: Part One', None), ('The Sunken 2', None), ('Lamps in the Fog', None), ('The Sunken 2-in-1', None)])
def test_author_row_and_number(t, want): assert G.own_title3151(t, ROWS, ['Ann Quill']) == (want or t)


def b(t, **k): return {'title': t, 'series': ROWS, 'authors': ['Ann Quill'], 'folder': '02 - Lamps in the Fog {Full Cast}', 'album': '', 'path': 'Ann Quill/The Sunken/02 - Lamps in the Fog {Full Cast}', **k}


def test_the_title_of_a_drama():
    one = {'title': 'The Sunken 2: Lamps in the Fog', 'subtitle': 'The Sunken, Book 2', 'series': [{'title': 'The Sunken', 'sequence': '2'}]}
    for t in ('Ann Quill - The Sunken 02 - Lamps in the Fog', 'The Sunken 2: Lamps in the Fog', 'Lamps in the Fog'): assert G.drama_of(A, S, b(t), one)[0] == 'Lamps in the Fog'
    assert G.drama_of(A, S, b('The Lamp of Tarn: Rediscover The Magic!', series=[], folder='x', path='x'), {'title': 'The Lamp of Tarn'})[0] == 'The Lamp of Tarn'
    assert G.no_call3154('The Lamp: The Magic of Tarn') == 'The Lamp: The Magic of Tarn'


@pytest.mark.parametrize('x, y, want', [('down in deadman hill', 'down in dead men hill', True), ('lamp of tarn part 1', 'lamp of tarn part 2', False), ('lamp of tarn', 'lamps of the tarn hill', False), ('dead man', 'dead men', False), ('lamp of tarn hill', 'lamb of tarn hall', False)])
def test_a_misprint(x, y, want): assert G.misprint3152(x, y) is want


def test_the_ordinary_edition_shows_the_misprint():
    class E: pass
    w = dict(asin='', id='e1', title='Down in Dead Men Hill', key='down in dead men hill', authors=['Ann Quill'], series=[('Hill Kingdom', '3')], audio=False, genres=['Fantasy'], year='1993', lang='English')
    h = hit(None, None, 'Hill Kingdom', '3', 'Down in Deadman Hill'); h['key'] = 'down in deadman hill'; B = b('Down in Deadman Hill', series=[], folder='x', path='x'); G.exact, old = lambda E_, x: dict(x), G.exact
    try: assert G.work(E, B, h, [w])['title'] == 'Down in Dead Men Hill' and not G.work(E, B, h, [{**w, 'series': [('Hill Kingdom', '4')]}]) and not G.work(E, B, h, [{**w, 'authors': ['Bo Tarn']}])
    finally: G.exact = old


def test_the_votes_of_the_ordinary_edition(monkeypatch):
    monkeypatch.setattr(A, 'HC_CACHE', {'l_e1': {'gva': [['Fantasy', 8], ['Science Fiction', 2]]}, 'l_e2': {'gva': [['Horror', 9]]}})
    assert G.book_votes3154(A, {'ids': ['e1']}) == [[['Fantasy', 8], ['Science Fiction', 2]]] and S.fantasy3101(['Classics', 'Science Fiction'], G.book_votes3154(A, {'ids': ['e1']})[0]) == ['Classics', 'Fantasy'] and not G.book_votes3154(A, {})


def test_tracks_are_better_than_one_chapter():
    m = [i * 270 + (i % 4) * -30 for i in range(41)]; o = [{'start': float(a), 'end': float(z), 'title': 'The Lamp'} for a, z in zip(m, m[1:])]; assert CA.tracks3136(o)
    assert CA.finer3136(o, [{'start': 0.0, 'end': 10800.0, 'title': 'The Lamp'}]) is o


@pytest.mark.parametrize('n, want', [('Arabian Hills - An Audible Original Drama Series', 'Arabian Hills'), ('Arabian Hills: An Audible Original', 'Arabian Hills'), ('Arabian Hills – An Original Audio Drama', 'Arabian Hills'),
    ('Mo Tarn (Full-Cast Editions)', None), ("Tarn's Guide (radio plays)", None), ('Star Hills: The Low Republic (Audio Drama)', None), ('The Original Drama', None), ('Hill Originals', None)])
def test_what_the_shop_calls_the_production(n, want):
    import ebook_meta as E
    E.A = A; assert G.aside(n) == (want or n) and E.clean_series818(n) == (want or n)


def test_the_row_of_a_drama_of_another_house():
    x = b('Arabian Hills: Volume 2', series=[('Arabian Hills - An Audible Original Drama Series', '2')], folder='02 - Volume 2', path='Ann Quill/Arabian Hills - An Audible Original Drama Series/02 - Volume 2')
    t, _, ser = G.drama_of(A, S, x, {'title': 'Arabian Hills: Volume 2', 'series': [{'title': 'Arabian Hills - An Audible Original Drama Series', 'sequence': '2'}]}); assert ser == [{'name': 'Arabian Hills', 'sequence': '2'}] and t == 'Arabian Hills: Volume 2'
    x['series'] = [('Arabian Hills', '2')]; assert G.drama_of(A, S, x, {'title': 'Arabian Hills: Volume 2', 'series': [{'title': 'Arabian Hills - An Audible Original Drama Series', 'sequence': '2'}]})[2] is None


def test_a_book_without_authors(): assert G.drama_of(A, S, {'title': 'Act II', 'folder': '02 - Act II', 'path': 'x/Tarn Hill/02 - Act II', 'album': '', 'series': [('Tarn Hill', '2')]}, {'title': 'Tarn Hill: Act II', 'series': []})[0] == 'Tarn Hill: Act II'


def test_the_row_is_no_subtitle(): assert G.drama_of(A, S, b('Lamps in the Fog', series=[('The Sunken', '2')], folder='x', path='x'), {'title': 'The Sunken 2: Lamps in the Fog', 'subtitle': 'The Sunken, Book 2', 'series': [{'title': 'The Sunken', 'sequence': '2'}]})[1] == ''


def test_audible_uses_the_long_name_itself():
    h = hit(LONG, '2', 'Mo & Tarn', '2'); h['aud'][0]['series'].append({'title': LONG, 'sequence': '2'}); G.aliases(st(h)); assert G.series_of(h)[0] == LONG


def test_a_long_name_kept_earlier():
    s = st(hit(LONG, '2', 'Mo & Tarn', '2'), hit(LONG, '5', 'Mo & Tarn', '5'))
    for e in s['books'].values(): e.update(kind='ga', row=LONG)
    G.aliases(s); assert G.row_name(s, 'g_0', s['books']['g_0']) == 'Mo & Tarn'
