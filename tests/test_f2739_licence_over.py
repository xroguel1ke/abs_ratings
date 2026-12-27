"""F2739-F2743: dramas of GraphicAudio whose licence is over (no page, no product), Marvel as the seller, 'Series' in a series' name, 'Audiobook' as the only genre. All books are made up."""
import pytest
import abs_ratings as A, abs_series as S, ebook_meta as E, graphic_audio as G
from test_f1970_graphic_audio import GA, item, prod, w  # noqa: F401  the made-up shop and ABS

TEXT = 'The hill opens at night and nobody in the town below remembers who dug the tunnel. Ada has to find the way back before the winter comes, and the old mayor knows more than he says about the first miners and their lamps.'


@pytest.fixture
def hc(monkeypatch):
    """Hardcover: {title: author}; hc['down'] = no answer."""
    d = {'books': {}, 'tags': [('Fiction', 9), ('Horror', 6), ('Comics', 5)], 'rec': {}, 'text': TEXT, 'down': False, 'asked': []}; monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True); monkeypatch.setitem(A.HC_STATE, 'disabled', ''); known = {}; monkeypatch.setattr(E, '_SHELF762', known)
    def shelf(k, v):
        if d['down']: return []
        known[(k, tuple(v))] = [{'title': t, 'subtitle': '', 'authors': [a], 'val': 4.0, 'count': 50, 'slug': t, 'series': []} for t, a in d['books'].items() if a in v]; return known[(k, tuple(v))]
    monkeypatch.setattr(E, 'shelf762', shelf); monkeypatch.setattr(E, 'hc_ask760', lambda q, v=None, wait=60: d['asked'].append(v) or (None if d['down'] else {'books': [{'slug': s, 'title': s, 'cached_tags': {'Genre': [{'tag': t, 'count': n} for t, n in d['rec'].get(s, {}).get('tags', d['tags'])]}, 'description': d['rec'].get(s, {}).get('text', d['text'])} for s in v['s']]})); return d


def drama(w, title, folder=None, mins=300, genres=('Superhero Audiobook', 'DC Comics', 'Fiction', 'Comic'), **meta):
    w.its['a'] = item('a', title, mins, authors=('Ada Quill',), path=f"Ada Quill/{folder or title}", readers=('Full Cast',), meta={'genres': list(genres), 'language': 'English', 'publishedYear': '2005', **meta}); w.cover['a'] = None


def fresh(w): w.its.clear(); w.wrote.clear(); import os; p = os.path.join(A.SCRIPT_DIR, G.FILE); os.path.exists(p) and os.remove(p)


def quiet(w): w.wrote.clear(); w.run(); return not w.wrote


def test_no_product_anywhere(w, hc):
    hc['books'] = {'Hill-Men: Days of the Tunnel': 'Ada Quill'}; drama(w, 'Astonishing Hill-Men - Days of the Tunnel (Graphic Audio) (Graphic Audio)', 'Hill-Men - Days of the Tunnel [Dramatized Adaptation] {Full Cast}'); w.run(); m = w.m('a')
    assert (m['title'], m['subtitle'], m['publisher'], m['genres'], m['narrators']) == ('Hill-Men: Days of the Tunnel', 'Dramatized Adaptation', 'GraphicAudio', ['Horror'], ['Full Cast']) and 'old mayor' in m['description'] and 'Hardcover' in m['description']
    assert m['publishedYear'] == '2005' and not m['isbn'] and not m['asin'] and w.state()['books'][f'{GA}_a']['kind'] == 'none' and quiet(w) and quiet(w)
    hc['down'] = True; E._SHELF762.clear(); assert quiet(w)   # an outage changes nothing
    w.prods = [prod('B0HILL', 'Hill-Men: Days of the Tunnel', 300, authors=('Ada Quill', 'Marvel'), narrators=('Bea Row', 'Full Cast'), pub='Marvel')]; st = w.state(); st['audible'] = {}; st['pages'] = {f'x{i}': {'t': 9e9, 'title': f'Other {i}', 'series': '', 'no': '', 'authors': ['Bo Else'], 'cast': ['Bea Row'], 'part': None, 'of': 1, 'mins': 60, 'genres': [], 'text': '', 'img': '', 'date': ''} for i in range(5)}; st['books'][f'{GA}_a']['t'] = 0; import os; A.rw_json(os.path.join(A.SCRIPT_DIR, G.FILE), st)
    w.run(); m = w.m('a'); assert (m['asin'], m['publisher'], m['subtitle'], m['title'], m['narrators']) == ('B0HILL', 'GraphicAudio', 'Dramatized Adaptation', 'Hill-Men: Days of the Tunnel', ['Bea Row']) and quiet(w)   # later there is one: Marvel sells it (F2740)


def test_without_an_answer_and_without_a_record(w, hc):
    t = 'Astonishing Hill-Men - Days (Graphic Audio)'; hc['down'] = True; drama(w, t, 'Hill-Men - Days [Dramatized Adaptation]'); w.run(); m = w.m('a'); assert m['publisher'] == 'GraphicAudio' and m['title'] == t and len(m['genres']) == 4 and not m['description']   # two titles, nobody tells which
    hc['down'] = False; w.run(); m = w.m('a'); assert m['title'] == 'Astonishing Hill-Men: Days' and m['genres'] == [] and quiet(w)
    fresh(w); drama(w, 'Iron Hill - Extremes (Graphic Audio)', genres=('Horror', 'Comic')); w.run(); assert w.m('a')['title'] == 'Iron Hill: Extremes' and w.m('a')['genres'] == ['Horror'] and quiet(w)


def test_what_stays_as_it_is(w, hc):
    hc['books'] = {'Iron Hill: A Novel of the Hill Universe': 'Ada Quill', 'Iron Hill': 'Bo Else'}; own = 'My own text about the hill. ' * 8
    drama(w, 'Iron Hill [Dramatized Adaptation]', description=own); w.run(); assert w.m('a')['title'] == 'Iron Hill' and w.m('a')['genres'] == ['Horror'] and 'My own text' in w.m('a')['description'] and quiet(w)
    for k in (dict(title='Iron Hill', folder='Iron Hill {Full Cast}'), dict(title='Iron Hill (Dramatized)'), dict(title='Iron Hill (Full-Cast Dramatized Adaptation)'), dict(title='Iron Hill (1 of 2) [Dramatized Adaptation]')):
        fresh(w); drama(w, **k); w.run(); assert not any(x in u for _, u in w.wrote for x in ('title', 'publisher', 'subtitle', 'genres')), k
    fresh(w); w.prods = [prod('B0READ', 'Iron Hill', 300, authors=('Ada Quill',), narrators=('Cy Low',), pub='Hill House')]; drama(w, 'Iron Hill [Dramatized Adaptation]'); w.run(); assert not w.wrote   # the length of the ordinary reading


def test_the_mark_alone_needs_a_known_book(w, hc):
    drama(w, 'Iron Hill [Dramatized Adaptation]'); w.run(); assert w.wrote == [('a', {'subtitle': 'Dramatized Adaptation', 'title': 'Iron Hill', 'genres': []})] and quiet(w); hc['books'] = {'Iron Hill': 'Ada Quill'}; E._SHELF762.clear(); fresh(w); drama(w, 'Iron Hill [Dramatized Adaptation]'); w.run(); assert w.m('a')['publisher'] == 'GraphicAudio' and quiet(w)


def test_the_ordinary_edition_here_comes_first(w, hc):
    w.other = [item('o', 'Iron Hill', 600, authors=('Ada Quill',), series=[('Hill Row', '2')], meta={'genres': ['Fantasy'], 'language': 'English', 'description': f'<p>{TEXT}</p>'})]; hc['books'] = {'Iron Hill': 'Ada Quill'}
    drama(w, 'Iron Hill (Graphic Audio)'); w.run(); m = w.m('a'); assert m['genres'] == ['Fantasy'] and m['series'] == [{'name': 'Hill Row', 'sequence': '2'}] and 'old mayor' in m['description'] and not hc['asked'] and quiet(w)


def test_marvel_sells_it():
    p = lambda pub='Marvel', cast=('Bea Row', 'full cast'), text='', title='Hill-Man: Natural Friend': {'kind': 'other', 'why': '', 'aud': [{'title': title, 'publisher_name': pub, 'narrators': [{'name': n} for n in cast], 'authors': [], 'publisher_summary': text}], 'pages': []}
    st = {'pages': {str(i): {'cast': ['Bea Row'] + ['Guy Once'] * (i == 0)} for i in range(5)}}; f = 'Ada Quill/Hill-Man - Natural Friend [Dramatized Adaptation]'; h = G.licensed2740(p(), f, st); assert h['kind'] == 'ga' and G.own_house(h) is h and G.licensed2740(h, f, st) is h
    for q, x in ((p('BBC'), f), (p(cast=('Bea Row',)), f), (p(), 'Ada Quill/Hill-Man'), (p('Marvel Hill Press'), f), ({'kind': 'none', 'why': ''}, f)): assert G.licensed2740(q, x, st) is q
    for q in (p(cast=('Tim Star', 'Full Cast'), title="Marvel's Hill Landers"), p(cast=('Guy Once', 'Full Cast')), p(cast=('Full Cast',)), p(text='The first scripted podcast of SiriusXM and Marvel.')): assert G.licensed2740(q, f, st) is q   # Marvel's own podcasts
    q = p(cast=('Tim Star', 'Full Cast')); assert G.licensed2740(q, 'Ada Quill/Hill-Man - Natural Friend (GraphicAudio)', st)['kind'] == 'ga' and G.licensed2740(p(), f, {'pages': {}})['kind'] == 'other'


COMIC = 'The hill is cut off from the world and the mayor has given up. Collecting HILL-MAN #83-86 and HILL LEGENDS #116, with art by many hands and the covers of the first printing as well.'


def test_the_comic_of_the_same_name(w, hc):
    known = E._SHELF762; row = lambda t, n, s: {'title': t, 'subtitle': '', 'authors': ['Ada Quill'], 'val': 4.0, 'count': n, 'slug': s, 'series': []}
    E.shelf762 = lambda k, v: known.setdefault((k, tuple(v)), hc['rows']); hc['rec'] = {'comic': {'tags': [('Comics', 90), ('Fantasy', 9)], 'text': COMIC}, 'novel': {'tags': [('Horror', 3)]}}; T = "Hill-Man: No Man's Hill"
    hc['rows'] = [row(T, 900, 'comic'), row(T, 9, 'novel')]; drama(w, "Hill-Man - No Man's Hill (Graphic Audio)"); w.run(); m = w.m('a'); assert m['title'] == T and m['genres'] == ['Horror'] and 'old mayor' in m['description'] and '(9' in m['description'] and '900' not in m['description']
    n = len(hc['asked']); assert n == 2 and quiet(w) and quiet(w)
    hc['rows'] = [row(T, 900, 'comic')]; known.clear(); fresh(w); drama(w, "Hill-Man - No Man's Hill (Graphic Audio)"); w.run(); m = w.m('a'); assert m['title'] == T and m['publisher'] == 'GraphicAudio' and m['genres'] == [] and not m['description'] and quiet(w)   # only the comic: its title, nothing else
    known.clear(); fresh(w); drama(w, "Hill-Man - No Man's Hill [Dramatized Adaptation]"); w.run(); assert w.wrote == [('a', {'subtitle': 'Dramatized Adaptation', 'title': T, 'genres': []})] and quiet(w)   # the importer's mark and a comic: only what needs no book (F2780)


def test_which_record_is_the_comic():
    r = lambda text='', tags=(), title='Hill-Man', sub='': G.comic2739({'title': title, 'subtitle': sub, 'description': text, 'cached_tags': {'Genre': [{'tag': t, 'count': n} for t, n in tags]}})
    assert r(COMIC) and r('This volume collects issues 1 to 6.') and r('A graphic novel about a hill.') and r('', [('Graphic Novels', 5), ('Fiction', 9), ('Fantasy', 5)]) and r('Story and art by the masters.' * 2 + ' Illustrated by Bo Else.')
    assert not r(TEXT) and not r('', [('Comics', 4), ('Science Fiction', 6)]) and not r('', [('Comics', 9), ('Horror', 1)], 'Hill-Man: A Novel of the Hill Universe') and not r('Adapted from the graphic novel by Bo Else.') and not r('The town contains a mine, an artist and old issues of a paper.') and not r(); assert r('By writer Ada Quill and artist Bo Else.')


def test_the_last_line_and_the_series_name():
    t = G.text(A, f'<p>{TEXT}</p><p>GraphicAudio&reg; Production.</p>'); assert t == f'<p>{TEXT}</p>' and 'adapted' in G.text(A, f'<p>{TEXT}</p><p>This GraphicAudio® Production is adapted from the graphic novel by Bo Else.</p>')
    assert [G.aside(x) for x in ('Hills of the Post-War Series', 'Hill', 'The Series', 'Series', 'Hill Series (Dark Hill Prequel)', 'Seriesly')] == ['Hills of the Post-War', 'Hill', 'The Series', 'Series', 'Hill', 'Seriesly']
    hit = {'kind': 'ga', 'pages': [], 'aud': [{'title': 'Hill', 'authors': [], 'series': [{'title': 'Dark Hill Series', 'sequence': '1, Dramatized Adaptation'}]}], 'label': {'title': 'Hill', 'series': None, 'no': None}}
    assert G.series_of(hit, {'path': 'Ada Quill/Dark Hill Series/02 - Hill'})[:2] == ('Dark Hill', '1') and G.glued({'path': 'A/Dark Hill Series/02 - Hill', 'series': [('Dark Hill Series 2', '')]}) == [{'name': 'Dark Hill', 'sequence': '2'}]


@pytest.mark.parametrize('kind', ['ga', 'other'])
def test_the_form_is_no_genre(kind):
    b = {'title': 'Hill', 'sub': '', 'album': '', 'folder': 'Hill', 'path': 'A/Hill', 'series': [], 'authors': ['Ada Quill'], 'readers': ['Bea Row', 'Cy Low'], 'genres': ['Audiobook'], 'text': '', 'tags': {}, 'asin': '', 'min': 100, 'size': [6000, 1, 'A/Hill'], 'ga': False, 'say': ''}
    a = {'asin': 'B1', 'title': 'Hill', 'subtitle': None, 'publisher_name': 'Hill House', 'narrators': [{'name': 'Bea Row'}], 'authors': [{'name': 'Ada Quill'}], 'language': 'english', 'publisher_summary': '', 'series': None, 'host': 'api.audible.com', 'category_ladders': [], 'isbn': '', 'runtime_length_min': 100, 'release_date': '2020-01-01', 'copyright': '', 'img': '', 'rating': None}
    f = lambda g: G.want(A, S, {**b, 'genres': g}, {'kind': kind, 'pages': [], 'aud': [a], 'label': {'title': 'Hill'}, 'part': None, 'of': 1}, None, {}, {'books': {}, 'people': {}, 'wiki': {}, 'audible': {}, 'pages': {}})
    v, s = f(['Audiobook']); assert v['genres'] == [] and s['genres'] == 'no genre' and f(['Horror'])[0].get('genres') in (None, ['Horror']) and 'genres' not in f([])[0]
