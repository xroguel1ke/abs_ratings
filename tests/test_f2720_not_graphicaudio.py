"""F2720-F2723: 'Dramatized' alone does not prove GraphicAudio; 'Dead Hill 1'. All books are made up."""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import abs_ratings as A, abs_series as S, ebook_meta as E, final_check as F, graphic_audio as G, main_fields as MF

LAD = [{'root': 'Genres', 'ladder': [{'id': '1', 'name': 'Literature & Fiction'}, {'id': '2', 'name': 'Horror'}]}, {'root': 'Genres', 'ladder': [{'id': '3', 'name': 'Arts & Entertainment'}, {'id': '4', 'name': 'Audio Performances & Dramatizations'}, {'id': '5', 'name': 'Dramatizations'}]}]


def want(b=None, p=None, w=None):
    b = {'title': 'Zero Hill', 'authors': ['A B'], 'readers': ['C D', 'E F'], 'genres': ['Audiobook'], 'series': [], 'folder': 'Zero Hill {Full Cast}', 'path': 'A B/Zero Hill {Full Cast}', 'text': '', 'sub': '', 'album': '', 'tags': {}, 'was': (), 'say': '', 'asin': '', 'min': 300, 'ga': True, 'shop': False, 'size': [18000, 1, 'x'], **(b or {})}
    p = {'asin': 'B1', 'title': 'Zero Hill', 'subtitle': '', 'publisher_name': 'Audible Originals', 'narrators': [{'name': 'C D'}], 'authors': [{'name': 'A B'}], 'language': 'english', 'publisher_summary': '', 'series': [], 'host': 'api.audible.com', 'category_ladders': LAD, 'runtime_length_min': 300, 'rating': {}, **(p or {})}
    return G.want(A, S, b, {'kind': 'other', 'pages': [], 'aud': [p], 'part': None, 'of': 1, 'label': None}, w, {}, {'pages': {}, 'audible': {}, 'books': {}, 'people': {}, 'wiki': {}})[0]


HILL = "The Hill Guide to the Valley: The First Phase (Dramatized)"
RADIO = {'title': HILL, 'publisher_name': 'BBC Digital Audio', 'series': [{'title': 'Hill Guide (radio plays)', 'sequence': '1'}]}


def test_whose_product():
    p = lambda t, h: {'title': t, 'subtitle': '', 'publisher_name': h}
    assert G.made(p('Hill (Dramatized)', None)) and G.made(p('Hill', 'Graphic Audio LLC')) and G.made(p('Hill [Dramatized Adaptation]', '')) and G.made(p('Hill', 'GraphicAudio'))
    assert not any(G.made(p('Hill [Dramatized Adaptation]', h)) for h in ('BBC Digital Audio', 'L.A. Theatre Works', 'Big Finish Productions', 'Audible Originals', 'Simon & Schuster Audio Originals'))
    k = lambda h, pages=(): G.own_house({'kind': 'ga', 'pages': list(pages), 'aud': [p('Hill', h)], 'label': {'title': 'Hill'}, 'part': None, 'of': 1})
    assert k('BBC Digital Audio')['kind'] == 'other' and k('BBC Digital Audio')['label'] is None and k('GraphicAudio')['kind'] == k(None)['kind'] == k('BBC Digital Audio', [{'title': 'Hill'}])['kind'] == 'ga'


def test_a_new_book_of_the_bbc(monkeypatch):
    prod = {'asin': 'B1', 'subtitle': '', 'narrators': [{'name': 'Carl Dorn'}], 'authors': [{'name': 'A B'}], 'language': 'english', 'publisher_summary': '', 'host': 'api.audible.com', 'category_ladders': LAD, 'runtime_length_min': 300, 'rating': {}, 'isbn': None, **RADIO}
    monkeypatch.setattr(G, 'audible', lambda A_, host='api.audible.com', **q: [prod]); st = {'pages': {}, 'audible': {}, 'books': {}, 'catalog': {'t': 0, 'rows': []}, 'people': {}, 'wiki': {}}
    it = {'relPath': 'A B/Hill Guide (radio plays)/01 - The Hill Guide to the Valley - The First Phase (Dramatized) {Full Cast}', 'media': {'duration': 18000, 'metadata': {'title': HILL, 'authors': [{'name': 'A B'}], 'narrators': ['Carl Dorn'], 'series': [{'name': 'Hill Guide (radio plays)', 'sequence': '1'}], 'genres': ['Audiobook'], 'asin': 'B1'}, 'audioFiles': [{'metaTags': {'tagAlbum': HILL}}]}}
    for asin in ('B1', ''):
        it['media']['metadata']['asin'] = asin; st['audible'].clear(); b = G.facts(it); hit = G.find(A, b, st); assert hit['kind'] == 'other', hit
        v = G.want(A, S, b, hit, None, {}, st)[0]; assert (v['title'], v['publisher'], v.get('subtitle')) == ('The Hill Guide to the Valley: The First Phase', 'BBC Digital Audio', None)


def test_title_and_mark():
    s = [('Hill Guide (radio plays)', '1')]
    v = want({'title': 'The First Phase (Dramatized)', 'folder': '01 - The Hill Guide to the Valley - The First Phase (Dramatized) {Full Cast}', 'sub': 'Dramatized Adaptation', 'series': s}, RADIO); assert (v['title'], v['subtitle'], v['publisher']) == ('The Hill Guide to the Valley: The First Phase', '', 'BBC Digital Audio')
    assert 'subtitle' not in want({'title': HILL, 'series': s}, RADIO)
    halo = {'title': 'Hillo: The Fall of Tarn (Full-Cast Dramatized Adaptation)', 'publisher_name': 'Simon & Schuster', 'series': [{'title': 'Hillo', 'sequence': '1'}]}
    for t in ('The Fall of Tarn', 'Hillo: The Fall of Tarn (Full-Cast Dramatized Adaptation)'):
        v = want({'title': t, 'series': [('Hillo', '1')], 'folder': '01 - The Fall of Tarn (Full-Cast Dramatized Adaptation) {Full Cast}'}, halo); assert (v['title'], v['subtitle'], v['publisher']) == ('The Fall of Tarn', 'Dramatized Adaptation', 'Simon & Schuster')
    assert want({'title': 'Northern Tarn'}, {'title': 'His Hills Part 1: Northern Tarn', 'series': [{'title': 'His Hills', 'sequence': '1'}]})['title'] == 'Northern Tarn'


def test_a_bare_one_behind_the_series():
    k = lambda t='Dead Hill 1', q='1', n='Dead Hill', **x: {f: v for _, f, _, v, _ in F.look(F.Book(t=t, ser=[(n, q)], raw={'title': t}, folder={'t': n, 'no': '01', 'ser': n}, out=[{'by': 'audible', 't': t, 'sub': '', 'au': [], 'ser': [(n, q)]}], **x))[0]}
    assert k() == {'title': 'Dead Hill'} and k(labelled=lambda n: 1) == k('Dead Hill 2', '2') == k('Dead Hill 11', '11') == k('Dead Hill 1', '2') == k('Tarn 1') == {}


def test_the_kind_of_book_is_not_its_title():
    """Review: 'Kadaver 1' - 'Zombie-Thriller'; the label came back with volume 2 and the subtitle became the title."""
    k = lambda sub, t='Dark Hill 1', l=1: [v for _, f, _, v, _ in F.look(F.Book(t=t, ser=[('Dark Hill', '1')], raw={'title': 'Dark Hill 1'}, folder={}, out=[{'by': 'audible', 't': 'Dark Hill 1', 'sub': sub, 'au': [], 'ser': [('Dark Hill', '1')]}], labelled=lambda n: l))[0] if f == 'title']
    for x in ('Zombie-Thriller', 'Light Novel', 'Erotisches Hörbuch', 'Das Original-Hörspiel zum Kinofilm', 'Tipps und Tricks rund um den Hügel', 'Alphabet Sounds A to Z (Age 4+)'): assert k(x) == [] and k(x, 'Dark Hill') == ['Dark Hill 1'] and k(x, l=0) == ['Dark Hill']
    assert k('Die Rebellin') == ['Die Rebellin'] and k('In Tarns Welt') == ['In Tarns Welt'] and k('Der Klang des Bösen') == ['Der Klang des Bösen']


def test_no_comma_is_left():
    f = lambda t: [v for _, f, _, v, _ in F.look(F.Book(t=t, ser=[('Dark Hill', '1')], raw={'title': t}, folder={}, out=[{'by': 'audible', 't': t, 'sub': '', 'au': [], 'ser': [('Dark Hill', '1')]}]))[0]]; assert f('Dark Hill, 1') == f('Dark Hill - 1') == f('Dark Hill #1') == ['Dark Hill']
