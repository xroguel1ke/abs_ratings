"""F2710-F2715: dramas of other houses in Graphic Audio (genres, title, junk series, cut text), 'Ms' in front of a reader, 'Row 01 - Title'. All books are made up."""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import abs_ratings as A, abs_series as S, ebook_meta as E, final_check as F, graphic_audio as G, main_fields as MF

LAD = [{'root': 'Genres', 'ladder': [{'id': '1', 'name': 'Literature & Fiction'}, {'id': '2', 'name': 'Horror'}]}, {'root': 'Genres', 'ladder': [{'id': '3', 'name': 'Arts & Entertainment'}, {'id': '4', 'name': 'Audio Performances & Dramatizations'}, {'id': '5', 'name': 'Dramatizations'}]}]


def want(b=None, p=None, w=None):
    b = {'title': 'Zero Hill', 'authors': ['A B'], 'readers': ['C D', 'E F'], 'genres': ['Audiobook'], 'series': [], 'folder': 'Zero Hill {Full Cast}', 'path': 'A B/Zero Hill {Full Cast}', 'text': '', 'sub': '', 'album': '', 'tags': {}, **(b or {})}
    p = {'asin': 'B1', 'title': 'Zero Hill', 'subtitle': '', 'publisher_name': 'Audible Originals', 'narrators': [{'name': 'C D'}], 'authors': [{'name': 'A B'}], 'language': 'english', 'publisher_summary': '', 'series': [], 'host': 'api.audible.com', 'category_ladders': LAD, 'runtime_length_min': 300, 'rating': {}, **(p or {})}
    return G.want(A, S, b, {'kind': 'other', 'pages': [], 'aud': [p], 'part': None, 'of': 1, 'label': None}, w, {}, {'pages': {}, 'audible': {}, 'books': {}, 'people': {}, 'wiki': {}})[0]


def test_genres_of_a_drama():
    assert want()['genres'] == ['Horror'] and want({'genres': ['Literature & Fiction, Horror']})['genres'] == ['Horror'] and want({'genres': []})['genres'] == ['Horror']
    g = want({'genres': ['Post-Apocalyptic']})['genres']; assert set(g) == {'Post Apocalyptic', 'Horror'} and want({'genres': g})['genres'] == g   # the library's name; the same in the next run
    assert want({'genres': ['Steampunk', 'Horror']})['genres'] == ['Horror', 'Steampunk'] or want({'genres': ['Steampunk', 'Horror']})['genres'] == ['Steampunk', 'Horror']   # its own stay
    w = {'title': 'Zero Hill', 'authors': ['A B'], 'series': [], 'genres': ['Fantasy'], 'year': '', 'sub': '', 'cast': [], 'publisher': ''}; assert want(w=w)['genres'] == ['Fantasy']   # the ordinary edition is here


def test_the_subtitle_stands_once():
    v = want({'title': 'Zero Hill: An Audible Original Drama'}, {'subtitle': 'An Audible Original Drama'}); assert (v['title'], v['subtitle']) == ('Zero Hill', 'An Audible Original Drama')
    v = want({'title': 'Zero Hill: Hillsitter 1', 'series': [('Hillsitter', '1')]}, {'subtitle': 'Hillsitter 1'}); assert v['title'] == 'Zero Hill' and 'subtitle' not in v
    assert want({'title': 'Zero Hill: The Musical'}, {'title': 'Zero Hill: The Musical', 'subtitle': 'A Drama of the Hills'})['title'] == 'Zero Hill: The Musical'
    assert want({'title': 'Zero Hill of the World'}, {'title': 'Zero Hill Of The World'})['title'] == 'Zero Hill of the World' and want({'title': 'ZERO HILL'})['title'] == 'Zero Hill'


def test_a_series_that_is_none():
    assert want({'series': [('Adult', '')]})['series'] == [] and want({'series': [('Adult', ''), ('Hill Row', '2')]})['series'] == [{'name': 'Hill Row', 'sequence': '2'}]
    for b, p in (({'series': [('Hill Row', '')]}, {}), ({'series': [('Adult', '2')]}, {}), ({'series': [('Adult', '')], 'path': 'A B/Adult/Zero Hill'}, {}), ({'series': [('Adult', '')]}, {'series': [{'title': 'Adult', 'sequence': ''}]})): assert want(b, p).get('series') != []
    b = {'title': 'T', 'path': 'x', 'folder': 'T', 'album': '', 'tags': {'tagGrouping': 'Adult'}, 'authors': []}; assert G.changes(A, b, {'series': [{'name': 'Adult'}]}, set(), {'series': []}, {}) == {'series': []}


def test_a_text_that_was_cut():
    full = '<p>' + 'The hill opens at night and nobody who walks in has ever come back. ' * 6 + '</p>'; own = 'The hill opens at night and nobody who walks in has ever come back. The hill opens at night and nobody...'; f = lambda t, **b: 'description' in want({'text': t, **b}, {'publisher_summary': full})
    assert f(own) and f('A short text of the file that says something else about the very same hill, more than a hundred characters long.', tags={'tagComment': 'A short text of the file that says something else about the very same hill, more than a hundred characters long.'})
    t_ = 'A short text of the file that says something else about the very same hill, with more than sixty letters.'; assert not f(t_ + ' And this I wrote behind it myself.', tags={'tagComment': t_})
    assert not f('My own words about this drama, which I typed into the field myself because I like it so much; do not touch.') and not f(G.text(A, full))


def test_the_word_of_address():
    assert MF.plain_names994(['Ms Kim Mai Hill', 'Mrs. Ada Row', 'Mr Brown', 'Mister X Y', 'Mr. Creepy Hill'], set(), readers={'kim mai hill', 'ada row', 'brown'}) == {'Ms Kim Mai Hill': 'Kim Mai Hill', 'Mrs. Ada Row': 'Ada Row'} and MF.plain_names994(['Mr. Creepy Hill'], set()) == {}
    assert MF.plain_names994(['Mrs. Humphry Hill'], set(), mc=False) == {} and MF.plain_names994(['Mrs. Ada Row'], {'Ada Row'}, mc=False) == {'Mrs. Ada Row': 'Ada Row'}
    assert A.name_key('Ms Kim Mai Hill') == A.name_key('Kim Mai Hill') and A.name_key('Mr Brown') != A.name_key('Brown') and A.name_key('Msgr Ada Row') != A.name_key('Ada Row') and E.person_key871('Ms Kim Hill') == E.person_key871('Kim Hill')
    G.READERS2714.clear(); assert G.cast(['Ms Kim Mai Hill', 'Full Cast']) == ['Ms Kim Mai Hill']; G.READERS2714.add('kimmaihill'); assert G.cast(['Ms Kim Mai Hill', 'Mr. Creepy Hill', 'Full Cast']) == ['Kim Mai Hill', 'Mr. Creepy Hill']; G.READERS2714.clear()


def test_series_and_number_before_the_title():
    b = lambda t='Readyrow 01 - Dark Autumn', no='01', q='1', ft='Dark Autumn', **k: F.look(F.Book(t=t, ser=[('Dark Autumn', q)], raw={'title': t}, folder={'t': ft, 'no': no, 'ser': 'Dark Autumn Books'}, au=['A B'], **k))[0]
    assert [(r, f, v) for r, f, _, v, _ in b()] == [('F2671', 'title', 'Dark Autumn')] and b(no='02') == [] and b(ft='Other Autumn') == [] and b(q='2', no='01') == []
    assert b(out=[{'by': 'hardcover', 't': 'Readyrow 01 - Dark Autumn', 'sub': '', 'au': [], 'ser': []}]) == []   # a source calls it so


def test_full_cast_in_a_phrase_and_the_folders_series():
    assert G.bare('Hill Alive: The Full Cast Audioplay')[0] == 'Hill Alive: The Full Cast Audioplay' and G.bare('Hill (Full-Cast Edition)')[0] == 'Hill' and G.bare('Hill - Full Cast')[0] == 'Hill' and G.bare('Hill {Full Cast}')[0] == 'Hill' and G.bare('Hill [Full Cast Dramatized Adaptation]')[0] == 'Hill'
    p = {'title': 'Hill Alive: The Full Cast Audioplay', 'series': [{'title': 'The Hillverse', 'sequence': '6'}, {'title': 'The Hill Saga', 'sequence': '1'}]}; path = 'A B/The Hill Saga/01 - Hill Alive - The Full Cast Audioplay'
    for t, s in (('Hill Alive: TheAudioplay', ('The Hillverse', '6')), ('Hill Alive: The Full Cast Audioplay', ('The Hill Saga', '1'))):
        v = want({'title': t, 'path': path, 'series': [s]}, p); assert v['title'] == 'Hill Alive: The Full Cast Audioplay' and v.get('series', [{'name': 'The Hill Saga', 'sequence': '1'}]) == [{'name': 'The Hill Saga', 'sequence': '1'}]
    assert want({'title': 'Hill Alive', 'path': 'A B/Hill Alive'}, p)['series'] == [{'name': 'The Hillverse', 'sequence': '6'}]


def test_dot_and_franchise():
    k = lambda **x: {f: v for _, f, _, v, _ in F.look(F.Book(raw={}, folder={}, **x))[0]}; o = [{'by': 'audible', 't': 'The Fall of H.I.L.L.', 'sub': '', 'au': [], 'ser': [('The Fall of H.I.L.L.', '1')]}]
    assert k(t='The Fall of H.I.L.L.', ser=[('The Fall of H.I.L.L', '1')], out=o) == {'series': [('The Fall of H.I.L.L.', '1')]} and k(t='The Fall of H.I.L.L.', ser=[('The Fall of H.I.L.L.', '1')], out=o) == {}
    assert k(t='Tarn', ser=[('Hill Row', '1')], out=[{**o[0], 't': 'Tarn', 'ser': [('Hill Row.', '1')]}]) == {}   # no abbreviation
    w = dict(t='Shadows', ser=[('World of Hills', '17')], world=lambda n: n == 'World of Hills')
    assert k(sub='World of Hills: Shadowlands', **w) == {'subtitle': ''} and k(sub='World of Hills', **w) == {'subtitle': ''} and k(sub='World of Hills: How the Old Kings Fell Into Ruin', **w) == {} and k(sub='The Fall of Tarn', **w) == {}
    assert k(t='Shadows', ser=[('Hill Row', '1')], sub='Hill Row: Shadowlands') == {}


def test_the_label_of_a_lone_first_volume():
    k = lambda t='Hill Fall: Book 1', q='1', **x: {f: v for _, f, _, v, _ in F.look(F.Book(t=t, ser=[('Hill Fall', q)], raw={'title': t}, folder={'t': 'Hill Fall', 'no': '01', 'ser': 'Hill Fall'}, out=[{'by': 'audible', 't': t, 'sub': '', 'au': [], 'ser': [('Hill Fall', q)]}], **x))[0]}
    assert k() == k('Hill Fall, Book One') == k('Hill Fall - Band 1') == {'title': 'Hill Fall'}
    assert k(labelled=lambda n: 1) == k('Hill Fall, Vol. 1') == k('Hill Fall: Volume 1') == k('Hill Fall: Book 2', '2') == k('Hill Fall: Book 10', '10') == {} and k('Tarn: Book 1') == {}
    late = lambda t, raw, out, n=1: {f: v for _, f, _, v, _ in F.look(F.Book(t=t, ser=[('Hill Fall', '1')], raw={'title': raw}, folder={}, out=[{'by': 'audible', 't': out, 'sub': '', 'au': [], 'ser': [('Hill Fall', '1')]}], labelled=lambda _: n))[0]}   # volume 2 came later
    assert late('Hill Fall', 'Hill Fall: Book 1', 'Hill Fall: Book 1') == {'title': 'Hill Fall: Book 1'} and late('Hill Fall: Book 1', 'Hill Fall: Book 1', 'Hill Fall: Book 1') == {} == late('Hill Fall', 'Hill Fall: Book 1', 'Hill Fall: Book 1', 0)
    assert late('Hill Fall', 'Hill Fall: Book 1', 'Hill Fall') == late('Hill Fall', 'Hill Fall', 'Hill Fall: Book 1') == {}   # only what the file and a source write


def test_who_is_known_as_a_reader(monkeypatch):
    monkeypatch.setattr(A, 'SOURCE_STATE', {'a_1': {'aud': {'narrators_raw': ['Kim Mai Hill', 'Ms Ada Row']}}, 'a_2': {'aud': {'narrators_raw': None}}})
    r = MF.readers2714(A, [('a_1', 'a', {}, {'narratorName': 'Carl Dorn, Eva Row'}, []), ('a_2', 'a', {}, {}, []), ('e_1', 'e', {}, {'narratorName': 'Nobody Else'}, [])], {'a_1', 'a_2'})
    assert {'kim mai hill', 'ms ada row', 'carl dorn', 'eva row'} <= r and 'nobody else' not in r and 'ada row' not in r
