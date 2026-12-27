"""F2733-F2737: imports of 2026-12-27 in the library Graphic Audio: a comic publisher as series, the form as genre, broken brackets, the words in front of a title, a production sold by another house. All books are made up."""
import os, sys
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import abs_ratings as A, abs_series as S, graphic_audio as G

ST = lambda: {'catalog': {'rows': []}, 'pages': {}, 'audible': {}, 'books': {}, 'people': {}, 'wiki': {}}


def book(title, series=(), genres=(), folder='', au=('Ada Quill',), minutes=100):
    return {'title': title, 'authors': list(au), 'readers': ['Full Cast'], 'genres': list(genres), 'series': [(s, q) for s, q in series], 'folder': folder or title, 'path': f'Ada Quill/{folder or title}', 'text': '', 'sub': '', 'album': '', 'tags': {}, 'asin': '', 'min': minutes, 'say': '', 'ga': True, 'shop': True, 'size': [minutes * 60, 1, 'x']}


def page(title, series='', genre='Horror', text='A hill opens at night.', au=('Ada Quill',)): return {'title': title, 'series': series, 'date': '2021-01-01', 'authors': list(au), 'min': 100, 'isbn': '9780000000001', 'genre': genre, 'text': text, 'cast': ['Bea Row', 'Cy Tarn'], 'c': '2021', 'p': '2021'}
def product(title, **k): return {'asin': 'B1', 'title': title, 'subtitle': None, 'publisher_name': 'GraphicAudio', 'narrators': [{'name': 'Bea Row'}], 'authors': [{'name': 'Ada Quill'}], 'language': 'english', 'publisher_summary': '', 'series': None, 'host': 'api.audible.com', 'category_ladders': [], 'runtime_length_min': 100, 'rating': {}, **k}


def want(b, label, pages=(), aud=()):
    """The values of two runs, one after the other: the second must write nothing."""
    hit = {'kind': 'ga', 'pages': list(pages), 'aud': list(aud), 'part': None, 'of': 1, 'label': {'part': None, 'of': 1, 'no': None, 'series': None, **label}}; v = G.want(A, S, b, hit, None, {}, ST())[0]
    c = {**b, 'title': v.get('title', b['title']), 'series': [(x['name'], x['sequence'] or '') for x in v['series']] if 'series' in v else b['series'], 'genres': v.get('genres', b['genres'])}; z = G.want(A, S, c, hit, None, {}, ST())[0]
    assert all(z.get(f, v.get(f)) == v[f] for f in ('title', 'genres') if f in v) and [(x['name'], x['sequence'] or '') for x in z.get('series', [])] in ([], c['series']); return v


def test_a_comic_publisher_is_no_series_and_the_form_no_genre():
    p = page('Deep Hills', 'Vault Comics', 'Comics', 'GraphicAudio and Hollow Lane are proud to present DEEP HILLS!'); f = lambda s, g=('Comics',): want(book('Deep Hills', s, g), {'title': 'Deep Hills'}, [p])
    v = f([('Vault Comics', '')]); assert v['series'] == [] and v['genres'] == []
    assert f([('Hollow Lane', '')])['series'] == [] and f([('Archie Comics', ''), ('Hill Row', '2')])['series'] == [{'name': 'Hill Row', 'sequence': '2'}] and f([], ['Graphic Novel', 'Horror'])['genres'] == ['Horror']
    for s in ([('Detective Comics', '')], [('Action Comics', '')], [('Vault Comics', '3')], [('Hill Row', '')], []): assert 'series' not in f(s)
    assert 'genres' not in f([], ['Horror']) and want(book('Deep Hills', (), ['Comics']), {'title': 'Deep Hills'}, [page('Deep Hills')])['genres'] == ['Horror']


def test_a_broken_bracket_and_the_commas():
    t = "Rat Hill, Jurassic Hill and The Devil's Row"; l = {'series': 'One Hill Fits All', 'title': "Rat Hill Jurassic Hill and The Devil's Row"}; a = product(t + ' [Dramatized Adaptation]', series=[{'title': 'One Hill Fits All [Dramatized}', 'sequence': '1-3'}])
    for n in ('One Hill Fits All [Dramatized}', 'One Hill Fits All'):
        v = want(book(t + ' [GraphicAudio]', [(n, '')]), l, [page(t, 'Stand-Alone Title')], [a]); assert v['title'] == t and v['series'] == [{'name': 'One Hill Fits All', 'sequence': '1-3'}]
    assert want(book('Rat Hill', [('Hill Row [Dramatized}', '4')]), {'title': 'Rat Hill'}, [page('Rat Hill')])['series'] == [{'name': 'Hill Row', 'sequence': '4'}]
    assert want(book('Rat Hill'), {'title': 'Rat Hill'}, [page('RAT, Hill')])['title'] == 'Rat Hill'   # the same letters only


@pytest.mark.parametrize('t', ['Hill (Dramatized)', 'Hill [Dramatized}', 'Hill [Dramatised]', 'Hill (Dramatized Adaptation)'])
def test_the_form_in_brackets(t): assert G.bare(t)[0] == 'Hill' and G.bare('The Dramatized Hill')[0] == 'The Dramatized Hill' and G.bare('Hill: Dramatized for Radio')[0] == 'Hill: Dramatized for Radio'


def test_the_words_in_front_of_the_title():
    a = product('HillNuts Mission One: The Plant Hill (Dramatized)', series=[{'title': 'HillNuts', 'sequence': '1'}]); v = want(book('HillNuts Mission One: The Plant Hill (Dramatized)', [('HillNuts', '1')]), {'series': 'HillNuts Mission One', 'title': 'The Plant Hill (Dramatized)'}, (), [a])
    assert v['title'] == 'HillNuts Mission One: The Plant Hill' and v['series'] == [{'name': 'HillNuts', 'sequence': '1'}]
    a = product('Tarnhead the Hunger: Volume 1', series=[{'title': 'Tarnhead the Hunger', 'sequence': '1'}]); l = {'series': 'Tarnhead', 'title': 'The Hunger Volume 1'}
    for t in ('Tarnhead the Hunger: Volume 1 [Dramatized Adaptation]', 'The Hunger Volume 1'): assert want(book(t, [('Tarnhead the Hunger', '1')]), l, [page('Tarnhead: The Hunger Volume 1', 'Archie Comics')], [a])['title'] == 'Tarnhead: The Hunger Volume 1'
    a = product('Hill Row: The Plant Hill', series=[{'title': 'The Hill Row', 'sequence': '1'}]); assert want(book('The Plant Hill', [('Hill Row', '1')]), {'series': 'Hill Row', 'title': 'The Plant Hill'}, [page('The Plant Hill')], [a])['title'] == 'The Plant Hill'   # its own series


def test_its_production_sold_by_another_house(monkeypatch):
    p = product('The Hillmen: Everybody Wants to Rule the Hill', publisher_name='Marvel', publisher_summary='<p>Only the Hillmen can stop them.</p><p>GraphicAudio®Production. </p>', authors=[{'name': 'Ada Quill'}, {'name': 'Marvel'}], runtime_length_min=369)
    b = book('Hillmen - Everybody Wants To Rule The Hill (Graphic Audio)', minutes=372); asked = lambda q: lambda A_, st, t, a, host='api.audible.com', keep=None, of='': [x for x in ([q] if of else []) if not keep or keep(x)]   # the first question was answered before the rule and is kept as empty
    monkeypatch.setattr(G, 'ask', asked(p)); h = G.find(A, b, ST()); assert h['kind'] == 'ga' and G.own_house(h) is h
    monkeypatch.setattr(G, 'artist', lambda *a: False); v = G.want(A, S, b, h, None, {}, ST())[0]; assert v['title'] == 'The Hillmen: Everybody Wants to Rule the Hill' and v['publisher'] == G.NAME and v['authors'] == ['Ada Quill']
    for q in ({**p, 'publisher_summary': 'Read by fans of GraphicAudio. A production of the hill.'}, {**p, 'runtime_length_min': 300}, {**p, 'authors': [{'name': 'Bo Else'}]}): monkeypatch.setattr(G, 'ask', asked(q)); assert G.find(A, b, ST())['kind'] == 'none'


def test_review_what_is_no_house():
    a = lambda s: [product('Deep Hills', series=[{'title': s, 'sequence': None}])]; p = [page('Deep Hills')]; f = lambda s, aud=(): want(book('Deep Hills', [(s, '')]), {'title': 'Deep Hills'}, p, aud).get('series')
    for s in ('Titan', 'Vault', 'Image', 'Boom', 'Dynamite', 'The Marvel Hill'): assert f(s) is None, s   # a word alone is a row's name
    for s in ('Marvel', 'DC Comics', 'Titan Comics', 'Dark Horse', 'Hill Publishing', 'Oni Press'): assert f(s) == [], s
    assert f('The Hill Press', a('The Hill Press')) is None and f('The Hill Press') == []   # Audible has the row
    # an author who sells his own book is no house; a house that is the only author stays
    q = lambda pub, *au: G.want(A, S, book('Hill', au=au), {'kind': 'ga', 'pages': [], 'aud': [product('Hill', publisher_name=pub, authors=[{'name': n} for n in au])], 'part': None, 'of': 1, 'label': {'title': 'Hill', 'series': None, 'no': None}}, None, {}, {**ST(), 'people': {G.name(n): ['writer'] for n in au}})[0].get('authors')
    assert q('Ada Quill', 'Ada Quill', 'Bo Else') == ['Ada Quill', 'Bo Else'] and q('Marvel', 'Ada Quill', 'Marvel') == ['Ada Quill'] and q('DC', 'DC') == ['DC']
    m = lambda t: bool(G.RE_MADE2737.search(t)); assert m('The end. GraphicAudio®Production.') and m('A GraphicAudio production') and not m('Also available as a GraphicAudio production') and not m('Read by fans of GraphicAudio. A production')


def test_a_genre_before_none(monkeypatch):
    from types import SimpleNamespace as N
    b = book('Deep Hills', (), ['Graphic Novel']); hit = {'kind': 'ga', 'pages': [page('Deep Hills', genre='Comics')], 'aud': [], 'label': {'title': 'Deep Hills'}}; asked = []
    f = lambda tags, slug='deep-hills': (monkeypatch.setattr(G, 'hc_work', lambda *a: {'slug': slug} if slug else {}), G.hc_genres2738(A, N(hc_ask760=lambda q, v: asked.append(v) or (None if tags is None else {'books': [{'cached_tags': {'Genre': [{'tag': t, 'count': n} for t, n in tags]}}]})), S, ST(), b, hit))[1]
    assert f([('Comics', 5), ('Horror', 2), ('Fantasy', 1), ('Graphic Novels', 4)]) == ['Horror'] and f([('Horror', 1), ('Fantasy', 1), ('Mystery', 1)]) == ['Horror', 'Fantasy'] and f([('Comics', 5), ('Wishlist', 9)]) == [] == f([]) and f(None) is None
    n = len(asked); monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True); monkeypatch.setitem(A.HC_STATE, 'disabled', ''); assert f([], '') == []; monkeypatch.setitem(A.HC_STATE, 'disabled', 'budget'); assert f([], '') is None and len(asked) == n


from test_f1970_graphic_audio import w, soul  # noqa: E402,F401  the made-up shop and ABS


@pytest.mark.parametrize('told,want_', [(['Horror'], ['Horror']), ([], []), (None, ['Comics'])])
def test_the_whole_step_asks_before_it_leaves_none(w, monkeypatch, told, want_):
    import re
    soul(w, mins=190, path="Brandon Sanderson - The Emperors Soul (GraphicAudio)"); w.prods = []; w.pages['soul.html'] = re.sub(r'Genre: [^<]*', 'Genre: Comics', w.pages['soul.html']); w.its['a']['media']['metadata']['genres'] = ['Comics']
    asked = []; monkeypatch.setattr(G, 'hc_genres2738', lambda *a: asked.append(1) or told); w.run(); assert w.m('a')['genres'] == want_ and asked == [1]
    w.wrote.clear(); w.run(); assert not any('genres' in u for _, u in w.wrote) and len(asked) == (2 if told is None else 1)   # quiet; only without an answer it is asked again
