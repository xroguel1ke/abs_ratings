"""F2780-F2783: what the first live run of F2739 left over: novels without a rating, one vote for 'Comics', the title without the words in front, the year of the CD, 'X Novel' as a series. All books are made up."""
import pytest
import abs_ratings as A, ebook_meta as E, graphic_audio as G
from test_f1970_graphic_audio import GA, item, prod, w  # noqa: F401
from test_f2739_licence_over import TEXT, drama, fresh, hc, quiet  # noqa: F401

FOLDER = 'Hill-Men - Days of the Tunnel [Dramatized Adaptation] {Full Cast}'; TAG = 'Astonishing Hill-Men - Days of the Tunnel (Graphic Audio)'


def shelf(hc, *rows):
    known = E._SHELF762; known.clear(); E.shelf762 = lambda k, v: known.setdefault((k, tuple(v)), [{'subtitle': '', 'authors': ['Ada Quill'], 'val': None, 'count': 0, 'series': [], **r} for r in rows])


def test_a_novel_nobody_rated(w, hc, monkeypatch):
    monkeypatch.setattr(E, 'shelf762', E.shelf762); comic = {'tags': [('Comics', 90)], 'text': TEXT}; hc['rec'] = {'c': comic, 'n': comic}
    shelf(hc, {'title': 'Final Hill', 'slug': 'c', 'val': 4.0, 'count': 900}, {'title': 'Final Hill', 'slug': 'n', 'range': 'Novelization'})
    drama(w, 'Final Hill [Dramatized Adaptation]'); w.run(); m = w.m('a'); assert (m['title'], m['publisher']) == ('Final Hill', 'GraphicAudio') and 'old mayor' in m['description'] and 'Hardcover' not in m['description'] and quiet(w) and quiet(w)
    shelf(hc, {'title': 'Final Hill', 'slug': 'c', 'val': 4.0, 'count': 900}); fresh(w); drama(w, 'Final Hill [Dramatized Adaptation]'); w.run(); assert not w.m('a')['publisher'] and not w.m('a')['description']


def test_one_vote_makes_no_comic():
    r = lambda text='', *tags: G.comic2739({'title': 'Iron Hill!', 'description': text, 'cached_tags': {'Genre': [{'tag': t, 'count': n} for t, n in tags]}})
    assert not r('', ('Comics', 1), ('Adventure', 1), ('Fantasy', 1)) and r('', ('Comics', 1)) and r('', ('Comics', 2), ('Fantasy', 1)) and r('', ('Comics', 3), ('Fantasy', 3)) and not r('This novel gives us insights.', ('Comics', 9))
    assert r('This graphic novel shows the hill.') and r('This original graphic novel shows the hill.')


def test_title_and_genres_need_no_record(w, hc):
    drama(w, 'Hill-Man: Inferno [Dramatized Adaptation]', genres=('Audiobook',)); w.run(); m = w.m('a'); assert (m['title'], m['subtitle'], m['genres'], m['publisher']) == ('Hill-Man: Inferno', 'Dramatized Adaptation', [], None) and not m['description'] and quiet(w) and quiet(w)
    fresh(w); drama(w, 'Hill-Man: Inferno', 'Hill-Man - Inferno [Dramatized Adaptation]', genres=('Horror', 'DC Comics', 'Audiobook')); w.run(); assert w.m('a')['genres'] == ['Horror'] and quiet(w)
    fresh(w); drama(w, 'Hill-Man: Inferno [Dramatized Adaptation]'); w.its['a']['media']['tags'] = ['lock_title', 'lock_genres']; w.run(); assert not any(f in u for _, u in w.wrote for f in ('title', 'genres'))


def test_the_novel_read_aloud_proves_the_book(w, hc):
    w.prods = [prod('B0READ', 'Iron Hill!', 1002, authors=('Ada Quill',), narrators=('Cy Low',), pub='Hill House')]; w.prods[0]['publisher_summary'] = TEXT
    drama(w, 'Iron Hill! [Dramatized Adaptation]'); w.run(); m = w.m('a'); assert m['publisher'] == 'GraphicAudio' and 'old mayor' in m['description'] and not m['asin'] and quiet(w)


def test_the_record_without_the_words_in_front(w, hc, monkeypatch):
    monkeypatch.setattr(E, 'shelf762', E.shelf762)
    for series, ok in (([('Hill-Men', '3')], True), ([], False)):
        shelf(hc, {'title': 'Days of the Tunnel', 'slug': 'd', 'val': 4.0, 'count': 9, 'series': series}); fresh(w); drama(w, 'Hill-Men - Days of the Tunnel (Graphic Audio)'); w.run(); assert (w.m('a')['genres'] == ['Horror']) is ok and w.m('a')['title'] == 'Hill-Men: Days of the Tunnel' and quiet(w)


def shop(w, *ps):
    import requests; old = requests.get; R = type(old('https://www.graphicaudio.net/none'))
    def get(url, params=None, **k):
        if 'audible' in url and (params or {}).get('title'): return R({'products': [p for p in ps if params['title'].lower() in p['title'].lower()]})
        return old(url, params=params, **k)
    return get


@pytest.mark.parametrize('mins, tag, found', [(292, TAG, True), (283, TAG, True), (320, TAG, False), (292, 'Astonishing Hill-Men - Days of the Tunnel', False), (284, 'Astonishing Hill-Men - Days of the Tunnel', True)])
def test_the_product_under_the_folders_title(w, hc, monkeypatch, mins, tag, found):
    p = prod('B0HILL', 'Hill-Men: Days of the Tunnel', 283, authors=('Ada Quill', 'Marvel'), narrators=('Bea Row',), pub='Marvel', rel='2019-09-03', c=''); p['publisher_summary'] = f'<p>{TEXT}</p><p>This GraphicAudio® Production is adapted from the graphic novel by Bo Else.</p>'
    q = prod('B0GIFT', 'Astonishing Hill-Men: Gifted', 292, authors=('Ada Quill',), pub='Marvel'); import requests; monkeypatch.setattr(requests, 'get', shop(w, p, q))
    drama(w, tag, FOLDER, mins); w.run(); m = w.m('a'); assert (m['asin'] == 'B0HILL') is found
    if found: assert m['title'] == 'Hill-Men: Days of the Tunnel' and 'old mayor' in m['description']
    assert quiet(w) and quiet(w)


DISC = {'title': 'Iron Hill Prose Novel', 'author_name': ['Ada Quill'], 'publisher': ['GraphicAudio'], 'publish_date': ['Mar 01, 2013']}


@pytest.mark.parametrize('disc, year', [({}, '2013'), ({'publish_date': ['2013']}, '2019'), ({'publish_date': ['Mar 01, 2018']}, '2019'), ({'publish_date': ['May 1, 2001']}, '2019'), ({'publisher': ['GraphicAudio', 'Hill House']}, '2019'), ({'publisher': ['Brand: GraphicAudio', 'GraphicAudio']}, '2013'),
                                        ({'title': 'Iron Hill - Part 1'}, '2019'), ({'title': 'Iron Hill 2'}, '2019'), ({'author_name': ['Bo Else']}, '2019'), ({'publish_date': ['2013-03-01', 'Jul 01, 2012']}, '2012')])
def test_the_year_of_the_cd(w, hc, disc, year):
    w.discs = [{**DISC, **disc}]; w.prods = [prod('B0IRON', 'Iron Hill', 300, authors=('Ada Quill', 'Marvel'), pub='Marvel', rel='2019-09-03', c='©2019 Marvel (P)2019 Marvel')]
    drama(w, 'Iron Hill (Graphic Audio)'); w.run(); assert w.m('a')['publishedYear'] == year and quiet(w) and len([a for a in w.asked if 'openlibrary' in a]) == 1


def test_open_library_is_away(w, hc):
    w.discs = [DISC]; w.down = ['openlibrary']; w.prods = [prod('B0IRON', 'Iron Hill', 300, authors=('Ada Quill',), pub='Marvel', rel='2019-09-03', c='')]; drama(w, 'Iron Hill (Graphic Audio)'); w.run(); assert w.m('a')['asin'] == 'B0IRON' and w.m('a')['publishedYear'] == '2019'
    w.down = []; w.run(); assert w.m('a')['publishedYear'] == '2013' and quiet(w)


def test_the_word_novel_behind_a_series():
    for a, b in (('Rylee Adamson Novel', 'Rylee Adamson'), ('The Kingsbridge Novels', 'The Kingsbridge Novels'), ('A Hill Row Novel', 'A Hill Row Novel'), ('Great Graphic Novel', 'Great Graphic Novel'), ('My Light Novel', 'My Light Novel'), ('Novel', 'Novel'), ('First Novel', 'First Novel'), ('Hill Row Series', 'Hill Row')): assert G.aside(a) == b, a


@pytest.mark.parametrize('tags, pub, year', [(dict(tagAlbum='Iron Hill (Graphic Audio)', tagDate='2014'), 'Marvel', '2014'), (dict(tagTitle='Iron Hill [GraphicAudio]', tagDate='2014-05-02'), 'Marvel', '2014'), (dict(tagTitle='Iron Hill [GraphicAudio]', tagDate='2014'), 'DC Comics', '2019'), (dict(tagTitle='Iron Hill [GraphicAudio]', tagDate='2012'), 'Marvel', '2019'), (dict(tagAlbum='Iron Hill', tagDate='2014'), 'Marvel', '2019'), (dict(tagAlbum='Iron Hill (Graphic Audio)', tagDate='2014'), 'GraphicAudio', '2019'),
                                             (dict(tagAlbum='Iron Hill (Graphic Audio)', tagDate='2018'), 'Marvel', '2019'), (dict(tagAlbum='Iron Hill (Graphic Audio)', tagDate='1998'), 'Marvel', '2019'), (dict(tagAlbum='Iron Hill (Graphic Audio)'), 'Marvel', '2019'), (dict(tagAlbum='Iron Hill (Graphic Audio)', tagDate='2021'), 'Marvel', '2019')])
def test_the_year_of_a_rip_the_comic_house_sells(w, hc, tags, pub, year):
    w.prods = [prod('B0IRON', 'Iron Hill', 300, authors=('Ada Quill', 'Marvel'), pub=pub, rel='2019-09-03', c='')]; drama(w, 'Iron Hill (Graphic Audio)'); w.its['a']['media']['audioFiles'][0]['metaTags'] = dict(tags); w.run(); assert w.m('a')['publishedYear'] == year and quiet(w)
    w.discs = [DISC]; w.its['a']['media']['metadata']['publishedYear'] = None; fresh_ = w.its['a']; fresh(w); w.its['a'] = fresh_; w.run(); assert w.m('a')['publishedYear'] == '2013' and quiet(w)   # Open Library's CD first


def test_a_series_never_carries_the_publisher():
    v, _ = G.want(A, __import__('abs_series'), {**G.facts(item('a', 'Shizz', 300, authors=('Ada Quill',), series=[('Hill Saga [GraphicAudio]', '0')]))}, {'kind': 'ga', 'part': None, 'of': 1, 'pages': [], 'aud': [{**prod('B0', 'Shizz', 300, authors=('Ada Quill',)), 'host': 'api.audible.com'}], 'label': G.label('Shizz')}, None, {}, {'pages': {}, 'audible': {}, 'people': {}, 'books': {}})
    assert v['series'] == [{'name': 'Hill Saga', 'sequence': '0'}]


def test_a_story_is_no_reader(monkeypatch):
    monkeypatch.setattr(G, 'READERS2714', set()); q = {'title': 'Shizz', 'series': 'Hill Team Universe', 'text': '"Dead Men"<br />\n"Hill Team: The Holiday Special"<br /> "Danny Gavigan" is a story here', 'cast': ['The Holiday Special', 'Danny Gavigan', 'Bea Row']}; st = {'pages': {'a': q, 'b': {'cast': ['Danny Gavigan']}}, 'audible': {}}
    f = lambda st=st, q=q: G.no_story2785(st, {'pages': [q], 'aud': []}, q['cast']); assert f() == ['Danny Gavigan', 'Bea Row']
    assert f({**st, 'pages': {**st['pages'], 'c': {'cast': ['The Holiday Special']}}}) == q['cast'] and f(q={**q, 'text': 'The Holiday Special is not quoted'}) == q['cast']
    assert G.no_story2785(st, {'pages': [], 'aud': [{'title': 'The Holiday Special', 'publisher_summary': None}]}, ['The Holiday Special', 'Bea Row']) == ['Bea Row']


def test_one_page_of_a_set_names_too_few_hours():
    f = G.hours2786; assert f(3114, [600, 600, 300, 660, 600]) == 3060 and f(2760, [600, 600, 300, 660, 600]) == 2760   # the file has the short part, too
    assert f(3775, [600, 600, 300, 660, 600]) == 2760 and f(2400, [600, 600, 300, 660, 600]) == 2760 and f(1200, [600, 300]) == 900 and f(3114, [600, 300, 300, 660, 600]) == 2460


# ---- review of a97d (2026-12-27)
def test_an_empty_record_nobody_rated_proves_nothing(w, hc, monkeypatch):
    monkeypatch.setattr(E, 'shelf762', E.shelf762); hc['rec'] = {'c': {'tags': [('Comics', 90)], 'text': TEXT}, 'n': {'tags': [], 'text': ''}}
    shelf(hc, {'title': 'Final Hill', 'slug': 'c', 'val': 4.0, 'count': 900}, {'title': 'Final Hill', 'slug': 'n'}); drama(w, 'Final Hill [Dramatized Adaptation]'); w.run(); assert not w.m('a')['publisher']


def test_what_an_unrated_record_says_itself():
    f = G.novel2780; assert not f({'title': 'Hill'}) and not f({'title': 'Hill', 'cached_tags': {'Genre': [{'tag': 'Comics', 'count': 1}, {'tag': 'Fantasy', 'count': 1}]}})
    assert f({'title': 'Hill', 'description': 'The original novel by Ada Quill.'}) and f({'title': 'Hill', 'cached_tags': {'Genre': [{'tag': 'Science Fiction', 'count': 2}]}}) and not f({'title': 'Hill', 'description': 'Collects Hill #1-6'})


def test_the_year_of_the_tag_is_not_the_books():
    b = {'tags': {'tagYear': '2014', 'tagTitle': 'Iron Hill (Graphic Audio)', 'tagAlbum': ''}, 'title': 'Iron Hill', 'authors': ['Ada Quill']}; hit = lambda c='': {'kind': 'ga', 'pages': [], 'part': None, 'label': {}, 'aud': [{'publisher_name': 'Marvel', 'title': 'Iron Hill', 'release_date': '2019-09-03', 'copyright': c}]}
    y = lambda w_=None, wiki='', c='': G.years(b, hit(c), w_, wiki)['audio']['y']; assert y() == '2014' and y(c='\u00a92014 Marvel (P)2019 Marvel') == '2019' and y(wiki='2014') == '2019' and y({'year': '2014'}) == '2014' and y({'year': '2013'}) == '2014'


@pytest.mark.parametrize('text', ['"A fine book." Bea Row "Great."', 'A 12" record. "Hill" Bea Row "Great."', 'With "starring: Bea Row" on the cover', '\u201cGreat!\u201d \u2013 Bea Row \u201cMore\u201d', '<a href="x">Bea Row</a> "Hill"'])
def test_a_reader_between_two_quotes_stays(text): assert G.no_story2785({'pages': {}, 'audible': {}}, {'pages': [{'title': 'Hill', 'text': text}], 'aud': []}, ['Bea Row', 'Cy Low']) == ['Bea Row', 'Cy Low']


def test_one_author_with_and_without_his_middle_initial(w, hc):
    f = G.writer2789; assert f('Robert R. McCammon', 'Robert McCammon') and f('Iain Banks', 'Iain M. Banks') and f('Ada Quill', 'ada quill')
    assert not f('John A. Smith', 'John B. Smith') and not f('J. R. Ward', 'J. Ward') and not f('Mary Ann Quill', 'Mary Quill') and not f('John A. Smith', 'Joan Smith') and not f('', '')
    w.prods = [prod('1648791883', 'I Travel By Hill [Dramatized Adaptation]', 182, authors=('Ada Quill',), rel='2020-10-28', c='(P)2014 Graphic Audio, LLC')]
    drama(w, 'I Travel By Hill [Dramatized Adaptation]'); w.its['a']['media']['metadata'].update(authors=[{'name': 'Ada R. Quill'}], asin='1648791883'); w.its['a']['media']['duration'] = 181 * 60; w.its['a']['relPath'] = w.its['a']['path'] = 'Ada R. Quill/I Travel By Hill [Dramatized Adaptation] {Full Cast}'
    w.run(); m = w.m('a'); assert m['title'] == 'I Travel by Hill' and m['publisher'] == 'GraphicAudio' and m['publishedYear'] == '2014' and [a['name'] for a in m['authors']] == ['Ada R. Quill']
