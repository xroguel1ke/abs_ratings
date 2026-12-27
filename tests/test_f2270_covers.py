"""F2270 - F2275 (2026-12-26): Audible's book covers, cream strips at the sides, a magazine's and a stranger's cover, small covers searched again, the mark of the stopgap. Letterings: read from the real covers."""
import json, os, sys, time
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from PIL import Image
import abs_ratings as A
import ebook_meta as E
from test_f1180_cover_text import CT, clean, book  # noqa: F401
from test_f896_side_bars import LIB, EB, art, jpg, light, world  # noqa: F401
from test_f1120_review_corrections import IT, cov  # noqa: F401

CREAM = (247, 246, 225)


def strips(n=60, bg=CREAM, size=900, seed=3):
    im = Image.new('RGB', (size, size), bg); im.paste(art(size - 2 * n, size, seed), (n, 0)); return im


# ---- F2271
@pytest.mark.parametrize('n', [30, 60, 200])
def test_cream_strips_at_the_sides_get_dark(n):
    d = jpg(strips(n)); assert E.cover_verdict896(d) == 'white bars'; out = E.dark_bars896(d)
    im = Image.open(__import__('io').BytesIO(out)); assert im.size == (900, 900) and light(out) < 200 and E.dark_bars896(out) is None
    a, b = im.convert('RGB').getpixel((450, 40)), strips(n).getpixel((450, 40)); assert max(abs(x - y) for x, y in zip(a, b)) < 12  # the picture stands as before, not turned


def test_no_strips():
    assert not E.light_sides2271(art(900, 900)) and not E.light_sides2271(strips(60, (120, 30, 30)))
    im = strips(60); im.paste((20, 20, 20), (10, 300, 40, 340)); assert not E.light_sides2271(im)  # something is printed there
    im = strips(60); im.paste(CREAM, (60, 200, 300, 700)); assert not E.light_sides2271(im)  # the ground runs into the picture: its own design


def test_the_known_side_bars_are_opened_once_more(world):
    d = jpg(strips(200)); world['add']('i1', 'City of Golden Shadow', d, author='Tad Williams', asin='B1', narratorName='G N'); A.COVER_STATE['i1'] = 'B1@orig'
    json.dump({'i1': {'v': 'side bars', 'a': 'B1@orig', 'w': 2, 'tb': 1, 'b9': 1, 'h': CT.md5(d), 'n': 1, 't': int(time.time())}}, open(world['tmp'] / E.STATE853, 'w'))
    assert world['run']() == {'set': 1} and light(world['cov']['i1']) < 200 and A.COVER_STATE['i1'] == 'B1@orig'
    assert world['run']() == {} and not world['posts'] and not world['asked']


def test_the_stopgap_of_an_ebook_gets_dark_strips():
    im = Image.new('RGB', (1000, 1500), (90, 90, 90)); im.paste(strips(60, size=1000).transpose(2), (0, 250)); d = E.dark_art2271(jpg(im))
    assert E.image_size742(d) == (1000, 1500) and E.dark_art2271(d) is None and E.dark_art2271(jpg(art(1000, 1500))) is None and E.dark_art2271(jpg(im.resize((900, 1350)))) is None
    assert E._img750(E.portrait_from_square750(jpg(strips(60, size=1000)))).getpixel((10, 700)) != CREAM


# ---- F2270
def test_audibles_book_cover_gives_way_to_a_square_one(world):
    cur = jpg(art(660, 1000)); world['add']('i1', 'Pompeii', cur, author='Robert Harris', asin='B1', narratorName='John Lee'); A.COVER_STATE['i1'] = 'B1@orig'
    json.dump({'i1': {'a': 'B1@orig', 'w': 2, 'tb': 1, 'ts': 1}}, open(world['tmp'] / E.STATE853, 'w'))
    assert world['run']() == {'set': 1} and world['state']()['i1']['v'] == 'side bars' and world['cov']['i1'] == E.squared3020(cur); assert world['run']() == {} and not world['asked']  # searched like the others: again after 7 days
    world['age']('i1', 8); d = world['shop']('audiobook', 'Pompeii', art(1500, 1500, 5), author='Robert Harris', desc='Read by John Lee. This is the story of the man who was in the city and that he had with him all of the things for the war.')
    assert world['run']() == {'set': 1} and world['cov']['i1'] == d and A.COVER_STATE['i1'] == 'B1@orig'; assert world['run']() == {} and not world['posts']


# ---- F2272
CROWS = [["ISSUE10", 92, 874, 62, 27], ["COM", 69, 447, 145, 196], ["ANTHONY RYANIJESSE BULLINGTON", 95, 499, 857, 36], ["DEBORAH A.WOLFIJOHN GWYNNE", 96, 498, 895, 36], ["MATTHEW CROPLEY", 95, 494, 932, 35], ["ISSN:2204-4655", 98, 881, 980, 23]]


def test_the_cover_of_a_magazine():
    b = book('The Lady of Crows', 'Anthony Ryan'); assert CT.judge(CROWS, b)[0] == 'other book' and CT.judge(CROWS[:-1], b) == ('other book', 'a magazine: issue10') and CT.CODE['other book'] == 'WRONG'
    comic = [["SAGA", 95, 500, 200, 200], ["ISSUE 10", 95, 500, 400, 40]]; assert CT.judge(comic, book('Saga', 'Brian K. Vaughan')) is None
    praise = [["THE", 95, 500, 100, 60], ["NINTH RAIN", 95, 500, 200, 90], ["STARBURST MAGAZINE", 97, 500, 60, 20], ["JEN WILLIAMS", 97, 500, 900, 60]]; assert CT.judge(praise, book('The Ninth Rain', 'Jen Williams')) is None


# ---- F2273
CLANS = [["WARCRAFT", 94, 507, 116, 130], ["#2", 93, 952, 216, 30], ["LORDOF", 99, 482, 239, 47], ["THE CLANS", 93, 504, 295, 55], ["DON PERRIN", 98, 507, 961, 40]]


@pytest.fixture
def given(monkeypatch): monkeypatch.setitem(CT._S, 'given', {'don', 'amy', 'neil', 'john', 'steven'})


def test_a_strangers_name(given):
    b = book('Lord of the Clans', 'Christie Golden'); assert CT.judge(CLANS, b) == ('stranger', 'DON PERRIN') and CT.CODE['stranger'] == 'TECH'  # the right book, only a better picture of it is searched
    assert CT.judge(CLANS, book('Lord of the Clans', 'Christie Golden', audio=True)) is None and CT.judge(CLANS, book('Lord of the Clans', 'Don Perrin')) is None


@pytest.mark.parametrize('t, a, x', [
    ('Sharp Objects', 'Gillian Flynn', [["STARRING", 95, 500, 300, 40], ["AMY ADAMS", 95, 500, 350, 40], ["sharpobjects", 95, 500, 600, 90]]),
    ('The Black Company', 'Glen Cook', [["the black", 95, 500, 300, 90], ["company", 95, 500, 400, 90], ["with a new introduction by", 95, 500, 800, 20], ["Steven Erikson", 95, 500, 850, 40]]),
    ("Howl's Moving Castle", 'Diana Wynne Jones', [["HOWLS", 95, 500, 300, 90], ["MOVING", 95, 500, 400, 90], ["CASTLE", 95, 500, 500, 90], ["NEIL GAIMAN", 95, 500, 100, 27]]),  # praise, small
    ('Little Fires Everywhere', 'Celeste Ng', [["Little Fires", 95, 500, 300, 90], ["Everywhere", 95, 500, 400, 90], ["John Smith", 95, 500, 900, 60]]),  # her name is too short to be sure it is missing
    ('Six Sacred Swords', 'Andrew Rowe', [["SIX SACRED", 95, 500, 300, 90], ["SWORDS", 95, 500, 400, 90], ["ANDREW ROW", 95, 500, 900, 60], ["JOHN SMITH", 95, 500, 950, 60]]),
    ('Uprooted', 'Naomi Novik', [["SOMETHING", 95, 500, 300, 90], ["JOHN SMITH", 95, 500, 900, 60]]),  # the title is not there: this rule says nothing
    ('Uprooted', 'Naomi Novik', [["UPROOTED", 95, 500, 300, 90], ["Quux Smith", 95, 500, 900, 60]])])  # no first name anybody has
def test_names_that_say_nothing(given, t, a, x): assert CT.stranger2273(CT.Text(x, [a]), book(t, a)) is None


# ---- F2274 / F2275
def test_a_small_find_is_searched_again(cov, monkeypatch):
    small, big = jpg(art(320, 500)), jpg(art(1000, 1500)); monkeypatch.setattr(E, '_CVSTATE765', {'i': {}}); monkeypatch.setattr(E, 'set_cover_bytes750', lambda *a: True)
    monkeypatch.setattr(E, 'best_cover765', lambda *a, **k: (small, 'Kindle (Amazon, 500 px)')); it = {'id': 'i', 'media': {'coverPath': None, 'metadata': {'title': 'The Highwayman'}}}
    assert E.cover_step742('l', it, False, {}) is True and E._CVSTATE765['i']['cv'][1] == 1 and not E.cover_due765(E._CVSTATE765['i']); E._CVSTATE765['i']['cv'][0] -= 8 * 86400; assert E.cover_due765(E._CVSTATE765['i'])
    monkeypatch.setattr(E, 'best_cover765', lambda *a, **k: (big, 'Apple Books')); assert E.cover_step742('l', it, False, {}) is True and 'cv' not in E._CVSTATE765['i']


def test_a_real_cover_is_no_stopgap(monkeypatch):
    monkeypatch.setattr(E, '_CVSTATE765', {'i': {'cv': [5, 1, 'artwork']}}); E.again2274('i', jpg(art(1660, 2560))); assert E._CVSTATE765['i'] == {}
    it = {'id': 'i', 'media': {'metadata': {'title': 'Kings of the Wyld', 'authorName': 'N E', 'language': 'English'}}}
    assert not E.artwork2275('l', it, jpg(art(1660, 2560))) and E.artwork2275('l', it, jpg(art(1000, 1500))); monkeypatch.setattr(E, 'volume_of1174', lambda l, i: {'id': 'v'}); assert E.artwork2275('l', it, jpg(art(325, 500)))


def test_the_old_mark_goes(cov, monkeypatch):
    monkeypatch.setattr(E, '_CVSTATE765', {'i': {'cv': [int(time.time()) - 9 * 86400, 1, 'artwork']}}); d = jpg(art(1660, 2560))
    class R: status_code, content, headers = 200, d, {}
    monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': staticmethod(lambda *a, **k: R)})()); monkeypatch.setattr(E, 'best_cover765', lambda *a, **k: 1 / 0)
    assert E.cover_step742('l', {'id': 'i', 'media': {'coverPath': '/metadata/items/i/cover.jpg', 'metadata': {'title': 'Kings of the Wyld', 'authorName': 'N E'}}}, False, {}) is False and 'cv' not in E._CVSTATE765['i']


# ---- F2276
def product(asin, title, reader, minutes, url, author='Eoin Colfer', lang='english'):
    return {'asin': asin, 'title': title, 'language': lang, 'authors': [{'name': author}], 'narrators': [{'name': reader}], 'runtime_length_min': minutes, 'publisher_name': 'P', 'release_date': '2009-10-12', 'product_images': {'500': url[:-4] + '._SL500_.jpg'}}


@pytest.fixture
def shops(world):
    cur = jpg(strips(150, (0, 0, 0))); world['add']('i1', 'And Another Thing', cur, author='Eoin Colfer', asin='B1', narratorName='Simon Jones'); world['items'][0]['media']['duration'] = 36000; A.COVER_STATE['i1'] = 'B1@orig'
    world['img']['https://m.media-amazon.com/images/I/uk.jpg'] = world['uk'] = jpg(art(1500, 1500, 7)); world['img']['https://m.media-amazon.com/images/I/us.jpg'] = cur
    world['audible']['api.audible.com'] = [product('B1', 'And Another Thing', 'Simon Jones', 600, 'https://m.media-amazon.com/images/I/us.jpg')]
    return world


def test_the_same_recording_in_another_shop(shops):
    W = shops; W['audible']['api.audible.co.uk'] = [product('B2', 'And Another Thing', 'Simon Jones', 603, 'https://m.media-amazon.com/images/I/uk.jpg')]
    assert W['run']() == {'set': 1} and W['cov']['i1'] == W['uk'] and A.COVER_STATE['i1'] == 'B1@orig'; j = [json.loads(l) for l in open(A.CHANGES_FILE)]; assert j[-1]['source'] == E.COVER_SOURCE853
    assert W['run']() == {} and not W['asked'] and not W['posts']


@pytest.mark.parametrize('reader, minutes', [('Another Reader', 600), ('Simon Jones', 560)])
def test_another_recording_keeps_its_picture(shops, reader, minutes):
    W = shops; W['audible']['api.audible.co.uk'] = [product('B2', 'And Another Thing', reader, minutes, 'https://m.media-amazon.com/images/I/uk.jpg')]
    assert W['run']() == {'not found': 1} and not W['posts'] and 'https://m.media-amazon.com/images/I/uk.jpg' not in W['asked']


def test_answers_kept_without_pictures_are_asked_again(shops):
    W = shops; W['audible']['api.audible.co.uk'] = [product('B2', 'And Another Thing', 'Simon Jones', 600, 'https://m.media-amazon.com/images/I/uk.jpg')]
    E._HEARD1070.clear(); k = 'And Another Thing|Eoin Colfer'; old = {'n': ['Simon Jones'], 'a': ['Eoin Colfer'], 'h': 'P', 'd': '2009-10-12', 'r': 36000}
    json.dump({f'{h}|{k}': {'t': int(time.time()), 'p': [old]} for h in ('api.audible.com', 'api.audible.co.uk')}, open(W['tmp'] / E.READERS1070, 'w')); assert W['run']() == {'set': 1}


def test_a_silent_audible_is_no_answer(shops):
    W = shops; W['silent'].add('audible'); assert W['run']() == {'no answer': 1} and 'n' not in W['state']()['i1']


def test_what_was_searched_before_the_shops_is_due_once(shops):
    W = shops; assert W['run']() == {'not found': 1}; s = W['state'](); s['i1'].pop('sr'); json.dump(s, open(W['tmp'] / E.STATE853, 'w'))
    assert W['run']() == {'not found': 1} and W['state']()['i1']['n'] == 2; assert W['run']() == {} and not W['asked']  # then the usual waits


def test_a_reading_with_music_is_another_product(shops):
    W = shops; W['audible']['api.audible.co.uk'] = [product('B2', 'And Another Thing: Booktrack Edition', 'Simon Jones', 600, 'https://m.media-amazon.com/images/I/uk.jpg')]
    assert W['run']() == {'not found': 1} and not W['posts']


def test_the_large_picture_is_asked_for(monkeypatch):
    got = {}
    def get(u, params=None, **k): got.update(params); return type('R', (), {'status_code': 200, 'json': lambda s: {'products': []}})()
    monkeypatch.setattr(A.requests, 'get', get); monkeypatch.setattr(A, 'throttle', lambda *a: None); assert E.audible_search1070('Foundryside', 'R J B', 'api.audible.co.uk') == ([], 200) and '2400' in got['image_sizes']  # else only 500 px: too small to be taken
