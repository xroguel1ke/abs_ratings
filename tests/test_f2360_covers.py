"""F2360 - F2362 (2026-12-26): the inlay of a cassette box, Audible's yellow corner, a known publisher's picture among many, small e-book covers."""
import os, sys, time
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from PIL import Image, ImageDraw
import abs_ratings as A
import ebook_meta as E
from test_f1180_cover_text import CT, clean, book  # noqa: F401
from test_f896_side_bars import LIB, EB, art, jpg, world  # noqa: F401
from test_f853_audiobook_cover import ebook, old_calibre  # noqa: F401
from test_f2270_covers import product, shops, strips  # noqa: F401

UK, US = 'https://m.media-amazon.com/images/I/uk.jpg', 'https://m.media-amazon.com/images/I/us.jpg'


def inlay(size=1200, seed=7):
    im = art(size, size, seed).transpose(2); q = size / 300; im.paste((10, 10, 10), (0, 0, round(118 * q), size)); im.paste((165, 155, 200), (round(6 * q), 0, round(40 * q), size)); im.paste((175, 20, 35), (round(47 * q), 0, round(86 * q), size)); return im


def corner(size=1200, seed=7):
    im = art(size, size, seed); ImageDraw.Draw(im).polygon([(size, size * .6), (size, size), (size * .6, size)], fill=(250, 235, 20)); [ImageDraw.Draw(im).rectangle((size - k, size * .70 + k * .02 - 30 + k * .7, size - k + 40, size * .70 + k * .72 + 25), fill=(20, 20, 20)) for k in range(60, 450, 33)]; return im


def test_the_inlay_of_a_box():
    assert abs(E.spine2360(inlay()) - 86 / 300) < 0.01 and E.cover_verdict896(jpg(inlay())) == 'side bars'
    assert E.spine2360(art(900, 900)) is None and E.spine2360(strips(60)) is None and E.spine2360(inlay().crop((0, 0, 700, 1200))) is None
    one = art(1200, 1200); one.paste((20, 20, 20), (0, 0, 128, 1200)); assert E.spine2360(one) is None  # 'UNABRIDGED' beside the picture


def offer(W, im): W['audible']['api.audible.co.uk'] = [product('B2', 'And Another Thing', 'Simon Jones', 600, UK)]; W['img'][UK] = jpg(im); return W['img'][UK]


def test_only_its_front_and_only_for_a_small_book_cover(shops):
    W = shops; offer(W, inlay()); assert W['run']() == {'not found': 1}  # not in place of a square picture with bars
    b = {'title': 'And Another Thing', 'authors': ['Eoin Colfer'], 'lang': 'english', 'narr': ['Simon Jones'], 'dur': 36000, 'sub': None, 'series': [], 'pub': 'P', 'aud': True}
    d, ok = E.square_cover896(dict(b), jpg(art(300, 480, 5))); assert ok and E.image_size742(d) [1] == 1200 and 840 < E.image_size742(d)[0] < 870
    assert E.square_cover896(dict(b), jpg(art(900, 1400, 5))) == (None, True)


def test_without_the_yellow_corner_first(shops):
    W = shops; assert E.sticker2360(corner()) and not E.sticker2360(art(900, 900)) and not E.sticker2360(Image.new('RGB', (900, 900), (250, 235, 20)))
    y = offer(W, corner()); clean_ = 'https://m.media-amazon.com/images/I/c.jpg'; W['img'][clean_] = c = jpg(art(1200, 1200, 11)); p = W['audible']['api.audible.co.uk']; p.append(product('B3', 'And Another Thing', 'Simon Jones', 601, clean_))
    assert W['run']()['set'] == 1 and W['cov']['i1'] == c != y


def test_the_yellow_corner_when_there_is_nothing_else(shops): y = offer(shops, corner()); assert shops['run']()['set'] == 1 and shops['cov']['i1'] == y


# ---- F2361
def test_a_known_publisher_goes_first(monkeypatch):
    row = lambda i: ('l', {'id': str(i), 'media': {'metadata': {'title': f'T{i}', 'authorName': 'A B', 'isbn': i}}}); rows = [row(i) for i in ('9783641286149', '978-3-641-35130-4', '9783641000011', '9783755707974', '9798303000011', '9798303000028', '9798303000035')]
    monkeypatch.setattr(A, 'HC_CACHE', {}); CT.begin(A, E, rows); assert CT.houses() == {'9783641'}
    u = lambda n: f'https://x/P/v4/{n}/100x100bb.jpg'; hits = [{'artistName': 'Franz Kafka', 'artworkUrl100': u(n)} for n in ('1066572445.jpg', '9783755707974.jpg', '9783641286149.jpg', 'cover.png')]
    monkeypatch.setattr(E, 'apple_hits770', lambda *a: hits); seen = []; monkeypatch.setattr(E, '_get750', lambda x, *a, **k: seen.append(x) or type('R', (), {'content': jpg(art(700, 1050, 4))})())
    E.apple_cover750('Die Verwandlung', ['Franz Kafka'], 'german'); assert '9783641286149' in seen[0]; seen.clear(); hits.pop(); E.apple_cover750('Die Verwandlung', ['Franz Kafka'], 'german'); assert '9783755707974' in seen[0]  # among three: as before


# ---- F2362
EM = {'title': 'The Dame', 'authors': [{'name': 'R. A. Salvatore'}], 'language': 'English'}


@pytest.fixture
def search(monkeypatch):
    W = {'near': [], 'far': [], 'asked': 0, 'refused': set(), 'entries': 1}; monkeypatch.setattr(E, 'apple_hits770', lambda *a: [{}] * W['entries']); take = lambda L, bad: next(((d, 'S') for d in L if not bad(d)), (None, ''))
    monkeypatch.setattr(E, 'best_cover765', lambda em, h, bad=None, like=None: take(W['near'], bad)); monkeypatch.setattr(E, 'better1697', lambda em, h, bad, c, s, **k: take(W['far'], bad))
    monkeypatch.setattr(CT, 'gate', lambda em, hid, bad, **k: lambda d: bad(d) or d in W['refused']); monkeypatch.setattr(CT, 'shows', lambda d, em: True); monkeypatch.setattr(CT, 'tie_in2362', lambda d, c: False)
    def go(cur, more=True):
        def ask(): W['asked'] += 1; return more
        return E.small_cover2362(EM, None, cur, ask)[0]
    W['go'] = go; return W


def test_the_same_motif_wins(search):
    W = search; m = art(1000, 1500, 21); cur, big, other = jpg(m.resize((333, 500))), jpg(m), jpg(art(1600, 2400, 40)); W['near'] = [other]; W['far'] = [big]; assert not E.same_picture763(cur, other)
    assert W['go'](cur) == big and W['asked'] == 1; W['near'] = [other, big]; assert W['go'](cur) == big and W['asked'] == 1  # the usual sources have it: the others are not asked
    W['near'] = [other]; assert W['go'](cur, False) is None  # review: the further sources, which may have the motif, are asked another day: no other design before


def test_another_edition_only_below_600(search, monkeypatch):
    W = search; other = jpg(art(1600, 2400, 40)); W['far'] = [other]; m = art(1000, 1500, 21); assert W['go'](jpg(m.resize((400, 600)))) is None and W['go'](jpg(m.resize((398, 598)))) == other
    cur = jpg(m.resize((333, 500))); W['refused'] = {other}; assert W['go'](cur) is None; W['refused'] = set(); W['entries'] = 4; assert W['go'](cur) is None; W['entries'] = 3; assert W['go'](cur) == other  # a free text, most of them made at home
    monkeypatch.setattr(CT, 'tie_in2362', lambda d, c: d == other); assert W['go'](cur) is None
    monkeypatch.setattr(CT, 'tie_in2362', lambda d, c: False); W['far'] = [jpg(art(420, 640, 40))]; assert W['go'](cur) is None  # hardly larger


@pytest.mark.parametrize('line, film', [('NOW A MAJOR MOTION PICTURE', True), ('NOW A NETFLIX SERIES', True), ('Das Buch zum Film', True), ('THE FIRST KING SERIES', False), ('A NOVEL', False), ("Watch On 'tv+", True), ('Watch On átv+', True)])
def test_the_book_to_the_film(monkeypatch, line, film):
    say = {b'n': [['THE DAME', 98, 500, 200, 80], [line, 97, 500, 600, 30]], b'o': [['THE DAME', 98, 500, 200, 80]]}; monkeypatch.setattr(CT, 'lettering', lambda d, im=None: {'x': say[d]}); assert CT.tie_in2362(b'n', b'o') is film and not CT.tie_in2362(b'n', b'n')


def test_the_stock_smallest_first(monkeypatch, tmp_path):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); size = {'a': 850, 'b': 300, 'c': 500, 'd': 1500, 'e': 400}; now = int(time.time())
    rows = [('l', {'id': i, 'media': {'coverPath': f'/metadata/items/{i}/cover.jpg', 'metadata': {'title': i}}}) for i in size]; st = {i: {'cv': [now, 1]} for i in size}; st['e']['cx'] = [now + 86400, 1, 0, E.SMALL2563]
    monkeypatch.setattr(E, '_abs_cover763', lambda i: jpg(art(round(size[i] / 1.5), size[i]))); monkeypatch.setattr(E, 'cover_list1121', lambda: {}); monkeypatch.setattr(CT, 'able', lambda *a: True); monkeypatch.setitem(CT.FURTHER, 'stock', 3); monkeypatch.setattr(CT, 'store', lambda s={}: s); monkeypatch.setattr(A, 'LIBRARY_IDS', []); monkeypatch.setattr(A, 'EBOOK_LIBRARY_IDS', [])
    done = []; monkeypatch.setattr(E, 'cover_step742', lambda l, i, dry, s, small=False: small and (done.append(i['id']), st[i['id']].update(cx=[now + 9, 1, 0, E.SMALL2563]))); E.small_covers2362(rows, st, False, {}); assert done == ['b', 'c', 'a'] and st['d']['ch'] == 1500
    [v.pop('cx', None) for v in st.values()]; E.small_covers2362(rows, st, False, {}); assert len(done) == 3  # three a day


def test_a_new_book_asks_at_once(ebook, monkeypatch):
    W = ebook; W['cov']['e'] = jpg(art(333, 500)); got = []; monkeypatch.setattr(E, 'small_cover2362', lambda em, hid, cur, more, **k: (got.append(more()), (None, ''))[1]); monkeypatch.setattr(CT, 'able', lambda *a: True); monkeypatch.setattr(CT, 'further', lambda k, count=True: k == 'new')
    E.cover_step742(EB, W['it'], False, {}); s = E._CVSTATE765['e']; assert got == [True] and s['cx'][1] == 1 and s['cv'][1] == 1
    s['cv'][0] -= 9 * 86400; E.cover_step742(EB, W['it'], False, {}); assert got == [True, False] and s['ch'] == 500; E.cover_step742(EB, W['it'], False, {}, small=True); assert got[-1] is True and s['cx'][1] == 2

# ---- review of F2362
@pytest.fixture
def small(ebook, monkeypatch):
    """An e-book of 333 x 500; near / far: what the usual and the further sources offer."""
    W = ebook; m = art(1000, 1500, 21); W['m'], W['cur'], W['big'], W['other'] = m, jpg(m.resize((333, 500))), jpg(m), jpg(art(1600, 2400, 40)); W['cov']['e'] = W['cur']; W['far'], W['down'] = [], False
    def far(em, h, bad, c, s, **k):
        if W['down']: getattr(E, '_MUTE2362', {'n': 0})['n'] += 1
        return next(((d, 'print edition (Amazon)') for d in W['far'] if not bad(d)), (None, ''))
    monkeypatch.setattr(E, 'better1697', far); monkeypatch.setattr(E, 'apple_hits770', lambda *a: []); monkeypatch.setattr(CT, 'able', lambda *a: True); monkeypatch.setattr(CT, 'gate', lambda em, hid, bad, **k: bad); monkeypatch.setattr(CT, 'shows', lambda d, em: True)
    monkeypatch.setattr(CT, 'tie_in2362', lambda d, c: False); monkeypatch.setattr(CT, 'lettering', lambda d, im=None: None); monkeypatch.setitem(E._HCF760, 'failed', False); monkeypatch.setattr(A, 'LIBRARY_IDS', []); monkeypatch.setattr(A, 'EBOOK_LIBRARY_IDS', []); monkeypatch.setattr(E, 'twin_front1931', lambda *a: None)
    W['step'] = lambda **k: E.cover_step742(EB, W['it'], False, {}, **k); W['st'] = E._CVSTATE765; W['stock'] = lambda: E.small_covers2362([(EB, W['it'])], W['st'], False, {}); return W


def test_the_number_of_f1174_is_no_wait_of_ours(small):
    W = small; now = int(time.time()); W['st']['e'] = {'cf': now - 5, 'cv': [now, 1]}; W['far'] = [W['big']]  # 5,386 e-books have it
    assert W['stock']() == 1 and W['cov']['e'] == W['big'] and W['st']['e']['cf'] == now - 5
    W['cov']['e'] = W['cur']; W['far'] = []; W['st']['e'] = {'cf': now - 9 * 86400, 'cv': [now, 1]}; assert W['stock']() == 1 and W['st']['e']['cf'] == now - 9 * 86400 and W['st']['e']['cx'][1] == 1 and W['stock']() == 0


def test_the_wait_outlives_the_first_run():
    src = open(E.__file__, encoding='utf-8').read(); kept = next(l for l in src.split('\n') if "'agv', 'pb', 'ya'" in l and 'state[it[' in l); assert "'cx'" in kept and "'ch'" in kept


def test_a_source_that_is_down_is_not_nothing_found(small):
    W = small; W['far'] = [W['other']]; W['down'] = True; day = 86400; near = lambda t, d: abs(t - time.time() - d * day) < 60
    assert W['step']() is False and W['cov']['e'] == W['cur']; s = W['st']['e']; assert near(s['cx'][0], 1) and s['cx'][1:3] == [0, 1] and near(s['cv'][0] + E.wait765(1, W['it']), 1) and s['cv'][1] == 1  # no other design, tomorrow again
    W['step'](small=True); assert s['cx'][1:3] == [0, 2] and s['cv'][1] == 1; W['step'](small=True); assert near(s['cx'][0], 30) and s['cx'][1:3] == [1, 0]  # the third time in a row it counts
    W['down'] = False; assert W['step'](small=True) is True and W['cov']['e'] == W['other']


@pytest.mark.parametrize('answer, mute', [(200, 0), (404, 0), (500, 1), (503, 1), (429, 1), (403, 1), (None, 1)])
def test_what_is_no_answer(monkeypatch, answer, mute):
    import requests
    def get(*a, **k):
        if answer is None: raise requests.ConnectionError('x')
        return type('R', (), {'status_code': answer, 'content': b''})()
    monkeypatch.setattr(requests, 'get', get); monkeypatch.setattr(E, '_DEAD853', {}); new = lambda **k: {'live': 0, 'last': 0.0, 'stopped': None, **k}
    for ask in (lambda s: E._get750('https://x/y', None, s, 0), lambda s: E._ask853('https://x/y', None, s, 0, 9)): n = E._MUTE2362['n']; ask(new()); assert E._MUTE2362['n'] - n == mute
    for s in (new(stopped='HTTP 403'), new(live=300)): n = E._MUTE2362['n']; E._get750('https://x/y', None, s, 0); E._ask853('https://x/y', None, s, 0, 300); assert E._MUTE2362['n'] - n == 2


def test_the_locked_do_not_stand_in_front(small, monkeypatch):
    W = small; now = int(time.time()); rows = [(EB, {'id': i, 'media': {'coverPath': f'/metadata/items/{i}/cover.jpg', 'metadata': {'title': i}}}) for i in 'abcd']; st = {i: {'cv': [now, 1], 'ch': 300 + n} for n, i in enumerate('abcd')}; done = []
    def step(l, i, dry, s, small=False): done.append(i['id']); i['id'] == 'd' and st['d'].update(cx=[now + 99, 1, 0, E.SMALL2563])  # the others return at once: locked, chosen by you, held
    monkeypatch.setattr(E, 'cover_step742', step); monkeypatch.setitem(CT.FURTHER, 'stock', 2); E.small_covers2362(rows, st, False, {}); assert done == list('abcd') and CT.store()['f_stock'][1] == 1  # they use up no allowance
    E.small_covers2362(rows, st, False, {}); assert done == list('abcd')


def test_new_books_and_the_brake_go_first(small, monkeypatch):
    import ebook_content
    W = small; W['st']['e'] = {'cv': [int(time.time()), 1]}; W['far'] = [W['big']]; new = [True]; monkeypatch.setattr(ebook_content.Check, 'waiting', lambda s: new[0]); W['stock'](); assert W['cov']['e'] == W['cur']
    new[0] = False; B = A.BR; monkeypatch.setattr(B, 'ON', True); rule = f'{E.COVER_SOURCE742}|cover'; monkeypatch.setattr(B, 'limit', lambda f, b=None: 100); monkeypatch.setitem(B.RUN.seen, rule, {str(i): time.time() for i in range(60)}); monkeypatch.setitem(B.RUN.mine, rule, set()); W['stock'](); assert W['cov']['e'] == W['cur']
    B.RUN.seen[rule].pop('0'); W['stock'](); assert W['cov']['e'] == W['big']; monkeypatch.setitem(B.RUN.held, rule, {'wave': 'x', 'keys': [], 'ex': []}); assert not B.room(A, E.COVER_SOURCE742, 'cover')


VOL = {'title': 'Settlement Stone 2', 'authors': [{'name': 'Ann Example'}], 'language': 'English', 'series': [{'name': 'Settlement Stone', 'sequence': '2'}]}


def test_another_volume_in_the_same_design(clean, monkeypatch):
    say = lambda *t: {'x': [[w, 98, 300, 100 + 90 * n, 80] for n, w in enumerate(t)]}; M = {}; monkeypatch.setattr(CT, 'lettering', lambda d, im=None: M.get(d)); val = {'title': 'Valiant', 'authors': [{'name': 'Ann Example'}], 'language': 'English', 'series': []}
    M.update({b'v': say('VALIANT'), b'f': say('FEARLESS'), b'?': say('A NOVEL'), b'2': say('SETTLEMENT STONE', '2'), b'3': say('SETTLEMENT STONE', '3'), b's': say('SETTLEMENT STONE')}); CT._S['works'] = {CT._person('Ann Example'): {'Fearless': {'9'}, 'Valiant': {'8'}}}; CT._S['own'] = {'Fearless': set()}
    assert CT.sibling2362(b'f', b'v', val) and CT.sibling2362(b'f', b'?', val) and not CT.sibling2362(b'v', b'v', val) and not CT.sibling2362(b'?', b'?', val) and not CT.sibling2362(b'none', b'v', val) and not CT.sibling2362(b'f', b'f', val)
    assert CT.sibling2362(b'3', b's', VOL) and not CT.sibling2362(b'2', b's', VOL) and CT.sibling2362(b's', b'2', VOL) and not CT.sibling2362(b'3', b'3', VOL)


def test_a_look_alike_of_another_volume_is_not_taken(search, monkeypatch):
    W = search; m = art(1000, 1500, 21); W['near'] = [jpg(m)]; monkeypatch.setattr(CT, 'sibling2362', lambda *a: 'another one', raising=False); assert W['go'](jpg(m.resize((398, 598)))) is None and W['go'](jpg(m.resize((500, 750)))) is None


@pytest.mark.parametrize('name, title, series, fits', [('Settlement Stone 2', 'Settlement Stone 2', '2', True), ('Settlement Stone', 'Settlement Stone 2', '2', False), ('Settlement Stone 3', 'Settlement Stone', '1', False), ('Settlement Stone: Book One', 'Settlement Stone', '1', True),
                                                       ('Settlement Stone 1', 'Settlement Stone', None, False), ('Settlement Stone', 'Settlement Stone', '1', True)])
def test_the_number_must_stand_in_the_entry(name, title, series, fits):
    em = {**VOL, 'title': title, 'series': [{'name': 'Settlement Stone', 'sequence': series}], 'vol2362': True}; e = {'title': name, 'isbn_13': '9780306406157', 'language': {'language': 'English'}}; assert bool(E.edition_fits765(em, None, 'english')(e)) is fits


def test_a_small_real_cover_is_not_replaced_by_a_made_picture(small, monkeypatch):
    W = small; W['cov']['e'] = cur = jpg(W['m'].resize((266, 400))); tw = {'id': 'a', 'media': {'metadata': {'title': 'I, Claudius'}}}; monkeypatch.setattr(E, '_AUDIO_BY750', {('__folder__', E.folder_key739(W['it']['path'])): (LIB, tw)}); monkeypatch.setattr(E, 'artwork2279', lambda i, em: (None, W['other']))
    assert W['step'](small=True) is False and W['cov']['e'] == cur; W['cov']['e'] = tiny = jpg(W['m'].resize((200, 300))); W['down'] = True; assert W['step'](small=True) is False and W['cov']['e'] == tiny; W["down"] = False; W["st"]["e"]["cv"] = [5, 1]; assert W["step"]() is False and W["cov"]["e"] == tiny  # the further sources first
    W['down'] = False; assert W['step'](small=True) is True and W['cov']['e'] == W['other']


def test_your_own_picture_keeps_its_design(small, monkeypatch):
    W = small; W['far'] = [W['other']]; monkeypatch.setattr(E, 'hand2362', lambda it, m: True, raising=False); assert W['step']() is False and W['cov']['e'] == W['cur']; W['far'] = [W['big']]; assert W['step'](small=True) is True and W['cov']['e'] == W['big']
    monkeypatch.undo()


def test_put_in_by_hand(monkeypatch):
    monkeypatch.setattr(E, '_HAND2362', {'w': None, 'run': None}); monkeypatch.setattr(E, 'cover_writes853', lambda: ({'b': [1766600000]}, set(), set())); stamp = lambda t: __import__('email.utils').utils.formatdate(t, usegmt=True); it = lambda i: {'id': i, 'addedAt': 1766000000000}
    assert E.hand2362(it('a'), stamp(1766600000)) and not E.hand2362(it('b'), stamp(1766600000)) and not E.hand2362(it('a'), stamp(1766000100)) and not E.hand2362(it('a'), None)


# ---- F2364
def test_a_cover_that_could_not_be_read_is_not_searched(ebook, monkeypatch):
    W = ebook; W['add']('a', 'I, Claudius', jpg(art(900, 900)), author='Robert Graves', path='/data/audiobooks/Robert Graves/I, Claudius'); E._AUDIO_BY750[('__folder__', E.folder_key739(W['it']['path']))] = (LIB, W['items'][0]); step = lambda: E.cover_step742(EB, W['it'], False, {})
    monkeypatch.setattr(CT, '_READER', {'proc': None, 'inside': False, 'off': None, 'bad': 0, 'next': time.monotonic() + 300}); monkeypatch.setattr(CT, '_S', {**CT._S, 'd': {'x': {}, 'i': {}}}); near = lambda c, d: abs(c[0] + E.wait765(2, W['it']) - time.time() - d * 86400) < 60
    s = E._CVSTATE765['e'] = {'cv': [5, 2]}; due = lambda: s['cv'].__setitem__(0, 5)
    assert step() is False and near(s['cv'], 1) and s['cv'][1] == 2 and s['cu'] == 1; due(); step(); assert s['cv'][1] == 2 and s['cu'] == 2; due(); step(); assert s['cv'][1] == 3  # the third time in a row it counts
    s.update(cv=[5, 2], cu=1); monkeypatch.setattr(CT, 'sound2279', lambda *a: ''); assert step() is True and 'cu' not in s


def test_an_unread_look_alike_is_not_taken(small, monkeypatch):
    W = small; W['far'] = [W['big']]; monkeypatch.setattr(CT, 'shut', lambda: True, raising=False); assert W['step']() is False and W['cov']['e'] == W['cur']


# ---- F2363
@pytest.mark.parametrize('line, no', [('Reclam XL Text und Kontext', True), ('Lektüreschlüssel', True), ('YORK NOTES', True), ('SparkNotes', True), ('Textausgabe mit Kommentar', True), ('THE ANNOTATED EDITION', True), ('A Study in Scarlet', False), ('an elegant, incisive study', False), ('Reclam', False), ('BOOK 1 OF THE COMPANIONS CODEX', False)])
@pytest.mark.parametrize('audio', [False, True])
def test_no_school_edition(line, no, audio):
    say = [['Franz Kafka', 99, 263, 96, 34], ['Die Verwandlung', 97, 328, 137, 43], [line, 97, 435, 262, 36]]; b = {**CT.book_of({'title': 'Die Verwandlung', 'authorName': 'Franz Kafka', 'language': 'German'}, '', audio), 'sure': False}
    v = CT.judge(say, b, {}, []); assert (bool(v) and v[0] == 'adaptation') is no
    if no: assert (CT.judge(say, {**b, 't': 'Die Verwandlung: ' + line, 'own': 'Die Verwandlung: ' + line}, {}, []) or ('',))[0] != 'adaptation'
