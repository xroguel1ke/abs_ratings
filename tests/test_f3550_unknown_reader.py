"""F3550 - F3552: the cover of another reading. The letterings are the ones read from the real covers."""
import json, os, sys
import pytest
pytest.importorskip("PIL")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A, cover_text as CT, ebook_meta as E
from test_f1260_other_reader import lettered, states, add, put, THEIRS, PLAIN, TITLE
from test_f853_audiobook_cover import world, art, jpg

TITLE_ = 'Stalingrad'
OWN = [TITLE, ['READ BY GROVER GARDNER', 98, 300, 930, 30]]


def test_f3550_unknown_reader_keeps_the_small_cover_that_names_ours(states):
    W = states; old = jpg(art(243, 243)); W['said'][CT.md5(old)] = OWN; add(W, old)
    a = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 7)); W['said'][CT.md5(a)] = THEIRS
    W['run'](); assert W['cov']['m'] != a
    W['run'](); assert W['cov']['m'] != a and not W['posts']


def test_f3550_the_same_reader_on_both_is_taken(states):
    W = states; old = jpg(art(243, 243)); W['said'][CT.md5(old)] = THEIRS; add(W, old)
    a = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 7)); W['said'][CT.md5(a)] = THEIRS
    W['run'](); assert W['cov']['m'] == a


def test_f3550_without_a_cover_the_books_own_goes_first(states):
    W = states; add(W, None); a = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 7)); W['said'][CT.md5(a)] = THEIRS
    b = W['shop']('ebook', 'Stalingrad', art(1000, 1500, 3)); W['said'][CT.md5(b)] = PLAIN
    W['run'](); assert W['cov']['m'] == E.squared3020(b)


def test_f3550_no_cover_rather_than_an_unknown_readers(states):
    """'Robot Visions' (2026-12-31): imported without a reader, the shop's picture said 'Narrated by Graham Winton', the announcement Richard Hauenstein."""
    W = states; add(W, None); a = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 7)); W['said'][CT.md5(a)] = THEIRS
    W['run'](); assert not W['cov'].get('m') and not W['posts']
    W['run'](); assert not W['posts']


@pytest.mark.parametrize('name, taken', [('George Guidall', True), ('Grover Gardner', False)])
def test_f3558_searched_at_once_when_the_reader_is_known(states, name, taken):
    W = states; add(W, None); said = [TITLE, [f'READ BY {name.upper()}', 98, 300, 930, 30]] if taken else THEIRS
    a = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 7)); W['said'][CT.md5(a)] = said; W['run'](); assert not W['posts']
    W['items'][0]['media']['metadata']['narratorName'] = name; W['items'][0]['updatedAt'] = 77
    W['run'](); assert (W['cov'].get('m') == a) is taken


@pytest.mark.parametrize('square', [True, False])
def test_f3558_the_order_without_a_reader(states, square):
    """A square picture without a name, then our own e-book's cover made square - never the one with a name, and not another shop's book cover before ours."""
    W = states; p = '/data/{}/Antony Beevor/Stalingrad'; add(W, None, path=p.format('audiobooks')); own = jpg(art(600, 900, 5)); W['said'][CT.md5(own)] = PLAIN; W['add']('e', TITLE_, own, lib='ebooks', path=p.format('ebooks'))
    a = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 7)); W['said'][CT.md5(a)] = THEIRS; x = W['shop']('ebook', 'Stalingrad', art(1000, 1500, 3)); W['said'][CT.md5(x)] = PLAIN
    if square: a2 = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 9)); W['said'][CT.md5(a2)] = PLAIN
    W['run'](); assert W['cov']['m'] == (a2 if square else E.squared3020(own))


def test_f3558_a_picture_taken_before_gives_way_when_the_reader_is_known(monkeypatch, states):
    W = states; old = jpg(art(1000, 1000)); W['said'][CT.md5(old)] = THEIRS; add(W, old); W['run'](); assert W['cov']['m'] == old
    b = W['shop']('ebook', 'Stalingrad', art(1000, 1500, 3)); W['said'][CT.md5(b)] = PLAIN; E_ = W['items'][0]; E_['media']['metadata']['narratorName'] = 'Grover Gardner'; E_['updatedAt'] = 77
    monkeypatch.setattr(E, 'heard2278', lambda k, n: True); W['run'](); assert W['cov']['m'] == E.squared3020(b)


def test_f3550_a_picture_that_names_nobody_is_taken(states):
    W = states; old = jpg(art(243, 243)); W['said'][CT.md5(old)] = OWN; add(W, old)
    a = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 7)); W['said'][CT.md5(a)] = PLAIN
    W['run'](); assert W['cov']['m'] == a


def test_f3551_audibles_own_picture_with_another_reader(states):
    W = states; old = jpg(art(1000, 1000)); W['said'][CT.md5(old)] = THEIRS; add(W, old, narratorName='Grover Gardner', asin='B000000001')
    A.COVER_STATE['m'] = 'B000000001@orig'; put(W, 'AUD_m', asin='B000000001', narrators_raw=['Grover Gardner'], runtime_sec=36060)
    b = W['shop']('ebook', 'Stalingrad', art(1000, 1500, 3)); W['said'][CT.md5(b)] = PLAIN
    W['run'](); assert W['cov']['m'] == E.squared3020(b) and A.COVER_STATE['m'].startswith('B000000001')
    for _ in range(3): W['run'](); assert not W['posts'] and W['cov']['m'] == E.squared3020(b)


def test_f3551_not_when_our_reader_is_not_proven(states):
    W = states; old = jpg(art(1000, 1000)); W['said'][CT.md5(old)] = THEIRS; add(W, old, narratorName='Grover Gardner', asin='B000000001')
    A.COVER_STATE['m'] = 'B000000001@orig'; put(W, 'AUD_m', asin='B000000001', narrators_raw=['Stephen Lang'], runtime_sec=36060)
    b = W['shop']('ebook', 'Stalingrad', art(1000, 1500, 3)); W['said'][CT.md5(b)] = PLAIN
    W['run'](); assert W['cov']['m'] == old


@pytest.mark.parametrize('ours', [True, False])
def test_f3552_the_cover_of_our_own_e_book_with_a_drawn_title(lettered, monkeypatch, ours):
    W = lettered; T = 'Merle. Stalingrad'; p = '/data/{}/Antony Beevor/01 - Merle. Stalingrad'; monkeypatch.setattr(E, 'heard2278', lambda k, n: True)
    old, new = jpg(art(1000, 1000)), jpg(art(1000, 1500, 3)); W['said'].update({CT.md5(old): THEIRS, CT.md5(new): PLAIN})  # 'MERLE' is not read
    W['add']('m', T, old, narratorName='Grover Gardner', path=p.format('audiobooks'))
    if ours: W['add']('e', T, new, lib='ebooks', path=p.format('ebooks'))
    else: W['shop']('ebook', T, art(1000, 1500, 3))
    W['run'](); assert (W['cov']['m'] == E.squared3020(new)) is ours


def audible_(W, says, raw):
    """Audible's own picture of our recording, and the cover of the book in the shop."""
    old, new = jpg(art(1000, 1000)), W['shop']('ebook', 'Stalingrad', art(1000, 1500, 3)); W['said'].update({CT.md5(old): [TITLE, [says, 98, 300, 930, 30]], CT.md5(new): PLAIN})
    add(W, old, narratorName='Grover Gardner, Paul Boehmer', asin='B000000001'); A.COVER_STATE['m'] = 'B000000001@orig'; put(W, 'AUD_m', asin='B000000001', narrators_raw=raw, runtime_sec=36060); return old, new


@pytest.mark.parametrize('says, raw, stays', [('READ BY STEPHEN LANG', ['Grover Gardner', 'Paul Boehmer', 'Stephen Lang'], True), ('READ BY STEPHEN LANG', ['Grover Gardner', 'Paul Boehmer'], False), ('READ BY MULTIPLE NARRATORS', ['Grover Gardner'], True),
                                             ('LESUNG MIT VERTEILTEN ROLLEN', ['Grover Gardner'], True), ('GELESEN VON DER AUTORIN', ['Grover Gardner'], True), ('GELESEN VON ZWEI SPRECHERN', ['Grover Gardner'], True)])
def test_f3562_a_reader_audible_names_or_no_name_at_all(states, says, raw, stays):
    W = states; old, new = audible_(W, says, raw); W['run'](); W['run'](); assert W['cov']['m'] == (old if stays else E.squared3020(new))

@pytest.mark.parametrize('raw, stays', [(['Stephen Lang'], False), (['Grover Gardner', 'Stephen Lang'], True)])
def test_f3562_audible_s_list_counts_only_with_one_of_ours(states, raw, stays):
    """Audible names nobody but Stephen Lang for the ASIN, the book has Grover Gardner: as before, the picture gives way to a square one without the name."""
    W = states; old, _ = audible_(W, 'READ BY STEPHEN LANG', raw); W['items'][0]['media']['metadata']['narratorName'] = 'Grover Gardner'
    a = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 7)); W['said'][CT.md5(a)] = PLAIN; m = W['items'][0]['media']['metadata']
    assert ('also' in CT.book_of(m, '', True)) is stays; W['run'](); W['run'](); assert W['cov']['m'] == (old if stays else a)



@pytest.mark.parametrize('name, none', [('SPECIAL GUESTS', 1), ('GOLDEN VOICES', 1), ('DEN AUTOREN', 1), ('BEKANNTEN STIMMEN', 1), ('CHRISTOPHER GUEST', 0), ('STEPHEN LANG', 0), ('SIMON VANCE', 0)])
def test_f3562_common_words_are_no_name(name, none):
    from test_f1260_other_reader import FIRST; from test_f1180_cover_text import book
    r = CT.reader1260([['READ BY ' + name, 98, 200, 800, 30]], book('The Tall House', 'Robert Caro', n=['Grover Gardner'], audio=True), FIRST | {'christopher'}); assert (r is None) is bool(none)


def test_f3562_the_reader_is_known_after_the_book_s_cover_was_taken(states):
    """The shop's picture named Stephen Lang while the book had no reader: he turns out to be ours."""
    W = states; add(W, None); a = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 7)); own = W['shop']('ebook', 'Stalingrad', art(1000, 1500, 3)); W['said'].update({CT.md5(a): THEIRS, CT.md5(own): PLAIN})
    W['run'](); assert W['cov']['m'] == E.squared3020(own); it = W['items'][0]; it['media']['metadata']['narratorName'] = 'Stephen Lang'; it['updatedAt'] += 1
    W['run'](); assert W['cov']['m'] == a and not W['run']().get('set')


def test_f3562_a_broken_picture_is_none(states):
    W = states; add(W, b'broken'); a = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 7)); W['said'][CT.md5(a)] = THEIRS
    W['run'](); assert W['cov']['m'] == b'broken' and W['asked']; W['run'](); assert not W['asked']
    s = W['state'](); s['m']['t'] -= 90000; json.dump(s, open(W['tmp'] / E.STATE853, 'w')); own = W['shop']('ebook', 'Stalingrad', art(1000, 1500, 3)); W['said'][CT.md5(own)] = PLAIN
    W['run'](); assert W['cov']['m'] == E.squared3020(own)  # a day later


def test_f3562_a_drawn_silver_band_is_no_corner():
    from PIL import Image
    def im(bg, ink):
        x_ = Image.new('RGB', (600, 600), bg); d = x_.load()
        for x in range(600):
            for y in range(600):
                if 960 <= x + y <= 1074: d[x, y] = (70, 70, 70) if ink and 1026 <= x + y <= 1060 and (x - y) % 60 < 18 else (225, 226, 228)
        return x_
    for bg in ((0, 0, 0), (60, 26, 15), (160, 20, 20), (10, 10, 40)): assert E.sticker2360(im(bg, True)) and not E.sticker2360(im(bg, False))
