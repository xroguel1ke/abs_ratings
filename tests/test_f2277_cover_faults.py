"""F2277 - F2279, F2290, F2291 (2026-12-26): half a picture, German covers with another reader, the audiobook's picture on an e-book, a page instead of a cover, a frame of pure white. Letterings: read from the real covers."""
import json, os, sys, time
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from PIL import Image, ImageDraw
import abs_ratings as A
import ebook_meta as E
from test_f1180_cover_text import CT, clean, book  # noqa: F401
from test_f896_side_bars import LIB, EB, art, jpg, world  # noqa: F401
from test_f853_audiobook_cover import ebook, old_calibre  # noqa: F401


# ---- F2277
def half(share=0.31, size=(1200, 1200), c=(128, 128, 128)):
    im = art(*size); im.paste(c, (0, round(size[1] * (1 - share)), size[0], size[1])); return im


def test_half_a_picture():
    assert E.cut_off2277(half()) and E.cover_verdict853(jpg(half())) == 'broken' and E.cover_bad750(jpg(half(size=(1000, 1500)))) == 'unreadable'
    assert not E.cut_off2277(art(1200, 1200)) and not E.cut_off2277(half(c=(60, 60, 60))) and not E.cut_off2277(half(c=(150, 120, 110))) and not E.cut_off2277(half(0.03))


def test_half_a_picture_is_not_set(monkeypatch):
    sent = []; monkeypatch.setattr(A, 'abs_session', type('S', (), {'post': staticmethod(lambda *a, **k: sent.append(a)), 'get': staticmethod(lambda *a, **k: 1 / 0)})()); monkeypatch.setattr(A, 'DRY_RUN', False)
    assert E.set_cover_bytes750('i', 'l_i', 'The Rithmatist', jpg(half()), 'x', False) is False and not sent


def test_abs_took_half_a_picture(monkeypatch):
    now = {'d': jpg(half())}
    monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': staticmethod(lambda *a, **k: type('R', (), {'status_code': 200, 'content': now['d']}))})()); assert A.cover_cut2277('i')
    now['d'] = jpg(art(800, 800)); assert not A.cover_cut2277('i'); now['d'] = b'<html>'; assert not A.cover_cut2277('i')


def test_audibles_own_half_picture_is_fetched_again(world, monkeypatch):
    W = world; monkeypatch.setattr(A, 'COVER_RETRY', {}); W['add']('r', 'The Rithmatist', jpg(half()), author='Brandon Sanderson', asin='B00BGTGSB4'); A.COVER_STATE['r'] = 'B00BGTGSB4@orig'; W['run']()
    k = f'{LIB}_r'; assert A.COVER_RETRY[k]['asin'] == 'B00BGTGSB4' and A.COVER_RETRY[k]['replace'] and 'r' not in A.COVER_STATE and not W['posts']


# ---- F2278
KAFKA = [['D>A<V', 97, 909, 55, 29], ['Franz Kafka', 99, 500, 146, 42], ['Die', 98, 477, 245, 76], ['Verwandlung', 99, 662, 343, 104], ['Ungekurzte Lesung mit', 97, 582, 430, 39], ['Peter Simonischek', 99, 548, 472, 39], ['GROSSE WERKE. GROSSE STIMMEN', 99, 642, 643, 28], ['NDR KuLtur', 90, 152, 948, 50]]
MERLE = [['Simon Jger', 99, 139, 55, 53], ['KAIMEYER', 95, 611, 62, 59], ['liest', 93, 66, 104, 46], ['argon', 99, 127, 373, 49], ['horbuch', 92, 150, 418, 42], ['AMERLE', 85, 590, 809, 185], ['Das. Glaserne Wort', 95, 598, 935, 59]]
FIRST = {'peter', 'simon', 'martin', 'nina', 'katharina'}


@pytest.mark.parametrize('x, author, ours, said', [(KAFKA, 'Franz Kafka', ['Martin Schliederer'], 'Peter Simonischek'), (KAFKA, 'Franz Kafka', ['Peter Simonischek'], None),
                                                   (MERLE, 'Kai Meyer', ['Nina Petri', 'Katharina Thalbach'], 'Simon Jger'), (MERLE, 'Kai Meyer', ['Simon Jäger'], None)])
def test_german_readers(x, author, ours, said): assert CT.reader1260(x, {'audio': True, 'n': ours, 'a': [author], 't': 'T'}, FIRST) == said


def test_the_file_itself_names_our_reader(tmp_path, monkeypatch):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); json.dump({'i': {'heard': ['Martin Schliederer']}}, open(tmp_path / 'spoken_narrators.json', 'w')); E._EAR2278['d'] = None
    assert E.heard2278('l_i', ['Martin Schliederer']) and not E.heard2278('l_i', ['Peter Simonischek']) and not E.heard2278('l_x', ['Martin Schliederer'])
    monkeypatch.setattr(E, 'recordings1070', lambda *a, **k: 1 / 0); assert E.cover_is_right1260('l_i', {}, {'narr': ['Martin Schliederer']}, 'reader: X, the book has Y') == (True, False)
    E._EAR2278['d'] = None


# ---- F2279
SHIFT = [['STEPHEN', 99, 500, 100, 80], ['KING', 99, 500, 200, 90], ['THE', 98, 500, 400, 40], ['GRAVEYARD', 99, 500, 450, 80], ['SHIFT', 99, 500, 550, 80], ['READ BY JOHN GLOVER', 97, 500, 900, 40]]
PLAIN = SHIFT[:-1]
M = {'title': 'The Graveyard Shift', 'authorName': 'Stephen King', 'language': 'English'}


@pytest.mark.parametrize('line, narr, says', [('READ BY JOHN GLOVER', [], True), ('RRATEDBYNANCY', [], True), ('UNABRIDGED', [], True), ('A LIVE READING BY THEAUTHORAUBI', [], True), ('only from audible', [], True), ('Ungekurzte Lesung mit', [], True), ('Macmillan Audio', [], True),
                                              ('John Glover', ['John Glover'], True), ('Stephen King', ['Stephen King'], False), ('A NOVEL', ['John Glover'], False), ('THE NARRATIVE OF A LIFE', [], False)])
def test_what_an_audiobook_says(monkeypatch, line, narr, says):
    monkeypatch.setattr(CT, 'lettering', lambda d, im=None: {'x': PLAIN + [[line, 97, 500, 900, 40]]}); monkeypatch.setattr(CT, '_bind', lambda: None); assert bool(CT.sound2279(b'x', M, narr)) is says


@pytest.mark.parametrize('x, taken', [(PLAIN, True), (SHIFT, True), (None, False)])  # SHIFT: F3275, there is nothing but a drawn page
def test_the_stopgap_never_names_a_reader(ebook, monkeypatch, x, taken):
    W = ebook; W['add']('a', 'I, Claudius', jpg(art(900, 900)), author='Robert Graves', path='/data/audiobooks/Robert Graves/I, Claudius'); E._AUDIO_BY750[('__folder__', E.folder_key739(W['it']['path']))] = (LIB, W['items'][0])
    monkeypatch.setattr(CT, 'lettering', lambda d, im=None: x and {'x': x}); old = W['cov']['e']
    assert E.cover_step742(EB, W['it'], False, {}) is taken and (W['cov']['e'] != old) is taken


def test_a_stopgap_that_names_a_reader_is_listed(monkeypatch):
    monkeypatch.setattr(CT, 'lettering', lambda d, im=None: {'x': SHIFT}); it = {'id': 'i', 'media': {'metadata': M}}; st = {'i': {'cv': [1, 1, 'artwork']}}; d = jpg(art(1000, 1500))
    assert CT.one('l_i', it, d, {}, False, st)['code'] == 'AUDIO'
    monkeypatch.setattr(CT, 'lettering', lambda d, im=None: {'x': PLAIN}); assert CT.one('l_i', it, d, {}, False, st) is None


# ---- F2290 / F2291
def page(lines, size=(529, 800), edge=None):
    im = Image.new('RGB', size, edge or (255, 255, 255)); d = ImageDraw.Draw(im)
    if edge: im.paste((255, 255, 255), (28, 28, size[0] - 28, size[1] - 28))
    for y, w in lines: d.rectangle((size[0] // 2 - w // 2, y, size[0] // 2 + w // 2, y + (8 if len(lines) < 9 else 3)), fill=(40, 40, 40))
    return im


def test_a_page_is_no_cover(monkeypatch):
    title = page([(160, 200), (360, 170), (380, 130), (530, 120)], edge=(228, 208, 150)); rights = page([(110 + 14 * k, 180) for k in range(18)])
    assert CT.page2290(title) and CT.page2290(rights); im = page([(160, 200), (530, 120)]); im.paste(art(200, 260), (160, 230)); assert not CT.page2290(im)
    assert not CT.page2290(art(529, 800)) and not CT.page2290(page([(160, 200)], (800, 800)))
    monkeypatch.setattr(CT, 'verdict', lambda *a, **k: None); it = {'id': 'i', 'media': {'metadata': M}}; assert CT.one('l_i', it, jpg(title), {}, False, {})['code'] == 'DEFAULT' and CT.one('l_i', it, jpg(title), {}, True, {}) is None


def test_light_paper_in_a_white_frame():
    im = Image.new('RGB', (489, 751), (255, 255, 255)); im.paste((248, 248, 248), (24, 32, 465, 696)); im.paste(art(390, 470), (50, 60)); b = CT.frame1695(im)
    assert b and all(abs(x - y) <= 4 for x, y in zip(b, (24, 32, 465, 696))) and E.image_size742(E.cut1695(jpg(im)))[0] < 450
    im = Image.new('RGB', (489, 751), (255, 255, 255)); im.paste(art(390, 470), (50, 60)); assert not CT.frame1695(im)  # what is left has no book's shape


def test_the_best_there_is_instead_of_the_stopgap(monkeypatch):
    sq = art(1000, 1000, 5); st = Image.new('RGB', (1000, 1500), (20, 20, 20)); st.paste(sq, (0, 250)); st = jpg(st); squat, small, tiny, photo = jpg(art(960, 1280, 9)), jpg(art(340, 480, 11)), jpg(art(200, 300, 12)), jpg(art(900, 900, 13))
    seen = {}; monkeypatch.setattr(CT, 'gate', lambda em, hid, bad, **k: lambda d: bad(d) or seen.get(d) == 'reader'); monkeypatch.setattr(CT, 'shows', lambda d, em: seen.get(d) != 'mute'); monkeypatch.setattr(E, '_better1697', lambda *a, **k: (None, ''))
    monkeypatch.setattr(E, 'photo1172', lambda d: False); go = lambda *p: (E._POOR2279.clear(), E._POOR2279.extend((d, 'Amazon (print)') for d in p), E.better1697(M, 5, lambda d: d == st, None, '', art=st)[0])[-1]
    assert go(small, squat, tiny, photo) == squat and go(small, tiny) == small and go(tiny, photo) is None and go(st) is None
    seen[squat] = 'reader'; assert go(small, squat) == small; seen[small] = 'mute'; assert go(small, squat) is None
    same = jpg(sq.resize((1000, 1300))); seen[same] = 'mute'; assert go(same) == same  # the title is drawn, but it is the design of the audiobook's picture
    assert (E._POOR2279.append((small, 'x')), E.better1697(M, 5, lambda d: False, None, ''))[1] == (None, '')  # only in place of the stopgap


def test_the_edition_for_young_people():
    x = [['THE THIRD', 99, 500, 100, 90], ['CHIMPANZEE', 99, 500, 200, 90], ['(FOR YOUNG PEOPLE)', 97, 500, 280, 25], ['JARED DIAMOND', 99, 500, 850, 60]]
    b = lambda t: book(t, 'Jared Diamond'); assert CT.judge(x, b('The Third Chimpanzee'))[0] == 'adaptation' and CT.judge(x, b('The Third Chimpanzee for Young People')) is None
