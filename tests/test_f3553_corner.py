"""F3553: Audible's picture with its corner ('Only from audible', 'Hören bei audible') never takes the place of a clean one."""
import os, sys
import pytest
pytest.importorskip('PIL')
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from PIL import Image, ImageDraw
import abs_ratings as A, cover_text as CT, ebook_meta as E, graphic_audio as G
from test_f896_side_bars import art, jpg
E.A = A
M = {'title': 'Robin - Die Flucht', 'authors': [{'name': 'Rebecca Gablé'}], 'language': 'German', 'narratorName': 'Detlef Bierstedt'}


def corner(size=1000, fill=(205, 206, 208), seed=7):
    """The strip of the real pictures: x + y from 1.6 to 1.79 of the side, black behind it."""
    im = art(size, size, seed); d = ImageDraw.Draw(im); s = size
    d.polygon([(s, .6 * s), (s, s), (.6 * s, s)], fill=(0, 0, 0)); d.polygon([(s, .6 * s), (s, .84 * s), (.84 * s, s), (.6 * s, s)], fill=fill)
    for k in range(6): d.line([(s * (.80 + .02 * k), s * (.93 - .02 * k)), (s * (.81 + .02 * k), s * (.95 - .02 * k))], fill=(30, 30, 30), width=s // 60)
    return im


@pytest.fixture(autouse=True)
def unread(monkeypatch): monkeypatch.setattr(CT, 'verdict', lambda d, b, im=None: None)


def test_both_corners_are_seen():
    assert E.sticker2360(corner()) and E.sticker2360(corner(100))
    white = Image.new('RGB', (900, 900), (240, 240, 240)); assert not E.sticker2360(white) and not E.sticker2360(art(900, 900))
    half = art(900, 900); half.paste((230, 230, 230), (0, 600, 900, 900)); assert not E.sticker2360(half)


def test_the_clean_one_stays(monkeypatch):
    c, n = jpg(art(500, 500)), jpg(corner(2400)); assert E.corner_worse3553(c, n, M)
    assert not E.corner_worse3553(n, c, M) and not E.corner_worse3553(n, n, M) and not E.corner_worse3553(c, jpg(art(1000, 1000, 9)), M) and not E.corner_worse3553(None, n, M)
    assert not E.corner_worse3553(jpg(art(243, 243)), n, M) and not E.corner_worse3553(jpg(art(600, 900)), n, M)  # tiny, a book cover
    monkeypatch.setattr(CT, 'verdict', lambda d, b, im=None: ('READER', 'reader: X')); assert not E.corner_worse3553(c, n, M)  # it speaks against itself


class R:
    def __init__(s, c, code=200): s.content, s.status_code, s.headers = c, code, {}


def test_dramas(monkeypatch):
    monkeypatch.setattr(G, 'paced', lambda A_, u: R(jpg(corner(2400)))); c = jpg(art(500, 500))
    assert G.judge(E, c, 'u', A, False, M) == '' and G.judge(E, jpg(art(243, 243)), 'u', A, False, M).startswith('small') and G.judge(E, jpg(art(500, 800)), 'u', A, False, M).startswith('not square')
    monkeypatch.setattr(G, 'paced', lambda A_, u: R(jpg(art(2400, 2400)))); assert G.judge(E, c, 'u', A, False, M).startswith('small')


def test_audiobooks(monkeypatch):
    have, new = {'d': jpg(art(500, 500))}, {'d': jpg(corner(500))}; monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': staticmethod(lambda u, **k: R(have['d']))})); asked = []
    monkeypatch.setattr(A.requests, 'get', lambda u, **k: asked.append(u) or R(new['d'])); ask = lambda: A.corner_keeps3553('i', 'L_i', {'cover_url': 'big', 'cover_url_small': 'small'}, M)
    assert ask() and asked == ['small']; new['d'] = jpg(art(500, 500, 9)); assert not ask(); asked.clear(); have['d'] = jpg(corner()); assert not ask() and not asked
    have['d'] = b''; assert not ask()
    s = open(A.__file__.replace('.pyc', '.py'), encoding='utf-8').read(); i = s.index('corner_keeps3553(iid, key, aud_data, meta):  # F3553'); assert 'not id_switch' in s[i - 80:i] and i < s.index('elif cover_used := next(')
