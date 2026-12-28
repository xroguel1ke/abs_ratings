"""F3305: calibre's shelf of books below a title of any length is no cover. F3306: the publisher's page never brings another punctuation of a name; the second writer of a comic whom Audible names, too. Made-up books, the pictures are drawn here."""
import base64, io, os, sys, time
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
from PIL import Image, ImageDraw
import abs_ratings as A, ebook_meta as E, graphic_audio as G


def shelf(width=531, top=217, size=(590, 750), ground=(255, 255, 255)):
    im = Image.new('RGB', size, ground); d = ImageDraw.Draw(im); d.rectangle((60, 20, size[0] - 60, 50), fill=(0, 0, 0)); d.rectangle((size[0] // 2 - 80, 690, size[0] // 2 + 80, 700), fill=(0, 0, 0))   # title and version line
    s = Image.frombytes('L', (16, 16), base64.b85decode(E.CALIBRE1030)).resize((width, round(width * 0.8475)), 0); im.paste(s.convert('RGB'), ((size[0] - width) // 2, top)); return im


def jpg(im): b = io.BytesIO(); im.save(b, 'JPEG', quality=90); return b.getvalue()


@pytest.mark.parametrize('k', [{}, {'top': 165}, {'top': 260, 'width': 460}, {'top': 330, 'width': 380}, {'width': 430, 'top': 240}, {'size': (600, 800)}])
def test_the_shelf_is_known_wherever_it_stands(k):
    d = jpg(shelf(**k)); assert E.cover_verdict853(d) == 'calibre placeholder' == E.cover_bad750(d) and not E.cover_good765(d)


def test_another_picture_is_no_shelf():
    im = shelf(); assert E.shelf3305(im.transpose(0)) > 15 and E.shelf3305(shelf(ground=(200, 220, 240))) == 99 and E.shelf3305(shelf(size=(590, 950))) == 99
    im = Image.new('RGB', (590, 750), 'white'); d = ImageDraw.Draw(im); d.rectangle((60, 220, 530, 660), fill=(90, 60, 50)); assert E.shelf3305(im) > 15      # a photo on a white page
    im = Image.new('RGB', (590, 750), 'white'); d = ImageDraw.Draw(im)
    for i in range(6): d.rectangle((60 + 80 * i, 230 + 13 * i, 125 + 80 * i, 650), fill=(40 * i, 90, 200 - 30 * i))                                        # other books side by side
    assert E.shelf3305(im) > 15


def test_what_waits_is_looked_at_once_more(monkeypatch):
    now = int(time.time()); it = ('L', {'id': 'a', 'media': {'coverPath': '/metadata/items/a/cover.jpg', 'tags': []}})
    monkeypatch.setattr(E, 'A', A, raising=False); monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': lambda s, u, **k: type('R', (), {'status_code': 200, 'content': jpg(shelf())})()})())
    for cp in ({}, {'cp': 4}): st = {'a': {'cv': [now, 1], **cp}}; assert E.again1030([it], st) == 1 and st['a'] == {'cv': [0, 1], 'cp': E.CP3190} and E.cover_due765(st['a'])


@pytest.mark.parametrize('page, here, aud, want', [
    ('Anton. B. Quill', ['Anton B. Quill'], ['Anton B. Quill'], 'Anton B. Quill'),
    ('Anton. B. Quill', ['Anton. B. Quill'], ['Anton B. Quill'], 'Anton B. Quill'),       # written once: put right
    ('Anton. B. Quill', ['Anton B. Quill'], [], 'Anton B. Quill'), ('Anton. B. Quill', [], [], 'Anton. B. Quill'),   # Audible says nothing: what stands here stays
    ('A. B. Quill', ['A.B. Quill'], ['A.B. Quill'], 'A.B. Quill'), ('A. B. Quill', ['A. B. Quill'], ['A.B. Quill'], 'A. B. Quill'),   # what stands here stays when a source has it
    ('Anton B. Quill', ['Anton B Quill'], ['Anton B. Quill'], 'Anton B. Quill'),          # the file's slip
    ('Tam B.', ['Tam B'], ['Tam B', 'Cora Finch'], 'Tam B'), ('Tam B.', ['Tam B.'], ['Tam B'], 'Tam B'), ('Tam B.', ['Tam B'], [], 'Tam B'),   # a full stop at the end, also once it was written
    ('Quill A.B.', ['Quill A.B.'], ['Quill A.B'], 'Quill A.B.'), ('Anton Quill Jr.', ['Anton Quill Jr.'], ['Anton Quill Jr'], 'Anton Quill Jr.'),
    ('Benno Lark', ['Anton Quill'], ['Anton Quill'], 'Benno Lark'), ('Benno Lark', [], [], 'Benno Lark')])
def test_only_punctuation(page, here, aud, want): assert G.spelling3306(page, here, aud) == want


def writers(names, aud, text, people=None, own='Anton Quill'):
    st = {'people': {G.name(k): v for k, v in (people or {}).items()}}; b = {'tags': {'tagArtist': own}, 'path': f'{own}/The Lantern', 'authors': [own]}
    return G.comic_writers(None, st, b, {'pages': [{'text': text}], 'aud': [{'authors': [{'name': n} for n in aud]}]}, names)


def test_the_second_writer(monkeypatch):
    monkeypatch.setattr(G, 'artist', lambda *a: False); Q, L, F = 'Anton Quill', 'Benno Lark', 'Cora Finch'; t = f'Best-selling author {Q} and veteran screenwriter, {L} (Night Shift) teamed up with artist {F}.'
    assert writers([Q, L, F], [Q, L, F], t) == [Q, L] and writers([Q, L, F], [Q], t) == [Q]                       # Audible has to name him, too
    assert writers([Q, L, F], [Q, L, F], 'A story of the stars.') == [Q]                                          # nothing tells what they did
    assert writers([Q, L, F], [Q, L, F], 'A story of the stars.', {L: ['American novelist']}) == [Q]               # a namesake at Wikidata is no proof: he may have inked it
