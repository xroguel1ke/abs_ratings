"""F3130 - F3135: the e-books imported in the night to 2026-12-28. Made-up books, all pictures are drawn here."""
import io, os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault('CONFIG_DIR', '/tmp/f3130')
import abs_ratings as A, abs_series as S, ebook_meta as E, cover_text as CT, year_imprint as YI, main_fields as MF
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_f1270_weak_years import lib as lib1270  # noqa: F401 (fixture)
from tests.test_f983_genres import lib  # noqa: F401
E.A = A; CT.E = E; CT.A = A


def blocks(a=(170, 200, 165), b=(216, 238, 182), size=(900, 1200), lines=4, strip=True, text='Ann Quill - The'):
    from PIL import Image, ImageDraw
    w, h = size; im = Image.new('RGB', size, b); d = ImageDraw.Draw(im)
    if strip: d.rectangle((0, 0, w // 12, h), fill=a)
    y0, y1 = h // 16, h // 16 + int(h * 0.09 * lines); d.rounded_rectangle((w // 12 - 45, y0, w - 1, y1), 45, fill=a); d.rectangle((w // 12, y0, w // 2, y1), fill=a)
    for n in range(lines): d.text((w // 6, y0 + 15 + n * int(h * 0.09)), text, fill=(25, 45, 40), font_size=60)
    d.text((w // 3, int(h * 0.89)), 'Admin 1', fill=(50, 90, 55), font_size=45); return im


def data(im): f = io.BytesIO(); im.save(f, 'JPEG', quality=90); return f.getvalue()


@pytest.mark.parametrize('k', [{}, {'lines': 2}, {'lines': 6}, {'a': (40, 60, 120), 'b': (230, 220, 200)}, {'size': (889, 1186)}, {'size': (600, 800)}])
def test_calibres_blocks(k):
    assert E.cover_verdict853(data(blocks(**k))) == 'calibre placeholder'  # the import: no numpy needed


def test_the_check_of_the_stock_knows_them(): pytest.importorskip('numpy'); assert CT.drawn(blocks())


@pytest.mark.parametrize('k', [{'strip': False}, {'size': (800, 1200)}, {'a': (216, 238, 182)}])
def test_no_blocks(k): assert not E.calibre_blocks3130(blocks(**k))


def test_a_picture_below_the_title_is_a_design():
    from PIL import ImageDraw
    im = blocks(); ImageDraw.Draw(im).ellipse((250, 550, 750, 1000), fill=(200, 40, 40)); assert not E.calibre_blocks3130(im)


def test_the_year_before():
    ey = [1900] * 20 + [1899, 2005]; s = lambda yr, **k: YI.settle(yr, **{**dict(cur=[1900], wd=[1900], ol=[1899], hc=[1900], ey=ey), **k})
    assert s({'p': [2014], 'f': [1899]})[0] == 1900 and s({'p': [2014], 'f': [1899]}, cur=[1899])[0] == 1900
    assert s({'c': [1899], 'f': [1899]})[0] == 1899 and s({'f': [1899]}, hc=[1899])[0] == 1899          # the author's own copyright line / Hardcover says so, too
    assert s({'f': [1899]}, wd=[])[0] == 1899 and s({'f': [1899]}, ey=[1899] * 9 + [1900] * 2)[0] == 1899  # Wikidata does not know it / most editions say 1899
    assert (s({'f': [1897]}, ol=[1897]) or (1897,))[0] == 1897                                         # more than a year apart: as before


@pytest.mark.parametrize('a,b', [('Mira Tarn Novel', 'Mira Tarn'), ('Ezra Quill Mystery', 'Ezra Quill'), ('A Mira Tarn Novel', 'Mira Tarn'), ('The Tarnbridge Novels', 'The Tarnbridge Novels'), ('Tarn Next Novels', 'Tarn Next Novels'), ('The Tarn Mystery', 'The Tarn Mystery'),
                                 ('Magic & Mystery', 'Magic & Mystery'), ('Magic and Mystery', 'Magic and Mystery'), ('Accidental Baker Mysteries', 'Accidental Baker Mysteries'), ('Tarn Murder Mystery', 'Tarn Murder Mystery'), ('Tarn: The Graphic Novel', 'Tarn: The Graphic Novel'), ('Tarn Novel', 'Tarn Novel')])
def test_a_label_without_its_article(a, b): assert E.clean_series818(a) == b


def test_not_when_a_volume_is_called_that(): assert E.clean_series818('Mira Tarn Mystery', ['Mira Tarn Mystery: The Lamp']) == 'Mira Tarn Mystery'


@pytest.mark.parametrize('p', ['KDP', 'kdp', 'KDP Print US', 'Amazon Digital Services', 'Amazon Digital Services LLC - KDP Print US', 'Kindle Direct Publishing'])
def test_the_print_service_is_no_publisher(p): assert E.publisher_clean755(p)[1] == 'unknown'


@pytest.mark.parametrize('p', ['Independently published', 'Amazon Original Stories', 'AmazonClassics', 'Writers Exchange E-Publishing'])
def test_these_stay(p): assert not E.RE_PUB_NONE921.match(p)


V = [['Mystery', 4], ['Classics', 4], ['Murder', 1]]


def test_no_science_fiction_at_all():
    f = S.mystery3135; g = ['Classics', 'Science Fiction', 'Alternate History']
    assert f(g, V, 'The Lamp of Tarn: a stolen diamond and a sergeant who grows roses') == ['Classics', 'Mystery']
    for a in ((g, V, 'a time travel story'), (g, V[:1], ''), (g, V + [['Dystopian', 1]], ''), (g, [['Mystery', 2], ['Classics', 9]], ''), (g, [['Mystery', 3], ['Classics', 9]], ''), (g, [['Classics', 31], ['Satire', 8]], ''), (g + ['Fantasy'], V, ''), (['Classics', 'Mystery'], V, ''), (g, None, '')): assert f(*a) is None


def test_in_the_library_task():
    out = []; r = {'id': '1', 'lib': 'l', 'title': 'The Lamp', 'subtitle': '', 'description': 'A stolen diamond.', 'duration': 20000, 'genres': ['Classics', 'Science Fiction', 'Alternate History'], 'tags': set(), 'series': [], 'authors': ['A Quill'], 'year': '1868', 'added': 0, 'path': '', 'narrators': ['N']}
    ctx = {'abs_update': lambda i, k, t, up, em, src, **kw: out.append(up['genres']) or True, 'dry_run': False, 'genre_drops': {}, 'genre_series_drops': {}, 'genre_votes984': {}, 'genre_votes1167': {'l_1': V}, 'genre_max': 6,
           'genre_ladders': {'l_1': [['Literature & Fiction', 'Classics'], ['Science Fiction & Fantasy', 'Science Fiction', 'Alternate History']]}}
    S.series_genre_fill(ctx, [r]); assert out == [['Classics', 'Mystery']]; out.clear(); S.series_genre_fill(ctx, [r]); S.series_genre_fill(ctx, [r]); assert not out and 'alternatehistory' in S.hcfix3101(ctx['genre_series_drops'], 'l_1')


def test_ebooks_alone_and_in_a_row(lib, monkeypatch):
    mk, out = lib; monkeypatch.setattr(A, 'HC_CACHE', {}); b = [mk(str(n), f'T{n}', ['Science Fiction']) for n in (1, 2, 3)] + [mk('9', 'Lamp', ['Classics', 'Science Fiction'])]
    for _, i in b[:3]: i['media']['metadata']['seriesName'] = f"Tarn #{i['id']}"
    A.HC_CACHE[f"{b[0][0]}_1"] = {'id': 5, 'gva': [['Fantasy', 17]]}; A.HC_CACHE[f"{b[3][0]}_9"] = {'id': 6, 'gva': V}
    E.genre_pass985(b, False, {}); assert [(i, sorted(g)) for i, g, _ in out] == [('9', ['Classics', 'Mystery'])]
    out.clear(); E.genre_pass985(b, False, {}); assert out == []


def test_a_drama_writes_the_same_row():
    import graphic_audio as G
    assert [G.aside(x) for x in ('Ismo Hill Mystery', 'The Hill Mystery', 'Magic & Mystery', 'Hill Mystery')] == ['Ismo Hill', 'The Hill Mystery', 'Magic & Mystery', 'Hill Mystery']


def test_to_speculate_is_not_speculative_fiction():
    import abs_series as S
    assert not S.RE_SPEC3135.search('The butler and the maid speculate on the mystery') and S.RE_SPEC3135.search('a speculative novel')


def test_the_ebook_alone_asks_wikidata_itself(lib1270):
    """The audiobook with Wikidata's answer went to the dramas: the e-book has only Hardcover's 1900."""
    lib = lib1270
    lib['add']('e1', 1, '2005', hc=[1900] * 4, wd=None, yr={'p': [2014], 'f': [1899]}); lib['run'](); assert '1900' not in [y for _, y in lib['out']]          # no answer: nothing is guessed
    lib['live'] = {'e_e1': {'wd': [{'q': 'Q1', 'l': True, 'y': [1900], 's': []}], 'ol': {'y': 1899}}}; A.YEAR_IMPRINT1107.clear(); lib['last'].clear(); lib['books'][0][1]['media']['metadata']['publishedYear'] = '2005'
    assert lib['run']() == [('e1', '1900')] and lib['run']() == []


def test_who_is_asked():
    f = YI.year_before3131; assert f({'p': [2014], 'f': [1899]}, [1900], ['1900'] * 4) and not f({'f': [1899], 'c': [1899]}, [1900], [1900] * 4) and not f({'f': [1898]}, [1900], [1900] * 4) and not f({'f': [1899]}, [1900], [1900] * 2)
