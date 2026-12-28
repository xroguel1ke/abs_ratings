"""F3250 - F3262: a publisher's placeholder as a cover, the copyright page behind the last chapter, the house behind the company, a shelf that is no genre, a file nobody could prove. Made-up books."""
import io, json, os, sys, types, zipfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault('CONFIG_DIR', '/tmp/f3250')
import pytest
import abs_ratings as A, abs_series as S, ebook_content as C, ebook_meta as E, final_check as F, main_fields as MF, year_imprint as YI


def fields(color, white=(255, 255, 255), size=(700, 1006), swap=False):
    Image = pytest.importorskip('PIL.Image'); w, h = size; im = Image.new('RGB', size, white); c = lambda x0, x1, y0, y1: im.paste(color, (int(w * x0), int(h * y0), int(w * x1), int(h * y1)))
    c(.71, 1, 0, .6); c(0, .71, .605, .795); c(.71, 1, .805, 1)
    if swap: im = im.transpose(Image.Transpose.FLIP_LEFT_RIGHT)
    return im


@pytest.mark.parametrize('color', [(243, 112, 33), (0, 90, 160), (120, 20, 40)])
def test_the_placeholder_of_a_publisher(color):
    im = fields(color); assert E.fields3250(im) and not E.fields3250(fields(color, swap=True)) and not E.fields3250(fields((240, 240, 240))) and not E.fields3250(fields(color, white=(200, 180, 90))) and not E.fields3250(fields(color, size=(900, 900)))
    b = io.BytesIO(); im.save(b, 'JPEG'); assert E.cover_verdict853(b.getvalue()) == 'default picture'


def epub(pages, desc=''):
    b = io.BytesIO(); z = zipfile.ZipFile(b, 'w'); n = len(pages)
    z.writestr('c.opf', '<package><metadata/><manifest>' + ''.join(f'<item id="p{i}" href="p{i}.html"/>' for i in range(n)) + '</manifest><spine>' + ''.join(f'<itemref idref="p{i}"/>' for i in range(n)) + '</spine></package>')
    for i, p in enumerate(pages): z.writestr(f'p{i}.html', p)
    z.close(); return zipfile.ZipFile(io.BytesIO(b.getvalue()))


END = '<p>THE GLASS APE. Copyright © 2005 by North LLC.</p><p>Library of Congress Cataloging-in-Publication Data</p><p>The Glass Ape / by Ada Quill and Bo Marsh; illustrations by Ada Quill.—1st ed.</p><p>ISBN 0-312-34915-7</p>'


def test_the_copyright_page_behind_the_last_chapter(monkeypatch):
    monkeypatch.setattr(E, 'A', A); ch = [f'<p>Chapter {i}</p>' for i in range(20)]; import anthologies as AN
    t = E.epub_pages889(epub([*ch, END, '<p>About the publisher</p>'])); assert E.title_page889(t, ['Ada Quill'], 'Bo Marsh') == 1 and E.title_page889(E.no_end3252(t), ['Ada Quill'], 'Bo Marsh') == 0 and AN.no_end3252(t) == E.no_end3252(t) and AN.no_end3252(None) is None
    assert E.title_page889(E.epub_pages889(epub([*ch, END.replace('/ by', '/ also by')])), ['Ada Quill'], 'Bo Marsh') == 0
    assert E.END3252 not in E.epub_pages889(epub([*ch, '<p>An excerpt from The Wax Ape</p>' + END])) and E.END3252 not in E.epub_pages889(epub(['<p>x</p>', END])) and E.END3252 not in E.epub_pages889(epub([*ch, END, *ch]))


def test_the_only_edition_known_is_a_reissue():
    yr = {'p': [2005], 'r': [2005], 'b': [2013], 's': [2005]}; go = lambda y=yr, cur=(2025,), **k: (YI.settle(y, list(cur), **{'hc': [2025], 'ey': [2025], **k}) or (0,))[0]
    assert go() == 2005 and go(asked=False) == 0 and go(ey=[2025, 2024]) == 0 and go(wd=[2025]) == 0 and go(cur=(2006,), hc=[2006], ey=[2006]) == 0 and go({'p': [2005]}) == 0 and go({**yr, 'c': [1998, 2005]}) == 0 and go(aud=2004) == 0


@pytest.mark.parametrize('p, want', [('Lamp Street Books®, an imprint of Harbour Books', 'Lamp Street Books'), ('Lamp Street Books, a division of Harbour House, Inc.', 'Lamp Street Books'), ('Tor™', 'Tor'), ('Lamp Street Books (an imprint of Harbour)', 'Lamp Street Books'),
                                     ('Simon & Schuster', 'Simon & Schuster'), ('Harbour, Quill & Sons', 'Harbour, Quill & Sons'), ('Imprint', 'Imprint')])
def test_signs_that_are_no_name(p, want): assert E.pub_catalogue897(p) == want


def test_the_line_of_the_house():
    page = lambda *l: [[1, 0, ['Copyright © 2010 by Ada Quill', 'All rights reserved.', *l]]]; n = lambda *l: YI.names(page(*l))[0]
    assert ['l', 'Forge Books'] in n('A Forge Book', 'Published by Tom Doherty Associates, LLC') and ['l', 'Tor Teen'] in n('A Tor Teen Book', 'Published by Tom Doherty Associates, LLC')
    assert not any(k == 'l' for k, _ in n('A Forge Book', 'Published by Lamp House')) and not any(k == 'l' for k, _ in n('Published by Tom Doherty Associates, LLC', 'Read a Forge Book today'))


@pytest.fixture
def row(monkeypatch, tmp_path):
    books, wrote = [], []; monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'EBOOK_LIBRARY_IDS', ['e']); monkeypatch.setattr(A, 'MANUAL_FIELDS', {}); monkeypatch.setattr(A, 'CHANGES_FILE', str(tmp_path / 'c.jsonl'))
    monkeypatch.setattr(E, 'lib_series_names732', lambda l: set()); monkeypatch.setattr(E, 'full', lambda i: next(b for b in books if b['id'] == i)); monkeypatch.setattr(A, 'undone_before', lambda *a: False); monkeypatch.setattr(A, '_UNDONE_VAL', {})
    monkeypatch.setattr(A, 'abs_update', lambda iid, k, t, up, m, src, **kw: wrote.append((iid, up['publisher'])) or True)
    def run(pubs, read, tags=(), isbn=''):
        books[:] = [{'id': f'v{i}', 'media': {'tags': list(tags), 'metadata': {'title': f'Harbour {i}', 'authorName': 'Ada Quill', 'publisher': p, 'isbn': isbn, 'seriesName': f'Harbour #{i}', 'language': 'English'}}} for i, p in enumerate(pubs, 1)]; wrote.clear()
        json.dump({'books': {f'e_v{i}': {'v': 'right', **e} for i, e in read.items()}}, open(tmp_path / 'ebook_content.json', 'w')); MF.imprint3070(A, E, [('e', b) for b in books], False, {}); return list(wrote)
    return run


def test_the_parent_in_the_place_of_the_house(row):
    L, H = 'Lamp Street Books', 'Harbour Books'; me = {2: {'np': [['p', L]]}}
    assert row([L, H, L], me) == [('v2', L)] and row([L, H, L], me, tags=['lock_publisher']) == [] and row([L, H], me) == [] and row([L, H, 'Third Press'], me) == []
    assert row([L, H, L], {}) == [] and row([L, H, L], {2: {'np': [['p', L], ['l', H]]}}) == [] and row([L, H, L], {2: {'np': [['p', L]], 'v': 'wrong'}}) == []


def test_the_page_of_another_edition(row, monkeypatch):
    L, H, n = 'Lamp Street Books', 'Harbour Books', '9780593135204'; me = lambda *np, **k: {2: {'np': [list(x) for x in np], **k}}; own = {}; monkeypatch.setattr(E.RI, 'owners', lambda A: own); monkeypatch.setattr(E.RI, 'numbers', lambda *a: {})
    assert row([L, H, L], me(('f', L))) == [] and row([L, H, L], me(('c', L))) == [] and row([L, H, L], me(('p', L)), isbn=n) == [] and row([L, H, L], me(('p', L), ni=[[n, 'e']]), isbn=n) == [('v2', L)]
    own[n] = ['x', [], 0, H]; assert row([L, H, L], me(('p', L), ni=[[n, 'e']]), isbn=n) == []; own[n] = ['x', [], 0, L]; assert row([L, H, L], me(('p', L)), isbn=n) == [('v2', L)]


def test_the_volume_without_the_line_of_the_house(row):
    T, G = 'Tom Doherty Associates', 'Forge Books'; me = lambda **k: {2: {'np': [['p', T]], **k}}
    assert row([T, G, T, T], {2: {'np': [['p', T]], 'nd': 1}}) == []
    assert row([G, T, G, G], me(nd=1)) == [('v2', G)] and row([G, T, G, G], me()) == [] and row([G, T, G], me(nd=1)) == [] and row([G, T, G, 'Tor Books'], me(nd=1)) == [] and row([G, T, G, G], {2: {'np': [['p', T], ['l', 'Tor Books']], 'nd': 1}}) == []


@pytest.mark.parametrize('g, texts, votes, want', [
    (['Drama'], ['The Glass Ape', '', 'A ship waits in the harbour.'], [], True), (['Drama'], ['The Glass Ape', 'A Play in Three Acts', ''], [], False), (['Drama'], ['The Glass Ape', '', 'His tragedy of 1601'], [], False), (['Drama'], ['The Glass Ape'], [['Theatre', 1]], False),
    (['Drama', 'Fantasy'], ['The Glass Ape'], [], False), ([], ['The Glass Ape'], [], False)])
def test_a_shelf_is_no_genre(g, texts, votes, want): assert E.stage_shelf3255(g, *texts, votes=votes) is want


def bk(**k): return F.Book(**{'ebook': True, 'lang': 'english', 'out': [], 'ser': [], **k})


def test_one_letter_the_file_and_hardcover_agree():
    hc = lambda t: [{'by': 'hardcover', 't': t, 'sub': '', 'au': [], 'ser': []}]; go = lambda **k: F.spelled3258(bk(**{'t': 'Judgement Night', 'filed': 'Judgment Night (Lamp Files Book 5)', 'out': hc('Judgment Night'), 'own_edition': True, **k}))
    for uk, us in (('The Lamp Traveller', 'The Lamp Traveler'), ('Safe Harbour', 'Safe Harbor'), ('The Neighbour', 'The Neighbor'), ('Rumours', 'Rumors'), ('Defence Line', 'Defense Line'), ('Judgement Night', 'Judgment Night'), ('Catalogue Nine', 'Catalog Nine')): assert go(t=uk, filed=us, out=hc(us), own_edition=False) is None and go(t=us, filed=uk, out=hc(uk), own_edition=False) is None
    assert go(t='The Lampligter', filed='The Lamplighter', out=hc('The Lamplighter'), own_edition=False)[:2] == ('title', 'The Lamplighter')
    e = {'v': 'right', 'nv': 1, 'yr': {'c': [2014]}}; assert F.own_edition3258(e) and not any(map(F.own_edition3258, ({**e, 'np': [['p', 'Lamp House']]}, {**e, 'ni': [['1', '']]}, {**e, 'v': 'wrong'}, {'v': 'right', 'nv': 1}, None)))
    assert go()[:2] == ('title', 'Judgment Night') and go(ebook=False) is None and go(out=hc('Judgement Night')) is None and go(filed='') is None and go(out=[]) is None
    assert go()[:2] == ('title', 'Judgment Night')
    assert go(t='The Harbours', filed='The Harbour', out=hc('The Harbour')) is None and go(t='Fire Night', filed='Fine Night', out=hc('Fine Night')) is None and go(out=[*hc('Judgment Night'), {'by': 'audible', 't': 'Judgement Night', 'sub': '', 'au': [], 'ser': []}]) is None


def test_the_form_of_the_volume_next_to_it():
    held = lambda n, q: {'2': [('LampNuts Mission Two: The Water Harbour', 'english')]}.get(q, []); go = lambda **k: F.row_form3262(bk(**{'t': 'The Perfect Harbour', 'filed': 'Lampnuts Mission Three: The Perfect Harbour', 'ser': [('LampNuts', '3')], 'held': held, **k}))
    assert go()[:2] == ('title', 'LampNuts Mission Three: The Perfect Harbour') and go(held=lambda n, q: [('The Water Harbour', 'english')]) is None and go(ser=[('LampNuts', '4')]) is None and go(filed='The Perfect Harbour') is None and go(t='The Wax Harbour') is None
    assert go(t='LampNuts Mission Three: The Perfect Harbour') is None


def test_a_file_nobody_could_prove(monkeypatch):
    why = 'word of the title in the text, but our author is nowhere in it, it names Anonymous'; said = []
    def go(**e):
        c = object.__new__(C.Check); it = {'id': 'x', 'path': '/b/x', 'media': {'tags': e.pop('tags', []), 'metadata': {'title': 'The Harbour Nights', 'authorName': 'Ada Quill'}}}; c.items = {'e_x': ('e', it)}; c.books = {'e_x': {'v': 'unclear', 'kind': 'author', 'why': why, 'nw': 150000, 's': 1, **e}}
        c.st, c.tries, c.A, c.E, c.sig, c.changed = {}, {}, types.SimpleNamespace(OVERRIDES={}), types.SimpleNamespace(review758=lambda *a: said.append(a[2])), lambda i: 1, False; return c.orders({}, 'now'), c.doubt
    o, d = go(); assert o == {} and d['e_x']['kind'] == 'ebook_doubtful_file' and 'Anonymous' in d['e_x']['reason'] and not any(said)   # no order, nothing for the owner
    for e in ({'v': 'right'}, {'nw': 900}, {'why': 'too little evidence'}, {'s': 2}): assert go(**e) == ({}, {})


V = lambda **k: [[a.replace('_', ' '), n] for a, n in k.items()]
def test_fantasy_that_two_voices_refute():
    sf = [['Science Fiction & Fantasy', 'Fantasy', 'Epic'], ['Science Fiction & Fantasy', 'Science Fiction', 'Adventure']]
    assert S.other_kind3259(['Fantasy', 'Classics', 'Adventure', 'Epic Fantasy'], V(Science_Fiction=3, Fantasy=1), sf) == ['Science Fiction', 'Classics', 'Adventure'] and S.other_kind3259(['Fantasy', 'Classics'], V(Science_Fiction=3, Fantasy=1), sf[:1]) is None and S.other_kind3259(['Fantasy'], V(Science_Fiction=3, Fantasy=2), sf) is None
    many = V(Classics=8, Young_Adult=6, Juvenile_Fiction=3, Friendship=2, Gardens=2, Orphans=2, Family=2, Nature=1); assert S.other_kind3259(["Children's Audiobooks", 'Classics', 'Fantasy'], many, []) == ["Children's Audiobooks", 'Classics'] and S.other_kind3259(['Classics', 'Fantasy'], [*many, ['Magic', 1]], []) is None and S.other_kind3259(['Classics', 'Fantasy'], many[:4], []) is None
    for w in ('Dragons', 'Fairy Tales', 'Witches', 'Wizards', 'Folklore', 'Epic', 'Demons', 'Surreal', 'Weird', 'Gods', 'Angels', 'Monsters', 'Drachen', 'Märchen', 'Werewolves', 'Elves', 'Occult'): assert S.other_kind3259(['Fantasy', 'Classics'], [*many, [w, 1]], [['Science Fiction & Fantasy', 'Fantasy', 'Epic']]) is None
    h = V(Historical_Fiction=2, Fantasy=1); lad = [['Literature & Fiction', 'Biographical Fiction']]; assert S.other_kind3259(['Historical Fiction', 'Fantasy'], h, lad) == ['Historical Fiction'] and S.other_kind3259(['Historical Fiction', 'Fantasy'], h, []) is None and S.other_kind3259(['Historical Fiction', 'Fantasy', 'Science Fiction'], h, lad) is None


def test_a_refuted_shelf_pushes_nothing_out():
    l = [['Literature & Fiction', 'Classics'], ['Science Fiction & Fantasy', 'Fantasy', 'Epic'], ['Science Fiction & Fantasy', 'Science Fiction', 'Adventure']]; d = {'fantasy', S.NO_SHELF3259} | S.FANTASY_SUBGENRES
    assert 'Science Fiction' in S.rebuild_genres(['Classics', 'Science Fiction'], l, 6, d) and 'Fantasy' in S.rebuild_genres(['Classics', 'Fantasy'], l, 6, set())


def test_science_fiction_alone_in_a_row_of_fantasy(monkeypatch):
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(E, 'lib_series_names732', lambda l: set()); mk = lambda i, g, a='Ada Quill': ('e', {'id': str(i), 'media': {'metadata': {'title': f'T{i}', 'authorName': a, 'seriesName': f'Harbour Lays #{i}', 'genres': g}}}); me = mk(9, ['Science Fiction'])
    go = lambda rest: E.fantasy_row3260([*rest, me], me[1], 'e'); full = [mk(i, ['Fantasy', 'Classics']) for i in range(4)]
    assert go(full) and not go(full[:3]) and not go([*full, mk(5, ['Classics'])]) and not go([mk(i, ['Fantasy', 'Science Fiction']) for i in range(4)]) and not go([mk(i, ['Fantasy'], 'Cy Other') for i in range(5)])


@pytest.mark.parametrize('answer, want, asks, shown', [(['Drama'], ['Drama'], 1, [{}]), ([], [], 1, [{}]), (['Mystery'], ['Mystery'], 1, [{}]), ([], ['Drama'], 1, [])])
def test_one_place_asks_and_decides(monkeypatch, answer, want, asks, shown):
    """What Audible's own text calls a play keeps the shelf, although our description does not say it: no swing. What it took off is not asked again before its time."""
    it = {'id': 'e', 'media': {'tags': [], 'metadata': {'title': 'The Glass Ape', 'authorName': 'Ada Quill', 'language': 'English', 'genres': ['Drama'], 'description': 'A ship waits.'}}}; m = it['media']['metadata']; asked, wrote = [], []
    monkeypatch.setattr(E, 'A', A)
    for k, x in (('genre_blocked756', lambda *a: False), ('MANUAL_FIELDS', {}), ('DRY_RUN', False), ('yours981', lambda *a: False), ('journal_last', lambda *a: {'source': 'ebook_genres825', 'new': ['Drama']}), ('abs_update', lambda i, k, t, u, *a, **kw: wrote.append(u) or True)): monkeypatch.setattr(A, k, x)
    monkeypatch.setattr(E, 'full', lambda i: json.loads(json.dumps(it))); monkeypatch.setattr(E, 'audible_genres825', lambda *a: asked.append(1) or a[-1].extend(shown) or (list(answer), True)); import time
    st = {'e': {'t': 1, 'sv': E.SERIES_VERSION732, 'ag': int(time.time() * 1000), 'agv': E.PLAYS2231}}
    for _ in range(3): E.genre_audible825([('L', it)], st, set(), False, {})
    assert m['genres'] == want and len(asked) == asks and len(wrote) == (want != ['Drama']) and st['e']['pl'] == 1
    st['e'].pop('pl'); m['genres'] = ['Drama']; asked.clear(); monkeypatch.setattr(A, 'yours981', lambda *a: True); E.genre_audible825([('L', it)], st, set(), False, {}); assert m['genres'] == ['Drama'] and not asked


def test_the_summary_of_the_shop_calls_it_a_play(monkeypatch):
    monkeypatch.setattr(E, 'A', A); p = lambda s: {'asin': 'B0', 'title': 'The Glass Ape', 'publisher_summary': s, 'category_ladders': [{'ladder': [{'name': 'Arts & Entertainment'}, {'name': 'Drama & Plays'}]}]}
    monkeypatch.setattr(S, 'rebuild_genres', lambda *a, **k: ['Drama']); go = lambda s: (monkeypatch.setattr(E, 'audible_books829', lambda *a: ([p(s)], True)), E.audible_genres825('The Glass Ape', 'Ada Quill', 'english', 'h', 'www.audible.com'))[1][0]
    assert go('A play in three acts.') == ['Drama'] and go('A ship waits in the harbour.') == []
