"""F2530: publisher and ISBN from the e-book's own copyright page (year_imprint.names, main_fields.page_names2530, ebook_content). All books here are made up."""
import json, os, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A, ebook_content as C, ebook_meta as E, main_fields as MF, year_imprint as YI
from test_f1010_publishers import lib   # noqa: F401


def page(*lines):
    imp = []; YI.collect(imp, 1, 40, ['Copyright © 2019 Ada Quill', *lines]); return YI.names(imp)


def kinds(*lines): return {k: h for k, h in page(*lines)[0]}


def test_houses():
    assert kinds('Published by Tarn Hollow Press, 2019')['p'] == 'Tarn Hollow Press'
    assert kinds('Published in the United States by Del Rey, an imprint of Random House, New York.')['u'] == 'Del Rey'
    assert 'u' not in kinds('Published in Australia by Random House Australia')
    assert kinds('E-book published in 2017 by Blackstone Publishing')['e'] == 'Blackstone Publishing'


@pytest.mark.parametrize('line', ['First Edition', 'Kindle Edition', 'BOOK SIX', "PUBLISHER'S NOTE", 'Publishers Since 1838', 'The Apocalyptic Book Club'])
def test_no_house(line): assert not page(line)[0]


def test_review_of_the_houses():
    assert kinds('Published in the United States by Oxford Hollow Press 198 Madison Avenue, New York') == {'u': 'Oxford Hollow Press'} and kinds('Published by Studio 70 Books') == {'p': 'Studio 70 Books'}
    assert not page('A Division of Quill House')[0] and not page('an imprint of Quill House')[0]
    assert house([['k', 'Ash Digital'], ['f', 'Birch House']]) == '' and house([['f', 'Birch House']]) == 'Birch House' and house([['k', 'Ash Digital'], ['f', 'Birch House'], ['p', 'Cedar Press']]) == 'Cedar Press'


def test_numbers():
    n = lambda *x: {i: k for i, k in page(*x)[1]}
    assert n('ISBN: 978-1-68068-476-6 (Print)', 'ISBN: 978-1-68068-477-3 (E-book)') == {'9781680684766': 'p', '9781680684773': 'e'}
    assert n('Hardback ISBN 9780593874431', 'Ebook ISBN 9780593874448') == {'9780593874431': 'p', '9780593874448': 'e'}
    # a catalogue record of the whole series
    assert set(n('Identifiers: ISBN 9780316412896 (v. 1 : pbk.) | ISBN 9780316442886 (v. 2 : pbk.)', 'ISBNs: 978-1-9753-0199-6 (paperback)', '978-1-9753-0198-9 (ebook)')) <= {'9781975301996', '9781975301989'}


CLEAN = lambda x: E.isbn_clean755(x)
pick = lambda ni, bad=(), own=(): MF.page_isbn2530(ni, CLEAN, lambda i: i in bad, lambda i: i in own)
P, B, X = '9781680684766', '9781680684773', '9780593874448'


def test_which_number():
    assert pick([[P, 'p'], [B, 'e']]) == B and pick([[P, 'p']]) == P and pick([[P, '']]) == P
    assert pick([[P, ''], [X, '']]) == '' and pick([[P, 'a']]) == '' and pick([[B, 'e']], bad=[B]) == ''
    assert pick([[P, 'r']]) == '' and pick([[P, 'r']], own=[P]) == P and pick([['9781234567890', '']]) == ''


def house(np, authors=('Ada Quill',), known=()):
    return MF.page_house2530(np, {'authors': list(authors)}, lambda h: E.publisher_clean755(h)[0] if E.publisher_clean755(h)[1] == 'ok' else '', lambda h: False, lambda h: h in known)


def test_which_house():
    assert house([['u', 'Del Rey'], ['f', 'Voyager']]) == 'Del Rey' and house([['p', 'Tor'], ['p', 'Orbit']]) == '' and house([['p', 'Tor'], ['p', 'Orbit'], ['c', 'Orbit']]) == 'Orbit'
    assert house([['o', 'Kadokawa']]) == '' and house([['a', 'Pixel Perfect Publishing']]) == '' and house([['a', 'Tor']], known=['Tor']) == 'Tor'
    assert house([['c', 'Ada Quill']]) == '' and house([['p', 'Ada Quill']]) == 'Ada Quill' and house([['c', 'Ada Quill/ Yellow Door Publishing']]) == 'Yellow Door Publishing'
    assert house([['p', 'The Eallantine Publishing Group'], ['u', 'The Ballantine Publishing Group']]) == '' and house([['p', 'arrangement']]) == ''
    for x in ('Independently published', 'CreateSpace', 'KDP', 'Smashwords', 'Kindle Direct Publishing', 'Amazon', 'Books on Demand', 'Audible Studios'): assert house([['p', x]]) == '', x


OL = {}
@pytest.fixture(autouse=True)
def open_library(monkeypatch):
    """Open Library answers every number: unknown there, or what OL says."""
    OL.clear(); monkeypatch.setattr(E.RI if hasattr(E, 'RI') else __import__('recording_isbns'), 'ask_owners', lambda A_, E_, n, most=8: OL.setdefault('asked', []).append(list(n)) or True)
    RI = __import__('recording_isbns'); monkeypatch.setattr(RI, 'owner_known', lambda A_, i: i not in OL.get('silent', ())); monkeypatch.setattr(RI, 'owners', lambda A_: OL)


def store(**books): json.dump({'books': {f'eb_{k}': {'v': 'right', 'nv': 1, **v} for k, v in books.items()}}, open(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), 'w'))


def test_run(lib):   # noqa: F811
    mk, out, asked, ans = lib; np, ni = [['p', 'Tarn Hollow Press']], [[B, 'e']]
    eb = [mk('eb', 'a', 'Both'), mk('eb', 'b', 'Has both', publisher='Tor', isbn=X), mk('eb', 'c', 'Locked', tags=['lock_publisher', 'lock_isbn']), mk('eb', 'd', 'Wrong text'), mk('eb', 'e', 'Hand'), mk('eb', 'f', 'Undone')]
    store(a=dict(np=np, ni=ni), b=dict(np=np, ni=[[P, 'e']]), c=dict(np=np, ni=[[P, 'e']]), d=dict(np=np, v='wrong'), e=dict(np=np), f=dict(np=np))
    A.MANUAL_FIELDS['eb_e'] = {'publisher': ''}; A._UNDONE_VAL['eb_f', 'publisher'] = {A.listing_value('publisher', 'Tarn Hollow Press')}
    MF.page_names2530(A, E, eb, False, {}); assert out == [('eb_a', {'publisher': 'Tarn Hollow Press', 'isbn': B}, MF.SRC_PAGE2530)] and not asked
    out.clear(); MF.page_names2530(A, E, eb, False, {}); assert out == []
    MF.page_names2530(A, E, [mk('eb', 'a', 'Both')], False, {}, only={'z'}); assert out == []


def test_the_number_of_the_volume_before(lib, monkeypatch):   # noqa: F811
    """Review ('Dark Abyss' prints the number of 'Rebel World'): the author copied the page, the other file prints no number."""
    mk, out, asked, ans = lib; k = dict(publisher='Tor'); eb = [mk('eb', 'a', 'Dark Abyss', authorName='Ada Quill', **k), mk('eb', 'b', 'Rebel World', authorName='Ada Quill', **k)]; store(a=dict(ni=[[B, '']]), b=dict())
    go = lambda dry=False: (out.clear(), MF.page_names2530(A, E, eb, dry, {}), [u for _, u, _ in out])[-1]
    OL[B] = ['Rebel World (The Eternal Frontier) (Volume 4)', ['Ada Quill'], 1]; assert go() == [] and OL['asked'] == [[B]]
    OL[B] = ['Another Name', ['Ada Quill'], 1]; assert go() == [{'isbn': B}]          # no book here is called so: its own title in another form ('The Archer of Beast Woods')
    eb[0][1]['media']['metadata']['isbn'] = None; OL[B] = ['Dark Abyss', ['Ada Quill'], 1]; assert go() == [{'isbn': B}]
    eb[0][1]['media']['metadata']['isbn'] = None; OL['silent'] = {B}; assert go() == []  # not answered: the next run


def test_an_e_book_number_and_the_version_line_behind_it():
    """Review ('Apollo 13'): 'eISBN 978-0-547-52623-2' with 'v1.1015' on the next line was taken for a volume of a catalogue record; and 'eISBN' names the e-book."""
    n = lambda *x: {i: k for i, k in page(*x)[1]}
    assert n('ISBN 978-0-618-05665-1 (pbk.)', 'eISBN 978-0-547-52623-2', 'v1.1015') == {'9780618056651': 'p', '9780547526232': 'e'}
    assert n('e-ISBN: 978-0-345-45429-4', 'v3.0') == {'9780345454294': 'e'} and n('Source ISBN: 978-0-618-05665-1')['9780618056651'] != 'e' and not n('ISBN 9780316412896 v. 1', 'x')


def test_a_number_of_another_book(lib, monkeypatch):   # noqa: F811
    mk, out, asked, ans = lib; store(a=dict(ni=[[B, 'e']]), b=dict(ni=[[B, 'e']])); k = dict(publisher='Tor')
    MF.page_names2530(A, E, [mk('eb', 'a', 'One', **k), mk('eb', 'b', 'Two', **k)], False, {}); assert out == []   # two files claim it
    store(a=dict(ni=[[B, 'e']])); MF.page_names2530(A, E, [mk('eb', 'a', 'One', **k), mk('eb', 'c', 'Two', isbn=B, **k)], False, {}); assert out == []
    monkeypatch.setattr(E, 'kept_editions1011', lambda: [(7, {'title': 'Seven Heroes', 'isbn_13': B})]); MF.page_names2530(A, E, [mk('eb', 'a', 'The Chosen Ones', **k)], False, {}); assert out == []
    monkeypatch.setattr(E, 'kept_editions1011', lambda: [(7, {'title': 'Star Wars: The Chosen Ones', 'isbn_13': B})]); MF.page_names2530(A, E, [mk('eb', 'a', 'The Chosen Ones', **k)], False, {}); assert [u for _, u, _ in out] == [{'isbn': B}]


def test_old_books_are_read_once_more_only_where_something_is_missing():
    it = lambda i, **m: ('L', {'id': i, 'media': {'metadata': {'title': i, **m}}}); c = C.Check.__new__(C.Check); c.recs = {}; c.items = {'L_a': it('a', publisher='Tor'), 'L_b': it('b', publisher='Tor', isbn=B)}; c.sig = lambda i: [1, 1]
    e = {'s': [1, 1], 'v': 'right', 'ver': C.VERSION, 'o': 1, 'yv': YI.VERSION, 'mv': C.SEVERAL, 'nw': 9}; c.books = {'L_a': dict(e), 'L_b': dict(e)}
    assert c.due('L_a') == 'names' and c.due('L_b') == ''
    c.books['L_a'].update(hf=1, hw=time.time()); assert c.due('L_a') == ''; c.books['L_a'].update(hw=0); assert c.due('L_a') == 'names'; c.books['L_a']['nv'] = YI.NAMES; assert c.due('L_a') == ''


@pytest.mark.parametrize('mark', ['Independently published', 'CreateSpace Independent Publishing Platform', 'Amazon Digital Services LLC - KDP Print US'])
def test_a_print_shop_gives_way_to_the_house_of_the_page(lib, mark):   # noqa: F811
    mk, out, asked, ans = lib; k = dict(publisher=mark, isbn=X); np = [['p', 'Tarn Hollow Press']]
    eb = [mk('eb', 'a', 'Named', **k), mk('eb', 'b', 'Nobody named', **k), mk('eb', 'c', 'Locked', tags=['lock_publisher'], **k), mk('eb', 'd', 'Hand', **k), mk('eb', 'e', 'Undone', **k), mk('eb', 'f', 'House', isbn=X, publisher='Amazon Original Stories'), mk('eb', 'g', 'Chosen', **k)]
    store(a=dict(np=np), b=dict(np=[['o', 'Tarn Hollow Press']]), c=dict(np=np), d=dict(np=np), e=dict(np=np), f=dict(np=np), g=dict(np=np)); mk.was['eb_g', 'publisher'] = {'source': 'manual', 'old': 'Tor', 'new': mark}
    A.MANUAL_FIELDS['eb_d'] = {'publisher': mark}; A._UNDONE_VAL['eb_e', 'publisher'] = {A.listing_value('publisher', 'Tarn Hollow Press')}
    MF.page_names2530(A, E, eb, False, {}); assert out == [('eb_a', {'publisher': 'Tarn Hollow Press'}, MF.SRC_PAGE2530)]
    out.clear(); MF.page_names2530(A, E, eb, False, {}); assert out == []


@pytest.fixture
def two(lib, monkeypatch):   # noqa: F811
    """'The General' has the number, 'The Witch' prints it."""
    mk, out, asked, ans = lib; monkeypatch.setattr(E.RI, '_PAGES', {'own': {}, 'read': {}}); monkeypatch.setattr(E.RI, '_OWN', {'path': None, 'd': {}}); k = dict(publisher='Tor')
    def go(general, witch, eds=(), isbn=B, **m):
        out.clear(); monkeypatch.setattr(E, 'kept_editions1011', lambda: [(1, {'title': 'The General', 'isbn_13': i}) for i in eds]); eb = [mk('eb', 'g', 'The General', isbn=isbn, **{**k, **m}), mk('eb', 'w', 'The Witch', **k)]
        store(**{x: v for x, v in (('g', general), ('w', witch)) if v is not None}); MF.page_names2530(A, E, eb, False, {}); return {i: u for i, u, _ in out}
    return go


def test_a_number_another_file_prints(two):
    printed, both = dict(ni=[[B, '']]), dict(ni=[[B, ''], [B, 'r']])
    assert two({}, printed) == {'eb_g': {'isbn': ''}, 'eb_w': {'isbn': B}}
    assert two(dict(ni=[[X, 'e']]), printed) == {'eb_g': {'isbn': X}, 'eb_w': {'isbn': B}}   # its own page has the right one
    assert two(dict(ni=[[B, 'e']]), printed) == {} and two(None, printed) == {}   # both print it; its own file was not read
    assert two({}, printed, eds=[B]) == {} and two({}, both, eds=[B]) == {'eb_g': {'isbn': ''}, 'eb_w': {'isbn': B}}   # against Hardcover the file's page and record together
    assert two({}, dict(ni=[[B, 'p'], [X, 'e']])) == {'eb_w': {'isbn': X}} and two({}, dict(ni=[[B, 'r']])) == {}
    assert two({}, printed, language='German') == {} and two({}, printed, tags=['lock_isbn']) == {}


def test_the_isbn_step_does_not_bring_it_back(two):
    two({}, dict(ni=[[B, ''], [B, 'r']]), eds=[B]); m = {'title': 'The General', 'authorName': 'A B', 'language': 'English'}
    assert E.RI.why(A, E, B, 'Tor', {}, m).startswith('strong') and not E.RI.why(A, E, B, 'Tor', {}, {**m, 'title': 'The Witch'}) and not E.RI.why(A, E, B, 'Tor', {}, {**m, 'title': 'Never read'})


def test_hardcover_calls_the_print_number_audio(two):
    two({}, dict(ni=[[B, '']])); m = {'title': 'The Witch', 'authorName': 'A B', 'language': 'English'}; e = {'isbn_13': B, 'reading_format_id': 2, 'audio_seconds': None, 'publisher': {'name': 'Baen Books'}}
    step = lambda e, m=m: E.isbn_pub755(B, 'Baen Books', [E.RI.not_a_recording(E, e, m)], 'English', own=[], hc_id=1, title=m['title'])[0]
    assert step(e) == {} and E.isbn_pub755(B, 'Baen Books', [e], 'English', own=[], hc_id=1, title='The Witch')[0] == {'isbn': ''}   # F2533
    assert step({**e, 'audio_seconds': 5000}) == step({**e, 'publisher': {'name': 'Podium Audio'}}) == step(e, {**m, 'title': 'The General'}) == {'isbn': ''}


def test_a_list_of_the_series_owns_no_number(two):
    """F2534 ('Calamity' / 'Firefight')."""
    assert [B, 'x'] in page('Copyright © 2016 by Ada Quill', 'Excerpt from Skyward copyright © 2018 by Ada Quill', 'All rights reserved.', 'Published in the United States by Quill Press', 'First Edition: March 2016', 'Library of Congress Cataloging-in-Publication Data', f'Ebook ISBN {B}')[1]
    long_ = [[x, 'p'] for x in ('9780385743587', '9780375991226', '9780385390101', '9780385743600')]
    assert two({}, dict(ni=[[B, 'e'], *long_[:3]])) == {'eb_g': {'isbn': ''}, 'eb_w': {'isbn': B}}
    assert 'eb_g' not in two({}, dict(ni=[[B, 'e'], [P, ''], [P, 'r'], *long_]))   # a list: the file's record names another printed number
    for rec in ([], [[B, 'r']], [[long_[0][0], 'r']], [['9780552562898', 'r']]):   # review: hardcover, paperback, library binding, large print and e-book of ONE book ('Six of Crows')
        assert two({}, dict(ni=[[B, 'e'], *long_, *rec])) == {'eb_g': {'isbn': ''}, 'eb_w': {'isbn': B}}, rec
    assert two(dict(ni=[[B, 'x']]), dict(ni=[[B, 'e']])) == {}   # its own file names it, too
    assert two({}, dict(ni=[[B, 'x']]), isbn='') == {}   # seen beside an excerpt only: not filled


def test_contested_and_marked_books_are_read_once():
    it = lambda i, **m: ('L', {'id': i, 'media': {'metadata': {'title': i, **m}}}); c = C.Check.__new__(C.Check); c.recs = {}; c.sig = lambda i: [1, 1]
    c.items = {'L_a': it('a', publisher='Tor', isbn=B), 'L_b': it('b', publisher='Tor'), 'L_c': it('c', publisher='Independently published', isbn=X), 'L_d': it('d', publisher='Tor', isbn=P)}
    e = {'s': [1, 1], 'v': 'right', 'ver': C.VERSION, 'o': 1, 'yv': YI.VERSION, 'mv': C.SEVERAL, 'nw': 9}; c.books = {k: dict(e) for k in c.items}; c.books['L_b'].update(nv=YI.NAMES, ni=[[B, 'e']])
    assert {k: c.due(k) for k in c.items} == {'L_a': 'names', 'L_b': '', 'L_c': 'names', 'L_d': ''}
