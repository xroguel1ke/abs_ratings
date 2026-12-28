"""F1630-F1635 (2026-12-25: 49 of 5,291 e-books were 'unclear', a reader found 47 of them right): marks that decide more, the length of the audiobook, what becomes of the rest. All books and texts are made up."""
import io, os, sys, time, zipfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A, ebook_content as C
from test_f1000_ebook_content import FILL, book, epub, w   # noqa: F401 (w: a library in memory)

AU, SER = 'Nell Farrow', 'Saltmarsh'
vol = lambda i, t, q, d='', **k: book(i, t, AU, [(SER, str(q))], d, **k)
V1, V2, V3 = (vol(f'v{q}', t, q, d) for q, t, d in ((1, 'The Glass Harbour', 'Ilvane Torrick meets the Glasswright of Pellucid.'), (2, 'The Iron Tide', 'Ilvane Torrick fights Morrowgast, Quenby and Ostrander.'), (3, 'The Last Lamp', 'Ilvane Torrick finds Ferrowmere.')))
N = 8 * 700   # words of a made-up file (8 pages)
audio = lambda b, hours, **k: {**b, 'id': b['id'] + 'a', 'dur': hours * 3600, **k}
FIT = N / 9600
def lib(*more): return C.Library([V1, V2, V3, *more])
def end(*lines): return {'z.xhtml': ''.join(f'<p>{x}</p>' for x in lines)}
def judge(b, L=None, names=('Ilvane', 'Torrick'), front=('Contents', 'Cover'), **k):
    d = C.read(epub('x', AU, list(names), front=list(front), html_title='', **k)); r = C.judge(d, b, L or lib()); assert C.judge(C.unpack(C.pack(d)), b, L or lib())['v'] == r['v']; return r   # a digest says the same


# ---- F1630: the number the file gives itself
@pytest.mark.parametrize('line', ['END OF VOLUME 2', 'End of Book Two.', 'Thank you so much for reading The Iron Tide, Book 2 of Saltmarsh!'])
def test_the_end_says_which_volume(line):
    """Right for volume 2 (with the record or the author beside it), never for its neighbours - not even when the file's record names them."""
    x = end(line, f'by {AU}'); assert judge(V2, extra=x)['v'] == 'right'
    for b in (V1, V3): assert judge(b, extra=x, opf=f"{SER}: {b['t']}", opf_au=(AU,))['v'] == 'unclear', b['t']


def test_the_parts_of_a_novel_end_too(): assert judge(V2, extra=end('END OF BOOK ONE', 'more', 'END OF BOOK TWO', f'by {AU}'))['v'] == 'unclear'
def test_an_end_without_anything_else_of_ours(): assert judge(V2, extra=end('END OF BOOK TWO'), names=())['v'] == 'unclear'


def test_a_series_counted_twice():
    P = 'The Paper Moth'; a, b = (book(f'p{q}', f'{P}: Part 1, Volume {n}', AU, [(P, str(q))], 'Myrtle folds paper.') for q, n in ((2, 2), (3, 3))); L = C.Library([a, b]); k = dict(front=(f'{P}: Part 1 The Folder Volume 2', 'Contents'), names=('Myrtle',))
    assert judge(a, L, **k)['v'] == 'right' and judge(b, L, **k)['v'] == 'unclear' and judge(b, L, opf=b['t'], opf_au=(AU,), **k)['kind'] == 'other'


def test_the_third_part_of():
    b = book('k', 'Die Heimkehr', AU, [('Herr der Lampen', '3')], '', lang=''); k = dict(front=('Dies ist der dritte Teil des Herrn der Lampen.', f'© 1955 {AU}')); assert judge(b, C.Library([b]), **k)['v'] == 'right'
    assert judge({**b, 'ser': [('Herr der Lampen', '2')]}, C.Library([b]), opf='Die Heimkehr', opf_au=(AU,), **k)['v'] == 'unclear'


def test_the_imprint_at_the_end_has_the_catalogue_entry():
    b = book('t', 'Throne of Lamps', AU, [('Throne of Lamps', '1')], 'Ilvane Torrick wakes.'); o = book('t2', 'Crown of Dusk', AU, [('Throne of Lamps', '2')], 'Ilvane Torrick wakes again.'); x = end(f'Copyright © 2012 by {AU}', f'Throne of lamps / by {AU}. — 1st ed.')
    assert judge(b, C.Library([b, o]), extra=x)['v'] == 'right' and judge(o, C.Library([b, o]), extra=x)['v'] != 'right'


# ---- the record of the file with the author in the text, and the length
REC = dict(opf='Saltmarsh: The Iron Tide', opf_au=(AU,))
def test_record_author_and_length():
    x = end(f'Copyright © 2020 by {AU}'); assert judge(V2, lib(audio(V2, FIT)), extra=x, **REC)['v'] == 'right'
    assert judge(V3, lib(audio(V3, FIT)), extra=x, **REC)['v'] == 'unclear' and judge(V2, lib(audio(V2, FIT)), names=(), extra=x, opf='Mole Hunt (working title)', opf_au=(AU,))['v'] == 'unclear'


def test_what_speaks_against_the_record():
    """The record of ours (a tool may have written it), the text of volume 3: its name in front, its number at the end, its ISBN, the persons of its description."""
    x = end(f'Copyright © 2020 by {AU}'); L = lib(audio(V2, FIT)); f = {**V3, 'isbn': '9780306406157'}
    assert judge(V2, L, names=(), extra={**x, **end('END OF VOLUME 3', f'Copyright © 2020 by {AU}')}, **REC)['v'] == 'unclear'
    assert judge(V2, L, names=(), front=('The Last Lamp', 'Chapter list'), extra=x, **REC)['v'] == 'unclear' and judge(V2, C.Library([V1, V2, f, audio(V2, FIT)]), names=(), extra=end(f'Copyright © 2020 by {AU}', 'ISBN 9780306406157'), **REC)['v'] == 'unclear'
    r = judge(V1, lib(audio(V1, FIT)), names=('Morrowgast', 'Quenby', 'Ostrander'), extra=x, opf='The Glass Harbour', opf_au=(AU,)); assert r['v'] == 'unclear' and r['kind'] == 'other'


def test_volume_1_called_like_its_series_needs_the_length():
    b = book('o', 'The Long Butler', AU, [('The Long Butler', '1')], 'Roger Mulligan opens doors.'); o = book('o2', 'The Long Holiday', AU, [('The Long Butler', '2')], 'Roger Mulligan travels.'); x = end(f'Copyright © 2020 by {AU}'); k = dict(names=('Roger', 'Mulligan'), opf='The Long Butler', opf_au=(AU,), extra=x)
    J = lambda h, b=b: judge(b, C.Library([b, o, *([audio(b, h)] if h else [])]), **k); assert J(FIT)['v'] == 'right' and J(0)['v'] == 'unclear' and (r := J(FIT / 1.9))['v'] == 'unclear' and r['kind'] == 'long' and 'several volumes' in r['why']
    assert J(FIT * 1.9)['kind'] == 'short' and J(FIT, o)['v'] != 'right'


# ---- F1632: the length
def test_the_length_never_orders_and_never_takes_a_strong_right():
    for h in (FIT / 3, FIT * 3):
        r = judge(V2, lib(audio(V2, h)), front=('The Iron Tide', AU)); assert r['v'] == 'right' and 'audiobook has' in r['size']                # its title stands there: only a note
        r = judge(V2, lib(audio(V2, h)), names=('Morrowgast', 'Quenby')); assert r['v'] == 'unclear' and r['kind'] in ('long', 'short')          # only the names
    assert 'size' not in judge(V2, lib(audio(V2, FIT)), front=('The Iron Tide', AU))


def test_which_audiobooks_count():
    H = lambda *a: C.Library([V2, *a]).hours(V2); assert H(audio(V2, 5)) == [5] and H(audio(V2, 5, t='Another Title')) == [5] and H(audio(V2, 5, t='Another Title', ser=[(SER, '4')])) == []
    assert H(audio(V2, 5, sub='Abridged')) == [] and H(audio(V2, 5, sub='Unabridged')) == [5] and H(audio(V2, 5, sub='Dramatized Adaptation')) == [] and H(audio(V2, 5, lang='German')) == [] and H(audio(V2, 5, au=['Somebody Else'])) == [] and H(V2) == []


def test_the_old_version_of_a_rewritten_book():
    b = vol('d2', 'Protector', 2); k = dict(front=('Saltmarsh Protector', 'Hero of Dusk (Book 3)', f'By {AU}'), names=(), opf='Saltmarsh Protector', opf_au=(AU,)); r = judge(b, C.Library([b, audio(b, FIT * 1.8)]), **k); assert r['v'] == 'unclear' and r['kind'] == 'version' and 'Hero of Dusk (Book 3)' in r['why']
    assert judge(b, C.Library([b]), **k)['kind'] == 'version'                                                                                 # without an audiobook too


# ---- F1635: another volume with the better claim
def test_a_line_of_ours_does_not_beat_the_title_page_of_another_volume():
    f = ('The Last Lamp', f'by {AU}', 'x', 'y', 'z', 'q', 'The Iron Tide'); assert judge(V3, front=f)['v'] == 'right'; r = judge(V2, front=f); assert r['v'] == 'unclear' and 'The Last Lamp' in r['why']
    assert judge(V2, front=('The Iron Tide', f'by {AU}', 'x', 'y', 'z', 'q', 'The Last Lamp'))['v'] == 'right'


def test_ours_in_a_list_of_another_volume():
    """F1636: 'The Iron Tide' stands in the list or in front of another volume; the file's record or title page names that one. The other way round it is ours."""
    k = dict(front=('Contents', *(f'Chapter {i}' for i in range(1, 12)), 'The Iron Tide', 'A letter from the author'), names=('Ilvane', 'Torrick'))
    r = judge(V2, opf='The Last Lamp (Saltmarsh Book 3)', opf_au=(AU,), **k); assert r['v'] == 'unclear' and r['kind'] == 'other' and 'The Last Lamp' in r['why']
    assert judge(V2, opf='The Iron Tide', opf_au=(AU,), **k)['v'] == 'right' and judge(V3, front=('The Last Lamp', AU), opf='The Last Lamp', opf_au=(AU,))['v'] == 'right'


def test_volume_1_has_a_page_that_names_volume_2():
    """'ALSO IN SERIES / Mage Tank / Mage Tank 2' stands in both; the record of volume 1 has only the name of the series. A real volume 2 says so."""
    a, b = (book(f't{q}', t, AU, [('Lamp Tank', str(q))], 'Ilvane Torrick drives.') for q, t in ((1, 'Lamp Tank'), (2, 'Lamp Tank 2'))); L = C.Library([a, b]); also = {'b.xhtml': '<p>Also in Series</p><p>Lamp Tank</p><p>Lamp Tank 2</p>'}
    k = lambda t: dict(front=(t, f'©2025 {AU}'), extra=also, opf=f'{t}: A LitRPG Adventure', opf_au=(AU,))
    assert judge(a, L, **k('Lamp Tank'))['v'] == 'right' and judge(b, L, **k('Lamp Tank 2'))['v'] == 'right'
    assert judge(b, L, **k('Lamp Tank'))['v'] != 'right' and judge(a, L, **k('Lamp Tank 2'))['v'] != 'right'


@pytest.mark.parametrize('title,file', [('Saltmarsh', 'Saltmarsh: The Iron Tide'), ('Merchant Crab', '[Traveling] Merchant Crab'), ('Lamp Hero', 'Lamp Hero Book 2: A LitRPG Adventure')])
def test_a_title_that_is_part_of_the_other_one(title, file):
    """Volume 1 is called like the series or like a piece of volume 2's title: the running title of volume 2 is not volume 1's."""
    o = 'The Iron Tide' if 'Iron' in file else '[Traveling] Merchant Crab' if 'Crab' in file else 'Lamp Hero 2'; a, b = book('a', title, AU, [(title, '1')], 'Ilvane Torrick walks.'), book('b', o, AU, [(title, '2')], 'Ilvane Torrick walks on.'); L = C.Library([a, b])
    def v(x, t): return C.judge(C.read(epub('x', AU, ['Ilvane'], front=[t, AU], html_title=t, opf=t, opf_au=(AU,))), x, L)['v']
    assert v(a, file) != 'right' and v(a, title) == 'right' and v(b, file) == 'right'


def test_a_book_of_the_same_author_with_the_same_persons():
    """Two books on Roman emperors: the names of the description are in both, the record names the other one."""
    a, b = book('p', 'Pax', AU, d='Nerva, Trajan and Hadrian rule.'), book('q', 'Dominion', AU, d='Nerva, Trajan and Hadrian pray.'); L = C.Library([a, b]); k = dict(names=('Nerva', 'Trajan', 'Hadrian'), opf_au=(AU,))
    assert judge(b, L, opf='Pax', **k)['v'] == 'unclear' and judge(b, L, opf='Dominion', **k)['v'] == 'right'


def test_isbns_of_all_the_volumes_prove_none():
    i = ('9780306406157', '9783161484100', '9781861972712'); B = [{**v, 'isbn': x} for v, x in zip((V1, V2, V3), i)]; L = C.Library(B); x = end(*(f'ISBN {y}' for y in i))
    assert judge(B[0], L, front=('The Last Lamp', AU), extra=x)['v'] == 'unclear' and judge(B[2], L, front=('The Last Lamp', AU), extra=x)['v'] == 'right'


# ---- F1637: another book of the same title, another language
def test_the_same_title_by_somebody_else():
    b = book('e', 'Eclipses', AU, d=''); L = C.Library([b]); k = dict(front=('Eclipses', 'by', 'Quentin Moore', 'Copyright © 2011 Quentin Moore'), names=(), opf='Eclipses'); r = judge(b, L, opf_au=('Quentin Moore',), **k); assert r['v'] == 'unclear' and r['kind'] == 'author' and 'Quentin Moore' in r['why']
    f = lambda who, au=AU, end_=(): judge({**b, 'au': [au]}, L, front=('Eclipses',), names=(), opf='Eclipses', opf_au=who, extra=end(*end_))['v']
    assert f((AU,)) == f(()) == f(('Eclipses',)) == f(('<unknown>',)) == f(('Ursula K. LeGuin',), 'Ursula K. Le Guin') == f(('Quentin Moore',), end_=(f'{AU} is his pen name.',)) == 'right' and f(('Quentin Moore',)) == f(('Shirtaloon',)) == 'unclear'


def test_an_edition_in_another_language():
    x = {f'g{i}.xhtml': '<p>' + 'der Mann und die Frau und der Hund gingen und der Regen fiel ' * 60 + '</p>' for i in range(40)}; k = dict(front=('The Iron Tide', AU), extra=x); r = judge(V2, **k); assert r['v'] == 'unclear' and r['kind'] == 'language'
    g = {**V2, 'lang': 'German'}; assert judge(g, C.Library([g]), **k)['v'] == 'right' and judge({**V2, 'lang': ''}, **k)['v'] == 'right' and judge(V2, front=('The Iron Tide', AU))['v'] == 'right'


def test_an_end_that_counts_another_series():
    """'END OF BOOK ONE' of another series of the author, whose title the record has."""
    o = book('w1', 'World Lamp', AU, [('World Lamp', '1')], ''); x = end('END OF BOOK ONE', f'by {AU}'); assert judge(V1, lib(o), names=(), extra=x, opf='World Lamp: Book 1', opf_au=(AU,))['v'] == 'unclear'


# ---- F1634: picture books
def _comic(label, opf='White Dust', au=AU, cover=b''):
    b = io.BytesIO()
    with zipfile.ZipFile(b, 'w') as z:
        z.writestr('content.opf', f'<package><metadata><dc:title>{opf}</dc:title><dc:creator>{au}</dc:creator><meta name="cover" content="c"/></metadata><manifest><item id="c" href="c.jpg"/>' + ''.join(f'<item id="i{j}" href="p{j}.xhtml"/>' for j in range(30)) + '</manifest><spine>' + ''.join(f'<itemref idref="i{j}"/>' for j in range(30)) + '</spine></package>')
        z.writestr('toc.ncx', f'<ncx><navMap><navPoint><navLabel><text>{label}</text></navLabel><content src="p0.xhtml"/></navPoint></navMap></ncx>'); z.writestr('c.jpg', cover or b'picture')
        for j in range(30): z.writestr(f'p{j}.xhtml', '<html><body><img src="x.jpg"/></body></html>'); z.writestr(f'x{j}.jpg', b'x')
    b.seek(0); return b


def test_picture_books():
    B = {q: book(f'c{q}', t, AU) for q, t in ((1, 'White Dust'), (2, 'White Dust, Volume 2'), (3, 'White Dust Volume 3'))}; L = C.Library([*B.values()])
    def v(q, label, letters=(), **k): d = C.read(_comic(label, **k)); assert d['cover'] == b'picture'; d.pop('cover'); d['letters'] = list(letters); return C.judge(d, B[q], L)['v']
    assert [v(q, f'White Dust v0{n} (2016) (Digital)') for q in (1, 2, 3) for n in (1, 2, 3)] == [('right' if q == n else 'unclear') for q in (1, 2, 3) for n in (1, 2, 3)]
    assert v(3, 'x', ['WHITE DUST 3']) == 'right' and v(3, 'x', ['WHITE DUST 2']) == 'unclear' and v(3, 'White Dust', opf='White Dust Volume 3') == 'right' and v(3, 'White Dust', opf='White Dust') == 'unclear' and v(2, 'x', opf='White Dust, Volume 2') == 'unclear'


# ---- reading and the run
def test_the_record_the_file_itself_names():
    """'Der Richter und sein Henker': a second OPF of an advertisement (10 words) stood first in the file."""
    f = epub('The Iron Tide', AU); z = zipfile.ZipFile(f); b = io.BytesIO()
    with zipfile.ZipFile(b, 'w') as o:
        o.writestr('ad.opf', '<package><metadata><dc:title>Untitled</dc:title></metadata><manifest><item id="a" href="ad.html"/></manifest><spine><itemref idref="a"/></spine></package>'); o.writestr('ad.html', '<p>Buy more</p>')
        o.writestr('META-INF/container.xml', '<container><rootfiles><rootfile full-path="x/content.opf"/></rootfiles></container>')
        for n in z.namelist(): o.writestr(n, z.read(n))
    b.seek(0); assert C.read(b)['n'] > 5000


def test_run_a_doubt_is_noted_and_nothing_else(w):
    """No order, no review entry: 'kind' in the state, one line in the log; an old one is read once more for the new marks, a right one only for the number of its words (F1850)."""
    w.abs.files['new'] = epub('x', 'Ada Quill', ['Ilvane'], front=['Contents'], html_title='').getvalue(); w.go(); e = w.json(C.FILE)['books']['L_new']
    if e['v'] == 'unclear': assert e['kind'] in C.KINDS and e['why'] and e['nw'] > 5000 and 'L_new' not in w.json('faults.json') and not [k for k in w.json('ebook_review.json') if k.startswith('L_new|')]
    c = C.Check.__new__(C.Check); c.items = {'L_new': ('L', w.its['new'])}; s = C.Check.sig(w.its['new'])
    due = lambda v, ver: (setattr(c, 'books', {'L_new': {'s': s, 'v': v, 'ver': ver, 'o': 1, 'yv': C.YI.VERSION, 'mv': C.SEVERAL, 'nv': C.YI.NAMES, 'tv': 1, 'rv': C.RECORD3210}}), c.due('L_new'))[1]
    assert due('unclear', C.VERSION - 1) == 'again' and due('right', C.VERSION - 1) == 'words' and due('unclear', C.VERSION) == ''


def test_hostile_lines_stay_quick():
    t = time.time(); x = 'thank you ' * 40; C.read(epub('x', AU, extra={f'h{i}.xhtml': f'<p>{x}</p><p>{"end of " * 60}</p>' * 200 for i in range(6)})); assert time.time() - t < 6
