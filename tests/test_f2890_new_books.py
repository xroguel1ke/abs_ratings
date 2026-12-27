"""F2890 - F2894: the new books of 2026-12-27, 16:27. A misprinted title the file itself corrects, two houses in one field, 'Act II' alone, 'Mistborn - GA', 'Guide To The Galaxy'."""
import os, sys, types
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import abs_ratings as A, abs_series as S, ebook_content as C, final_check as F, graphic_audio as G, main_fields as M
from test_f1000_ebook_content import book, epub

RIGHT = 'Down Among the Salt Men'


def file_(head=RIGHT, opf=RIGHT + ' (Hill Kingdom Novels)', front=('Copyright © Ada Quill, 1993. All rights reserved.',)): return C.read(epub(head, 'Ada Quill', front=list(front), opf=opf))


def test_f2890_the_file_corrects_a_misprint(): assert C.file_title2890(file_(), book('d', 'Down Among the Saltman')) == RIGHT


@pytest.mark.parametrize('t, kw', [(RIGHT, {}), ('Down Among the Saltman', {'opf': 'Down Among the Saltman'}), ('Down Among the Saltman', {'head': 'Chapter'}), ('Down Among the Saltman', {'front': ['DOWN AMONG THE SALTMAN', 'Copyright © Ada Quill, 1993.']}), ('Up Among the Pepper Pots', {})])
def test_f2890_no_proof(t, kw): assert C.file_title2890(file_(**kw), book('d', t)) == ''


@pytest.mark.parametrize('a, b, yes', [('The Colour of Saltmarsh', 'The Color of Saltmarsh', 0), ('The Grey Hill Riders', 'The Gray Hill Riders', 0), ('Café Saltmarsh', 'Cafe Saltmarsh', 0), ('Dead Man Hill Road', 'Deadman Hill Road', 0), ('Saltmarsh Rising 2', 'Saltmarsh Rising 3', 0), ('The Fire', 'The Fair', 0),
    ('The Realization of Tarn', 'The Realisation of Tarn', 0), ('Down Among the Saltman', RIGHT, 1), ('The Daughter of Tarn', 'The Daughters of Tarn', 0), ('Looking Backwards to Tarn', 'Looking Backward to Tarn', 0), ('Jewellery of the Hill', 'Jewelry of the Hill', 0), ('Der Schlüssel des Königs', 'Der Schluessel des Koenigs', 0), ('The Tarn of Kigns', 'The Tarn of Kings', 1), ('The Tarn of Kings', 'The Hill of Stones', 0)])
def test_f2890_what_a_misprint_is(a, b, yes): assert C.misprint2890(a, b) == bool(yes)


def test_f2890_two_real_words_are_two_titles():  # review: 'The Winter Wife' / 'The Winter Life'
    d = file_('The Winter Life', 'The Winter Life'); ours = book('w', 'The Winter Wife'); lib = C.Library([ours, book('x', 'Saltmarsh', d='A wife waits at the quay.')])
    assert C.misprint2890('The Winter Wife', 'The Winter Life') and C.file_title2890(d, ours, lib) == '' and C.file_title2890(file_(), book('d', 'Down Among the Saltman'), lib) == RIGHT


def bk(t, out=(), ser=(('Tarn Hill', '2'),), **kw): return F.Book(key='l_i', lang='english', t=t, sub='', au=['Ada Quill'], ser=list(ser), out=[{'by': 'x', 't': y, 'sub': '', 'au': [], 'ser': []} for y in out], raw={'title': kw.pop('raw', t), 'subtitle': '', 'authors': [], 'series': []}, **{'folder': {}, **kw})


def test_f2890_the_final_check_writes_it():
    assert F.misprinted(bk('Down Among the Saltman', printed=RIGHT))[1] == RIGHT and not F.misprinted(bk(RIGHT, printed=RIGHT)) and not F.misprinted(bk('Another Book of Yours', printed=RIGHT)) and not F.misprinted(bk('Down Among the Saltman'))


@pytest.mark.parametrize('t, out, ser, new', [('Act II', ['Tarn Hill: Act II'], (('Tarn Hill', '2'),), 'Tarn Hill: Act II'), ('Part 2', [], (('Tarn Hill', '2'),), 'Tarn Hill: Part 2'), ('Season Three', ['The Salt: Season Three'], (), 'The Salt: Season Three'), ('Volume 2', [], (), None), ('Act of War', ['Tarn: Act of War'], (), None), ('Book of Salt', [], (('Tarn Hill', '2'),), None)])
def test_f2892_a_label_is_no_title(t, out, ser, new): r = F.label_only(bk(t, out, ser)); assert (r[1] if r else None) == new


def test_f2892_a_franchise_is_no_row(): assert F.label_only(bk('Part 2', [], (('Marvel', '2'),), brand=lambda n: n == 'Marvel')) is None  # review


def test_f2872_the_folder_is_a_witness_too():  # the e-book 'Dead Tired 1' in '01 - Dead Tired I'
    b = bk('Dead Hill 1', ['Dead Hill 1'], (('Dead Hill', '1'),), folder={'t': 'Dead Hill I'}, labelled=lambda n: 1, labels=lambda n: ['Dead Hill II']); assert F.title_names_nothing(b)[1] == 'Dead Hill I'


def drama(t, prod, folder, ser=(('Tarn Hill', '2'),)): return G.drama_of(A, S, {'title': t, 'folder': folder, 'path': 'Ada Quill/Tarn Hill/' + folder, 'album': '', 'series': list(ser)}, {'title': prod, 'subtitle': '', 'series': [{'title': n, 'sequence': q} for n, q in ser]})[0]


@pytest.mark.parametrize('t, prod, folder, new', [('Act II', 'Tarn Hill: Act II', '02 - Act II {Full Cast}', 'Tarn Hill: Act II'), ('Tarn Hill: Act II', 'Tarn Hill: Act II', '02 - Act II {Full Cast}', 'Tarn Hill: Act II'), ('Part 2', 'Part 2', '02 - Part 2', 'Tarn Hill: Part 2'),
    ('Tarn Hill: The Fall of Salt', 'Tarn Hill: The Fall of Salt', '02 - The Fall of Salt', 'The Fall of Salt'), ("The Rider's Guide To The Hill: Third Phase", "The Rider's Guide To The Hill: Third Phase", "03 - The Rider's Guide To The Hill - Third Phase", "The Rider's Guide to the Hill: Third Phase")])
def test_f2892_f2894_dramas(t, prod, folder, new): assert drama(t, prod, folder) == new


W = lambda t, *s, a='Ada Quill': {'title': t, 'key': G.key(t), 'authors': [a], 'series': list(s)}
IDX = [W('One', ('The Tarn Saga', '1'), ('The Salt World', '')), W('Two', ('The Tarn Saga', '2'), ('The Salt World', '')), W('Three', ('Tarn, Era 2', '1'), ('The Salt World', '')), W('Other', ('The Salt World', ''))]


@pytest.mark.parametrize('ser, idx, new', [([('Tarn - GA', '')], IDX, [('The Salt World', None)]), ([('Tarn (GA)', '')], IDX, [('The Salt World', None)]), ([('Tarn - GA', '')], [*IDX[:2], W('Three', ('The Salt World, Tarn, Era 2', '1')), IDX[3]], [('The Salt World', None)]), ([('Tarn - GA', '')], IDX[:3], []), ([('Tarn - GA', '')], [*IDX, W('Four', ('The Tarn Saga', '4'))], []), ([('Tarn - GA', '')], IDX[1:], []), ([('The Tarn Saga - GA', '3')], IDX, [('The Tarn Saga', '3')]),
    ([('Tarn', '1')], IDX, None), ([('Tarn GA', '')], IDX, None), ([('Tarn - GA', '')], [{**x, 'authors': ['Bea Row']} for x in IDX], [])])
def test_f2893_the_initials_of_the_house(ser, idx, new):
    r = G.initials2893(S, {'series': ser, 'authors': ['Ada Quill']}, idx); assert (None if r is None else [(x['name'], x['sequence']) for x in r]) == new


@pytest.mark.parametrize('tag, readers, n', [('Bea Row, Cid Tarn, Dan Salt, Eve Hill', ['Full Cast'], 4), ('Bea Row, Cid Tarn, Dan Salt, Eve Hill', ['Bea Row'], 0), ('Full Cast', ['Full Cast'], 0), ('Bea Row, Cid Tarn', ['Full Cast'], 0), ('Bea Row, Xa Xb, Xc Xd, Xe Xf', ['Full Cast'], 0)])
def test_f2893_the_readers_in_the_file(tag, readers, n):
    st = {'pages': {'p': {'cast': ['Bea Row', 'Cid Tarn', 'Dan Salt']}}, 'audible': {}}; assert len(G.file_cast2893(st, {'readers': readers, 'tags': {'tagComposer': tag}})) == n


@pytest.mark.parametrize('pub, other, np, new', [('Salt Media LLC / Tarn Publishing', 'Salt Media LLC', [], 'Salt Media LLC'), ('Salt Media LLC / Tarn Publishing', 'Tarn Publishing', [], 'Tarn Publishing'), ('Salt Media LLC / Tarn Publishing', None, [['p', 'Tarn Publishing']], 'Tarn Publishing'), ('Salt Media LLC / Tarn Publishing', None, [], 'Salt Media LLC'), ('Salt/Tarn', 'Salt', [], None), ('Salt! / Tarn Music', 'Salt! / Tarn Music', [], None)])
def test_f2891_two_houses(monkeypatch, pub, other, np, new):
    it = lambda i, p: {'id': i, 'media': {'metadata': {'title': i, 'publisher': p, 'seriesName': 'Dead Hill #1', 'authorName': 'Ada Quill'}}}; books = [('l', it('a', pub)), *([('l', it('b', other))] if other else [])]; got = []
    A = types.SimpleNamespace(yours981=lambda *a: False, split_series_name=lambda n, k=None: [('Dead Hill', '1')], rw_json=lambda *a, **k: {'books': {'l_a': {'np': np}}}, EBOOK_LIBRARY_IDS=['l'], SCRIPT_DIR='/tmp', DRY_RUN=False, abs_update=lambda i, k, t, up, em, src: got.append(up['publisher']) or True)
    E = types.SimpleNamespace(series_key732=str.lower, lib_series_names732=lambda l: [], author_list732=lambda a: [a], full=lambda i: books[0][1]); monkeypatch.setattr(M, 'held_', lambda *a: False)
    M.two_houses2891(A, E, books, False, {}); assert got == ([new] if new else [])
