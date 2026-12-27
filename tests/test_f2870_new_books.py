"""F2870 - F2876: the new books of 2026-12-27, 15:27. Another book of a franchise, the label that tells volumes apart, one way to count in a row, 'St. Martin's', a cover from abroad, 'The ... Series', 'Stand-Alone Title'."""
import os, sys
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import abs_ratings as A, cover_text as CT, ebook_content as C, ebook_meta as E, final_check as F, first_run as FR, franchise_place as FP, graphic_audio as G, main_fields as M, year_imprint as YI
from test_f1000_ebook_content import book, epub

KNIGHT = 'Batman: Arkham Tower – The Clockmaker’s Gambit'


def bat(t='Batman: Inferno', head=KNIGHT, imprint=KNIGHT, opf='Batman', **kw):
    b = book('b', t, 'Ada Quill', **kw); front = [imprint.upper(), 'Print edition ISBN: 9781783292509', 'Published by Tarn Books', 'Copyright © 2015 Tarn Comics.']
    return C.judge(C.read(epub(head, 'Ada Quill', front=front, opf=opf)), b, C.Library([b]))


def test_f2870_another_book_of_the_franchise():
    r = bat(); assert r['v'] == 'wrong' and 'Clockmaker' in r['why']
    assert bat('Batman: The Clockmaker’s Gambit')['v'] != 'wrong' and bat(KNIGHT)['v'] == 'right'


@pytest.mark.parametrize('kw', [{'opf': 'Batman: Inferno'}, {'imprint': 'All about the tower'}, {'head': 'Batman'}, {'t': 'Batman: Episode IV'}, {'t': 'Tarn Hill: Inferno'}, {'imprint': 'BATMAN: INFERNO'}, {'t': 'Batman: Inferno Omnibus'}])
def test_f2870_one_witness_is_not_enough(kw): assert bat(**kw)['v'] != 'wrong'


@pytest.mark.parametrize('t, head, kw', [('Batman: Infernoo', 'Batman: Inferno', {}), ('Batman: Colour', 'Batman: Color', {}), ('Batman: Dark Worlds', KNIGHT, {'folder': 'The Clockmaker’s Gambit'}), ('Batman: Dark Worlds', KNIGHT, {'folder': KNIGHT}), ('Batman: Dark Worlds', KNIGHT, {'sub': 'The Clockmaker’s Gambit'}), ('Batman: Dark Worlds', KNIGHT, {'ser': [('Arkham Tower', '1')]})])
def test_f2870_our_title_is_the_odd_one(t, head, kw): assert bat(t, head, head, **kw)['v'] != 'wrong'  # review


def test_f2870_the_name_of_the_franchise_is_no_title():
    assert C.variants(book('b', 'Batman: Inferno')) == ['batmaninferno', 'inferno'] and 'saltmarsh' in C.variants(book('b', 'Saltmarsh: Inferno'))


@pytest.mark.parametrize('q, kw, cut', [('2', {}, 0), ('1', {}, 1), ('2', {'hc': 'The Tarn Trials', 'hc_series': ('Hill Academy', 1.0)}, 0), ('2', {'hc': 'The Tarn Trials', 'hc_series': ('Hill Academy', 2.0)}, 1), ('2', {'hc': 'The Tarn Trials 2', 'hc_series': ('Hill Academy', 2.0)}, 0),
    ('2', {'hc': 'The Tarn Trials', 'hc_series': ('Hill Academy', 2.0), 'mates': ['The Tarn Trials, Book 3']}, 0), ('1', {'mates': ['The Tarn Trials, Book 3']}, 0), ('2', {'hc': 'The Tarn Trials', 'mates': ['The Grave']}, 0), ('2', {'hc': 'The Tarn Trials', 'hc_series': ('Hill Academy', None)}, 0), ('1', {'hc': 'The Tarn Trials'}, 1), ('2', {'hc': 'The Tarn Trials', 'hc_series': ('Hill Academy', 2.0), 'mates': ['The Grave']}, 1)])
def test_f2871_the_label_that_tells_the_volumes_apart(q, kw, cut):
    r = FR.title1320(f'The Tarn Trials, Book {q}', [('Hill Academy', q)], folder1st=not kw.get('hc'), **kw); assert (r == ('The Tarn Trials', '')) if cut else r is None


def bk(t, out, labels, raw=None): return F.Book(key='l_i', lang='english', t=t, sub='', au=['Ada Quill'], ser=[('Dead Hill', '1')], out=[{'by': 'x', 't': y, 'sub': '', 'au': [], 'ser': []} for y in out], folder={}, raw={'title': raw or t, 'subtitle': '', 'authors': [], 'series': []}, labelled=lambda n: len(labels), labels=lambda n: labels)


@pytest.mark.parametrize('t, raw, out, labels, new', [('Dead Hill 1', None, ['Dead Hill I'], ['Dead Hill II'], 'Dead Hill I'), ('Dead Hill', 'Dead Hill 1', ['Dead Hill I'], ['Dead Hill II', 'Dead Hill III'], 'Dead Hill I'), ('Dead Hill', 'Dead Hill 1', ['Dead Hill 1'], ['Dead Hill 2'], 'Dead Hill 1'),
    ('Dead Hill 1', None, ['Dead Hill 1'], ['Dead Hill II'], None), ('Dead Hill 1', None, ['Dead Hill I'], ['Dead Hill II', 'Dead Hill 3'], None), ('Dead Hill I', None, ['Dead Hill 1'], ['Dead Hill II'], None)])
def test_f2872_one_way_to_count(t, raw, out, labels, new):
    r = F.title_names_nothing(bk(t, out, labels, raw)); assert (r[1] if r else None) == new


@pytest.mark.parametrize('line, house', [('Published by St. Martin’s Press, 175 Tarn Avenue', 'St. Martin’s Press'), ('Published by Dr. Tarn Books. All rights', 'Dr. Tarn Books'), ('Published by J. B. Tarn Books', 'J. B. Tarn Books'), ('Published by Tarn Books. Printed here', 'Tarn Books')])
def test_f2873_an_abbreviation_ends_no_name(line, house): assert YI.names([(3, 0, ['Copyright © 2013 by Ada Quill', line])])[0][0][1] == house


def test_f2873_a_cut_name_is_none():
    assert YI.names([(3, 0, ['Copyright © 2013 by Ada Quill', 'Published by St.', 'ISBN 9781466819610'])])[0] == []  # so the page is read again once only
    f = lambda h: M.page_house2530([['p', h]], {'authors': ['Ada Quill']}, lambda x: x, lambda x: False); assert f('St') == f('St.') == '' and f('Tor') == 'Tor' and f('St. Tarn Press') == 'St. Tarn Press'


rows = lambda *x: [[t, 95, 400, 100 + 120 * i, 90] for i, t in enumerate(x)]
@pytest.mark.parametrize('t, lines, bad', [('Iron Man: Extremis', ('HOMEM', 'FERRO', 'EXTREMIS'), 1), ('Iron Man: Extremis', ('IRON MAN', 'EXTREMIS'), 0), ('Iron Man: Extremis', ('FERRO', 'EXTREMIS'), 0), ('The Tarn', ('HOMEM', 'FERRO'), 0), ('Iron Man: Extremis', ('IRON MAN', 'HOMEM DE FERRO'), 0)])
def test_f2874_the_franchise_abroad(t, lines, bad):
    b = {'t': t, 'sub': '', 'a': ['Ada Quill'], 's': [], 'n': [], 'lang': 'english', 'pub': 'Tarn', 'audio': False}; r = CT.judge(rows(*lines), b); assert bool(r and r == ('foreign', 'homem de ferro')) == bool(bad)


def test_f2876_no_row_of_its_own():
    f = lambda s, q='': G.house_rows2733({'authors': ['Ada Quill'], 'series': [(s, q)]}, {'pages': [], 'aud': []})
    assert f('GraphicAudio Stand-Alone Title') == f('Stand Alone') == f('Standalone Dramatization') == [] and f('Standalone Complex') is None and f('Tarn Hill') is None
