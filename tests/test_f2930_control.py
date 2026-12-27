"""F2930 - F2934: the faults of control set 16 (invented names)."""
import os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A, abs_series as S, ebook_meta as E, final_check as F


def bk(t, out=(), ser=(('Tarn Hill', '1'),), au=('Ada Quill',), **kw):
    return F.Book(key='l_i', lang='english', t=t, sub=kw.pop('sub', ''), au=list(au), ser=list(ser), out=[{'by': 'hardcover', 't': y, 'sub': '', 'au': list(a), 'ser': list(s)} for y, s, a in out], raw={'title': t, 'subtitle': '', 'authors': list(au), 'series': []}, **{'folder': {}, **kw})


def title(rule, *a, **kw): r = rule(bk(*a, **kw)); return r[1] if r else None


@pytest.mark.parametrize('au, folder, src, new', [(['N.N.'], 'N.N.', [], []), (['N. N.'], '', [], []), (['Unbekannt'], '', [], []), (['Unknown Author', 'Ada Quill'], '', [], ['Ada Quill']), (['Unknown'], 'Ada Quill', ['Ada Quill'], ['Ada Quill']), (['Unknown'], 'Ada Quill', [], []), (['Unknown'], 'Unknown', ['Bo Fenn'], []),
                                                 (['Anonymous'], '', [], None), (['Various'], '', [], None), (['Ada Quill'], '', [], None), (['Nn Tarn'], '', [], None)])
def test_f2930_a_placeholder_is_no_author(au, folder, src, new):
    r = F.author_nobody(bk('Stone Town', [('Stone Town', (), src)], au=au, folder={'au': folder})); assert (r[1] if r else None) == new


@pytest.mark.parametrize('t, rec, q, new', [('Tarn Hill', 'Tarn Hill: Year One', '1', 'Tarn Hill: Year One'), ('Tarn Hill', 'Tarn Hill: Day 2', '2', 'Tarn Hill: Day 2'), ('Tarn Hill', 'Tarn Hill: ARC I', '1', 'Tarn Hill: ARC I'), ('Tarn Hill', 'Tarn Hill: Year Two', '1', None), ('Tarn Hill', 'Tarn Hill', '1', None),
                                            ('Tarn Hill', 'Tarn Hill: Book One', '1', None), ('Tarn Hill', 'Tarn Hill: Volume 1', '1', None), ('Tarn Hill', 'Tarn Hill: A History of Salt', '1', None), ('Tarn Hill', 'Tarn Hill: Complete Edition', '1', None), ('Tarn Hill', 'Tarn Hill: Years of Salt', '1', None), ('Salt', 'Salt: Year One', '1', None)])
def test_f2931_the_first_volume_has_a_name(t, rec, q, new): assert title(F.first_named, t, [(rec, [('Tarn Hill', q)], ())], ser=(('Tarn Hill', q),)) == new


def test_f2931_not_beside_a_subtitle_nor_from_another_place():
    assert title(F.first_named, 'Tarn Hill', [('Tarn Hill: Year One', [('Tarn Hill', '1')], ())], sub='A Novel') is None
    assert title(F.first_named, 'Tarn Hill', [('Tarn Hill: Year One', [('Tarn Hill', '3')], ())]) is None and title(F.first_named, 'Tarn Hill', [('Tarn Hill: Year One', [], ())]) is None


ROW = (('The Tarn Tales: Salt Trilogy', '1'),)


@pytest.mark.parametrize('t, rec, ser, new', [('The Tarn Tales 7', 'The Tarn Tales 7: The Last of the Millers: First Book of Salt', ROW, 'The Last of the Millers'), ('The Tarn Tales 7', 'The Tarn Tales 7: The Last of the Millers', ROW, 'The Last of the Millers'),
                                              ('The Tarn Tales 7', 'The Tarn Tales 8: The Last of the Millers', ROW, None), ('The Tarn Tales 7', 'The Tarn Tales 7: The Complete Collection', ROW, None), ('The Tarn Tales 7', 'The Tarn Tales 7: Book Seven', ROW, None), ('The Tarn Tales 7', 'The Tarn Tales 7: A LitRPG Adventure', ROW, None),
                                              ('The Tarn Tales 1', 'The Tarn Tales 1: The Last of the Millers', ROW, None), ('The Tarn Tales 7', 'The Tarn Tales 7: The Last of the Millers', (('The Tarn Tales', '7'),), None), ('The Tarn Tales 7', 'The Tarn Tales 7: and the Last Miller', ROW, None), ('Area 7', 'Area 7: Millers', (('Area 7', '3'),), None), ('Tarn 2033', 'Tarn 2033: The Last of the Millers', (('Tarn', '1'),), None), ('The Tarn Tales 7', 'The Tarn Tales 7: The Last of the Millers', (('The Tarn Tales', ''),), None), ('Catch 22', 'Catch 22: The Last of the Millers', ROW, None)])
def test_f2932_the_number_of_the_whole_row(t, rec, ser, new): assert title(F.other_count, t, [(rec, [], ())], ser=ser) == new


@pytest.mark.parametrize('n, new', [('Tarn Hill (Current Numbering)', 'Tarn Hill'), ('Tarn Hill [Latest Order]', 'Tarn Hill'), ('Tarn Hill (Publication Order)', 'Tarn Hill'), *[(f'Tarn Hill ({x})',) * 2 for x in ('Original Order', 'Original Numbering', 'German Numbering', 'English Translation Order', 'Current')]])
def test_f2933_the_count_in_force(n, new): assert E.clean_series818(n) == new


def test_f2933_the_label_of_such_a_row(): assert S._ser_key810('Tarn Hill (Current Numbering)') == S._ser_key810('Tarn Hill')


def test_f2934_a_title_alone_proves_no_book():
    hit = {'id': 1, 'title': 'Stone Town', 'author_names': ['Bo Fenn'], 'contributions': [{'author': {'name': 'Bo Fenn'}}]}
    for au in ([], ['N.N.']): assert not A.hc_acceptable(['Stone Town'], au, hit, 0.6, pure=True)[0]
    assert A.hc_acceptable(['Stone Town'], ['Bo Fenn'], hit, 0.6, pure=True)[0] and A.hc_acceptable(['Stone Town'], [], hit, 0.6)[0]  # our own ISBN still decides


def test_two_passes():
    b = bk('The Tarn Tales 7', [('The Tarn Tales 7: The Last of the Millers: First Book of Salt', [('The Tarn Tales: Salt Trilogy', '1')], ['Ada Quill'])], ser=ROW, au=['Ada Quill', 'N.N.'])
    assert {x[1] for x in F.look(b)[0]} == {'title', 'authors'} and b.t == 'The Last of the Millers' and b.au == ['Ada Quill'] and F.look(b) == ([], [])
    b = bk('Tarn Hill', [('Tarn Hill: Year One', [('Tarn Hill', '1')], ['Ada Quill'])]); assert F.look(b)[0] and b.t == 'Tarn Hill: Year One' and F.look(b) == ([], [])


def test_f2935_the_main_row_of_a_world_has_volumes_without_a_number(monkeypatch):
    import series_places as P
    monkeypatch.setattr(P, 'WHOLE2862', [('Tarn', 'ada quill', {'The First Tarn': (0, 3)})])
    f = lambda au: F.number_lost(bk('Salt Wind', [('Salt Wind', [('Tarn', '2.5')], ['Ada Quill'])], ser=(('Tarn', ''),), au=au, folder={'ser': 'Tarn', 'no': '2.5', 't': 'Salt Wind'}))
    assert f(['Ada Quill']) is None and f(['Bo Fenn'])[1] == [('Tarn', '2.5')]
