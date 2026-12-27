"""F2802: the label of volume 1 the final check took off ('Dead Hill 1') does not come back in another writing ('Dead Hill I'). All books are made up."""
import os, sys
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_ratings as A, final_check as F

SER = lambda q='1', n='Dead Hill': [{'name': n, 'sequence': q}]


@pytest.fixture(autouse=True)
def clean(): F.NO.clear(); A.SERIES_BOOKS.pop(('L', 'dead hill'), None); yield; F.NO.clear(); A.SERIES_BOOKS.pop(('L', 'dead hill'), None)


def here(*titles): A.SERIES_BOOKS[('L', 'dead hill')] = [{'key': f'L_{i}', 'title': t, 'num': str(i + 1)} for i, t in enumerate(titles)]


def test_the_ordinary_step_leaves_it_off():
    f = lambda aud, t='Dead Hill', s=None: A.first_label2802('L', 'L_0', t, s or SER(), aud); here('Dead Hill')
    assert all(f(x) for x in ('Dead Hill I', 'Dead Hill 1', 'Dead Hill: Book One', 'Dead Hill, Book I', 'Dead Hill: Book 1'))
    assert not any(f(x) for x in ('Dead Hill II', 'Dead Hill: The Grave', 'Dead Hill', 'Dead Hill i', 'Dead HillI', '', None)) and not f('Dead Hill I', s=SER('2')) and not f('Ready Player One', 'Ready Player One', SER(n='Ready Player One')) and not f('Dead Hill I', 'Tarn')
    here('Dead Hill', 'Dead Hill II'); assert not f('Dead Hill I')  # the others carry their label
    here('Dead Hill', 'The Grave'); assert f('Dead Hill I')


@pytest.mark.parametrize('gone, new, no', [('Dead Hill 1', 'Dead Hill I', 1), ('Dead Hill 1', 'Dead Hill 1', 1), ('Dead Hill: Book 1', 'Dead Hill 1', 1), ('Dead Hill 1', 'Dead Hill, Book One', 1), ('Dead Hill 1', 'Dead Hill II', 0), ('Dead Hill 1', 'Dead Hill', 0),
    ('Dead Hill 1', 'Tarn I', 0), ('Dead Hill 1', 'Dead Hill 11', 0), ('Dead Hill 1', 'Dead Hill 1.5', 0), ('Dead Hill', 'Dead Hill I', 0), ('Dead Hill Mix', 'Dead Hill X', 0)])
def test_what_was_taken_away_does_not_come_back(gone, new, no):
    F.past(A, {'key': 'k', 'field': 'title', 'old': gone, 'new': 'Dead Hill', 'source': F.SOURCE}); assert F.refused2660(A, 'k', {'title': new}, 'audible_meta') == ['title'] * no and F.refused2660(A, 'k', {'title': new}, 'manual') == [] == F.refused2660(A, 'other', {'title': new}, 'audible_meta')


def test_the_final_check_knows_the_roman_one():
    k = lambda t='Dead Hill I', q='1', n='Dead Hill', **x: {f: v for _, f, _, v, _ in F.look(F.Book(t=t, ser=[(n, q)], raw={'title': t}, folder={'t': n, 'no': '01', 'ser': n}, out=[{'by': 'audible', 't': t, 'sub': '', 'au': [], 'ser': [(n, q)]}], **x))[0]}
    assert k() == {'title': 'Dead Hill'} and k(labelled=lambda n: 1) == k('Dead Hill II', '2') == k('Tarn I') == k('Ready Player One', n='Ready Player One') == {}


@pytest.mark.parametrize('t, cut', [('World War I', 0), ('World War 1', 0), ('Der Weltkrieg I', 0), ('Elizabeth I', 0), ('King James I', 0), ('The Emperor Karl I', 0), ('Pope John Paul I', 0), ('Dead Tarn I', 1), ('Riverside 1', 1), ('Dark Hill: Book I', 1), ('The Warden Tale I', 1), ('Kingdom Hill I', 1)])
def test_a_name_is_no_label(t, cut):
    n = t.rsplit(': ', 1)[0] if ':' in t else t.rsplit(' ', 1)[0]
    got = {f: v for _, f, _, v, _ in F.look(F.Book(t=t, ser=[(n, '1')], raw={'title': t}, folder={}, out=[{'by': 'audible', 't': t, 'sub': '', 'au': [], 'ser': [(n, '1')]}]))[0]}; assert got == ({'title': n} if cut else {})
