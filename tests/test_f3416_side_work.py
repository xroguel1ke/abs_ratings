"""F3416 (user 2026-12-30): 'Elfenkönigin' is #4 of 'Die Elfen', not Hardcover's #5; the side work 'Elfenlied' stands between the volumes. Through the real number_pass880."""
import os
import pytest
import abs_ratings as A
import ebook_meta as E
from test_f1500_two_countings import lib, members  # noqa: F401 (fixture)

S, T = 'Die Elfen', {'1': 'Die Elfen', '2': 'Elfenwinter', '3': 'Elfenlicht', '4': 'Elfenkönigin'}
YEARS = {'1': '2004', '2': '2005', '3': '2006', '4': '2009'}


@pytest.fixture
def elfen(lib, monkeypatch):
    def make(q='4', raw='Die Elfen 04 - Die Elfenkönigin', side_year='2008', lst=None, kept=None, side_raw='Elfenlied', n=3, tags=()):
        b = {}
        for i in list(T)[:n]: b[f'a{i}'] = ('L', T[i], i); b[f'e{i}'] = ('E', T[i], i)
        b.update(ak=('L', T['4'], q, {'hc': 5.0, 'tags': list(tags)}), ek=('E', T['4'], q, {'hc': 5.0}), es=('E', 'Elfenlied', '4', {'hc': 4.0}))
        run = lib(b, members([(t, i) for i, t in T.items()]) if lst is None else lst, series=S, author='Bernhard Hennen', lang='German')
        for x in lib.by:
            if x[0] == 'e' and x[1] in YEARS: lib.by[x]['media']['metadata']['publishedYear'] = YEARS[x[1]]
        lib.by['ek']['media']['metadata']['publishedYear'] = '2009'; lib.by['es']['media']['metadata']['publishedYear'] = side_year
        for l, k in (('L', 'ak'), ('E', 'ek')): lib.by[k]['path'] = f'/x/{l}/Bernhard Hennen/Die Elfen/05 - Elfenkönigin'
        A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_opf871.json'), {'E_ek': {'t': raw}, 'E_es': {'t': side_raw}})
        if kept: A.rw_json(os.path.join(A.SCRIPT_DIR, 'number880.json'), kept)
        return run
    return make


KEPT = {'L_ak': {'n': S, 'q': '5', 'bad': '4'}, 'E_ek': {'n': S, 'q': '5', 'bad': '4'}}


def test_the_stock_of_today_is_put_right_and_stays(elfen):
    run = elfen('5', kept=KEPT); assert run() == {'ak': '4', 'ek': '4', 'es': '3.5'}
    assert [run() for _ in range(3)] == [{}] * 3
    s = lambda q: [{'name': S, 'sequence': q}]
    for k in ('L_ak', 'E_ek'): assert A.guard867(k, {'series': s('5')}, {'series': s('4')}) == {}     # Hardcover does not write its number back
    assert A.guard867('E_es', {'series': s('4')}, {'series': s('3.5')}) == {}


def test_two_new_books_on_one_number(elfen):
    run = elfen('4'); assert run() == {'es': '3.5'} and run() == {}


def test_hardcovers_number_from_the_start(elfen):
    run = elfen('5'); assert run() == {'ak': '4', 'ek': '4', 'es': '3.5'} and run() == {} == run()


def test_without_the_years_no_number_in_between(elfen):
    for y in ('2003', '2012', ''): run = elfen('5', side_year=y); assert run() == {'ak': '4', 'ek': '4', 'es': None} and run() == {}, y


@pytest.mark.parametrize('k', [dict(raw='Die Elfenkönigin'), dict(raw='Die Elfen 05 - Elfenkönigin'), dict(side_raw='Die Elfen 04 - Elfenlied'), dict(n=2),            # one witness only, the file says otherwise, the side work is a volume, too few volumes
                               dict(lst=members([(t, i) for i, t in T.items()][:3] + [('Elfenlied', '4'), (T['4'], '5')])), dict(lst=members([(T['1'], '2'), (T['2'], '3'), (T['3'], '1'), (T['4'], '4')])), dict(lst={})])
def test_no_proof_nothing_changes(elfen, k):
    run = elfen('5', **k); assert run() == {}


def test_your_own_number_stays(elfen):
    assert elfen('5', tags=['lock_series'])() == {}


@pytest.mark.parametrize('raw, n', [('Die Elfen 04 - Die Elfenkönigin', '4'), ('Elfen Saga Band 4: Elfenkönigin', '4'), ('Elfenkönigin', ''), ('Drachenelfen 04', ''), ('Die Elfen 1204', ''), (None, '')])
def test_the_number_in_the_file(raw, n): assert E.file_number3416(raw, S) == n
