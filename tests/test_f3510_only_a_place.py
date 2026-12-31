"""F3510 (owner 2026-12-31): 'Mountain Man: 2nd Prequel' (#0.5, folder '00.5 - 2nd Prequel') became '2nd Prequel'. One question before every cut: is the rest only a place in the row or a kind of book?"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pytest
import abs_ratings as A, abs_series as Q, ebook_meta as E, final_check as F, graphic_audio as G

ROW = [{'name': 'Mountain Man', 'sequence': '0.5'}]
PLACE = ('2nd Prequel', 'Second Prequel', 'Prequel', 'Prequel 2', 'A Novella', '3. Novelle', 'Zweites Prequel', 'Prequel Novella', 'Bonus Story', 'Epilogue', 'Volume Eleven', 'Volume 11', 'Vol. 3', 'Book Twenty-One',
         'Zweiter Band', 'Band Zwölf', 'Part II', 'Last Volume', 'Story 4', 'Second Collection', 'Omnibus', 'Omnibus 2', 'Sammelband 2', 'Vorgeschichte', 'Dritte Kurzgeschichte')
TITLE = ('The First Set', 'The Fifth Season', 'The Book of Three', '1984', '14', '52', 'The Five', '1491', 'The Last Story', 'The Second Story', 'The Sequel', 'Mountain Man Prequel', 'Third Girl', 'Fourth Wing', 'Sixth of Dusk',
         'Twelve Months', 'Station Eleven', 'Them Early Days', 'The Story of B', 'Book of Night')


@pytest.mark.parametrize('t', PLACE)
def test_a_place_is_no_title(t): assert Q.only_place3510(t) and not Q._real_title810(t)


@pytest.mark.parametrize('t', TITLE)
def test_a_real_title_is_no_place(t): assert not Q.only_place3510(t)


@pytest.mark.parametrize('t', ('2nd Prequel', 'Zweites Prequel', '3. Novelle', 'Epilogue', 'Last Volume'))
def test_no_rule_cuts_down_to_it(t):
    whole = f'Mountain Man: {t}'
    assert E.label_title854(whole, ROW, ['Keith C. Blackmore'], t) is None, 'the folder is named so: this was the cut'
    assert Q.own_title810(whole, ROW, None, None, (whole,)) is None and Q.own_title810(f'Mountain Man - {t}', ROW) is None and A.own_prefix_title574(whole, ROW) is None
    assert G.place_only(t)


def test_a_title_behind_the_series_is_still_cut():
    row = [{'name': 'Mountain Man', 'sequence': '2'}]
    assert E.label_title854('Mountain Man: Safari', row, ['Keith C. Blackmore'], 'Safari') == 'Safari' and Q.own_title810('Mountain Man - Safari', row) == 'Safari' and A.own_prefix_title574('Mountain Man: Safari', row) == 'Safari'
    assert A.own_prefix_title574('Mountain Man: The First Set', row) == 'The First Set' and A.own_prefix_title574('Mountain Man: The Five', row) == 'The Five'


def book(t, src='Mountain Man: 2nd Prequel'):
    s = [('Mountain Man', '0.5')]; au = ['Keith C. Blackmore']
    return F.Book(key='l_i', lang='english', t=t, sub='Them Early Days', au=au, ser=s, out=[{'by': 'audible', 't': src, 'sub': 'Them Early Days', 'au': au, 'ser': s}] if src else [], folder={'t': '2nd Prequel', 'no': '0.5', 'ser': 'Mountain Man'},
                  raw={'title': t, 'subtitle': '', 'authors': au, 'series': s})


def test_the_final_check_heals_what_was_cut():
    got = [(f, new) for _, f, _, new, _ in F.look(book('2nd Prequel'))[0]]; assert got == [('title', 'Mountain Man: 2nd Prequel')]
    assert not F.look(book('Mountain Man: 2nd Prequel'))[0], 'and then it stays'


def test_without_a_source_nothing_is_made_up(): assert 'title' not in {f for _, f, *_ in F.look(book('2nd Prequel', ''))[0]}
