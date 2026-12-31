"""F3515, F3516, F3519, F3520 (2026-12-31): books the import left wrong although the proof was there."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pytest
import abs_ratings as A, abs_series as Q, ebook_meta as E, final_check as F, main_fields as MF, series_watch as W

E.A = A
LONG = 'Graveyard Shift and Other Stories from Night Shift'


@pytest.mark.parametrize('t', ('Graveyard Shift and Other', 'The Lord of the', 'War and', 'Graveyard Shift &', 'Tales of a'))
def test_a_cut_in_the_middle(t): assert Q.open_end3515(t) and Q.open_end3515(t, t + ' Something More')


@pytest.mark.parametrize('t', ('Never Say Die', 'Vitamin A', 'The Other', 'No Other', 'Each Other', 'Graveyard Shift', LONG, 'World War Z'))
def test_a_whole_title(t): assert not Q.open_end3515(t)


def test_only_a_piece_of_the_front_is_a_cut(): assert not Q.open_end3515('What We Think of', 'Another Book') and not Q.open_end3515('What We Think of', 'What We Think Of')


def test_the_final_check_leaves_the_title_whole():
    o = [{'by': 'hardcover', 't': 'Graveyard Shift, and Other Stories from Night Shift', 'sub': 'Stories from Night Shift', 'au': [], 'ser': []}, {'by': 'audible', 't': 'Graveyard Shift', 'sub': 'and Other Stories from Night Shift', 'au': ['Stephen King'], 'ser': []}]
    b = F.Book(key='l_i', lang='english', t=LONG, au=['Stephen King'], out=o, raw={'title': 'Graveyard Shift'}, folder={'t': 'Graveyard Shift'}); assert not [x for x in F.look(b)[0] if x[1] in ('title', 'subtitle')] and b.t == LONG


def test_no_step_writes_it(monkeypatch):
    got = []; monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'left_out3018', lambda *a: got.append(a) or True)
    assert A.abs_update('i', 'l_i', LONG, {'title': 'Graveyard Shift and Other', 'subtitle': 'Stories from Night Shift'}, {'title': LONG}, 'final_check2660') is False and not got
    A.abs_update('i', 'l_i', LONG, {'title': 'Graveyard Shift'}, {'title': LONG}, 'x'); assert len(got) == 1


def rows(*more): return [('h', 'Homo Deus', {'y'}, [('Sapiens', '')], {('homo', '2')}), ('s', 'Sapiens', {'y'}, [('Sapiens', '1')], {('homo', '1')}), *more]


def test_the_second_volume_when_the_first_has_its_number():
    assert MF.numbers991(rows()) == {'h': [('Sapiens', '2')]}
    assert not MF.numbers991(rows(('x', 'Nexus', {'y'}, [('Sapiens', '3')], {('homo', '4')})))  # another count
    assert not MF.numbers991(rows(('x', 'Nexus', {'y'}, [('Sapiens', '')], {('homo', '3')})))  # nobody counts the third here: as before, nothing


def test_the_row_of_short_introductions_with_its_number():
    assert W.fill2475({'t': 'Physics', 'au': [A.name_key('Sidney Perkowitz')]}, [('Very Short Introductions', None)], E.fold) == [('Very Short Introductions', '606')]


def test_the_article_with_one_witness_beside_hardcover():
    """F3520: right after the import there is no second edition yet - Hardcover and one more witness."""
    f = MF.article2552
    assert f('Harbour Gift', 'The Harbour Gift', [], ['Harbour Gift'], ['the']) == 'The Harbour Gift'          # the cover, against the file
    assert f('Sixth Harbour, Part 1', 'The Sixth Harbour Part 1', ['Sixth Harbour Part 1'], [], ['the']) == 'The Sixth Harbour, Part 1'
    assert f('Soul of a Harbour', 'The Soul of a Harbour', ['Soul of a Harbour'], [], [''], 'In The Soul of a Harbour she dives.') is None  # as many against it
    assert f('Harbour Gift', 'The Harbour Gift', ['Harbour Gift'], [], ['']) is None                             # Hardcover alone
    assert f('Harbour Gift', 'The Harbour Gift', ['Harbour Gift'], ['Harbour Gift'], ['the']) is None            # as many against it
    assert f('Harbour Gift', 'The Harbour Gift', [], ['The Harbour Gift'], []) is None                             # the file comes from the same shops as Hardcover's entry
    assert f('Harbour Gift', 'A Harbour Gift', [], [], ['a']) is None                                            # only for 'The'
    assert f('Harbour Gift', 'Harbour Gift', ['The Harbour Gift'], [], ['the']) is None                          # Hardcover does not have it
