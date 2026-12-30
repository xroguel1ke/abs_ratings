"""F3241 - F3243: a volume with genres of another kind than its whole row, who made the drama is no author, the form of a book behind its kind. Made-up books."""
import os, sys, types
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_series as S, genre_order as GO, graphic_audio as G

ROW = ['Mystery', 'Science Fiction', 'Humorous']


def state(genres, row=ROW, n=4, no='0'):
    mk = lambda q, g: {'kind': 'ga', 'row': 'Lamp Street', 'own_g': list(g), 'hit': {'kind': 'ga', 'key': f'v{q}', 'label': {'series': 'Lamp Street', 'no': q}, 'pages': [{'authors': ['Ada Quill']}], 'aud': []}}
    return {'books': {'L_x': mk(no, genres), **{f'L_{q}': mk(str(q), row) for q in range(1, n + 1)}}}


@pytest.mark.parametrize('own, others, want', [
    (['Mystery', 'Thriller', 'Fantasy', 'Hard-Boiled', 'Epic Fantasy'], [ROW] * 4, ROW), (['Fantasy'], [ROW] * 2, None), (['Fantasy'], [ROW] * 3 + [['Mystery']], None),
    (['Mystery', 'Humorous'], [ROW] * 4, None), (ROW + ['Space Opera'], [ROW] * 4, None), (['Fantasy', 'Epic Fantasy'], [['Fantasy']] * 4, None), (['Horror'], [['Adventure']] * 4, None)])
def test_an_unanimous_row(own, others, want): assert G.row_wins3241(own, list(enumerate(others))) == want and G.row_wins3241(own, [(i // 2, x) for i, x in enumerate(others)]) is None  # parts of two volumes


def test_the_row_in_the_state_and_no_second_answer():
    st = state(['Mystery', 'Thriller', 'Fantasy']); a = G.level2832(st); assert a.get('L_x') == ROW and set(a) == {'L_x'} and G.level2832(st) == a
    assert G.level2832(state(ROW)) == {} and 'L_x' not in {k: v for k, v in G.level2832(state(['Mystery', 'Thriller', 'Fantasy'], n=2)).items() if v == ROW}


def test_the_ordinary_edition_in_the_first_run():
    b = {'title': 'The Lamp: The Radio Play of the Series by Ada Quill', 'authors': ['Ada Quill', 'Bo Marsh'], 'series': [], 'min': 300}; hit = {'kind': 'other', 'pages': [], 'aud': [{'asin': 'B1', 'title': 'The Lamp', 'authors': []}], 'label': None}
    idx = [{'title': 'The Lamp', 'key': G.key('The Lamp'), 'id': 'e', 'authors': ['Ada Quill'], 'series': [], 'year': '2006', 'genres': [], 'asin': '', 'audio': False}]; E = types.SimpleNamespace(full=lambda i: {})
    assert G.work(E, b, hit, idx)['authors'] == ['Ada Quill'] and G.work(E, b, hit, [{**idx[0], 'authors': ['Di Fourth']}]) is None


@pytest.mark.parametrize('g, want', [
    (['Adventure', 'Fantasy', 'Epic Fantasy'], ['Fantasy', 'Adventure', 'Epic Fantasy']), (['Classics', 'Science Fiction', 'Space Opera'], ['Science Fiction', 'Classics', 'Space Opera']), (['Adventure', 'Classics', 'Short Stories', 'Fantasy'], ['Fantasy', 'Adventure', 'Classics', 'Short Stories']),
    (['Classics', 'Humorous', 'Fantasy', "Children's Audiobooks"], ['Fantasy', 'Classics', 'Humorous', "Children's Audiobooks"]), (['Adventure', "Children's Books", 'Classics', 'Dystopian', 'Fantasy'], ['Fantasy', 'Adventure', "Children's Books", 'Classics', 'Dystopian']),
    (['Adventure', 'Epic Fantasy', 'Fantasy'], ['Fantasy', 'Adventure', 'Epic Fantasy']),
    (['Classics', 'Horror', 'Thriller', 'Fantasy'], None), (['Classics', 'Literary Fiction', 'Science Fiction'], None), (['Adventure', 'Classics'], None), (['Fantasy', 'Adventure'], None), (['Mystery', 'Adventure', 'Fantasy'], None), (['Adventure'], None), ([], None)])
def test_the_form_behind_the_kind(g, want):
    got = S.main_first3174(g); assert got == (want or g) and S.main_first3174(got) == got and sorted(got) == sorted(g) and (want or got is g)


def test_literary_fiction_behind_the_form():
    g = ['Classics', 'Literary Fiction', 'Fantasy', 'Epic Fantasy', 'Fairy Tales']; got = GO.tidy(g); assert got == ['Fantasy', 'Classics', 'Epic Fantasy', 'Literary Fiction', 'Fairy Tales'] and GO.tidy(got) == got == S.main_first3174(got)
    v = [['Literary Fiction', 30], ['Fantasy', 3]]; assert GO.tidy(g, (), v)[0] == 'Classics'  # the readers call it literature


def test_whom_a_book_is_for_is_no_part_of_the_comparison():
    """F3383: only 'Young Adult' is missing here - no other kind of book; and a volume's own 'Young Adult' stays behind the row's genres."""
    Y = 'Young Adult'; f = lambda own, row: G.row_wins3241(own, list(enumerate([row] * 4)))
    assert f(['Fantasy', 'Horror'], ['Fantasy', Y]) is None and f(['Fantasy', Y], ROW) == [*ROW, Y] and f(['Fantasy'], [*ROW, Y]) == ROW and f([Y], [Y]) is None
    assert G.level2832(state(['Fantasy', Y]))['L_x'] == [*ROW, Y]
