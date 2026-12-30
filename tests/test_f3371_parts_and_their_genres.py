"""F3371: the parts of one drama have one list of genres. F3372: 'Young Adult' alone tells nothing. F3373: one lent main genre against the drama's own sources. No network."""
import os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A, abs_series as S, ebook_meta as E, graphic_audio as G

FA, PA = ['Science Fiction & Fantasy', 'Fantasy'], ['Science Fiction & Fantasy', 'Fantasy', 'Paranormal & Urban', 'Paranormal']
YA, SF, SP = ['Teen & Young Adult', 'Science Fiction & Fantasy'], ['Science Fiction & Fantasy', 'Science Fiction', 'Space Opera'], ['Literature & Fiction', 'Genre Fiction', 'Sports']


@pytest.fixture(autouse=True)
def lads(monkeypatch): monkeypatch.setattr(G, 'ladders', lambda A_, p, ga=False: p.get('l') or []); monkeypatch.setattr(E, 'A', A)


def prod(t, n, of, l, who='Tracy Wolff', house='GraphicAudio'): return {'title': f'{t} ({n} of {of}) [Dramatized Adaptation]', 'subtitle': '', 'asin': f'{t[:3]}{n}', 'publisher_name': house, 'authors': [{'name': who}], 'l': l, 'category_ladders': [{'ladder': [{'name': x} for x in y]} for y in l]}
def hit(p, n, of, key_): return {'kind': 'ga', 'part': n, 'of': of, 'key': key_, 'aud': [p], 'pages': []}


def test_all_parts_speak_for_the_book_also_when_only_one_is_here():
    p1, p2 = prod('Covet', 1, 2, [YA, PA]), prod('Covet', 2, 2, [FA]); st = {'audible': {'q': {'p': [p2, p1, prod('Covet', 1, 3, [SF]), prod('Covet', 1, 2, [SF], 'Ann Moon'), prod('Crave', 1, 2, [SF])]}}, 'books': {}}
    a, b = G.parts3371(st, hit(p1, 1, 2, 'covet'))[0], G.parts3371(st, hit(p2, 2, 2, 'covet'))[0]; assert [x['asin'] for x in a] == [x['asin'] for x in b] == ['Cov1', 'Cov2']
    w = {'audio': False, 'genres': ['Fantasy', 'Romance', 'Young Adult']}; assert G.own_audience3352(A, S, w['genres'], w, a) == G.own_audience3352(A, S, w['genres'], w, b) == w['genres'] and G.own_audience3352(A, S, w['genres'], w, [p2]) == ['Fantasy', 'Romance']
    assert G.shelves3371(A, S, a, True) == G.shelves3371(A, S, b, True) and 'Paranormal' in G.shelves3371(A, S, b, True)


def test_the_other_part_here_without_a_kept_answer():
    p1, p2 = prod('Crush', 1, 2, [PA]), prod('Crush', 2, 2, [FA]); st = {'audible': {}, 'books': {'x': {'hit': hit(p1, 1, 2, 'crush')}}}
    assert [x['asin'] for x in G.parts3371(st, hit(p2, 2, 2, 'crush'))[0]] == ['Cru1', 'Cru2'] and G.parts3371(st, {**hit(p2, 2, 2, 'crush'), 'kind': 'other'})[0] == [p2] and G.parts3371(st, hit(p2, None, 1, 'crush'))[0] == [p2]


def test_fantasy_on_one_shelf_of_a_science_fiction_story():
    p1, p2 = prod('The Starter', 1, 2, [SF, SP], 'Scott Sigler'), prod('The Starter', 2, 2, [SF, SP, FA], 'Scott Sigler'); g = G.shelves3371(A, S, [p1, p2], True)
    assert 'Science Fiction' in g and 'Fantasy' not in g and 'Sports' in g and G.thin3173(A, S, ['Science Fiction'], [p1, p2]) == G.thin3173(A, S, ['Science Fiction'], [p2, p1]) and 'Fantasy' not in G.thin3173(A, S, ['Science Fiction'], [p1, p2])
    assert {'Fantasy', 'Science Fiction'} <= set(G.shelves3371(A, S, [prod('X', 1, 2, [SF, FA]), prod('X', 2, 2, [FA, SF])], True)) and 'Fantasy' in G.shelves3371(A, S, [prod('X', 1, 2, [SF]), prod('X', 2, 2, [FA])], True)  # no part names both, or all do: nothing goes


def test_the_e_book_waits_for_no_part(monkeypatch):
    e = {'hit': {'aud': [prod('Covet', 2, 2, [FA])]}}; both = {**e, 'parts71': [{'category_ladders': prod('Covet', n, 2, l)['category_ladders']} for n, l in ((1, [YA, PA]), (2, [FA]))]}; ya = S.genre_key('Young Adult')
    for x, off in ((e, True), (both, False)): monkeypatch.setattr(E, 'drama_of3015', lambda i, x=x: [x]); assert (ya in E.drama_audience3352('i')) is off


def test_young_adult_alone_tells_nothing():
    C, Y = 'Contemporary Fiction', 'Young Adult'; no = {'a': '3', 'b': '4', 'c': '5', 'd': '6'}
    assert G.teller3372({'a': [Y], 'b': [Y], 'c': [C], 'd': [C]}, no) == {'a': [C, Y], 'b': [C, Y]} and G.teller3372({'a': [Y], 'c': [C]}, no) == {} and G.teller3372({'a': [Y], 'c': [C], 'd': ['Horror']}, no) == {}
    assert G.teller3372({'a': [Y, 'Fantasy'], 'c': [C], 'd': [C]}, no) == {} and G.teller3372({'a': [Y], 'c': [C], 'd': [C]}, {'a': '3', 'c': '5', 'd': '5'}) == {}  # two parts of one volume count once


def test_the_drama_knows_better_than_one_lent_genre():
    au = [prod('Dark War', None, None, [['Mystery, Thriller & Suspense', 'Thriller & Suspense', 'Supernatural']], 'Tim Waggoner')]; f = lambda g, l=au, page='Fantasy': G.other_kind3373(A, S, g, l, [{'genre': page}])
    assert f(['Science Fiction']) and not f(['Science Fiction', 'Humorous']) and not f(['Fantasy']) and not f(['Horror']) and not f(['Science Fiction'], page='Comics') and not f(['Science Fiction'], [prod('D', 1, 2, [SF])]) and not f(['Science Fiction'], page='Science Fiction, Fantasy')


def test_a_drama_with_an_edition_but_genres_of_its_own_follows_the_row():
    """'Dark War' (Matt Richter 3): the edition's 'Science Fiction' is not taken over; its own list starts like the other volumes' and is no longer than usual."""
    T = ['Thriller', 'Supernatural', 'Fantasy']; own = ['Horror', 'Mystery', 'Thriller', 'Occult', 'Private Investigators', 'Supernatural', 'Fantasy']
    e = lambda i, g, row='Matt Richter', w=None: {'kind': 'ga', 'own_g': g, **({'own73': 1} if w else {}), 'row': row, 'work': w, 'hit': {'key': f't{i}', 'pages': [{'authors': ['Tim Waggoner']}]}}
    st = {'books': {**{f'k{i}': e(i, T) for i in range(4)}, 'd': e(9, own, w={'series': [['Matt Richter', '3']]})}}
    assert G.level2832(st) == {'d': ['Thriller', 'Horror', 'Mystery', 'Occult', 'Supernatural', 'Fantasy']}
    st['books']['d'].update(work=None); st['books']['d'].pop('own73'); assert len(G.level2832(st)['d']) == 7  # the others keep what they have
    st['books']['d']['work'] = {'series': [['Matt Richter', '3']]}; assert G.level2832(st) == {}  # an edition whose genres count: no list of its own


def test_no_row_hands_on_whom_a_book_is_for():
    """F3382 'Archie': Audible names 'Young Adult' for 1 - 4 and only 'Contemporary Fiction' for 5 and 6 (owner: an audience only where Audible names it for that product). What a volume tells is handed on as before."""
    C, Y = 'Contemporary Fiction', 'Young Adult'; e = lambda i, g, kind='ga': {'kind': kind, 'own_g': g, 'row': 'Archie', 'work': None, 'hit': {'key': f't{i}', 'pages': [{'authors': ['Mark Waid']}]}}; row = lambda *g: {'books': {f'k{i}': e(i, x) for i, x in enumerate(g, 1)}}; f = lambda *g: G.level2832(row(*g))
    assert f([Y], [Y], [Y], [Y], [C], [C]) == {f'k{i}': [C, Y] for i in range(1, 5)} and f([Y], [Y], [Y], [Y]) == {}
    K = "Children's Audiobooks"; T = ['Fantasy', 'Epic Fantasy']
    assert f([*T, Y], [*T, Y], [*T, Y], ['Humorous']) == {'k4': G.level2832(row(T, T, T, ['Humorous']))['k4']}  # the row's genres, not its audience
    assert f([Y, *T], [Y, *T], [Y, *T], T) == {} and f([K, 'Fantasy'], [K, 'Fantasy'], [K, 'Fantasy'], ['Humorous', 'Fantasy'])['k4'][0] == 'Fantasy'  # it leads no row
    assert f(['Fantasy', 'Horror', Y], ['Fantasy', 'Horror', Y], ['Fantasy', 'Horror', Y], ['Science Fiction', 'Horror'])['k4'] == ['Fantasy', 'Horror']  # F3241: the row wins, without its audience


def test_the_shelf_of_the_form_makes_room(monkeypatch):
    """F3376: seven shelves, one of them 'Drama': the list has six places, and all six are real genres."""
    monkeypatch.setattr(A, 'GENRE_MAX', 6); l = [['Literature & Fiction', 'Drama & Plays'], ['Science Fiction & Fantasy', 'Science Fiction', 'Space Opera'], ['Comedy & Humor', 'Satire'], ['Science Fiction & Fantasy', 'Science Fiction', 'Time Travel'], ['Mystery, Thriller & Suspense', 'Thriller & Suspense'], ['Literature & Fiction', 'Horror'], ['Literature & Fiction', 'Classics'], ['Romance']]
    plain, form = G.genres2710(A, S, [], l), G.genres2710(A, S, [], l, True); assert len(plain) == 6 and 'Drama' not in form and len(form) == 6 and [g for g in plain if g != 'Drama'] == [g for g in form if g in plain]
    assert G.genres2710(A, S, [], [l[0]], True) == ['Drama'] == G.genres2710(A, S, ['Drama'], [], True)
    p = [prod('X', None, None, l)]; assert 'Drama' not in G.shelves3371(A, S, p, False, form=True) and len(G.shelves3371(A, S, p, False, form=True)) == 6
