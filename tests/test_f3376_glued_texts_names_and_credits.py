"""F3376 - F3381: words that ran together at a comma, a shop's chart lines, 'X!: Y', the author's own row as publisher, 'story by / novelized by', two spellings of one reader. No network."""
import logging, os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import abs_ratings as A
import ebook_meta as E
import first_credits as FC
import graphic_audio as G
import main_fields as MF
from test_f889_co_authors import _stock

COUNT = {**dict.fromkeys('the of to and are with in on his for'.split(), 900), **dict.fromkeys('survival forever fantasy fiction history bottom ten winds society highly'.split(), 200), 'reviving': 3, 'believable': 10, 'lord': 90, 'holder': 12, 'theirs': 40}


@pytest.mark.parametrize('old, new', [('on their survival,the dolphins', 'on their survival, the dolphins'), ('science fiction,fantasy, and history', 'science fiction, fantasy, and history'), ("forever,T'lion, said T'lion", "forever, T'lion, said T'lion")])
def test_a_comma_without_its_blank(old, new): assert A.glued3360(f'<p>{old}</p>', [], COUNT) == f'<p>{new}</p>' and A.glued3360(f'<p>{new}</p>', [], COUNT) == f'<p>{new}</p>'


@pytest.mark.parametrize('t', ['a 1,000 men', 'http://x.y/ten,winds.html', 'the survival,Xyzzq here', '<a href="ten,winds">y</a>', 'ten, winds', 'survival,the.net'])
def test_a_comma_that_stays(t): assert A.glued3360(t, [], COUNT) == t


LOOSE = 'survival,the ten,winds bottom,and '
def test_the_looser_look_only_in_a_text_that_lost_its_breaks():
    assert A.glued3360(LOOSE + 'revivingthe old, a believablesociety." x', [], COUNT).startswith('survival, the ten, winds bottom, and reviving the old, a believable society')
    assert A.glued3360('revivingthe old, a believablesociety." x', [], COUNT) == 'revivingthe old, a believablesociety." x'


def test_a_capital_inside_needs_the_authors_other_books():
    t, two, one = 'son of the LordHolder of Paradise', 'most of the Lord Holders and the Lord Holder of Ruatha', 'the LordHolder rides'
    assert A.glued3360(t, [], COUNT, '', [two]) == 'son of the Lord Holder of Paradise' and A.glued3360(t, [], COUNT) == t and A.glued3360(t, [], COUNT, '', [two, one]) == t
    assert A.glued3360('he saw McCaffrey again', [], COUNT, '', ['Mc Caffrey']) == 'he saw McCaffrey again'


def test_the_sources_glued_text_does_not_come_back():
    assert A.respaced3360('they come alone, forever', 'they comealone,forever') and not A.respaced3360('they comealone', 'they come alone') and not A.respaced3360('they come alone now', 'they comealone')
    s = open(os.path.join(os.path.dirname(A.__file__), 'abs_ratings.py'), encoding='utf-8').read()  # 'The Dolphins of Pern': both ways a source's text comes in
    i = s.index('if hc_desc and respaced3360(own_, hc_desc):'); assert s.index('if hc_desc and _sum_norm(own_) != _sum_norm(hc_desc):', i) - i < 700


TEXT = '<b>Return to the world of Farhaven...</b><br /> <br /> ' + 'In a city of hedonism and greed, Gray must overcome a world of scheming and politics. ' * 4 + '</p>'
def test_a_shops_chart_above_the_text():
    f = A.shop_lead3377
    assert f('<p><i>5000+ 5 star ratings on Audible<br /> 200,000+ copies sold<br /> Top 5 on Audible</i><br /> <br /> ' + TEXT) == '<p>' + TEXT
    for lead in ('200,000+ copies sold', 'Over Fifteen Million Copies Sold Worldwide', 'Winner of the Hugo Award', 'The #1 New York Times bestseller', 'Top 5 on Audible, now a film', 'A star rating system on Audible'):
        t = f'<p>{lead}<br /> ' + TEXT; assert f(t) == t
    t = '<p>Top 5 on Audible</p><p>Short.</p>'; assert f(t) == t and f('') == '' and f(None) is None  # nothing would be left
    t = '<p>' + TEXT + '<p>Top 5 on Audible</p>'; assert f(t) == t  # only at the beginning


T = 'Ai! Pedrito!: When Intelligence Goes Wrong'
def test_a_colon_behind_the_titles_own_mark():
    want = ('Ai! Pedrito!', 'When Intelligence Goes Wrong'); f = E.colon3378
    assert f(T, '', ['Ai! Pedrito! When Intelligence Goes Wrong']) == want and f(T, '', [], (T, '')) == want and f(T, '', [], (T, None)) == want
    assert not f(T, '', []) and not f(T, 'A Novel', [], (T, '')) and not f(T, '', [T]) and not f(T, '', [], (T, 'A Novel')) and not f(T, '', ['Ai! Pedrito!'])  # no proof, a subtitle of its own
    for t in ('Guards! Guards!', 'Oh, Great! I Was Reincarnated as a Farmer', 'Dune: Messiah', 'Konosuba!: Volume 3', 'Konosuba!: Book 2 of 4', 'What If?: 2'): assert not f(t, '', [t.replace(':', '')], (t, ''))


@pytest.mark.parametrize('p, a, s, want', [('Matthew Wolf, The Ronin Saga', ['Matthew Wolf'], ['The Ronin Saga'], 'Matthew Wolf'), ('Matthew Wolf, Ronin Saga', ['Matthew Wolf'], ['The Ronin Saga'], 'Matthew Wolf'), ('Matthew Wolf, The Ronin Saga', ['Matthew Wolf'], ['Other'], ''),
                                           ('Little, Brown', ['Ann Bee'], ['Brown Books'], ''), ('Matthew Wolf', ['Matthew Wolf'], ['The Ronin Saga'], ''), ('X Press, The Ronin Saga', ['Matthew Wolf'], ['The Ronin Saga'], ''), ('', ['A B'], [], ''), ('Ann Bee, ', ['Ann Bee'], [''], '')])
def test_the_authors_own_row_as_publisher(p, a, s, want): assert MF.own_series3379(p, a, s) == want


p = lambda *l: ''.join(f'<p>{x}</p>' for x in l)
LIST = ('Other Selected Works by the Authors', 'L. Ron Hubbard', 'Battlefield Earth', 'Kevin J. Anderson', 'Dogged Persistence')
PAGE = ('An original story by', 'L.Ron Hubbard', 'Novelized by', 'Kevin J. Anderson', 'Ai! Pedrito!', '-When Intelligence Goes Wrong', 'Bridge Publications, Inc.')
story = lambda t, o, text: FC.story3380(t, o, text, E.same_person889)


def test_story_by_and_novelized_by():
    A_ = ['Kevin J. Anderson']; assert story(T, A_, p(*LIST, *PAGE)) == 'L. Ron Hubbard'
    assert story(T, A_, '<o:Author>Hubbard, L. Ron (La Fayette Ron), 1911-1986 &amp; Anderson, Kevin J., 1962-</o:Author>' + p(*PAGE)) == 'L. Ron Hubbard'
    assert not story(T, A_, p(*PAGE)) and not story(T, A_, p(*LIST))                       # the book does not call both its authors; no such title page
    assert not story(T, ['Ann Bee'], p(*LIST, *PAGE)) and not story(T, [*A_, 'L. Ron Hubbard'], p(*LIST, *PAGE)) and not story('Other Book', A_, p(*LIST, *PAGE)) and not story(T, A_, '')
    film = ('Star Wars', 'Novelization by', 'Ann Bee', 'Story by', 'George Lucas', 'Also by Ann Bee'); assert not story('Star Wars', ['Ann Bee'], p(*film))  # a novel after a film: its story's writer is no author


def test_the_pass_writes_him_behind_the_novelist(monkeypatch, tmp_path):
    page = ['An original story by', 'Gentry Lee', 'Novelized by', 'Arthur C. Clarke', 'Rama Revealed']; mine = ['The Authors', 'Gentry Lee', 'Cradle', 'Arthur C. Clarke', 'Childhood']; C = 'Arthur C. Clarke'
    monkeypatch.setattr(A, 'SOURCE_STATE', {})
    for text, want in ((p(*mine, *page), f'{C}, Gentry Lee'), (p(*page), C)):
        run, by, log = _stock(monkeypatch, tmp_path, [C], [C], [C], text); monkeypatch.setattr(E, 'fresh1190', lambda it: True); E._OPF871['d']['1']['s'] = [None, None]; assert run() == [want] * 2; run(); assert not [x for x in log if x[0] == 'put']


def cast(*pages): return {'pages': {i: {'cast': list(c)} for i, c in enumerate(pages)}, 'audible': {}}
MATES = [f'{a} {b}' for a in ('Ann', 'Bob', 'Carl', 'Dora', 'Emil') for b in ('Bee', 'Cee', 'Dee', 'Eff', 'Gee', 'Hay')]


@pytest.fixture(autouse=True)
def fresh():
    for m in (G._NEAR3381, G._PERSONS2322): m.clear()
    yield
    for m in (G._NEAR3381, G._PERSONS2322): m.clear()


@pytest.mark.parametrize('rare, often', [('Katie Foster', 'Kate Foster'), ('Sura Sui', 'Sura Siu'), ('Daniel Gavigan', 'Danny Gavigan'), ('Stephen Carpenter', 'Steven Carpenter'), ('Kaylee Eluvian', 'Kay Eluvian'), ('Yazmin Tuazon', 'Yasmin Tuazon')])
def test_one_reader_in_two_spellings(rare, often):
    st = cast([rare, *MATES], *[[often, *MATES]] * 3); assert G.spelled(st, [rare, 'Ann Bee']) == [often, 'Ann Bee'] and G.spelled(st, [often]) == [often]


def test_two_readers_stay_two():
    a, b = 'Katie Foster', 'Kate Foster'; far = [f'{x} {y}' for x in ('Fay', 'Gus', 'Hal', 'Ida', 'Jon') for y in ('Kay', 'Lee', 'May', 'Nye', 'Orr', 'Poe')]
    for st in (cast([a, b, *MATES], *[[b, *MATES]] * 3), cast([a, *far], *[[b, *MATES]] * 3), cast([a, 'Ann Bee'], *[[b, *MATES]] * 3), cast(*[[a, *MATES]] * 2, *[[b, *MATES]] * 3)):  # one cast, other fellow readers, too few of them, none used twice as often
        G._NEAR3381.clear(); assert G.near3381(st).get(a) is None


@pytest.mark.parametrize('a, b', [('Brian Foster', 'Bryan Foster'), ('Kate Foster', 'Katie Foster'), ('Jon Lister', 'John Lister')])
def test_relatives_who_play_in_one_house(a, b):
    """The same surname, almost the same first name, the same company around them: one common cast in all the years is enough, and so is a circle that is only mostly the same."""
    st = cast(*[[a, *MATES]] * 4, *[[b, *MATES]] * 20, [a, b, *MATES[:3]]); assert G.near3381(st) == {} and G.spelled(st, [a, b]) == [a, b]
    more = [f'{x} Vole' for x in ('Fay', 'Gus', 'Hal', 'Ida')]; st = cast(*[[a, *MATES[:26], *more]] * 4, *[[b, *MATES[:26]]] * 20); assert G.near3381(st) == {}  # 26 of 30


@pytest.mark.parametrize('a, b', [('Daniel Foster', 'Daniela Foster'), ('Christian Foster', 'Christina Foster'), ('Mark Foster', 'Mary Foster'), ('Brit Foster', 'Dora Foster'), ('Eric Foster', 'Erica Foster')])
def test_brother_and_sister(a, b): st = cast([a, *MATES], *[[b, *MATES]] * 3); assert G.near3381(st) == {}  # two people even if they never met in one cast


def test_a_new_pair_is_said_once(caplog):
    a, b = 'Katie Foster', 'Kate Foster'; st = cast([a, *MATES], *[[b, *MATES]] * 2); caplog.set_level(logging.INFO); said = lambda: [r.getMessage() for r in caplog.records if 'F3381' in r.getMessage()]
    G.near3381(st); assert len(said()) == 1 and "'Katie Foster' (1 times) is 'Kate Foster' (2)" in said()[0] and '30 of its 30' in said()[0]
    G._NEAR3381.clear(); G.near3381(st); assert len(said()) == 1  # the next run


def test_the_chosen_form_stays_until_the_other_is_twice_as_frequent():
    a, b = 'Katie Foster', 'Kate Foster'; st = cast([a, *MATES], *[[b, *MATES]] * 2); assert G.near3381(st) == {a: b}
    for n, want in ((2, b), (3, b), (4, a)):  # 2:2, 3:2, 4:2
        st['pages'] = cast(*[[a, *MATES]] * n, *[[b, *MATES]] * 2)['pages']; m = G.near3381(st); assert m == ({a: b} if want == b else {b: a}), n


def test_the_border_of_three_to_one_is_no_way_back():
    a, b = 'Zeke Altonn', 'Zeke Alton'; st = cast([a], *[[b]] * 3); assert G.spelled(st, [a]) == [b]
    for n, want in ((2, b), (5, b), (6, a)):  # 2:3, 5:3, 6:3
        st['pages'] = cast(*[[a]] * n, *[[b]] * 3)['pages']; assert G.spelled(st, [a]) == [want], n


def test_a_page_that_names_one_reader_twice():
    a, b = 'Karen Novak', 'Karen Novack'; st = cast(*[[a, 'Ann Bee']] * 2, *[[b, 'Ann Bee']] * 30, [a, b]); assert G.spelled(st, [a, 'Ann Bee']) == [b, 'Ann Bee']  # the surname slipped: one person


def test_the_rows_name_alone_is_no_title():
    t = 'Ready Now!: The Second Tale'; f = lambda rows: E.colon3378(t, '', ['Ready Now! The Second Tale'], (t, ''), rows); assert f(['Ready Now!']) is None and f(['The Ready Now! Series', 'Ready Now']) is None and f(['Other Row']) == ('Ready Now!', 'The Second Tale')


@pytest.mark.parametrize('a, b', [('Daniel', 'Danielle'), ('Gabriel', 'Gabrielle'), ('Michel', 'Michelle'), ('Sam', 'Samantha'), ('Bernard', 'Bernadette'), ('Danny', 'Danielle'), ('Paul', 'Pauline'), ('Christian', 'Christine'), ('Simon', 'Simone'), ('Louis', 'Louise'), ('Yvon', 'Yvonne'), ('Francis', 'Frances')])
def test_a_womans_form_of_a_mans_name(a, b):
    for x, y in ((a, b), (b, a)): G._NEAR3381.clear(); assert G.near3381(cast([f'{x} Foster', *MATES], *[[f'{y} Foster', *MATES]] * 3)) == {}


def test_a_proven_pair_ends_only_with_a_common_cast():
    a, b = 'Katie Foster', 'Kate Foster'; st = cast([a, *MATES], *[[b, *MATES]] * 2); assert G.near3381(st) == {a: b}
    others = [f'{x} Vole' for x in MATES]; st['pages'][90] = {'cast': [a, *others]}; st['pages'][91] = {'cast': [a, *others]}; G._NEAR3381.clear(); assert G.near3381(st) == {a: b}  # 3 : 2, and half of her fellow readers are new
    st['pages'][92] = {'cast': [a, b]}; G._NEAR3381.clear(); assert G.near3381(st) == {} == st['near3381']


def test_a_name_asked_twice_does_not_move_again(monkeypatch):
    monkeypatch.setattr(G, 'one_person', lambda st: {'K Foster': 'Katie Foster'}); st = cast([a_ := 'Katie Foster', *MATES], *[['Kate Foster', *MATES]] * 3); f = G.reader_forms(st)
    assert f['K Foster'] == f[a_] == 'Kate Foster' and all(f.get(y, y) == y for y in f.values())
    assert G._NEAR3381.clear() is None and G.near3381({**st, 'near3381': {a_: 'Kate Foster', 'Kate Foster': a_}})[a_] == 'Kate Foster'  # an odd state hangs nothing


def test_every_form_goes_to_the_end_of_the_way(monkeypatch):
    f = lambda p, q, o: (monkeypatch.setattr(G, 'persons2322', lambda st: p), monkeypatch.setattr(G, 'near3381', lambda st: q), monkeypatch.setattr(G, 'one_person', lambda st: o), G.reader_forms({}))[-1]
    assert f({'x': 'y', 'y': 'y'}, {'y': 'w'}, {'o': 'x'}) == {'x': 'w', 'y': 'w', 'o': 'w'} and f({'b': 'a', 'a': 'a'}, {'a': 'b'}, {}) == {'b': 'a', 'a': 'a'}  # F2322 has the last word
    r = f({'a': 'b'}, {'b': 'c'}, {'c': 'a'}); assert len(set(r.values())) == 1 and set(r) == {'a', 'b', 'c'}  # a ring hangs nothing, all three end at one form
