"""F3396 the volume behind an inner series, F3397 two readers in one name, F3398 small words, F3399 a middle initial proven by another library, F3400 an author's collection lends no genres, F3401 a second writer on the publisher's page."""
import json, os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_f1160_reader_cases import shelf  # noqa: F401
import abs_ratings as A, abs_series as S, ebook_meta as E, graphic_audio as G
from real_hardcover_roles_3401 import RECORDS

ST, RK = 'Sword of Truth', 'Richard and Kahlan'


def goodkind(mk, lib='a', off=11, inner=RK, n=3):
    return [mk(lib, f'{lib}{i}', t, s, author='Terry Goodkind') for i, t, s in [('0', 'Confessor', [(ST, '11')]), *((str(i), f'Tale {"xabcdef"[i]}', [(ST, str(off + i)), (inner, str(i))]) for i in range(1, n + 1)), ('w', 'Warheart', [(ST, str(off + n + 1))])]]


def test_the_volume_behind_an_inner_series(shelf):  # noqa: F811
    mk, out, ans, asked = shelf; au, eb = goodkind(mk), goodkind(mk, 'e'); h = {k: A.HC_CACHE[k]['id'] for k in ('a_aw', 'e_ew')}; run = lambda: E.sub_series1161(eb, au, False, {})
    for i in h.values(): ans[i] = ('Warheart', [(ST, 15)])
    assert run() == set() and out == [] and asked  # Hardcover does not list it there
    for i in h.values(): ans[i] = ('Warheart', [(ST, 15), (RK, 5)])
    assert run() == set() and out == []  # another number
    for i in h.values(): ans[i] = ('Warheart', [(ST, 15), (RK, 4)])
    assert run() == {'a_aw', 'e_ew'} and {(k, tuple(s)) for k, s, _ in out} == {(k, ((ST, '15'), (RK, '4'))) for k in ('a_aw', 'e_ew')}
    out.clear(); assert run() == set() and out == []


def test_only_the_candidate_is_asked_and_never_a_fourth_of_a_trilogy(shelf):  # noqa: F811
    mk, out, ans, asked = shelf; au = goodkind(mk); assert E.behind3396([(f'{l}_{i["id"]}', i['media']['metadata']['title'], ['Terry Goodkind'], [(s['name'], s['sequence']) for s in i['media']['metadata']['series']], 'english') for l, i in au]) == {(E.series_key732(RK), E.surname('Terry Goodkind')): (4, {'a_aw'}, {RK}, {'english'})}
    E.sub_series1161([], au, False, {}); assert asked[0] == [A.HC_CACHE['a_aw']['id']]
    asked.clear(); E.sub_series1161([], goodkind(mk, inner='The Kahlan Trilogy'), False, {}); assert not asked
    asked.clear(); E.sub_series1161([], goodkind(mk, n=2), False, {}); assert not asked  # two volumes in both


def pages(**cast): return {'pages': {u: {'title': t, 'series': s, 'cast': list(c)} for u, (t, s, c) in cast.items()}, 'audible': {}, 'books': {}}


def test_the_split_pushes_no_reader_out():
    """'Dies the Fire' 1: Zeke Alton was the last of the twelve."""
    ten = [f'Reader {x}' for x in 'Bee Cee Dee Eff Gee Aitch Eye Jay Kay Ell'.split()]; s = pages(a=('Dies the Fire (1 of 3)', 'Emberverse', ['Andrew Quilpa Eric Larsson', *ten, 'Zeke Alton', 'Late One']), b=('Dies the Fire (2 of 3)', 'Emberverse', ['Andrew Quilpa']), c=('Other', '', ['Eric Messner', 'Eric Singdahlsen', 'Eric Pierce']))
    for _ in range(2):  # the next run, too, when the page stands there with thirteen names
        G.glued3397(s); s = json.loads(json.dumps(s)); c = s['pages']['a']['cast']; assert G.cast(c, G.places3397(s, c)) == ['Andrew Quilpa', 'Eric Larsson', *ten, 'Zeke Alton'] and s['pairs'] == [['andrewquilpa', 'ericlarsson']]
    p = lambda c: G.places3397(s, c); assert p(ten) == p([]) == p(['Eric Larsson', 'Andrew Quilpa', *ten]) == 12 and p([*ten, 'X Y', 'Andrew Quilpa', 'Eric Larsson']) == 13 and p([*ten, 'X Y', 'Z Y', 'Andrew Quilpa', 'Eric Larsson']) == 12


KG = 'Kimberly Gilbert'


def test_a_role_behind_the_reader():
    st = lambda x, n=3, more=(): pages(q=('Queen of Crows', 'Throne', ['Colleen Delany', x]), **{f'p{i}': (f'Other {i}', '', [KG, *more]) for i in range(n)})
    s = st(f'{KG} Mother Leahlabel'); assert G.glued3397(s) == [] and s['pages']['q']['cast'] == ['Colleen Delany', KG]
    s = st(f'{KG} Mother Leahlabel', 2); assert G.glued3397(s) == [('q', f'{KG} Mother Leahlabel')] and len(s['pages']['q']['cast'][1].split()) == 4  # two casts are too few: named in the report
    for x, more in ((f'{KG} King Smith', ['Bradley Smith']), (f'{KG} Prince Harlan', ['Prince Harlan']), (f'{KG} Nora Leahlabel', [])): s = st(x, 3, more); assert G.glued3397(s) == [('q', x)] and s['pages']['q']['cast'][1] == x


def test_two_readers_in_one_name():
    x = 'Andrew Quilpa Eric Larsson'; erics = ['Eric Messner', 'Eric Singdahlsen', 'Eric Pierce']
    st = lambda first=erics, t2='Dies the Fire (2 of 3)': pages(a=('Dies the Fire (1 of 3)', 'Emberverse', ['Nora Achrati', x]), b=(t2, 'Emberverse', ['Andrew Quilpa']), c=('Other', '', first))
    s = st(); assert G.glued3397(s) == [] and s['pages']['a']['cast'] == ['Nora Achrati', 'Andrew Quilpa', 'Eric Larsson']
    for s in (st(erics[:2]), st(t2='Something Else (2 of 3)')): assert G.glued3397(s) == [('a', x)] and s['pages']['a']['cast'][1] == x
    s = st(); s['pages']['a']['cast'][1] = 'Andrew Quilpa Mother Larsson'; s['pages']['c']['cast'] = ['Mother Goose', 'Mother Hubbard', 'Mother Courage']; assert G.glued3397(s) == [('a', 'Andrew Quilpa Mother Larsson')]
    s = st(); s['audible'] = {'k': {'p': [{'narrators': [{'name': x}]}]}}; assert G.glued3397(s) == [] and s['pages']['a']['cast'][1] == x  # one reader of Audible's


@pytest.mark.parametrize('t, want', [('Gone With the Wind', 'Gone with the Wind'), ('Light From Uncommon Stars', 'Light from Uncommon Stars'), ('The End of the World As We Know It', 'The End of the World as We Know It'), ('Hellboy and the BPRD: The Goddess Of Manhattan', 'Hellboy and the BPRD: The Goddess of Manhattan'),
    ('Moon Over Soho', None), ('From Russia with Love', None), ('Come With', None), ('Alien: From Here to There', None), ('Alien: The Cold Forge', None), ('Red: With Me', None), ('Year 2 With You', None)])
def test_small_words(t, want): assert S.small_words795(t) == (want or t) and S.small_words795(S.small_words795(t)) == (want or t)


def test_a_middle_initial_proven_by_another_library():
    r = lambda i, a, s=(): {'id': i, 'title': i, 'authors': [a], 'series': [{'name': n} for n in s]}; mine = [r('1', 'Robert R. McCammon'), r('2', 'Robert R. McCammon'), r('3', 'Robert McCammon', ['Michael Gallatin'])]
    f = lambda **k: S.find_author_fixes(mine, initials=True, **k)[0]; drama = [(['Robert R. McCammon'], ['Michael Gallatin'])]
    assert f() == {} and f(others=drama) == {'Robert McCammon': 'Robert R. McCammon'} and f(others=[(['Robert R. McCammon'], ['Another Row'])]) == {} == f(others=[(['Robert R. McCammon', 'Robert McCammon'], ['Michael Gallatin'])])
    assert f(others=drama, role_names=['Robert McCammon']) == {}


def test_an_authors_collection_lends_no_genres():
    Y = 'Yoru Sumino'; C = 'The Yoru Sumino Collection'; assert S.works_row3400(C, [Y]) and S.works_row3400("Yoru Sumino's Collected Works", [Y]) and not S.works_row3400('The Invisible Library', ['Genevieve Cogman']) and not S.works_row3400(C, ['Somebody Else']) and not S.works_row3400(C, None)
    class M: MANUAL_FIELDS = {}; lent = {'l_b3': {'lent': {'fantasy', 'contemporaryromance'}}}; genre_history1092 = staticmethod(lambda k: M.lent.get(k) or {})
    def fill(series, genres, manual=()):
        out = []; M.MANUAL_FIELDS = {k: {'genres': 1} for k in manual}; rs = [{'id': f'b{i}', 'lib': 'l', 'title': f'T{i}', 'authors': [Y], 'series': [{'name': series, 'sequence': str(i)}], 'tags': set(), 'genres': g, 'added': 0} for i, g in enumerate(genres)]
        S.series_genre_fill({'abs_update': lambda i, k, t, up, old, src, **kw: out.append((i, up['genres'])) or True, 'dry_run': False, 'genre_max': 6, 'mod': M, 'genre_ladders': {f'l_b{i}': [['Literature & Fiction', 'Genre Fiction', 'Coming of Age'], ['Romance', 'Contemporary']] for i in range(9)}, 'genre_series_drops': {}, 'genre_drops': {}}, rs); return dict(out)
    G_ = [['Romance', 'Contemporary Romance', 'Fantasy']] * 3 + [['Romance', 'Contemporary Romance', 'Fantasy', 'Light Novel']]; got = fill(C, G_); assert set(got) == {'b3'} and set(got['b3']) == {'Romance', 'Contemporary Romance', 'Light Novel'}  # Audible names the love story itself
    assert fill(C, [*G_[:3], got['b3']]) == {} and fill(C, G_, ['l_b3']) == {}
    assert 'Fantasy' in fill('A Real Row', [*G_[:3], ['Romance', 'Contemporary Romance']]).get('b3', []) and fill(C, [*G_[:3], ['Romance', 'Contemporary Romance']]) == {}


def writers(have, page, text, people=None, monkeypatch=None, aud=''):
    hit = {'kind': 'ga', 'pages': [{'authors': page, 'text': text}], 'aud': [{'publisher_summary': aud, 'authors': []}]}
    return G.cowriters3401(A, {'people': {G.name(n): (people or {}).get(n, []) for n in page}}, hit, have)


@pytest.mark.parametrize('have, page, text, people, want', [
    (['Charlaine Harris'], ['Charlaine Harris', 'Christopher Golden'], 'New York Times bestselling author Christopher Golden present "The Pretenders"', {'Christopher Golden': ['American writer']}, ['Charlaine Harris', 'Christopher Golden']),
    (['Greg Smallwood'], ['Greg Smallwood', 'Meg Smallwood'], 'the vampiric first collection by siblings Greg Smallwood &amp; Megan Smallwood! Adapted from', {'Greg Smallwood': ['American comics artist']}, ['Greg Smallwood', 'Meg Smallwood']),
    (['Scott Sigler'], ['Adrian Picardi', 'Scott Sigler'], 'the screenplay written by Scott Sigler with Adrian Picardi and produced', {}, ['Adrian Picardi', 'Scott Sigler']),
    (['Hideyuki Kikuchi'], ['Hideyuki Kikuchi', 'Yoshitaka Amano'], "one of Japan's leading horror authors with illustrations by renowned Japanese artist, Yoshitaka Amano", {}, None),
    (['Hideyuki Kikuchi'], ['Hideyuki Kikuchi', 'Yoshitaka Amano'], 'a story by Hideyuki Kikuchi and Yoshitaka Amano!', {'Yoshitaka Amano': ['Japanese painter, illustrator']}, None),
    (['Garth Ennis'], ['Garth Ennis', 'Darick Robertson'], 'Garth Ennis and Darick Robertson proudly present the final volume', {}, None),
    (['Mark Waid'], ['Mark Waid', 'Ian Flynn', 'Audrey Mok'], 'Superstar writer Mark Waid teams up with the best artists', {}, None),
    (['Frank Tieri'], ['Frank Tieri', 'Michael Walsh'], 'Join writer Frank Tieri (Wolverine) and artists Michael Walsh (Secret Avengers)', {}, None),
    (['Mark Waid'], ['Mark Waid', 'Fiona Staples', 'X Yard'], 'the new series by Mark Waid and Fiona Staples', {}, None),  # three on the page: who did what is not said
    (['Somebody Else'], ['Mark Waid', 'Fiona Staples'], 'written by Mark Waid and Fiona Staples', {}, None), ([], ['Mark Waid'], 'written by Mark Waid', {}, None)])
def test_a_second_writer(have, page, text, people, want): assert writers(have, page, text, people) == want


def test_no_answer_writes_nothing(monkeypatch):
    monkeypatch.setattr(G, 'artist', lambda *a: None); assert writers(['A Bee'], ['A Bee', 'Cee Dee'], 'written by A Bee and Cee Dee') is False


WAID, FLYNN = 'Mark Waid', 'Ian Flynn'


def test_what_stands_there_is_looked_at_again():
    e = lambda w=None, page=(WAID,), t='Archie', v=5: {'kind': 'ga', 'vals': v, 'w': {'title': 'archie', 'authors': 'mark waid', 'narrators': 'a bee, cee dee', **(w or {})}, 'hit': {'pages': [{'authors': list(page), 'title': t}], 'aud': []}}
    assert not G.old_values(e()) and G.old_values(e(page=(WAID, FLYNN))) and G.old_values(e({'narrators': 'a bee, andrew quilpa eric larsson'})) and G.old_values(e(t='Sealed With a Tryst')) and not G.old_values(e(page=(WAID, FLYNN), v=G.VALUES2545))


def hardcover(monkeypatch, records=None):
    """Hardcover's answer out of real records: those that hold both the author and one of the names asked for."""
    asked = []; monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True); monkeypatch.setattr(A, 'HC_STATE', {})
    def ask(q, v=None, wait=60):
        asked.append(v); assert 'contributions{ contribution author{ name } }' in q  # the role is asked for
        return {'books': [{'title': t, 'subtitle': None, 'contributions': [{'contribution': r, 'author': {'name': n}} for n, r in c]} for t, c in records or RECORDS if {n for n, _ in c} & set(v['l']) and {n for n, _ in c} & set(v['n'])]}
    monkeypatch.setattr(E, 'hc_ask760', ask); return asked


def comic(have, names_, title, series='', no='', st=None):
    st = st if st is not None else {}; st.setdefault('people', {G.name(n): [] for n in names_}); hit = {'pages': [{'authors': names_, 'text': ''}], 'aud': [], 'label': {'series': series, 'no': no, 'title': title}}
    return G.cowriters3401(A, st, hit, [have])


@pytest.mark.parametrize('have, names_, title, series, no, want', [
    ('Alex Segura', ['Alex Segura', 'Monica Gallagher', 'George Kambadais', 'Ellie Wright'], 'Hard Revolution', 'The Black Ghost', '1', None),  # 'Author' beside named artists, nobody at Wikidata: no proof
    ('Alex Segura', ['Alex Segura', 'Monica Gallagher'], 'The Black Ghost Season One', '', '', None),  # everybody is 'Author' there
    ('Alex Segura', ['Alex Segura', 'Monica Gallagher'], 'Hard Revolution', 'The Black Ghost', '2', None),  # another volume
    ('Mark Waid', ['Mark Waid', 'Ian Flynn', 'Audrey Mok'], 'Archie: Volume 6', 'Archie', '6', None),  # Hardcover does not name him there
    ('Frank Tieri', ['Frank Tieri', 'Joe Eisma', 'Jack Morelli'], 'Jughead: The Hunger vs. Vampironica', '', '', None), ('Greg Rucka', ['Greg Rucka', 'Darick Robertson'], 'Wolverine, Volume 1: The Brotherhood', '', '', None),
    ('Joe Hill', ['Joe Hill', 'Gabriel Rodríguez'], 'Locke & Key: Clockworks #2', '', '', None),  # a colourist is no witness
    ('Grant Morrison', ['Grant Morrison', 'Philip Tan'], 'Batman & Robin, Vol. 1: Batman Reborn', '', '', None),  # 'Author' on one record, 'Penciller' on the other
    ('Dan Watters', ['Dan Watters', 'Matt Fraction', 'Matteo Scalera'], 'Batman #14', '', '', ['Dan Watters', 'Matt Fraction'])])
def test_hardcovers_roles(monkeypatch, have, names_, title, series, no, want):
    asked = hardcover(monkeypatch); st = {}; assert comic(have, names_, title, series, no, st) == want == comic(have, names_, title, series, no, st) and len(asked) == 1  # one question, kept


def test_no_role_at_all(monkeypatch):
    """Never seen in the kept answers; Hardcover's form allows it. It says nothing, whoever stands beside it."""
    st = {'people': {'ceedee': ['American writer']}}; hardcover(monkeypatch, [('X', [('A Bee', None), ('Cee Dee', None), ('Eff Gee', 'Artist')])]); assert comic('A Bee', ['A Bee', 'Cee Dee'], 'X', st=st) is None


@pytest.mark.parametrize('title, have, more', [
    ('Daredevil, Vol. 4: The Autobiography of Matt Murdock', 'Mark Waid', ['Chris Samnee', 'Peter Krause']), ('Captain America by Mark Waid, Ron Garney and Andy Kubert Omnibus', 'Mark Waid', ['Ron Garney', 'Andy Kubert']),
    ("World's Finest: Teen Titans (2023) #4", 'Mark Waid', ['Mat Lopes']), ('Verotik Illustrated #1', 'Glenn Danzig', ['Bill Oakley'])])
def test_author_beside_a_named_artist_is_no_proof(monkeypatch, title, have, more):
    """Real records: the penciller, the colourist, the letterer stand there as 'Author' beside a named artist, and Wikidata does not know them or calls them artists."""
    assert any(t == title and {have, *more} <= {n for n, _ in c} for t, c in RECORDS); hardcover(monkeypatch); f = lambda d: comic(have, [have, *more], title, st={'people': {G.name(n): list(d) for n in more}})
    assert f([]) is None and f(['American comics artist']) is None and f(['American comics artist and writer']) is None


def test_author_counts_with_wikidatas_word(monkeypatch):
    hardcover(monkeypatch); f = lambda d, t='Hard Revolution', no='1': comic('Alex Segura', ['Alex Segura', 'Monica Gallagher'], t, 'The Black Ghost', no, {'people': {'monicagallagher': d}})
    assert f(['American novelist']) == ['Alex Segura', 'Monica Gallagher'] and f(['American politician']) is None and f(['American novelist', 'American politician']) is None and f(['American novelist', '']) and f(['']) is None and f(['American novelist'], '', '') is None


def test_when_hardcover_is_asked_again(monkeypatch):
    st, names_ = {}, ['Mark Waid', 'Ian Flynn']; f = lambda: comic('Mark Waid', names_, 'Archie: Volume 6', 'Archie', '6', st); asked = hardcover(monkeypatch); f(); f(); assert len(asked) == 1
    e = next(iter(st['roles'].values())); e['t'] -= 91 * 86400; f(); f(); assert len(asked) == 2  # no proof: after 90 days
    st2 = {'people': {'monicagallagher': ['American writer']}}; g = lambda: comic('Alex Segura', ['Alex Segura', 'Monica Gallagher'], 'The Black Ghost', st=st2); g(); next(iter(st2['roles'].values()))['t'] -= 900 * 86400; g(); assert len(asked) == 3  # a proof stays
    monkeypatch.setattr(E, 'hc_ask760', lambda *a, **k: asked.append(0)); st3 = {}; h = lambda: comic('Mark Waid', names_, 'Archie: Volume 6', 'Archie', '6', st3); h(); h(); assert len(asked) == 5 and not st3['roles']  # no answer: the next run asks
    monkeypatch.setattr(A, 'HARDCOVER_ENABLED', False); h(); assert len(asked) == 5


def test_the_author_rows_come_from_the_libraries_of_the_others(monkeypatch):
    """F3399: read from every book library but the task's own and manga; the listing only."""
    import abs_ratings as A, ebook_meta as E
    for n, v in (('LIBRARY_IDS', ['au']), ('EBOOK_LIBRARY_IDS', ['eb']), ('GRAPHIC_AUDIO_LIBRARY_IDS', ['ga']), ('MANGA_LIBRARY_IDS', ['ma'])): monkeypatch.setattr(A, n, v)
    seen = []; monkeypatch.setattr(E, 'items', lambda l: seen.append(l) or [{'media': {'metadata': {'authorName': f'Writer {l}', 'seriesName': ''}}}]); monkeypatch.setattr(E, 'lib_series_names732', lambda l: set())
    assert [a for a, _ in A.author_rows3399(A.LIBRARY_IDS)] == [['Writer eb'], ['Writer ga']] and seen == ['eb', 'ga']; seen.clear()
    assert [a for a, _ in A.author_rows3399(A.EBOOK_LIBRARY_IDS)] == [['Writer au'], ['Writer ga']]; monkeypatch.setattr(E, 'items', lambda l: 1 / 0); assert A.author_rows3399(A.LIBRARY_IDS) == []
