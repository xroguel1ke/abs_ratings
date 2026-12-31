"""F3567 - F3570: the e-book's own cover as the second witness for series, authors and names; the title of the file; the one story and the collection of its name."""
import os
import abs_ratings as A, ebook_meta as E, cover_proofs as C, final_check as F
import pytest

L = lambda *t: [(x, h, 100 * i + 60) for i, (x, h) in enumerate(t)]


@pytest.fixture(autouse=True)
def bound(monkeypatch): monkeypatch.setattr(E, 'A', A)


def test_f3569_second_author_on_the_cover():
    king = L(('STEPHEN KING', 60), ('and', 20), ('STEWART', 58), ("O'NAN", 58), ('A FACE IN THE CROWD', 90))
    assert C.second(king, ['Stephen King'], "Stewart O'Nan", E)
    assert not C.second(king, ['Stephen King'], 'Richard Chizmar', E)
    assert not C.second(L(('BRANDON SANDERSON', 60), ('Illustrated by Hayley Lazo', 40)), ['Brandon Sanderson'], 'Hayley Lazo', E)      # a role
    assert not C.second(L(('BRANDON SANDERSON', 60), ('Hayley Lazo', 14)), ['Brandon Sanderson'], 'Hayley Lazo', E)                      # small print
    assert not C.second(L(('ALYSSA WONG', 60)), ['Daniel José Older'], 'Alyssa Wong', E)                                                 # our own author is not there: another edition
    assert not C.second(L(('HERMAN PONTZER PHD', 60)), ['Herman Pontzer'], 'Herman Pontzer PhD', E) and not C.second(L(('J.R.R. TOLKIEN', 60), ('CHRISTOPHER TOLKIEN', 60)), ['J.R.R. Tolkien'], 'Christopher Tolkien', E)
    assert not C.second(L(('STEPHEN KING', 60), ('WRITING AS', 30), ('RICHARD BACHMAN', 60)), ['Stephen King'], 'Richard Bachman', E)
    assert not C.second(L(('RICHARD', 46), ('BACHMAN', 67), ('BLAZE', 175), ('FOREWORDBY', 27), ('STEPHEN', 47), ('KING', 129)), ['Stephen King'], 'Richard Bachman', E)
    assert not C.second(L(('TOM', 158), ('CLANCY', 148), ('A JACK RYAN NOVEL', 39), ('BY M.P. WOODWARD', 36)), ['M.P. Woodward'], 'Tom Clancy', E)   # made the series up
    assert not C.second(L(('BRANDON SANDERSON', 40), ('RIK HOSKIN DYNAMITE FRITZ CASAS', 32)), ['Brandon Sanderson'], 'Rik Hoskin', E)
    assert C.second(L(('DANIEL JOSE OLDER · ALYSSA WONG', 36)), ['Daniel José Older'], 'Alyssa Wong', E)
    assert not C.second([], ['Stephen King'], "Stewart O'Nan", E)


def test_f3567_franchise_on_the_cover():
    assert C.franchise(L(('STAR WARS', 60), ('LAST SHOT', 50)), ['Star Wars'], E) == 'Star Wars'
    assert C.franchise([('LEGENDS', 20, 40), ('STAR WARS', 60, 120)], ['Star Wars'], E) == 'Star Wars Legends'
    assert C.franchise([('LEGENDS', 20, 40), ('WTAR', 60, 120)], ['Star Wars'], E) == 'Star Wars Legends'
    assert C.franchise([('LEGENDS', 80, 300), ('ROBIN HOBB', 60, 700)], ['Star Wars'], E) is None                                        # a title 'Legends'
    assert C.franchise(L(('How Star Wars Conquered the Universe', 60)), ['Star Wars'], E) is None                                        # a book about it
    rows = {'cosmere': 'The Cosmere', 'dune': 'Dune'}
    assert C.world(L(('A COSMERE NOVEL', 20)), rows, E) == 'The Cosmere' and C.world(L(('A NOVEL', 20)), rows, E) is None


def test_f3569_name_form():
    p = lambda ours, folder, hc, *t: C.person(ours, folder, hc, L(*t), E)
    assert p(['Paul Sutter'], 'Paul M. Sutter', [], ('PAUL M. SUTTER, PHD', 40)) == ['Paul M. Sutter']
    assert p(['Peter Flannery'], 'Peter A. Flannery', [], ('PETER A.FLANNERY', 40)) == ['Peter A. Flannery']
    assert p(['Emile Kate Johnston'], 'E.K. Johnston', [], ('E. K. JOHNSTON', 40)) == ['E.K. Johnston']
    assert p(['Ikuto Yameshita'], 'Ikuto Yamashita', [], ('by Ikuto Yamashita', 40)) == ['Ikuto Yamashita']
    assert p(['Nevil Shute Norway', 'Eric Lomax'], 'Nevil Shute', ['Nevil Shute'], ('NEVIL SHUTE', 40)) == ['Nevil Shute']
    assert p(['Ian Cameron Esslemont'], 'Ian C. Esslemont', ['Ian C. Esslemont'], ('ESSLEMONT', 40)) == ['Ian C. Esslemont']
    assert p(['Ian Cameron Esslemont'], 'Ian C. Esslemont', [], ('ESSLEMONT', 40)) is None                                               # the folder alone
    assert p(['Paul M. Sutter'], 'Paul Sutter', [], ('PAUL M. SUTTER', 40)) is None                                                      # the cover has ours
    assert p(['Robert R. McCammon'], 'Robert McCammon', ['Robert McCammon'], ('ROBERT MCCAMMON', 40)) is None                              # an initial more is no slip
    assert p(['John Smith'], 'Jane Smith', ['Jane Smith'], ('JANE SMITH', 40)) is None                                                   # somebody else
    assert p(['Robin Hobb'], 'Megan Lindholm', ['Megan Lindholm'], ('MEGAN LINDHOLM', 40)) is None
    assert p(['Paul Sutter'], 'Paul M. Sutter', ['Paul M. Sutter']) is None                                                              # no cover kept


def test_f3570_title_of_the_file():
    t = lambda x, ser=(), folder='', hc='', rows=(), sub='', alone=True: C.title(x, list(ser), folder, hc, A, E, lambda n: alone, rows, sub)
    assert t('The Beginning After the End: Amongst the Fallen, Book 8.5', [('The Beginning After the End', '8.5')]) == 'Amongst the Fallen'
    assert t('The Book of Dust: La Belle Sauvage (Book of Dust, Volume 1)', [('The Book of Dust', '1')]) == 'La Belle Sauvage'
    assert t('A Thousand Li: the Fourth Fall', [('A Thousand Li', '4')]) == 'The Fourth Fall'
    assert t('Eternity Code 0786856289', [('Artemis Fowl', '3')], 'The Eternity Code', 'The Eternity Code') == 'The Eternity Code'
    assert t('The Serpents Tale', (), "The Serpent's Tale", "The Serpent's Tale") == "The Serpent's Tale"
    assert t('Das Labyrinth der Traumenden Bucher', (), 'Das Labyrinth der Träumenden Bücher', 'Das Labyrinth der Träumenden Bücher') == 'Das Labyrinth der Träumenden Bücher'
    assert t('Agent 1234567890') is None                                                                                                 # no ISBN: the check digit
    assert t('The Serpents Tale', (), "The Serpent's Tale", '') is None and t("The Serpent's Tale", (), 'The Serpents Tale', 'The Serpents Tale') is None
    assert t('A Thousand Li: the Fourth Fall', [('A Thousand Li', '4')], alone=False) is None and t('Sword Art Online: Unital Ring V, Vol. 26', [('Sword Art Online', '26')], alone=False) is None
    assert t('Shōgun, Part Two', (), 'Shōgun: Part Two', 'Shōgun: Part Two') is None and t('Serafin. Das Kalte Feuer', (), 'Serafin: Das kalte Feuer', 'Serafin: Das kalte Feuer') is None and t("Morgoth's Ring", (), 'Morgoth’s Ring', 'Morgoth’s Ring') is None
    sq = L(('BATTLEFRONTII', 50), ('INFERNO SQUAD', 40)); assert t('Battlefront II', (), 'Battlefront II - Inferno Squad', 'Inferno Squad', sq) == 'Battlefront II: Inferno Squad' and t('Battlefront II', (), 'Battlefront II - Inferno Squad', 'Inferno Squad') is None
    assert t('Three Men in a Boat', (), 'Three Men in a Boat (To Say Nothing of the Dog)', '', L(('(to say nothingof the dog)', 30))) == 'Three Men in a Boat (To Say Nothing of the Dog)'
    assert t('Dune: House Atreides, Book 2', [('Prelude to Dune', '1')]) is None


def story(**kw):
    kw = {'key': 'e_1', 't': 'I Am Legend', 'sub': '', 'raw': {'title': 'I Am Legend'}, 'folder': {'t': 'I Am Legend'}, 'ebook': True, **kw}; return F.Book(**kw)


def test_f3568_one_story_is_no_collection():
    why = lambda: '6284 words are no collection'
    assert F.title_others(story(sub='And Other Stories', lone=why)) == ('subtitle', '', why())
    assert F.title_others(story(sub='And Other Stories'))[1] == ('I Am Legend and Other Stories', '')                                    # nothing known: as before
    assert F.lone_title(story(t='I Am Legend and Other Stories', lone=why))[:2] == ('title', 'I Am Legend')
    assert F.lone_title(story(t='I Am Legend and Other Stories')) is None
    assert F.lone_title(story(t='I Am Legend and Other Stories', lone=why, raw={'title': 'I Am Legend and Other Stories'}, folder={'t': 'x'})) is None


def test_the_module_ships():
    assert ' cover_proofs.py ' in open(os.path.join(os.path.dirname(A.__file__), 'Dockerfile')).read()


def book(i, t, ser, path='x'): return 'EB', {'id': i, 'path': path, 'media': {'tags': [], 'metadata': {'title': t, 'authorName': 'Ann Author', 'seriesName': ser, 'language': 'English', 'subtitle': ''}}}


@pytest.fixture
def shelf(monkeypatch):
    """run(books, covers {id: rows}, twins) -> {id: what is written}"""
    monkeypatch.setattr(A, 'EBOOK_LIBRARY_IDS', ['EB']); monkeypatch.setattr(A, 'LIBRARY_IDS', ['AU']); monkeypatch.setattr(A, 'HC_CACHE', {}); monkeypatch.setattr(A, 'OVERRIDES', {}); monkeypatch.setattr(A, 'MANUAL_FIELDS', {}); monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(A, 'library_nonfiction1103', lambda l: False); monkeypatch.setattr(A, 'series_free1323', lambda *a: True); monkeypatch.setattr(E, 'removed889', lambda *a: False); monkeypatch.setattr(A, '_UNDONE_VAL', {})
    monkeypatch.setattr(E, 'lib_series_names732', lambda l: {'star wars', 'star wars legends', 'star wars legends: x-wing', 'canon', 'the cosmere', 'secret projects', 'long sun', 'solar cycle'})
    def run(books, covers=None, twins=(), faulty=()):
        got = {}; by = {i['id']: i for _, i in books}; monkeypatch.setattr(C, 'kept', lambda a, e, i: (covers or {}).get(i, []))
        monkeypatch.setattr(E, 'full', lambda i: {'media': {'metadata': {**by[i]['media']['metadata'], 'authors': [{'name': 'Ann Author'}], 'series': [{'name': n, 'sequence': q} for n, q in A.split_series_name(by[i]['media']['metadata']['seriesName'], E.lib_series_names732('EB'))]}}})
        monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, old, src: got.__setitem__(i, [(x['name'], x['sequence']) for x in up['series']] if 'series' in up else up) or True)
        C.run(A, E, books, lambda l, it: it['id'] in twins, False, {}, faulty=faulty); return got
    return run


SW = [('STAR WARS', 60, 200)]
def test_f3567_the_umbrella(shelf):
    assert shelf([book('1', 'Last Shot', 'Canon #6.3')], {'1': SW}) == {'1': [('Star Wars', None)]}
    assert shelf([book('1', 'Last Shot', 'Canon #6.3')]) == {}                                                                          # 'Canon' goes only where the franchise is known
    assert shelf([book('1', 'Mercy Kill', 'Star Wars Legends: X-Wing #10')]) == {'1': [('Star Wars Legends: X-Wing', '10'), ('Star Wars Legends', None)]}
    assert shelf([book('1', 'Mercy Kill', 'Star Wars Legends: X-Wing #10, Star Wars Legends')], {'1': SW}) == {}                         # there already
    assert shelf([book('1', 'Last Shot', '')], {'1': SW}, twins='1') == {} and shelf([book('1', 'Last Shot', '')], {'1': SW}, faulty={'EB_1'}) == {}


def test_f3567_locks(shelf):
    b = book('1', 'Last Shot', ''); b[1]['media']['tags'] = ['lock_series']; assert shelf([b], {'1': SW}) == {}


def test_f3567_the_row_all_other_volumes_have(shelf):
    row = [book(str(i), f'Volume {i}', f'Solar Cycle, Long Sun #{i}') for i in range(1, 4)]; new = book('4', 'Exodus', 'Long Sun #4'); assert shelf([*row, new]) == {'4': [('Long Sun', '4'), ('Solar Cycle', None)]}
    row[0][1]['media']['metadata']['seriesName'] = 'Long Sun #1'; assert shelf([*row, new]) == {}                                         # not all of them
    row = [book(str(i), f'Volume {i}', f'Secret Projects #{i}, The Cosmere') for i in range(1, 4)]; new = book('4', 'Frugal', 'Secret Projects #4'); on = {str(i): [('A COSMERE NOVEL', 20, 300)] for i in range(1, 4)}
    assert shelf([*row, new], {**on, '4': [('FRUGAL', 90, 100)]}) == {} and list(shelf([*row, new], {**on, '4': [('A COSMERE NOVEL', 20, 300)]})) == ['4']


# ---- review of 354a
ESSENTIAL = [('STARWARS', 60, 60), ('OUTBOUND FLIGHT', 50, 300), ('TIMOTHYZAHN', 50, 700), ('THE ESSENTIAL LEGENDS COLLECTION', 20, 900)]
def test_f3567_the_essential_legends_collection(shelf):
    assert shelf([book('1', 'Outbound Flight', '')], {'1': ESSENTIAL}) == {'1': [('Star Wars Legends', None)]}
    split = [*ESSENTIAL[:3], ('THE ESSENTIAL', 20, 880), ('LEGENDS', 20, 900), ('COLLECTION', 20, 920)]; assert shelf([book('1', 'Outbound Flight', '')], {'1': split}) == {'1': [('Star Wars Legends', None)]}
    assert shelf([book('1', 'Rogue Squadron', 'Star Wars: X-Wing #1')], {'1': ESSENTIAL}) == {}                                          # cover and row contradict each other
    assert shelf([book('1', 'Rogue Squadron', 'Star Wars Legends: X-Wing #1')], {'1': ESSENTIAL}) == {'1': [('Star Wars Legends: X-Wing', '1'), ('Star Wars Legends', None)]}


@pytest.mark.parametrize('role', ['llustraeted by', 'TLLUSTRATIONSBY:', 'ILLUMINATED BY', 'AFTEWORDBY', 'WITH ART BY', 'DRAWINGS BY', 'SELECTED BY', 'RETOLD BY', 'ILLUSTRATOR'])
def test_f3569_a_misread_role(role): assert not C.second(L(('ANN AUTHOR', 60), (role, 20), ('BOB PAINTER', 50)), ['Ann Author'], 'Bob Painter', E)


def test_f3569_who_is_no_second_author():
    s = lambda ours, x, *t: C.second(L(*t), [ours], x, E)
    assert not s('Ann Author', 'Bob Painter', ('ANN AUTHOR', 60), ('BOB PAINTER', 50), ('ILLUSTRATOR', 20))
    assert not s('Noret Flood', 'puddles4263', ('NORET FLOOD', 60), ('AKA PUDDLES4263', 40)) and not s('Noret Flood', 'puddles4263', ('NORET FLOOD', 60), ('AKAPUDDLES4263', 40))
    assert not s('Eric Van Lustbader', 'Robert Ludlum', ("ROBERT LUDLUM'S", 90), ('THE BOURNE LEGACY', 90), ('ERIC VAN LUSTBADER', 50)) and not s('Eric Van Lustbader', 'Robert Ludlum', ('ROBERT', 90), ('LUDLUM’S', 90), ('ERIC VAN LUSTBADER', 50))
    for by in ('and', 'by', 'WRITTEN BY', 'A NOVEL BY'): assert s('Ann Author', 'Bob Rigby', ('ANN AUTHOR', 60), (by, 20), ('BOB', 50), ('RIGBY', 50))


def test_f3569_nobody_is_lost():
    p = lambda ours, folder, *t: C.person(ours, folder, [folder], L(*t), E)
    assert p(['Tom Clancy,Mark Greaney'], 'Tom Clancy', ('TOM CLANCY', 60)) is None and p(['Tom Clancy; Mark Greaney'], 'Tom Clancy', ('TOM CLANCY', 60)) is None and p(['Stephen King & Peter Straub'], 'Stephen King', ('STEPHEN KING', 60)) is None
    assert p(['Stephen King (ed)', 'Bev Vincent (ed)'], 'Stephen King', ('STEPHEN KING', 60)) is None and p(['Stephen King (ed); Bev Vincent (ed)'], 'Stephen King', ('STEPHEN KING', 60)) is None


def test_f3570_no_colon_is_left(): assert C.title('Mageborn: The Line of Illeniel: (Book 2)', [('Mageborn', '2')], 'The Line of Illeniel', 'The Line of Illeniel', A, E, lambda n: True) == 'The Line of Illeniel'
