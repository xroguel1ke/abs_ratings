"""F1380 - F1392: the 28 of 300 fresh books that were wrong after their first run (raw-import bench 2026-12-24), as rules; beside each the books it must leave alone."""
import time

import abs_ratings as A
import ebook_meta as E
import first_run as FR
import pytest
from test_f1160_reader_cases import BC, G, company, shelf  # noqa: F401

E.A = A; FR.A = A


def t1(t, ser, folder, **k): return FR.title1320(t, ser, folder, **k)


@pytest.mark.parametrize('t, ser, folder, want', [
    ('Stiff: The Curious Lives of Human Cadavers', [], 'Stiff', ('Stiff', 'The Curious Lives of Human Cadavers')),
    ('Accessory to War- The Unspoken Alliance Between Astrophysics and the Military', [], 'Accessory to War', ('Accessory to War', 'The Unspoken Alliance Between Astrophysics and the Military')),
    ('Calde of the Long Sun--The Third Volume of the Book of the Long Song', [('The Book of the Long Sun', '3')], 'Caldé of the Long Sun', ('Caldé of the Long Sun', '')),
    ('Star Wars: Shadow of the Sith', [('Star Wars', '')], 'Shadow of the Sith', ('Shadow of the Sith', '')),
    ('Sea of Sorrow. LitRPG Wuxia Series: Book 5', [('Sea of Sorrow', '5')], 'Sea of Sorrow', None),  # the folder is called like the series: which volume it is stands behind
    ('Madness of the Fallen, Book 5', [('The Land', '5')], 'Madness of the Fallen, Book 5', None),  # F2871: only when Hardcover's book of the bare name is this very volume
])
def test_folder_title(t, ser, folder, want):
    r = t1(t, ser, folder); assert r == want if want else r is None or r[0].startswith('Sea of Sorrow')


@pytest.mark.parametrize('t, ser, folder', [
    ('State vs. Lassiter', [('Jake Lassiter', '10')], 'State vs. Lassiter'),
    ('Death: Genesis 4', [('Death: Genesis', '4')], 'Death: Genesis 4'),
    ('The Book of Lost Tales, Part I', [('The History of Middle-Earth', '1')], 'The Book of Lost Tales, Part I'),
    ('From a Certain Point of View: Return of the Jedi', [('Star Wars: From a Certain Point of View', '3')], 'From a Certain Point of View - Return of the Jedi'),
    ('Eragon - Das Erbe der Macht', [('Eragon', '4')], 'Das Erbe der Macht'),
    ('Mistborn: The Final Empire', [('Mistborn', '1')], 'Mistborn'),
    ('Khan: Empire of Silver', [('Conqueror', '4')], 'Empire of Silver'),
    ('That Time I Got Reincarnated as a Slime, Vol. 6', [('That Time I Got Reincarnated as a Slime', '6')], 'That Time I Got Reincarnated as a Slime, Vol. 6'),
])
def test_folder_title_stays(t, ser, folder): assert t1(t, ser, folder) is None


def test_several_volumes_in_folders_of_one_name():
    assert FR.folder1380('Genghis: Birth of an Empire', 'Genghis', [('Conqueror', '1')], ['Genghis', 'Genghis']) is None
    assert FR.folder1380('Konosuba: Vol. 13', 'Konosuba', [("Konosuba: God's Blessing", '13')]) is None


def test_finished_book_keeps_its_title():
    a = ('The Skrayling Tree: The Albino in America', [('Elric Saga', '')], 'The Skrayling Tree')
    assert FR.title1320(*a, folder1st=False) is None


def test_plain_label():
    assert FR.plain_label('Madness of the Fallen, Book 5', [('The Land', '5')]) == 'Madness of the Fallen'
    for t, s in (('Madness of the Fallen, Book 5', [('The Land', '4')]), ('The Grand Game, Book 1', [('The Grand Game', '1')]), ('The Book of Lost Tales, Part I', [('Middle-Earth', '1')])): assert FR.plain_label(t, s) is None


def test_series_and_number_in_front():
    p = [('The Prydain Chronicles', '2')]; m = [('12 Miles Below', '4')]
    assert FR.lead1381('The Prydain Chronicles Book Two - The Black Cauldron', p, '', '', 2) == 'The Black Cauldron'
    assert FR.lead1381('12 Miles Below IV: The Mite Forge', m, '', 'The Mite Forge') == 'The Mite Forge'
    assert FR.lead1381('The Prydain Chronicles Book Two - The Black Cauldron', p) is None  # nobody confirms it
    assert FR.lead1381('The Prydain Chronicles Book Three - The Black Cauldron', p, '', '', 2) is None  # another number
    assert FR.lead1381('Sword Art Online 15: Alicization Invading', [('Sword Art Online', '15')], 'Sword Art Online 15') is None
    assert FR.lead1381('Death: Genesis 4', [('Death: Genesis', '4')], '', '', 3) is None


def _sao(t, sub='', au=False, sep=' '): return [(str(i), f'Sword Art Online{sep}{i}', [('Sword Art Online', str(i))], 'x', au) for i in range(1, 8)] + [('n', t, [('Sword Art Online', '15')], sub, au)]


def test_one_form_per_series():
    f, same = FR.forms1382(_sao('Sword Art Online 15: Alicization Invading')); assert f == {'n': ('Sword Art Online 15', 'Alicization Invading')} and 'n' in same
    assert FR.forms1382(_sao('Sword Art Online 15: Alicization Invading', 'Mine'))[0] == {'n': ('Sword Art Online 15', '')}
    f, _ = FR.forms1382(_sao('Sword Art Online, Volume 15', sep=', Vol. ')); assert f == {'n': ('Sword Art Online, Vol. 15', '')}
    assert not FR.forms1382(_sao('Sword Art Online 15: Alicization Invading', au=True))[0]  # an audiobook keeps Audible's
    assert not FR.forms1382(_sao('Alicization Invading'))[0]  # a title of its own
    assert not FR.forms1382(_sao('Sword Art Online 14'))[0]  # another number
    assert not FR.forms1382(_sao('Sword Art Online 15: Alicization Invading')[-3:])[0]  # two others are no form


def test_form_only_for_new_books(monkeypatch):
    monkeypatch.setattr(A, 'NEW_BOOK_DAYS', 7, raising=False)
    assert FR.fresh1382(time.time() * 1000) and not FR.fresh1382((time.time() - 30 * 86400) * 1000) and not FR.fresh1382(None)


def test_author_typo():
    n = lambda k: lambda a: k.get(a, 0)
    assert FR.typo1383(['Tm Elliot'], 'Tom Elliot', n({'Tom Elliot': 9})) == ['Tom Elliot']
    assert FR.typo1383(['Stepen King', 'Peter Straub'], 'Stephen King', n({'Stephen King': 50})) == ['Stephen King', 'Peter Straub']
    for a, f, c in ((['Dan Smith'], 'Ian Smith', {'Ian Smith': 9}), (['J. Smith'], 'Jo Smith', {'Jo Smith': 9}), (['Tm Elliot'], 'Tom Elliot', {'Tom Elliot': 1}), (['Jon Smith'], 'John Smith', {'John Smith': 9, 'Jon Smith': 1}),
                    (['Tom Elliot'], 'Tom Elliot', {'Tom Elliot': 9}), (['Robin Hobb'], 'Megan Lindholm', {'Megan Lindholm': 9})): assert FR.typo1383(a, f, n(c)) is None


def _row(k, t, ser, no, d='Last Kingdom (formerly Saxon Tales)'): return FR.row(k, t, ['Bernard Cornwell'], 'english', ser, f'/ebooks/Bernard Cornwell/{d}/{no:02d} - {t}', True)


def test_series_under_its_old_name():
    lk = [_row(str(i), t, [('Last Kingdom', str(i))], i) for i, t in ((1, 'The Last Kingdom'), (3, 'Lords of the North'), (4, 'Sword Song'))]
    assert FR.series_plan(lk + [_row('n', 'The Pale Horseman', [('The Saxon Stories', '2')], 2)])['n'][0] == [('Last Kingdom', '2')]
    assert 'n' not in FR.series_plan(lk + [_row('n', 'The Pale Horseman', [('The Saxon Stories', '7')], 2)])  # its own number is another one
    assert 'n' not in FR.series_plan(lk[1:] + [_row('n', 'Sharpe', [('Iron Covenant', '1')], 1)])  # #1 may begin a line of its own


def test_unnumbered_umbrella_is_no_proof():
    r = [_row(str(i), t, [('The Cosmere', ''), ('Secret Projects', str(i))], i, 'Secret Projects') for i, t in ((1, 'Tress'), (3, 'Yumi'), (4, 'The Sunlit Man'))]
    assert 'n' not in FR.series_plan(r + [_row('n', "The Frugal Wizard's Handbook", [('Secret Projects', '2')], 2, 'Secret Projects')])


def test_series_name_of_the_library():
    B = [('a', 'Sapiens', ['Yuval Noah Harari'], [('Sapiens', '1')]), ('b', 'Homo Deus', ['Yuval Noah Harari'], [])]; hc = {'b': ('Homo Deus', 'Homo #2')}; la = {'b': 'english'}
    al = lambda s, l='english': E.alias1386([(*B[0], l)], {'a': s})
    assert E.missing_plan865(hc, B, al(['Homo', 1]), la) == {'b': ('Sapiens', '2')}
    assert not E.missing_plan865(hc, B, al(['Homo', 3]), la) and not E.missing_plan865(hc, B, al(['Homo', 1], 'german'), la) and not E.missing_plan865(hc, B)


def test_publishers_series():
    vsi = 'Very Short Introductions'; B = [(str(i), f'Book {i}', [f'A Writer{i}'], [(vsi, str(i))]) for i in range(1, 6)] + [('n', 'Biodiversity Conservation', ['David Macdonald'], [])]; hc = {'n': ('Biodiversity Conservation', vsi + ' #738')}
    assert E.missing_plan865(hc, B) == {'n': (vsi, '738')}
    assert not E.missing_plan865(hc, B[2:])  # three authors


def test_half_number():
    d = lambda seen, authors: E.number_doubt915('The Empyrean', '3.5', 'Threshing Day', '', None, 'Threshing Day', '', (), seen, None, authors)
    assert not d(3, 1) and d(2, 1) and d(3, 5)


def test_gap_behind_the_last_volume():
    b = [(str(i), f'T{i}', ['Glen Cook'], [('Glittering Stone', str(i))], 'english') for i in (1, 2, 3)]
    assert not E.gaps1161(b) and any('4' in str(v) for v in E.gaps1161(b, True).values())


def test_prefix_of_the_series():
    f = lambda t, h, o: E.clean_title879(t, [('Ciaphas Cain: Warhammer 40,000', '5')], ['Sandy Mitchell'], 'Ciaphas Cain - Duty Calls', h, lambda: '', 'english', o)
    assert f('Ciaphas Cain: Duty Calls', 'Duty Calls', 10) == 'Duty Calls'
    assert f('Ciaphas Cain: Duty Calls', 'Ciaphas Cain: Duty Calls', 10) != 'Duty Calls' and f('Ciaphas Cain: Duty Calls', 'Duty Calls', 1) != 'Duty Calls'


def test_search_words():
    assert A.search_match_score('Spice & Wolf Vol.06', 'Spice and Wolf, Vol. 6', '') == 1.0
    assert A.search_match_score('Spice & Wolf Vol.06', 'Spice and Wolf, Vol. 16', '') < 1.0
    assert not FR.same_words1391('Overlord', 'Overlord', A.normalize_title_text)


def test_german_title():
    assert FR.german1392('Der Schimmelreiter') and not FR.german1392('The Rider') and not FR.german1392('Dune') and not FR.german1392('Ein')


def test_book_club_and_collection():
    f = lambda t, h='': E.clean_title879(t, [], ['X Y'], '', h, lambda: '')
    assert f("Big Little Truths: Reese's Book Club") == 'Big Little Truths' and f("Small Things Like These (Oprah's Book Club)") == 'Small Things Like These' and f('The First Time I Saw Him (A Reese Witherspoon Book Club Pick)') == 'The First Time I Saw Him'
    assert f('Threshing Day (Wing and Claw Collection)', 'Threshing Day') == 'Threshing Day' and f('Threshing Day (Wing and Claw Collection)') is None
    for t in ("The Southern Book Club's Guide to Slaying Vampires", 'The Jane Austen Book Club', 'We Are Legion (We Are Bob)'): assert f(t, t) is None


def test_series_name_that_is_the_title():
    t = 'That Time I Got Reincarnated as a Slime, Vol. 9'
    assert t1(t, [('Reincarnated as a Slime', '9')], t) is None
    assert t1('A Fellowship of Tomes & Troth Adenashire, A Cozy Fantasy Book Series', [('Adenashire', '6')], 'A Fellowship of Tomes & Troth')[0] == 'A Fellowship of Tomes & Troth'


def test_author_field_of_a_shop():
    f = FR.people1396
    assert f(['Andrew Rowe, Mallory Reaves'], 'Andrew Rowe') == ['Andrew Rowe', 'Mallory Reaves']
    assert f(['Rovelli, Carlo, Carnell, Simon, Segre, Erica'], 'Carlo Rovelli') == ['Carlo Rovelli', 'Simon Carnell', 'Erica Segre']
    assert f(['Blood Pact # Dan Abnett'], 'Dan Abnett') == ['Dan Abnett'] and f(['Herman Pontzer PhD'], 'Herman Pontzer') == ['Herman Pontzer']
    for a, x in ((['Anderson, Brian D.'], 'Brian D. Anderson'), (['Dan Abnett'], 'Dan Abnett'), (['Mallory Reaves, Jo Lee'], 'Andrew Rowe'), (['Robert Downey, Jr.'], 'Robert Downey')): assert f(a, x) is None


def test_number_word_and_premium():
    g = lambda t: [(str(i), f'Cinnamon Bun: Volume {i}', [('Cinnamon Bun', str(i))], '', False) for i in (1, 3, 4, 5)] + [('n', t, [('Cinnamon Bun', '2')], '', False)]
    for t in ('Cinnamon Bun (Volume Two)', 'Cinnamon Bun Volume II', 'Cinnamon Bun: Volume 2 (Premium)'): assert FR.forms1382(g(t))[0] == {'n': ('Cinnamon Bun: Volume 2', '')}, t
    assert not FR.forms1382(g('Cinnamon Bun (Volume Three)'))[0]


def test_wider_number_of_another_book():
    s = lambda k, t, h, q, raw=False: FR.row(k, t, ['Terry Brooks'], 'english', [('Shannara (Chronological Order)', str(q)), *([('Heritage of Shannara', str(h))] if h else [])], f'/ebooks/Terry Brooks/{"Heritage of Shannara" if h else "Shannara"}/{h or q:02d} - {t}', True, raw=raw)
    r = [s('a', 'Scions', 1, 14), s('b', 'Druid', 2, 15), s('c', 'Elf Queen', 3, 16), s('e', 'Elfstones', 0, 8)]
    assert ('Shannara (Chronological Order)', '17') in FR.series_plan(r + [s('n', 'Talismans', 4, 8)])['n'][0]
    assert 'n' not in FR.series_plan(r[:3] + [s('n', 'Talismans', 4, 8)])  # a number nobody else holds


def test_quick_run_asks_for_the_new_book_only(shelf):
    mk, out, ans, asked = shelf; au, eb = company(mk, [('4', 'Soldiers Live', [(BC, '9')], {})]); hid = A.HC_CACHE['e_e4']['id']
    for k in ('a_a4', 'e_e4'): ans[A.HC_CACHE[k]['id']] = ('Soldiers Live', [(BC, 9), (G, 4)])
    assert E.sub_series1161(eb, au, False, {}) == set() and out == []  # a full run fills gaps only: #4 is behind the last volume
    asked.clear(); assert E.sub_series1161(eb, au, False, {}, only=set()) == set() and asked == []
    assert E.sub_series1161(eb, au, False, {}, only={'e_e4'}) == {'a_a4', 'e_e4'} and asked[0] == [hid] and len(asked) == 2 and out[-1][1] == [(BC, '9'), (G, '4')]  # F1902: the second question is for the volumes here


def test_file_called_like_its_series():
    assert t1('Artemis Fowl', [('Artemis Fowl', '2')], 'The Arctic Incident') == ('The Arctic Incident', '')
    for s, f in ((('Artemis Fowl', '1'), 'The Arctic Incident'), (('Artemis Fowl', '2'), 'Artemis Fowl, Vol. 2'), (('Artemis Fowl', ''), 'The Arctic Incident')): assert t1('Artemis Fowl', [s], f) is None


R = 'The Romanovs: The Final Chapter'


def test_non_fiction_title_with_the_series_name():
    w = FR.whole1398; s = ['The Romanovs']
    assert w(R, 'The Final Chapter', s, R) and w(R, 'The Romanovs', s, '', 'the-romanovs-the-final-chapter') and w(R, 'The Final Chapter', s)
    assert not w(R, 'The Final Chapter', s, 'The Final Chapter') and not w(R, 'The Final Chapter', s, '', '', 1) and not w(R, 'The Romanovs', s) and not w(R, 'Peter the Great', s, R) and not w(R, 'The Final Chapter', [], R)
    assert not w('Cosmos: Possible Worlds', 'Possible Worlds', ['Cosmos'], 'Cosmos: Possible Worlds', '', 0, ['Cosmos'])
    assert not w('Sapiens: A Brief History of Humankind', 'Sapiens', ['Sapiens'], '', 'sapiens-a-brief-history-of-humankind', later=False)


@pytest.mark.parametrize('nonfic, src, stays', [(True, 'audible_meta', True), (True, 'own_title852', True), (True, 'main_fields924', True), (True, 'manual', False), (False, 'audible_meta', False)])
def test_no_step_cuts_it(monkeypatch, nonfic, src, stays):
    k = 'NF_1'; monkeypatch.setattr(A, 'library_nonfiction1103', lambda l: nonfic); monkeypatch.setitem(A.HC_CACHE, k, {'t': R}); monkeypatch.setattr(A, 'DRY_RUN', True); wrote = []
    monkeypatch.setattr(A, 'journal', lambda *a, **kw: wrote.append(a), raising=False); monkeypatch.setattr(A, 'journal_change', lambda *a, **kw: wrote.append(a), raising=False)
    w = {}; A.abs_update('1', k, R, {'title': 'The Final Chapter'}, {'title': R, 'series': [{'name': 'The Romanovs', 'sequence': '4'}]}, src, written=w)
    assert bool(w.get('title') or wrote) is not stays


def test_the_author_reads_along():
    f = lambda n, a, w, d=1000, r=1000: FR.author_reads1400(n, a, w, d, r, A.name_key); p, k, z = 'Brittany Pressley', 'Kelly Weinersmith', 'Zach Weinersmith'
    assert f([p], [p, k, z], [k, z]) and f(['Lalla Ward'], ['Richard Dawkins', 'Lalla Ward'], ['Richard Dawkins'], 1009)
    assert not f([p], [p, 'Jo Reader'], [k]) and not f(['Someone Else'], [p, k], [k]) and not f([p], [p, k], [k], 1020) and not f([p], [p], [k]) and not f([], [k], [k]) and not f([p], [p, k], [k], 1000, None)


def test_full_cast_within_two_percent():
    d = lambda n: {'runtime_sec': 26700, 'title_raw': 'The First Time I Saw Him (A Reese Witherspoon Book Club Pick)', 'authors_raw': ['Laura Dave'], 'narrators_raw': n}
    f = lambda t, n: FR.same_book_1pct(t, 'The First Time I Saw Him', ['Laura Dave'], d(n), A)
    assert f(26183, ['Rebecca Lowman', 'Tessa Albertson', 'Colin Donnell']) and not f(26183, ['Rebecca Lowman', 'Tessa Albertson']) and not f(25900, ['Rebecca Lowman', 'Tessa Albertson', 'Colin Donnell'])


def test_number_only_in_the_folder():
    m = [('12 Miles Below', '4')]; t, f = '12 Miles Below IV: The Mite Forge', '12 Miles Below IV'; o = ['12 Miles Below', 'A House Reborn', 'Grand Design', 'The Icon of Stars']
    assert FR.lead1381(t, m, f, '', 3, o) == 'The Mite Forge' and FR.lead1381(t, m, f, '', 3) is None
    s = [("A Soldier's Life", '2')]; assert FR.lead1381("A Soldier's Life: Book 2: Sobral City", s, "A Soldier's Life, Book 2", '', 4, ["A Soldier's Life, Book 1", 'The Hounds', 'Adventures in Godok']) is None


def test_the_audiobooks_have_their_own_form():
    a = [(f'a{i}', f'Mynoghra, Volume {i}', [('Mynoghra', str(i))], '', True) for i in range(1, 6)]; e = [(f'e{i}', f'Mynoghra, Vol. {i}', [('Mynoghra', str(i))], '', False) for i in range(1, 6)]
    assert FR.forms1382(a + e + [('n', 'Mynoghra, Volume 6', [('Mynoghra', '6')], '', False)])[0] == {'n': ('Mynoghra, Vol. 6', '')}


def test_umbrella_after_the_banner_went(monkeypatch):
    it = lambda i, t: {'id': i, 'path': f'/data/ebooks/A B/{t}', 'media': {'metadata': {'title': t, 'authorName': 'A B', 'seriesName': '', 'genres': [], 'description': 'A story.', 'publishedYear': '2022'}}}; got = []
    monkeypatch.setitem(A.HC_CACHE, 'EB_1', {'t': 'Star Wars: Shadow of the Sith'}); monkeypatch.setitem(A.HC_CACHE, 'EB_2', {'t': 'Star Wars: Another Book'})
    monkeypatch.setattr(E, 'give_series883', lambda k, i, s, *a: got.append((k, s)) or True)
    E.umbrella_pass884([('EB', it('1', 'Shadow of the Sith')), ('EB', it('2', 'A Novel of Its Own'))], [], False, {}); assert got == [('EB_1', [('Star Wars', None)])]


def test_hardcovers_subtitle_without_a_language():
    b = lambda t: {'title': t, 'contributions': [{'author': {'name': 'Yuval Noah Harari'}}]}
    def f(t, h, l):
        old = A.HC_CTX.get('lang'); A.HC_CTX['lang'] = l
        try: return A.hc_acceptable([t], ['Yuval Noah Harari'], b(h), 0.85, pure=True)[0]
        finally: A.HC_CTX['lang'] = old
    h = 'Homo Deus: A Brief History of Tomorrow'
    assert f('Homo Deus', h, 'English') and f('Homo Deus', h, None) and not f('Homo Deus', h, 'German') and not f('Homo Deus', 'Homo Deus: Eine Geschichte von Morgen', None) and not f('Homo Deus', 'Homo Deus Zwei: The End', None)


def test_series_in_front_and_label_behind():
    assert t1('Dragon Heart: Land of Demons. LitRPG Wuxia Series: Book 7', [('Dragon Heart', '7')], 'Land of Demons') == ('Land of Demons', '')
    assert t1('Mistborn: The Final Empire: Book 1', [('Elantris', '1')], 'The Final Empire') == ('Mistborn: The Final Empire', '')  # the front is not its series


# ---------------------------------------------------------------- F1402
from test_f1370_check_findings import links, names, B, J, C, F  # noqa: E402,F401


def test_f1402_a_chance_order_goes_with_the_folder(links, caplog):  # noqa: F811
    caplog.set_level('DEBUG'); W = 'Why Does E=MC² and Why Should We Care?'
    links.add('A', 'q', 'The Quantum Universe', (C, F), series='', folder=C); links.add('A', 'h', 'Black Holes', (F, C), series='', folder=C); links.add('E', 'w', W, (F, C), series='', folder=C, age=0)
    assert links.run() == [('w', [C, F])] and links.sent == [('w', [C]), ('w', [C, F])] and names(links, 'h') == [F, C]  # an old book, firmly linked: as today
    links.books['w'][1]['media']['metadata']['authorName'] = f'{C}, {F}'; assert links.run() == [('h', [C, F])] and all(i == 'h' for i, _ in links.sent)  # once; the old one goes like the two others (F1375)
    links.add('E', 'x', 'Elsewhere', (F, C), series='', folder='Somebody Else', age=0); links.run(); assert links.sent == [] and "'Elsewhere'" in caplog.text and "the folder's author is none of them" in caplog.text


def test_f1402_what_decides_before_the_folder(links, caplog):  # noqa: F811
    caplog.set_level('INFO'); add = lambda i, t, au, **k: links.add('E', i, t, au, **{'folder': B, 'age': 0, 'series': '', **k})
    links.add('E', '1', 'One', (J, B)); links.add('E', '2', 'Two', (J, B)); add('s', 'Three', (J, B), series='Black Badge #3'); links.run(); assert not links.sent  # the firmly linked volumes have this order
    links.books.clear(); add('1', 'One', (J, B), series='Black Badge #1'); add('2', 'Two', (J, B), series='Black Badge #2'); links.run(); assert {i for i, _ in links.sent} == {'1', '2'} and names(links, '1') == [B, J]  # all of them new: all chance
    links.books.clear(); links.add('A', 'a', 'Twin', (J, B), series=''); add('t', 'Twin', (J, B)); links.run(); assert not links.sent and 'the audiobook has' in caplog.text
    links.books.clear(); add('h', 'Hand', (J, B)); A.MANUAL_FIELDS['E_h'] = {'authors': 1}; add('l', 'Locked', (J, B)); links.books['l'][1]['media']['tags'] = ['lock_authors']; links.run(); assert not links.sent
    links.books.clear(); add('u', 'Undone', (J, B)); A._UNDONE_VAL[('E_u', 'authors')] = {A.listing_value('authors', [B, J])}; links.run(); assert not links.sent and 'you undid' in caplog.text
    links.books.clear(); add('p', 'Title page', (J, B)); A.CO_AUTHORS889['E_p'] = {'a': [J]}
    try: links.run(); assert not links.sent
    finally: A.CO_AUTHORS889.pop('E_p')
    links.books.clear(); links.journal['E_w'] = {'source': 'x'}; add('w', 'Written', (J, B)); links.run(); assert not links.sent


# ---------------------------------------------------------------- F1403, F1404
def test_f1403_one_letter():
    f = FR.typo_name1403
    assert f('Phill Kelly', 'Phil Kelly') and f('Tm Elliot', 'Tim Elliot') is False and f('Ken Follettt', 'Ken Follett')
    assert not any(f(*p) for p in [('Brian Greene', 'Brian Keene'), ('Jennifer Kim', 'Jennifer Lim'), ('Tom Holland', 'Tom Hollander'), ('Dan Brown', 'Ian Brown'), ('J. Smith', 'J. Smyth'), ('Phil Kelly', 'Phil Kelly'), ('Phill Kelley', 'Phil Kelly')])


@pytest.fixture
def kelly(links, monkeypatch):  # noqa: F811
    monkeypatch.setattr(A, 'TYPO1403', {}); monkeypatch.setattr(E, '_AUTH1383', {}); monkeypatch.setattr(E, '_AUDIO_BY750', {}); monkeypatch.setattr(E, '_abs_cover763', lambda i: None)
    kept = {'i': {}, 'x': {}}; monkeypatch.setattr(E.CT, '_bind', lambda: None); monkeypatch.setattr(E.CT, 'store', lambda: kept)
    links.cover = lambda i, *t: (kept['i'].__setitem__(i, ['s', 'h' + i]), kept['x'].__setitem__('h' + i, {'x': [[x, 99, 1, 1, 1] for x in t]}))
    for l in 'AE': links.add(l, l.lower(), 'War of Secrets', ('Phill Kelly',), series='', folder='Phill Kelly')
    links.books['a'][1]['path'] = '/data/media/books/audiobooks/Phill Kelly/SMC/03 - War of Secrets {John Banks}'; links.books['e'][1]['path'] = '/data/media/books/ebooks/Phill Kelly/SMC/03 - War of Secrets'
    E._AUDIO_BY750[('__folder__', E.folder_key739(links.books['a'][1]['path']))] = links.books['a']
    def go(ht='War of Secrets', them=('Phil Kelly',), out=None):
        out = []; put = lambda it, k, up, src, why: out.append((k, [x['name'] for x in up['authors']])); l, it = links.books['e']
        E.typo_pass1403([(l, it, 'War of Secrets', ht, list(them), ['Phill Kelly'])], put, True); return out
    links.go = go; return links


def test_f1403_needs_a_witness(kelly):
    assert kelly.go() == [] and not A.TYPO1403                                                       # alike is no proof
    kelly.cover('e', 'WAROF', 'SECRETS', 'PHILL KELLY'); assert kelly.go() == []                    # the cover says ours
    kelly.cover('e', 'WAROF', 'SECRETS', 'PHIL KELLY'); assert kelly.go('Blades of Damocles') == []  # another title
    assert kelly.go() == [('E_e', ['Phil Kelly']), ('A_a', ['Phil Kelly'])] and A.TYPO1403['phillkelly']['b'] == 'Phil Kelly'
    assert A.match_author(['Phil Kelly'], 'Phill Kelly') and not A.match_author(['Phil Kelly'], 'Bill Kelly')


def test_f1403_other_books_as_witness(kelly):
    E._AUTH1383.update({'phil kelly': {'crisis of faith', 'blades of damocles'}}); assert len(kelly.go()) == 2
    A.TYPO1403.clear(); E._AUTH1383['phill kelly'] = {'war of secrets', 'a book of his own'}; assert kelly.go() == []


def test_f1403_hardcovers_book_is_taken(kelly):
    b = {'title': 'War of Secrets', 'contributions': [{'author': {'name': 'Phil Kelly'}}]}; old = A.HC_CTX.get('key'); f = lambda t='War of Secrets', a='Phill Kelly': A.hc_acceptable([t], [a], b, 0.85, pure=True)[0]
    try:
        A.HC_CTX['key'] = 'E_e'; assert not f(); kelly.cover('e', 'PHIL KELLY'); assert f() and not f(a='Bill Kelly') and not f('War of Secrets II')
    finally: A.HC_CTX['key'] = old


def test_f1404_not_published_after_the_recording(kelly, monkeypatch):
    p = kelly.books['e'][1]['path']; monkeypatch.setitem(E._PATH766, 'e', p); src = {'A_a': {'audible': {'st': 'found'}, 'aud': {'release': '2021-06-08'}}}; monkeypatch.setattr(A, 'SOURCE_STATE', src)
    assert E.recorded1404('E_e') == 2021 and E.recorded1404('A_a') is None and E.recorded1404('E_x') is None
    log = []; monkeypatch.setattr(A, 'DRY_RUN', True); monkeypatch.setattr(A, 'journal_change', lambda *x, **k: log.append(x[5]))
    up = lambda y, s='year_ol697': (log.clear(), A.abs_update('e', 'E_e', 'Ascension', {'publishedYear': y}, {'title': 'Ascension', 'publishedYear': '2021'}, s), list(log))[2]
    assert up('2024') == [] and up('2019') == ['2019'] and up('2024', 'manual') == ['2024']
    kelly.books['a'][1]['media']['metadata']['publishedYear'] = '2022'; assert E.recorded1404('E_e') == 2022  # Audible's date is wrong ('Der Augensammler')
    src['A_a']['audible']['st'] = 'missing'; assert E.recorded1404('E_e') is None  # not proven to be this book's product


# ---------------------------------------------------------------- review: F1405 - F1407
def _morris(names, new):
    d = '/x/non_fiction_books/Edmund Morris/Theodore Roosevelt/0{} - {}'; t = ('The Rise of Theodore Roosevelt', 'Theodore Rex', 'Colonel Roosevelt')
    return [FR.row(str(i), x, ['Edmund Morris'], 'English', [(n, str(i))], d.format(i, x), True, A, False, new) for i, (x, n) in enumerate(zip(t, names), 1)]


@pytest.mark.parametrize('new', [True, False])
def test_f1406_the_authors_name_in_front_of_the_series(new):
    p, m = 'Theodore Roosevelt', "Morris' Theodore Roosevelt"
    r = FR.series_plan(_morris((p, m, m), new)); assert '1' not in r and r['2'][0] == [(p, '2')] and r['3'][0] == [(p, '3')]  # volume 1 had been right and got the other name
    assert {k: v[0] for k, v in FR.series_plan(_morris((m, m, m), new)).items()} == {str(i): [(p, str(i))] for i in (1, 2, 3)}
    assert FR.series_plan(_morris((p, p, p), new)) == {}  # the second run writes nothing


def test_f1406_the_name_of_the_library_beside_the_folder():
    d = '/x/ebooks/Agatha Christie/A Hercule Poirot Mystery/0{} - {}'; R = lambda n, t, s, new: FR.row(str(n), t, ['Agatha Christie'], 'English', [(s, str(n))], d.format(n, t), True, A, False, new)
    rows = lambda new: [R(1, 'The Mysterious Affair at Styles', 'Hercule Poirot', new), R(2, 'The Murder on the Links', 'Hercule Poirot Mystery', True), R(3, 'Poirot Investigates', 'Hercule Poirot', new)]
    assert FR.series_plan(rows(False))['2'][0] == [('Hercule Poirot', '2')]  # the volumes that were here before have the library's name
    one = [FR.row(str(n), t, ['Bo Ott'], 'English', [(s, str(n))], f'/x/ebooks/Bo Ott/Red River/0{n} - {t}', True, A, False, True) for n, t, s in ((1, 'Dawn', 'Red River'), (2, 'Noon', 'Red River Valley'), (3, 'Dusk', 'Red River Valley'))]
    assert '1' not in FR.series_plan(one)  # two files imported with it prove no other name than the folder's
    assert not FR.series_plan([FR.row(str(n), t, ['Bo Ott'], 'English', [("Ott's Tales", str(n))], f'/x/ebooks/Bo Ott/Other/0{n} - {t}', True, A, False, True) for n, t in ((1, 'Dawn'), (2, 'Noon'), (3, 'Dusk'))])


def test_f1405_the_narrator_is_no_author():
    reads = {'Larry McKeever': [['Isaac Asimov'], ['Isaac Asimov'], ['James A. Michener']], 'Ann Druyan': [['Carl Sagan'], ['Ann Druyan'], ['Bo Ott']], 'Owen King': [['Stephen King']]}
    G_ = lambda au, f, w=(): FR.reader1405(au, f, lambda n: reads.get(n, ()), lambda n: w)
    assert G_(['Larry McKeever', 'Robert A. Heinlein'], 'Robert A. Heinlein') == ['Robert A. Heinlein']
    assert G_(['Larry McKeever', 'Robert A. Heinlein'], 'Robert A. Heinlein', {'another book'}) is None and G_(['Larry McKeever'], 'Larry McKeever') is None and G_(['Larry McKeever', 'X Y'], 'Bo Ott') is None
    assert G_(['Carl Sagan', 'Ann Druyan'], 'Carl Sagan') is None and G_(['Stephen King', 'Owen King'], 'Stephen King') is None


def test_review_titles():
    A_ = ('Rebuild the World: Michigan', ''); t = 'Rebuild the World: Michigan: Post-Apocalyptic City-Building GameLit Book 3'; s = [('Rebuild the World', '3')]
    assert t1(t, s, 'Rebuild the World Michigan Post-Apocalyptic City-Building GameLit Book 3', parent='Rebuild the World') == A_ and t1(t, s, 'Rebuild the World Michigan') == A_ and t1(A_[0], s, 'Rebuild the World Michigan') is None
    assert t1(t, [('Rebuild the World', '4')], 'x y') is None and t1('Kingdom: A LitRPG Book 3', [('Kingdom', '3')], 'Kingdom') is None  # another number; nothing but the series would be left
    assert t1('Stranger in a Strange Land, 1 of 2', [], 'Stranger in a Strange Land') == ('Stranger in a Strange Land', '') and t1('Zwei, 1 of 2', [], 'Drei') is None
    assert t1('Apotheosis, Remastered Edition', [], 'Apotheosis') == ('Apotheosis', '') and t1('Apotheosis, Remastered Edition', [], 'Apotheosis, Remastered Edition') is None
    assert t1('Dragon’s Time: Dragonriders of Pern', [('Pern', '22')], "Dragon's Time - Dragonriders of Pern, Book 22", parent='Pern') == ('Dragon’s Time', '')
    k = 'Mushoku Tensei: Jobless Reincarnation'; assert t1(k + ', Vol. 25', [(k, '25')], 'Mushoku Tensei - Jobless Reincarnation, Vol. 25') is None
    assert t1('Immune: A Journey into the Mysterious System (9780593241332)', [], 'Immune') == ('Immune', 'A Journey into the Mysterious System') and t1('Schachnovelle: Kommentierte Ausgabe (German Edition)', [], 'Schachnovelle') == ('Schachnovelle', '')


def test_f1407_a_later_volume_with_the_shared_title(monkeypatch):
    monkeypatch.setattr(A, 'hc_facts', lambda k: {'t': 'Genghis: Bones of the Hills'} if k == '3' else {})
    r = lambda k, t, s: (k, 'L', t, s, [('Conqueror', k)]); two = [r('1', 'Genghis: Birth of an Empire', ''), r('2', 'Genghis: Lords of the Bow', None)]
    assert E.same_title_plan867([*two, r('3', 'Genghis', 'Bones of the Hills')]) == {'3': ('Genghis: Bones of the Hills', 'Genghis', 'Bones of the Hills')}
    assert E.same_title_plan867([two[0], r('3', 'Genghis', 'Bones of the Hills')]) == {} and E.same_title_plan867([*two, r('3', 'Genghis', 'A Novel')]) == {} and E.same_title_plan867([*two, r('4', 'Genghis', 'Bones of the Hills')]) == {}


@pytest.mark.parametrize('was, want', [('2020', None), ('2018', '2018')])
def test_f1404_not_later_than_is_no_year(kelly, monkeypatch, was, want):
    """The recording only says 'not later than': "Ringwall's Doom" (the file: 2020, recording and audiobook 2018) stays, 'Ascension' (the file itself had the audiobook's year before Open Library's) goes back."""
    monkeypatch.setitem(E._PATH766, 'e', kelly.books['e'][1]['path']); monkeypatch.setattr(A, 'SOURCE_STATE', {'A_a': {'audible': {'st': 'found'}, 'aud': {'release': '2018-06-08'}}}); assert E.recorded1404('E_e') == 2018
    kelly.books['a'][1]['media']['metadata']['publishedYear'] = '2018'; kelly.books['e'][1]['media']['metadata']['publishedYear'] = '2020' if was == '2020' else '2024'
    monkeypatch.setattr(E, 'year_writes847', lambda k: [{'old': was, 'new': '2024', 'source': 'year_ol697'}] if k == 'E_e' and was != '2020' else []); monkeypatch.setattr(A, 'YEAR_PAIR877', {}); log = []
    monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, old, src, **kw: log.append((k, up.get('publishedYear'))) or True); E.year_pair_pass877([kelly.books['a'], kelly.books['e']], False, {})
    assert log == ([('E_e', want)] if want else [])
