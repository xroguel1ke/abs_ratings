"""F2080 - F2090 (round 3 of the foreign books, 2026-12-26): what 202 foreign books got wrong in the first run, proved on 101 others and on the raw forms of the stock."""
import time, types
import pytest
import abs_ratings as A, ebook_meta as E, first_proofs as FP, first_run as FR
E.A = A
LIB = 'eb'


# ---- F2080 a co-author the first run refused stays out later
def hc(*x): return {'_cc_ok': True, 'contributions': [{'contribution': r, 'author': {'name': n}} for n, r in x]}


def test_coauthor_refused_in_the_first_run_stays_out(monkeypatch):
    monkeypatch.setattr(A, 'SOLO_AUTHORS', {}); monkeypatch.setattr(A, 'NARR_SPELL', {}); f = A.coauthor_late2080; new, old = A.SINCE2080 + 86400, A.SINCE2080 - 86400
    h = hc(('Greg Weisman', 'Author')); no = "not credited on this book's Hardcover entry"
    assert f('Samwise Didier', new, ['Ramon de Ocampo'], [], h) == no
    assert f('Ola Rosling', old, [], [], h) is None  # older books: F917
    assert f('Samwise Didier', 0, [], [], h) is None
    assert f('Samwise Didier', new, [], [{'name': 'Samwise Didier', 'asin': 'B0X'}], h) is None  # a page of his own at Audible
    assert f('Tracy Hickman', new, [], [], hc(('Margaret Weis', 'Author'), ('Tracy Hickman', 'Author'))) is None
    # nothing stored that could be lost: without an answer the name waits, a book Hardcover does not have is judged like in a first run
    assert f('Samwise Didier', new, [], [], None, (), 'blocked') and f('Samwise Didier', new, [], [], None, (), 'not_found') is None
    monkeypatch.setattr(A, 'SOLO_AUTHORS', {A.name_key('Samwise Didier'): 2}); assert f('Samwise Didier', new, [], [], h) is None


# ---- F2081 series from the folder and Hardcover
def row(title, author, folder, hc_, series=(), fresh=True, **kw):
    r = FR.row('eb_1', title, [author], 'English', list(series), f'/media/ebooks/{folder}', kw.get('fix', True), A, True, True); r.update(hc=hc_, fresh=fresh, omni=kw.get('omni', False), w=title.lower()); return r


def plan(*rows): return FP.more_series(list(rows), {}, lambda k: {}, None, lambda n: n == 'Star Wars')


def test_series_from_folder_and_hardcover():
    P = 'Tom Wood/Victor the Assassin/01 - The Hunter'
    assert plan(row('The Hunter', 'Tom Wood', P, ['victor the assassin', 1.0]))['eb_1'][0] == [('Victor the Assassin', '1')]
    assert plan(row('Patriot', 'Jeremy Robinson', 'Jeremy Robinson/Chess Team/7.5 - Patriot', ['Chess Team', 7.5]))['eb_1'][0] == [('Chess Team', '7.5')]


@pytest.mark.parametrize('kw', [dict(hc_=None), dict(hc_=['victor the assassin', 2.0]), dict(hc_=['Another', 1.0]), dict(hc_=['victor the assassin', None]), dict(hc_=['victor the assassin', 1.0], fresh=False),
                                dict(hc_=['victor the assassin', 1.0], fix=False), dict(hc_=['victor the assassin', 1.0], omni=True)])
def test_one_witness_alone_gives_none(kw):
    assert not plan(row('The Hunter', 'Tom Wood', 'Tom Wood/Victor the Assassin/01 - The Hunter', **kw))


def test_folder_of_another_author_or_without_a_number_gives_none():
    assert not plan(row('The Hunter', 'Tom Wood', 'Richard Stark/Victor the Assassin/01 - The Hunter', ['victor the assassin', 1.0]))
    assert not plan(row('The Hunter', 'Tom Wood', 'Tom Wood/Victor the Assassin/The Hunter', ['victor the assassin', 1.0]))
    assert not plan(row('Outbound', 'Tom Wood', 'Tom Wood/Star Wars/01 - Outbound', ['star wars', 1.0]))


# ---- F2082 a series called like its first volume
IT = {'id': 'x1', 'libraryId': LIB, 'path': '/media/ebooks/J.N. Chaney/Orion Colony/01 - Orion Colony'}
SER = [('Orion Colony', '1')]


def real(monkeypatch, entry, stage=None, off=False, it=IT, series=SER, on=True):
    monkeypatch.setattr(A, 'HC_CACHE', {f'{LIB}_x1': entry} if entry else {}); monkeypatch.setattr(A, 'HARDCOVER_ENABLED', on); monkeypatch.setattr(A, 'HC_STATE', {'disabled': 'blocked'} if off else {}); E._STAGE2082.clear(); E._STAGE2082.update({'x1': stage} if stage else {})
    return E.real_series2082(LIB, it, series)


def test_real_series_named_like_its_first_volume(monkeypatch):
    k = E.series_key732('Orion Colony')
    assert real(monkeypatch, {'id': 5, 'sp': ['orion colony', 1.0]}) == k
    assert real(monkeypatch, {'id': 5, 'sp': ['orion colony', 1.0]}, 'asked') == k
    assert real(monkeypatch, {'id': 5}) == '' and real(monkeypatch, {'id': 5, 'sp': ['another', 1.0]}) == ''  # a single novel
    assert real(monkeypatch, None, 'first') == k and E._STAGE2082 == {'x1': 'wait'}
    assert real(monkeypatch, None, 'asked') == '' and real(monkeypatch, None, 'asked', off=True) == k  # nothing found / no answer
    assert real(monkeypatch, None) == k and real(monkeypatch, None, on=False) == ''  # the entry is lost: nothing is taken away
    assert real(monkeypatch, None, it={**IT, 'path': '/media/ebooks/J.N. Chaney/Orion Colony'}) == ''
    assert real(monkeypatch, None, series=[('Chaney Books', '1')]) == ''


def test_single_novel_rule_asks_for_the_proof():
    f = lambda real: E.series_fix732('Orion Colony', ['J.N. Chaney'], SER, {}, {E.series_key732('Orion Colony'): 1}, None, (), False, 'english', 'Orion Colony', '1', real)[0]
    assert f('') == [] and f(E.series_key732('Orion Colony')) is None


# ---- F2083 titles in pieces
def title(t, folder, series=()):
    it = {'path': f'/media/ebooks/{folder}', 'id': 'i', 'libraryId': LIB}; up, _ = E.polish736(t, '', list(series), it, E.folder_ref733(it)); return up.get('title', t)


@pytest.mark.parametrize('t, folder, new', [
    ('Keeper of the Lost Cities | Book 8 | Legacy', 'Shannon Messenger/Keeper of the Lost Cities/08 - Legacy', 'Legacy'),
    ('Magic Thief | Book 2 | The Magic Thief', 'Sarah Prineas/Magic Thief/02 - The Magic Thief', 'The Magic Thief'),
    ('Das Erwachen | LEGO DREAMZzz 1-2', 'N.N./Das Erwachen', 'Das Erwachen'),
    ('Mountain Man | Book 6 | Mindless', 'Keith C. Blackmore/Mountain Man/06 - Mindless', 'Mindless'),
    ('Black | White', 'A. Author/Grey', 'Black | White'),
    ('Antvance into the Unknown | Chrysalis #6', 'RinoZ/Chrysalis/06 - Chrysalis 6', 'Antvance into the Unknown'), ('Chrysalis | Book 6 | Antvance into the Unknown', 'RinoZ/Chrysalis/06 - Chrysalis 6', 'Antvance into the Unknown'),
    ('He Who Fights with Monsters 4 | He Who Fights with Monsters #4', 'Shirtaloon/He Who Fights with Monsters/04 - He Who Fights with Monsters 4', 'He Who Fights with Monsters 4')])
def test_pipes(t, folder, new): assert title(t, folder) == new


# ---- F2084 series and number only
@pytest.mark.parametrize('t, folder, series, new', [
    ('The Stormlight Archive Vol. 3.2', 'Brandon Sanderson/The Stormlight Archive/03.2 - Oathbringer, Part 2', [('The Stormlight Archive', '3.2')], 'Oathbringer, Part 2'),
    ('The Selection (Light Novel) Vol. 0.4', 'Kiera Cass/The Selection/00.4 - The Selection Stories', [('The Selection', '0.4')], 'The Selection Stories'),
    ('The Molly Murphy Band 3', 'Rhys Bowen/Molly Murphy/03 - Mord am East River', [('Bowen Reihe', '4')], 'Mord am East River'),
    # the folder's title says no more, another number, another series
    ('The World’s Fastest Level Up Vol. 3', "Nagato Yamata/The World's Fastest Level Up/03 - The World's Fastest Level Up Vol. 3", [("The World's Fastest Level Up", '3')], 'The World’s Fastest Level Up Vol. 3'),
    ('Molly Murphy Band 4', 'Rhys Bowen/Molly Murphy/03 - Mord am East River', [('Bowen Reihe', '4')], 'Molly Murphy Band 4'),
    ('The House Witch Vol. 1', 'Delemhach/The House Witch/01 - A Humorous Romantic Fantasy', [('The House Witch', '1')], 'The House Witch Vol. 1'),
    ('Stalag 17.5', 'A. Author/Prisoners/17.5 - The Escape', [('Prisoners', '17.5')], 'Stalag 17.5')])
def test_series_and_number_only(t, folder, series, new): assert title(t, folder, series) == new


def test_series_whose_volumes_are_called_so(monkeypatch):
    monkeypatch.setitem(E._SIB1320, (LIB, E.series_key732('Saga')), ((), ('Saga: Volume 1', 'Saga: Volume 2', 'Saga: Volume 3')))
    assert title('Saga Vol. 3.5', 'A. Author/Saga/03.5 - The Interlude', [('Saga', '3.5')]) == 'Saga Vol. 3.5'


# ---- F2085 a subtitle of the file's title that Hardcover names too
def test_subtitle_with_two_witnesses(monkeypatch):
    monkeypatch.setattr(A, 'library_nonfiction1103', lambda l: False); h = {'title': 'The Shadow Sister', 'subtitle': "Star's story", 'contributions': []}
    f = lambda told: E.hc_sub1411(h, 'The Shadow Sister', [{'name': 'The Seven Sisters', 'sequence': '3'}], 'English', ['Lucinda Riley'], [], '', '', LIB, told)
    assert f('') == '' and f('Another line') == '' and f("Star's Story") == "Star's story"


def test_cut_line_is_noted():
    E._CUT2085.clear(); E.cut2085('k', 'Altered Traits: Science Reveals How', 'Altered Traits'); E.cut2085('l', 'Altered Traits: Science Reveals How', 'Science Reveals How'); E.cut2085('m', 'Legacy', 'Legacy'); E.cut2085('n', 'The Way of Kings: Part One', 'The Way of Kings')  # review: a volume's label is no subtitle
    assert E._CUT2085 == {'k': 'Science Reveals How'}; E._CUT2085.clear()


# ---- F2088 the name of the book's own series in front of an e-book's title
WOW, BARE = [{'name': 'World of Warcraft', 'sequence': None}], lambda n: (lambda k: n)


@pytest.mark.parametrize('t, hc_, n, new', [
    ('World of Warcraft: War Crimes', 'War Crimes', 0, 'War Crimes'), ('World of Warcraft: Wolfheart', 'Wolfheart', 0, 'Wolfheart'), ('World of Warcraft: The Shattering', 'Another Book', 3, 'The Shattering'), ('World of Warcraft: Rise of the Horde', None, 3, 'Rise of the Horde'),
    ("World of Warcraft: Vol'jin: Shadows of the Horde", "World of Warcraft: Vol'jin: Shadows of the Horde", 7, "Vol'jin: Shadows of the Horde"),
    ('World of Warcraft: The Shattering', None, 2, None), ('World of Warcraft: Traveler', 'Traveler', 9, None),  # nobody says so; a series of that name
    ('World of Warcraft: Volume Two', 'Volume Two', 9, None), ('World of Warcraft: Final', 'Final', 9, None), ('World of Warcraft: The Complete Collection', None, 9, None), ('World of Warcraft: Arthas: A Fantasy Novel', None, 9, None), ('Warcraft: Durotan', 'Durotan', 9, None)])
def test_brand_before_the_title(t, hc_, n, new): assert E.brand2088(t, WOW, hc_, BARE(n), {'world of warcraft', 'world of warcraft traveler'}) == new


@pytest.mark.parametrize('t, ser', [('Star Wars: Outbound Flight', 'Star Wars'), ('Dune: House Atreides', 'Dune'), ('Eragon: Das Erbe der Macht', 'Eragon')])
def test_brand_that_stays(t, ser): assert E.brand2088(t, [{'name': ser}], t.split(': ')[1], BARE(9)) is None


# ---- F2089 '(2 of 2)' of the audiobook's part
def it89(folder="Ari Marmell/Corvis Rebaine/01 - The Conqueror's Shadow (2 of 2)"): return {'id': 'x1', 'libraryId': LIB, 'path': f'/media/ebooks/{folder}', 'media': {'metadata': {}}}


def test_part_of_the_audiobook_behind_an_ebook_title(monkeypatch):
    T = "The Conqueror's Shadow"; monkeypatch.setattr(E, '_EB_INFO792', {f'{LIB}_x1': T + ' (2 of 2)'}); f = E.whole_title2089
    assert f(T + ' (2 of 2)', it89()) == T and f(T + ' [1 of 3]', it89()) == T
    assert f(T, it89()) == '' and f(T + ' (3 of 2)', it89()) == '' and f('1 of 2', it89()) == '' and f('Four Past Midnight (1990)', it89()) == ''
    assert f('Iron Flame (Part 1 of 2)', it89()) == '' and f('Iron Flame (Part 1 of 2)', it89(), True) == 'Iron Flame'  # Hardcover has the whole book only
    assert f('Iron Flame (Part 1 of 2)', it89('Rebecca Yarros/The Empyrean/2.1 - Iron Flame (Part 1 of 2)'), True) == ''  # a half volume
    E._EB_INFO792[f'{LIB}_x2'] = T + ' (1 of 2)'; assert f(T + ' (2 of 2)', it89()) == ''  # the sister part is here


def test_the_file_s_own_title_says_so(monkeypatch):
    T = "The Conqueror's Shadow"; monkeypatch.setattr(E, '_EB_INFO792', {}); own = {'t': T, 'a': []}; monkeypatch.setattr(E, 'file_opf871', lambda it, more=0: own); monkeypatch.setattr(A, 'journal_last', lambda *a: None)
    go = lambda t: E._fields_all733(t, ['Ari Marmell'], '2010', [('Corvis Rebaine', '1')], it89(), subtitle='')[0].get('title', t)
    assert go(T + ' (2 of 2)') == T and go(T) == T  # and the folder does not bring it back
    own['t'] = T + ' (2 of 2)'; assert go(T + ' (2 of 2)') == T + ' (2 of 2)'
    own['t'] = T; monkeypatch.setitem(E._QUIET1565, 'on', True); assert go(T + ' (2 of 2)') == T + ' (2 of 2)'  # no file is opened for a new program version


def test_hardcover_says_so(monkeypatch):
    T = "The Conqueror's Shadow"; wr = []; em = {'title': T + ' (2 of 2)', 'authors': [{'name': 'Ari Marmell'}], 'series': [], 'language': 'English'}; hc_ = {'id': 7, 'title': "The conqueror's shadow", 'authors': ['Ari Marmell'], 'contributions': [], 'series': []}
    class Stop(Exception): pass
    seen = []
    def match(key, em_, path, targets, clean):
        seen.append(em_['title'])
        if len(seen) > 1: raise Stop
        return hc_, em_['title'] == T, 'x'
    for o, n, v in ((E, '_EB_INFO792', {}), (E, 'full', lambda i: {**it89(), 'media': {'metadata': em, 'tags': []}}), (E, 'hc_match762', match), (E, 'yours1565', lambda *a: set()), (A, 'abs_update', lambda i, k, t, u, o_, s, **kw: wr.append(u) or True), (A, 'HC_CACHE', {}), (A, 'hc_cache_entry', lambda *a: (_ for _ in ()).throw(Stop()))): monkeypatch.setattr(o, n, v)
    with pytest.raises(Stop): E.hc_step(LIB, 'x1', {})
    assert wr == [{'title': T}] and seen == [T]  # the search under the clean title is the one that counts, it is not asked a second time
    hc_['title'] = 'Another Book'; wr.clear(); seen.clear()
    with pytest.raises(Stop): E.hc_step(LIB, 'x1', {})
    assert not wr and seen == [T, T + ' (2 of 2)']
    src = open(E.__file__, encoding='utf-8').read(); assert 'or part89_ or now' in src and "{'p89': 1} if RE_PART2089" in src  # finished ones are asked once more


# ---- review (2026-12-26)
def test_an_unanswered_search_waits_and_is_judged_again(monkeypatch):
    k = E.series_key732('Orion Colony'); monkeypatch.setitem(E._HCF760, 'failed', True)
    assert real(monkeypatch, None, 'asked') == k and E._STAGE2082 == {'x1': 'open'}  # one question failed, Hardcover is not switched off: no 'nothing found'
    monkeypatch.setitem(E._HCF760, 'failed', False); assert real(monkeypatch, None, 'asked') == '' and E._STAGE2082 == {'x1': 'asked'}
    src = open(E.__file__, encoding='utf-8').read()  # the state remembers it: due again, judged like in a first run, the home-made series does not stand for ever
    assert src.count("{'sw': 1} if sw_ else {}") == 1 and src.count("or s_.get('sw')") == 2 and "_STAGE2082.get(it['id']) in ('asked', 'open') and new" in src


def test_hardcover_is_asked_when_audible_names_a_coauthor_later():
    src = open(A.__file__, encoding='utf-8').read()
    assert "ask2080_ = bool(co_late and co_late[1] and not new_book and added_ >= SINCE2080" in src and 'or tw1095_ or ask2080_:' in src


def test_brand_of_a_franchise_before_an_ebook(monkeypatch):
    rows = {'1': ('World of Warcraft: Rise of the Horde', 'World of Warcraft', 'Rise of the Horde'), '2': ('World of Warcraft: The Shattering', 'World of Warcraft', 'World of Warcraft: Folk & Fairy Tales of Azeroth'), '3': ('World of Warcraft: Traveler', 'World of Warcraft: Traveler', 'Traveler'),
            '4': ('Star Wars: Outbound Flight', 'Star Wars', 'Outbound Flight'), '5': ('Dune: House Atreides', 'Dune', 'House Atreides'), '6': ('World of Warcraft: Volume Two', 'World of Warcraft', 'Volume Two'), '7': ('World of Warcraft: Wolfheart', 'World of Warcraft', 'Wolfheart'), '8': ('Illidan', 'World of Warcraft', None), '9': ('Sylvanas', 'World of Warcraft', None)}
    its = {i: {'id': i, 'media': {'metadata': {'title': t_, 'seriesName': s}, 'tags': []}} for i, (t_, s, _) in rows.items()}; wr = []
    for o, n, v in ((E, 'full', lambda i: its[i]), (E, 'lib_series_names732', lambda l: None), (A, 'LIBRARY_IDS', ['AU']), (A, 'MANUAL_FIELDS', {}), (A, 'DRY_RUN', False), (A, 'HC_CACHE', {f'EB_{i}': {'t': h} for i, (_, _, h) in rows.items()}),
                    (A, 'abs_update', lambda i, k, t_, u, o_, s, **kw: wr.append((i, u)) or o_.update(u) or True)): monkeypatch.setattr(o, n, v)
    go = lambda: E.own_titles852([('EB', x) for x in its.values()], {}, False)
    go(); assert dict(wr) == {'1': {'title': 'Rise of the Horde'}, '7': {'title': 'Wolfheart'}}
    wr.clear(); go(); assert dict(wr) == {'2': {'title': 'The Shattering'}}  # now four volumes stand without it
    wr.clear(); go(); assert not wr


def test_f2090_another_volume_behind_the_same_series_name():
    f = lambda t, h, ser='World of Warcraft', lang='English': E.hc_same_book({'title': t, 'authors': [{'name': 'Christie Golden'}], 'series': [{'name': ser, 'sequence': None}], 'language': lang}, {'id': 1, 'title': h, 'authors': ['Christie Golden'], 'series': [], 'contributions': []})[0]
    assert not f('World of Warcraft: The Shattering', 'World of Warcraft: Folk & Fairy Tales of Azeroth') and not f('World of Warcraft: The Shattering', 'World of Warcraft: Beyond the Dark Portal')
    for h in ('World of Warcraft: The Shattering', 'World of Warcraft: The Shattering: Prelude to Cataclysm', 'The Shattering', 'World of Warcraft: Shattering, The'): assert f('World of Warcraft: The Shattering', h), h
    assert f('Longitude: The True Story', 'Longitude: A Lone Genius', 'Science')  # a title with another edition's subtitle, no series in front
    assert not E.brand2110({'title': 'Dune: Der Wüstenplanet', 'series': [{'name': 'Dune'}], 'language': 'German'}, {'title': 'Dune: House Atreides'})  # F2090 is part of F2110 since the merge


def test_colon_of_hardcover_in_a_folder_s_series():
    """bench probe3: the folder's 'Deutsche Geschichte - Ein Versuch' was taken over with the file's title before Hardcover was asked"""
    P = 'Herbert Rosendorfer/Deutsche Geschichte - Ein Versuch/01 - Von den Anfängen'; S = [('Deutsche Geschichte - Ein Versuch', '1')]; r = lambda hc_, **kw: row('Von den Anfängen', 'Herbert Rosendorfer', P, hc_, S, **kw)
    assert plan(r(['deutsche geschichte: ein versuch', 1.0]))['eb_1'][0] == [('Deutsche Geschichte: Ein Versuch', '1')]
    for x in (r(None), r(['deutsche geschichte - ein versuch', 1.0]), r(['deutsche geschichte', 1.0]), r(['deutsche geschichte: ein versuch', 1.0], fresh=False)): assert not plan(x)
    b = row('Die Stauferzeit', 'Herbert Rosendorfer', P.replace('01 - Von den Anfängen', '02 - Die Stauferzeit'), None, [(S[0][0], '2')], fresh=False); b.update(k='eb_2', raw=False)
    assert not plan(r(['deutsche geschichte: ein versuch', 1.0]), b).get('eb_1')  # the library has the folder's form: one name for the series


def test_a_missing_answer_drops_no_kept_match(monkeypatch):
    """'From a Certain Point of View: Return of the Jedi': the kept match was thrown out of the cache when Hardcover's lists did not answer."""
    hc_ = {'id': 7, 'title': 'From a Certain Point of View', 'authors': ['A B'], 'contributions': [], 'series': []}; em = {'title': 'From a Certain Point of View: Return of the Jedi', 'authors': [{'name': 'A B'}], 'series': [], 'language': 'English'}; down = [True]
    def match(*a): E._HCF760['failed'] = down[0]; return hc_, False, 'not found'
    for o, n, v in ((E, 'full', lambda i: {**it89(), 'media': {'metadata': em, 'tags': []}}), (E, 'hc_match762', match), (E, 'no_hc734', lambda *a: None), (E, 'review758', lambda *a: None), (E, 'file_author990', lambda *a: None), (E, 'folder_author1431', lambda *a: ''), (E, '_HC_POP760', set()), (A, 'HC_CACHE', {f'{LIB}_x1': {'id': 7}})): monkeypatch.setattr(o, n, v)
    E.hc_step(LIB, 'x1', {}); assert A.HC_CACHE[f'{LIB}_x1'] == {'id': 7} and not E._HC_POP760
    down[0] = False; E.hc_step(LIB, 'x1', {}); assert not A.HC_CACHE and E._HC_POP760
    E._HCF760['failed'] = False
