"""Field loop titles / subtitles round 4 (user decision 2026-12-07 + confirmation round 1): F574 '<own series name>: <volume name>'
without a number -> only the volume name, for every volume (reverses F466's sibling keep); F575 subtitles that name the own series only
by its place ('The Final Book of The 5th Wave', 'The Fifth Chronicle of the Black Company'); the nightly audit knows these groups."""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))
import abs_ratings as A
import abs_series as B
from test_shadow_p1 import run_book, _product, last

S = lambda *p: [{'name': n, 'sequence': q} for n, q in p]
csl = lambda s, ser, lang='English': B.clean_series_label_subtitle(s, ser, lang)
SRC = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'abs_ratings.py'), encoding='utf-8').read()


def test_f574_own_series_name_in_front_goes():
    f = A.own_prefix_title574
    assert f('A Thousand Li: The Third Cut', S(('A Thousand Li', '9'))) == 'The Third Cut'
    assert f('Lockwood & Co.: The Hollow Boy', S(('Lockwood & Co', '3'))) == 'The Hollow Boy'  # normalized name
    assert f('Syl: Nucleus', S(('Syl', '1'))) == 'Nucleus'  # a one-word volume name is a name
    assert f('Space Team: The Search for Splurt', S(('Space Team Saga', '3'))) == 'The Search for Splurt'  # generic word of the name
    assert f("The Farseer: Assassin's Apprentice", S(('Farseer Trilogy', '1'))) == "Assassin's Apprentice"
    assert f("Ranger's Apprentice: Halt's Peril", S(("Ranger's Apprentice (chronological order)", '9'))) == "Halt's Peril"  # order note
    # an Audible series name of the same product counts (the caller adds them; no number needed)
    assert f('The Book of Dust: La Belle Sauvage', S(('His Dark Materials', '0')) + [{'name': 'The Book of Dust'}]) == 'La Belle Sauvage'
    assert f('Elydes: A New Dawn', S(('Elydes', '1'))) == 'A New Dawn'  # 'A ...' without a genre word is a name


def test_f574_guards():
    f = A.own_prefix_title574
    for t, ser in (('Star Wars: Dark Force Rising', S(('Star Wars - The Thrawn Trilogy - Legends', '2')) + [{'name': 'Star Wars: Legends'}]),  # franchise
                   ('BuyMort: 30,000 Leagues Under the Sea', S(('Shopocalypse Saga', '2'))),  # not the own series
                   ('Mission: Apollo 13', S(('Mission', '13'))), ('Dragon Heart: Final', S(('Dragon Heart Series', '22'))),  # generic one-word rest
                   ('Mushoku Tensei: Jobless Reincarnation', S(('Mushoku Tensei: Jobless Reincarnation', '3'))),  # only a PART of the name
                   ('Black Summoner: Volume 1', S(('Black Summoner', '1'))), ('Azarinth Healer: Book One', S(('Azarinth Healer', '1'))),
                   ('Ascendance of a Bookworm: Part 1, Volume 2', S(('Ascendance of a Bookworm', '1.2'))),
                   ('Apocalypse Bringer Mynoghra: World Conquest Starts with the Civilization of Ruin, Vol. 1', S(('Apocalypse Bringer Mynoghra', '1'))),
                   ("Mage Errant: Publisher's Pack", S(('Mage Errant', '1-2'))), ('Blessed Time: The Complete Series', S(('Blessed Time', '1-4'))),
                   ('Syl: A Monster Evolution LitRPG Adventure', S(('Syl', '1'))),  # a genre tagline
                   ('Book of the Dead 2: Sacrifice', S(('Book of the Dead', '2'))),  # with a number: F460 / F466 as before
                   ('Eragon - Das Erbe der Macht', S(('Eragon', '4'))),  # only ': ' (Audible.de's German titles stay)
                   ('Discworld: Discworld', S(('Discworld', '1'))), ('Syl', S(('Syl', '1')))):
        assert f(t, ser) is None, t


def test_f574_last_step_and_f466():
    i = SRC.index('pre574 = None')
    blk = SRC[i:i + 400]
    assert 'own_prefix_title574(new_t, list(ser_now)' in blk and "md_raw.get('series')" in blk and 'lib_ok_' in blk
    j = SRC.rfind("if 'lock_title' not in tags:", 0, i)
    assert j > 0 and SRC.index('cur_t = abs_updates.get', j) < i  # inside the last title step (locks respected)
    try:
        A.SERIES_BOOKS[('L', 'space team')] = [{'num': '8', 'title': 'Space Team: The Time Titan of Tomorrow', 'key': 'L_a'},
                                                {'num': '4', 'title': 'Space Team: Song of the Space Siren', 'key': 'L_b'}]
        assert not A.series_prefix_siblings('L', 'L_x', 'Space Team: Planet of the Japes', 'Planet of the Japes', S(('Space Team', '7')))
        A.SERIES_BOOKS[('L', 'book of the dead')] = [{'num': '1', 'title': 'Book of the Dead 1: Awakening', 'key': 'L_c'}]
        assert A.series_prefix_siblings('L', 'L_x', 'Book of the Dead 2: Sacrifice', 'Sacrifice', S(('Book of the Dead', '2')))  # numbered: F466
    finally: A.SERIES_BOOKS.clear()


def test_f574_library_book_end_to_end():
    p = _product('B0R97T0001', 'Lockwood & Co.: The Hollow Boy', ['Jonathan Stroud'], ['Emma Bering'], 600, series=[('Lockwood & Co.', '3', 'S97')])
    c = run_book('Jonathan Stroud/Lockwood & Co/03 - The Hollow Boy {Emma Bering}',
                 {'title': 'Lockwood & Co.: The Hollow Boy', 'authors': [{'name': 'Jonathan Stroud'}], 'narrators': ['Emma Bering'], 'asin': p['asin'],
                  'series': [{'id': 's97', 'name': 'Lockwood & Co', 'sequence': '3'}]}, p, new=False)
    assert last(c, 'title') == 'The Hollow Boy', c
    p = _product('B0R97T0002', 'Star Wars: Dark Force Rising', ['Timothy Zahn'], ['Marc Thompson'], 900, series=[('Star Wars: Legends', '', 'S98')])
    c = run_book('Timothy Zahn/Thrawn Trilogy/02 - Dark Force Rising {Marc Thompson}',
                 {'title': 'Star Wars: Dark Force Rising', 'authors': [{'name': 'Timothy Zahn'}], 'narrators': ['Marc Thompson'], 'asin': p['asin'],
                  'series': [{'id': 's98', 'name': 'Star Wars - The Thrawn Trilogy - Legends', 'sequence': '2'}]}, p, new=False)
    assert last(c, 'title') in (None, 'Star Wars: Dark Force Rising'), c


def test_f575_own_series_by_its_place():
    f = B.series_place575
    assert f('The Final Book of The 5th Wave', S(('The 5th Wave', '3')))
    assert f('The Fifth Chronicle of the Black Company', S(('Chronicles of the Black Company', '5')))
    assert f('The Fourth Chronicles of the Black Company', S(('Chronicles of the Black Company', '4')))
    assert f('The Second Book of the Stormlight Archive', S(('The Stormlight Archive', '2')))
    assert csl('The Final Book of The 5th Wave', S(('The 5th Wave', '3'))) == ''
    assert csl('The Fifth Chronicle of the Black Company', S(('Chronicles of the Black Company', '5'))) == ''
    # already F558: 'A <series> Novella / Novel' (the series name of Sorcerer to the Crown is 'Sorcerer Royal')
    assert csl("A Raven's Shadow Novella", S(("Raven's Shadow", '0'))) == ''
    assert csl('A Sorcerer Royal Novel', S(('Sorcerer Royal', '1'))) == ''
    assert A.new_book_subtitle('The Final Book of The 5th Wave', S(('The 5th Wave', '3')), [], 'English', 'The Last Star') == ''


def test_f575_guards():
    f = B.series_place575
    assert not f('The Fourth Chronicles of the Black Company', S(('Chronicles of the Black Company', '5')))  # another number
    assert not f('A Chronicle of the Black Company: The First Book of A Pitiless Rain', S(('Chronicles of the Black Company', '10')))  # sub-series
    assert not f('The Final Book of Swords', S(('The 5th Wave', '3')))  # another series
    assert not f('The First Law', S(('The First Law', '1'))) and not f('The Last Kingdom', S(('The Last Kingdom', '1')))
    for sub in ('A LitRPG Adventure', 'An Isekai LitRPG Adventure', 'A Monster Evolution LitRPG Adventure!'):
        assert csl(sub, S(('Syl', '2'))) == sub  # genre taglines stay


def test_audit_groups_are_real_errors():
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'tools'))
    import field_audit_titles as F
    for g in ('title_own_series_prefix', 'sub_own_series_tagline', 'sub_own_label_other_number', 'sub_own_label_plus_title', 'sub_own_number_tail'):
        assert F.JUDGEMENT[g][0] == 'error', g
    bk = {'key': 'k', 'title': 'Syl: Nucleus', 'subtitle': 'The Final Book of Syl', 'series': [{'id': 's', 'name': 'Syl', 'sequence': '1'}],
          'aud_series': [], 'aud_title': 'Syl: Nucleus', 'aud_sub': None, 'aud_domain': 'com', 'folder': 'Nucleus', 'tags': set(), 'language': 'English'}
    F.audit([bk])
    assert {'title_own_series_prefix', 'sub_own_series_tagline'} <= {f['flag'] for f in bk['flags']}, bk['flags']
    bk = {**bk, 'title': 'Hellion', 'subtitle': 'Awaken Online, Book 8', 'series': [{'id': 's', 'name': 'Awaken Online', 'sequence': '5'}], 'aud_title': 'Hellion', 'folder': 'Hellion'}
    F.audit([bk])
    assert 'sub_own_label_other_number' in {f['flag'] for f in bk['flags']}, bk['flags']
    bk = {**bk, 'title': 'Syl: Nucleus', 'tags': {'lock_title', 'lock_subtitle'}}
    F.audit([bk])
    assert not {'title_own_series_prefix', 'sub_own_label_other_number'} & {f['flag'] for f in bk['flags']}  # locks: no flag
