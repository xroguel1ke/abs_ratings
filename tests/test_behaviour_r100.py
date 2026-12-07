"""Field loop TITLES round 6 (series-by-series review, 2026-12-07): F581 ONE label form per series (majority form, number style and
spelling of the series part; series task), F582 own series name / a part of it in front of the volume name, F580b tie-in marker without
brackets, F583-F585 own-series taglines in the subtitle (more spellings, joined chains, tagline + real subtitle), F586 Audible's genre
tagline like the series' other volumes, F587 the other-volume subtitle rule reads word / roman numbers and leaves Audible's cleaned form."""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))
import abs_ratings as A
import abs_series as B
from test_shadow_p1 import run_book, _product, last

S = lambda *p: [{'name': n, 'sequence': q} for n, q in p]
csl = lambda s, ser: B.clean_series_label_subtitle(s, ser, 'English')
LIB = 'L100'
SRC = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()


def _harmonize(series, titles, tags=None):
    recs = [{'id': str(i), 'lib': 'L', 'title': t, 'series': [{'name': series, 'sequence': q}], 'tags': set((tags or {}).get(q, ()))} for i, (q, t) in enumerate(titles)]
    ch = []
    B.harmonize_series_titles({'abs_update': lambda iid, key, t, upd, old, src, *a, **k: ch.append((t, upd['title'])) or True, 'dry_run': True}, recs)
    return dict(ch), [r['title'] for r in recs]


def _library(books):
    """books: (key, series, num, title, subtitle, audible title, audible subtitle)."""
    A.SERIES_BOOKS.clear(); A.SOURCE_STATE.clear()
    for k, ser, q, t, s, at, asub in books:
        A.SERIES_BOOKS.setdefault((LIB, ser.lower()), []).append({'key': k, 'num': q, 'title': t, 'subtitle': s, 'name': ser})
        A.SOURCE_STATE[k] = {'aud': {'title_raw': at, 'subtitle_raw': asub}}


# ------------------------------------------------------------------------------------------------------------------- F581
def test_f581_majority_separator_and_number_words():
    ch, _ = _harmonize('Azarinth Healer', [('1', 'Azarinth Healer: Book One'), ('2', 'Azarinth Healer: Book Two'), ('3', 'Azarinth Healer: Book Three'),
                                           ('4', 'Azarinth Healer: Book Four'), ('5', 'Azarinth Healer, Book Five'), ('6', 'Azarinth Healer, Book Six'),
                                           ('7', 'Azarinth Healer Book Seven')])
    assert ch == {'Azarinth Healer, Book Five': 'Azarinth Healer: Book Five', 'Azarinth Healer, Book Six': 'Azarinth Healer: Book Six',
                  'Azarinth Healer Book Seven': 'Azarinth Healer: Book Seven'}, ch
    # 2 of 3 is enough now (was: 4+ labels, 3 of 4)
    ch, _ = _harmonize('Blue Core', [('1', 'Blue Core: Book One'), ('2', 'Blue Core: Book Two'), ('3', 'Blue Core, Book Three')])
    assert ch == {'Blue Core, Book Three': 'Blue Core: Book Three'}
    ch, _ = _harmonize('Hell Mode', [('1', 'Hell Mode: Volume 1'), ('2', 'Hell Mode: Volume 2'), ('3', 'Hell Mode, Volume 3')])
    assert ch == {'Hell Mode, Volume 3': 'Hell Mode: Volume 3'}
    # digits beat a number word when most volumes use digits
    ch, _ = _harmonize('The Faraway Paladin', [('1', 'The Faraway Paladin: Volume 1'), ('2', 'The Faraway Paladin: Volume 2'), ('4', 'The Faraway Paladin: Volume Four')])
    assert ch == {'The Faraway Paladin: Volume Four': 'The Faraway Paladin: Volume 4'}


def test_f581_sloppy_space_form_never_wins():
    ch, _ = _harmonize('Neon Genesis Evangelion: ANIMA', [('1', 'Neon Genesis Evangelion: ANIMA Vol. 1'), ('2', 'Neon Genesis Evangelion: ANIMA, Vol. 2'),
                                                          ('3', 'Neon Genesis Evangelion: ANIMA Vol. 3'), ('4', 'Neon Genesis Evangelion: ANIMA, Vol. 4'),
                                                          ('5', 'Neon Genesis Evangelion: Anima Vol. 5')])
    assert ch == {'Neon Genesis Evangelion: ANIMA Vol. 1': 'Neon Genesis Evangelion: ANIMA, Vol. 1', 'Neon Genesis Evangelion: ANIMA Vol. 3': 'Neon Genesis Evangelion: ANIMA, Vol. 3',
                  'Neon Genesis Evangelion: Anima Vol. 5': 'Neon Genesis Evangelion: ANIMA, Vol. 5'}, ch
    ch, _ = _harmonize("The World's Fastest Level Up", [('1', "The World's Fastest Level Up, Vol. 1"), ('2', "The World's Fastest Level Up, Vol. 2"),
                                                        ('3', "The World's Fastest Level Up Vol. 3")])
    assert ch == {"The World's Fastest Level Up Vol. 3": "The World's Fastest Level Up, Vol. 3"}


def test_f581_series_part_spelling():
    ch, _ = _harmonize('The Primal Hunter', [('2', 'The Primal Hunter 2'), ('3', 'The Primal Hunter 3'), ('4', 'Primal Hunter 4'), ('5', 'The Primal Hunter 5')])
    assert ch == {'Primal Hunter 4': 'The Primal Hunter 4'}
    ch, _ = _harmonize('86--EIGHTY-SIX', [('1', '86—EIGHTY-SIX, Vol. 1'), ('2', '86—EIGHTY-SIX, Vol. 2'), ('5', '86--EIGHTY-SIX, Vol. 5')])
    assert ch == {'86--EIGHTY-SIX, Vol. 5': '86—EIGHTY-SIX, Vol. 5'}
    ch, _ = _harmonize('Reincarnated as the Last of my Kind', [('1', 'Reincarnated as the Last of My Kind: Volume 1'), ('2', 'Reincarnated as the Last of My Kind: Volume 2'),
                                                               ('3', 'Reincarnated as the Last of my Kind, Vol. 3'), ('5', 'Reincarnated as the Last of My Kind: Volume 5')])
    assert ch == {'Reincarnated as the Last of my Kind, Vol. 3': 'Reincarnated as the Last of My Kind: Volume 3'}


def test_f581_guards():
    # a tie changes nothing; one volume alone is no form; locks; curly vs straight apostrophes are no other spelling (user)
    assert _harmonize('X', [('1', 'X 1'), ('2', 'X 2'), ('3', 'X, Book 3'), ('4', 'X, Book 4')])[0] == {}
    assert _harmonize("Reborn as the Villain's Lackey Series", [('1', "Reborn as the Villain's Lackey Volume One"), ('2', "Reborn as the Villain's Lackey, Volume 2")])[0] == {}
    assert _harmonize('Hell Mode', [('1', 'Hell Mode: Volume 1'), ('2', 'Hell Mode: Volume 2'), ('3', 'Hell Mode, Volume 3')], tags={'3': ('lock_title',)})[0] == {}
    assert _harmonize('Body Refinement in a Beast Tamer’s World', [('1', "Body Refinement in a Beast Tamer's World, Book 1"), ('2', 'Body Refinement in a Beast Tamer’s World, Book 2'),
                                                                   ('3', 'Body Refinement in a Beast Tamer’s World, Book 3')])[0] == {}
    # volumes with their own names are no labels: untouched
    assert _harmonize('Hell Mode', [('1', 'Hell Mode: Volume 1'), ('2', 'Hell Mode: Volume 2'), ('3', 'Hell Mode, Volume 3: The Return')])[0] == {}
    assert B._number_text581('3', 'word:title') == 'Three' and B._number_text581('4', 'roman') == 'IV' and B._number_text581('3.5', 'word:title') is None


# ------------------------------------------------------------------------------------------------------------------- F582
def test_f582_part_of_the_own_name_in_front():
    fj = [('j%d' % i, 'Star Wars: Fate of the Jedi', str(i), t, '', t, '') for i, t in ((1, 'Outcast'), (3, 'Abyss'), (4, 'Backlash'))]
    _library(fj + [('j2', 'Star Wars: Fate of the Jedi', '2', 'Fate of the Jedi: Omen', '', 'Star Wars: Fate of the Jedi: Omen', '')])
    assert A.own_part_prefix582('Fate of the Jedi: Omen', S(('Star Wars: Fate of the Jedi', '2')), LIB, 'j2') == 'Omen'
    # franchise prefixes the series carries stay ('Star Wars: ...' on most volumes)
    _library([('t%d' % i, 'Star Wars: The Thrawn Trilogy', str(i), f'Star Wars: {t}', '', '', '') for i, t in ((1, 'Heir to the Empire'), (3, 'The Last Command'))]
             + [('t2', 'Star Wars: The Thrawn Trilogy', '2', 'Star Wars: Dark Force Rising', '', '', '')])
    assert A.own_part_prefix582('Star Wars: Dark Force Rising', S(('Star Wars: The Thrawn Trilogy', '2')), LIB, 't2') is None
    cc = [('c%d' % i, 'Ciaphas Cain: Warhammer 40,000', str(i), t, '', t, '') for i, t in ((1, 'For the Emperor'), (2, 'Caves of Ice'), (3, "The Traitor's Hand"))]
    _library(cc + [('c4', 'Ciaphas Cain: Warhammer 40,000', '4', 'Ciaphas Cain: Death or Glory', '', 'Ciaphas Cain: Death or Glory', '')])
    assert A.own_part_prefix582('Ciaphas Cain: Death or Glory', S(('Ciaphas Cain: Warhammer 40,000', '4')), LIB, 'c4') == 'Death or Glory'
    A.SERIES_BOOKS.clear(); A.SOURCE_STATE.clear()


def test_f582_full_name_without_colon_needs_audible_evidence():
    lw = 'Lockwood & Co'
    _library([('l1', lw, '1', 'The Screaming Staircase', '', 'Lockwood & Co. The Screaming Staircase', ''),
              ('l2', lw, '2', 'The Whispering Skull', '', 'Lockwood & Co.: The Whispering Skull', ''),
              ('l4', lw, '4', 'Lockwood & Co. The Creeping Shadow', '', 'Lockwood & Co. The Creeping Shadow', '')])
    assert A.own_part_prefix582('Lockwood & Co. The Creeping Shadow', S((lw, '4')), LIB, 'l4') == 'The Creeping Shadow'
    # 'Dune Messiah': no other volume is Audible's 'Dune <its title>' -> stays; 'Artemis Fowl and the ...' (lower case rest) stays
    _library([('d1', 'Dune', '1', 'Dune', '', 'Dune', ''), ('d3', 'Dune', '3', 'Children of Dune', '', 'Children of Dune', ''),
              ('d2', 'Dune', '2', 'Dune Messiah', '', 'Dune Messiah', '')])
    assert A.own_part_prefix582('Dune Messiah', S(('Dune', '2')), LIB, 'd2') is None
    _library([('a2', 'Artemis Fowl', '2', 'The Arctic Incident', '', 'Artemis Fowl The Arctic Incident', ''),
              ('a6', 'Artemis Fowl', '6', 'Artemis Fowl and the Time Paradox', '', 'Artemis Fowl and the Time Paradox', '')])
    assert A.own_part_prefix582('Artemis Fowl and the Time Paradox', S(('Artemis Fowl', '6')), LIB, 'a6') is None
    # 'Percy Jackson and the ...' IS the book's title: no ':'-part, not the full name
    _library([('p1', 'Percy Jackson and the Olympians', '1', 'The Lightning Thief', '', 'The Lightning Thief', ''),
              ('p2', 'Percy Jackson and the Olympians', '2', 'The Sea of Monsters', '', 'The Sea of Monsters', ''),
              ('p3', 'Percy Jackson and the Olympians', '3', "Percy Jackson and the Titan's Curse", '', '', '')])
    assert A.own_part_prefix582("Percy Jackson and the Titan's Curse", S(('Percy Jackson and the Olympians', '3')), LIB, 'p3') is None
    A.SERIES_BOOKS.clear(); A.SOURCE_STATE.clear()


# ------------------------------------------------------------------------------------------------------------------- F580b
def test_f580b_tie_in_marker_without_brackets():
    assert A.title_edition580('Artemis Fowl Movie Tie-In Edition') == 'Artemis Fowl'
    assert A.title_edition580('Dune - Movie Tie-In') == 'Dune'
    assert A.title_edition580('The Tie-In') is None  # no marker: a medium word or 'Edition' is needed
    assert A.title_edition580('Tied In Knots') is None


# ------------------------------------------------------------------------------------------------------------------- F583-F585
def test_f583_own_series_taglines():
    for sub, ser in (('A Discworld Fable', S(('Discworld', '27'))), ('A Tale from Redwall', S(('Redwall', '19'))), ('A Novel of Redwall', S(('Redwall', '20'))),
                     ('A Novel of the Dresden Files', S(('The Dresden Files', '13'))), ('An Accidental Alchemist Mystery', S(('Accidental Alchemist Mysteries', '2'))),
                     ('A Novel of Osten Ard', S(('Osten Ard', '0.5'))), ('A Drizzt Novel', S(('Legend of Drizzt', '34'))),
                     ("Anne McCaffrey's Dragonriders of Pern", S(('Pern', '20'))),
                     ('The Shannara Series, Prequel', S(('Shannara (Chronological Order)', '9'), ('The Original Shannara Trilogy', '0'))),
                     ('Skyward Flight: Novella 1', S(('Skyward Flight', '1'), ('Skyward', '2.1'))), ('Skyward Flight, Novella 2', S(('Skyward Flight', '2')))):
        assert csl(sub, ser) == '', sub
    # kept: a real subtitle that looks like an alias ('Dragonlady of Pern'), another series' tagline, genre taglines, sub-series labels,
    # another number of a novella label, collections
    for sub, ser in (('Dragonlady of Pern', S(('Pern', '7'))), ('A Drizzt Novel', S(('The Sellswords', '1'))), ('A LitRPG Adventure', S(('Azarinth Healer', '1'))),
                     ('Legend of Drizzt: Dark Elf Trilogy, Book 3', S(('Legend of Drizzt', '3'))), ('Skyward Flight: Novella 3', S(('Skyward Flight', '1'))),
                     ('The Unseen University Collection', S(('Discworld', '2'))), ('An Ana and Din Mystery', S(('Shadow of the Leviathan', '2')))):
        assert csl(sub, ser) == sub, sub


def test_f584_joined_chain_keeps_the_sub_series():
    assert csl('Chainfire Trilogy, Part 1, Sword of Truth, Book 9', S(('Sword of Truth', '9'))) == 'Chainfire Trilogy, Part 1'
    assert csl('Chainfire Trilogy, Part 3, Sword of Truth, Book 11', S(('Sword of Truth', '11'))) == 'Chainfire Trilogy, Part 3'
    assert csl('Chainfire Trilogy, Part 3, Sword of Truth, Book 11', S(('Sword of Truth', '11'), ('Chainfire Trilogy', '3'))) == ''  # both own (F463)
    assert csl('Chainfire Trilogy, Part 2, Sword of Truth, Book 10', S(('Sword of Truth', '11'))) == 'Chainfire Trilogy, Part 2, Sword of Truth, Book 10'  # no own label


def test_f585_tagline_or_name_in_front():
    assert csl('A Chronicle of the Black Company: The First Book of A Pitiless Rain', S(('Chronicles of the Black Company', '10'))) == 'The First Book of A Pitiless Rain'
    assert csl('Adenashire, A Cozy Fantasy Book Series', S(('Adenashire', '1'))) == 'A Cozy Fantasy Book Series'
    # the series' name in front of a sub-series label stays (Drizzt), another series' name too
    assert csl("Legend of Drizzt: Hunter's Blade Trilogy, Book 1", S(('Legend of Drizzt', '17'))) == "Legend of Drizzt: Hunter's Blade Trilogy, Book 1"
    assert csl('Other Saga, A Cozy Fantasy Book Series', S(('Adenashire', '1'))) == 'Other Saga, A Cozy Fantasy Book Series'
    assert csl('Discworld : The Unseen University Collection', S(('Discworld', '2'))) == 'Discworld : The Unseen University Collection'  # one-off, no rule


# ------------------------------------------------------------------------------------------------------------------- F586
def test_f586_genre_tagline_like_the_siblings():
    ph = [('h%d' % i, 'The Primal Hunter', str(i), f'The Primal Hunter {i}', 'A LitRPG Adventure', f'The Primal Hunter {i}', 'A LitRPG Adventure') for i in (2, 3, 4, 8)]
    _library(ph + [('h7', 'The Primal Hunter', '7', 'The Primal Hunter 7', '', 'The Primal Hunter 7 - A LitRPG Adventure', 'Book Seven')])
    assert A.tagline_siblings586(LIB, 'h7', S(('The Primal Hunter', '7')), 'A LitRPG Adventure')
    assert not A.tagline_siblings586(LIB, 'h7', S(('The Primal Hunter', '7')), 'A Progression Fantasy')  # another tagline
    _library([('x1', 'X', '1', 'One', '', 'One', ''), ('x2', 'X', '2', 'Two', 'A LitRPG Adventure', 'Two', ''), ('x3', 'X', '3', 'Three', '', 'Three', ''),
              ('x4', 'X', '4', 'Four', '', 'Four', 'A LitRPG Adventure')])
    assert not A.tagline_siblings586(LIB, 'x4', S(('X', '4')), 'A LitRPG Adventure')  # 1 of 3 siblings
    i = SRC.index('# F586: also the tagline at the end of Audible')
    blk = SRC[i:i + 1600]
    for g in ("{'lock_subtitle', 'lock_title'}", 'genre_tagline586(lib_id, key, ser_now', 'same_recording(abs_dur', 'lib_ok_'):
        assert g in blk, g
    A.SERIES_BOOKS.clear(); A.SOURCE_STATE.clear()


# ------------------------------------------------------------------------------------------------------------------- end to end
def test_round6_library_books_end_to_end():
    p = _product('B0R100T001', 'Artemis Fowl Movie Tie-In Edition', ['Eoin Colfer'], ['Nathaniel Parker'], 400, sub='Artemis Fowl, Book 1', series=[('Artemis Fowl', '1', 'S1001')])
    c = run_book('Eoin Colfer/Artemis Fowl/01 - Artemis Fowl {Nathaniel Parker}',
                 {'title': 'Artemis Fowl Movie Tie-In Edition', 'authors': [{'name': 'Eoin Colfer'}], 'narrators': ['Nathaniel Parker'], 'asin': p['asin'],
                  'series': [{'id': 's1001', 'name': 'Artemis Fowl', 'sequence': '1'}]}, p, new=False)
    assert last(c, 'title') == 'Artemis Fowl', c
    # Chainfire 9 after the change: ABS has Audible's form without the own label - nothing is written (F587, no ping-pong)
    sub = 'Chainfire Trilogy, Part 1, Sword of Truth, Book 9'
    p = _product('B0R100T002', 'Chainfire', ['Terry Goodkind'], ['Sam Tsoutsouvas'], 1300, sub=sub, series=[('Sword of Truth', '9', 'S1002'), ('Chainfire Trilogy', '1', 'S1003')])
    meta = {'title': 'Chainfire', 'authors': [{'name': 'Terry Goodkind'}], 'narrators': ['Sam Tsoutsouvas'], 'asin': p['asin'],
            'series': [{'id': 's1002', 'name': 'Sword of Truth', 'sequence': '9'}]}
    c = run_book('Terry Goodkind/Sword of Truth/09 - Chainfire {Sam Tsoutsouvas}', dict(meta, subtitle='Chainfire Trilogy, Part 1'), p, new=False)
    assert last(c, 'subtitle') is None, c
    c = run_book('Terry Goodkind/Sword of Truth/09 - Chainfire {Sam Tsoutsouvas}', dict(meta, subtitle=sub), p, new=False)
    assert last(c, 'subtitle') == 'Chainfire Trilogy, Part 1', c
    # The Orc King's one-off 'Forgotten Realms: Transitions, Book 1' is not set back to Audible's 'Transitions, Book I' (F587)
    p = _product('B0R100T003', 'The Orc King', ['R.A. Salvatore'], ['Victor Bevine'], 700, sub='Transitions, Book I',
                 series=[('Forgotten Realms - Transitions', '1', 'S1004'), ('Legend of Drizzt', '20', 'S1005')])
    c = run_book('R.A. Salvatore/Legend of Drizzt/20 - The Orc King {Victor Bevine}',
                 {'title': 'The Orc King', 'subtitle': 'Forgotten Realms: Transitions, Book 1', 'authors': [{'name': 'R.A. Salvatore'}], 'narrators': ['Victor Bevine'],
                  'asin': p['asin'], 'series': [{'id': 's1005', 'name': 'Legend of Drizzt', 'sequence': '20'}]}, p, new=False)
    assert last(c, 'subtitle') is None, c


def test_locks_respected():
    p = _product('B0R100T004', 'Artemis Fowl Movie Tie-In Edition', ['Eoin Colfer'], ['Nathaniel Parker'], 400, series=[('Artemis Fowl', '1', 'S1006')])
    orig = A.item_tags
    A.item_tags = lambda it: ['lock_title']
    try: c = run_book('Eoin Colfer/Artemis Fowl/01 - Artemis Fowl {Nathaniel Parker}',
                      {'title': 'Artemis Fowl Movie Tie-In Edition', 'authors': [{'name': 'Eoin Colfer'}], 'narrators': ['Nathaniel Parker'], 'asin': p['asin'],
                       'series': [{'id': 's1006', 'name': 'Artemis Fowl', 'sequence': '1'}]}, p, new=False)
    finally: A.item_tags = orig
    assert last(c, 'title') is None, c


def test_audit_groups():
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'tools'))
    import field_audit_titles as F
    for g in ('series_form_inconsistent', 'title_own_part_prefix', 'sub_own_label_in_chain', 'sub_missing_genre_tagline'):
        assert F.JUDGEMENT[g][0] == 'error', g
    base = {'aud_series': [], 'aud_sub': '', 'aud_domain': 'com', 'tags': set(), 'language': 'English', 'subtitle': ''}
    hm = [{**base, 'key': f'L_h{i}', 'title': f'Hell Mode: Volume {i}', 'series': [{'id': 'hm', 'name': 'Hell Mode', 'sequence': str(i)}]} for i in (1, 2)]
    hm.append({**base, 'key': 'L_h3', 'title': 'Hell Mode, Volume 3', 'series': [{'id': 'hm', 'name': 'Hell Mode', 'sequence': '3'}]})
    cc = [{**base, 'key': f'L_c{i}', 'title': t, 'series': [{'id': 'cc', 'name': 'Ciaphas Cain: Warhammer 40,000', 'sequence': str(i)}]}
          for i, t in ((1, 'For the Emperor'), (2, 'Caves of Ice'), (3, "The Traitor's Hand"), (4, 'Ciaphas Cain: Death or Glory'))]
    ph = [{**base, 'key': f'L_p{i}', 'title': f'The Primal Hunter {i}', 'subtitle': 'A LitRPG Adventure', 'series': [{'id': 'ph', 'name': 'The Primal Hunter', 'sequence': str(i)}]} for i in (2, 3)]
    ph.append({**base, 'key': 'L_p7', 'title': 'The Primal Hunter 7', 'aud_title': 'The Primal Hunter 7 - A LitRPG Adventure', 'aud_sub': 'Book Seven',
               'duration': 64140, 'narrators': ['Travis Baldree'], 'aud_rt': 64140, 'aud_narr': ['Travis Baldree'],  # F588: same recording
               'series': [{'id': 'ph', 'name': 'The Primal Hunter', 'sequence': '7'}]})
    ch = {**base, 'key': 'L_s9', 'title': 'Chainfire', 'subtitle': 'Chainfire Trilogy, Part 1, Sword of Truth, Book 9', 'series': [{'id': 'st', 'name': 'Sword of Truth', 'sequence': '9'}]}
    books = hm + cc + ph + [ch]
    for bk in books:
        bk.setdefault('aud_title', bk['title']); bk['folder'] = bk['title']
    sb = dict(A.SERIES_BOOKS)
    F.audit(books)
    assert A.SERIES_BOOKS == sb  # restored
    fl = lambda k: {f['flag'] for f in next(b for b in books if b['key'] == k)['flags']}
    assert 'series_form_inconsistent' in fl('L_h3') and 'series_form_inconsistent' not in fl('L_h1')
    assert 'title_own_part_prefix' in fl('L_c4') and 'title_own_part_prefix' not in fl('L_c1')
    assert 'sub_missing_genre_tagline' in fl('L_p7')
    assert 'sub_own_label_in_chain' in fl('L_s9')
    for bk in books: bk['tags'] = {'lock_title', 'lock_subtitle'}
    F.audit(books)
    assert not any(f['flag'] in ('series_form_inconsistent', 'title_own_part_prefix', 'sub_missing_genre_tagline', 'sub_own_label_in_chain') for b in books for f in b['flags'])
