"""Field loop titles / subtitles round 2 (user decisions 2026-12-06): F563 volume-name series, F564 SAO arc into the empty subtitle,
F565 Audible's volume subtitle like the siblings, F566 more F561 aliases, F567 tagline + own number, F568 own label after ': ',
F569 title tails (alias label, own-series tagline). Library-wide last title / subtitle step, locks respected."""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A
import abs_series as B

S = lambda *p: [{'name': n, 'sequence': q} for n, q in p]
csl = lambda s, ser, lang='English': B.clean_series_label_subtitle(s, ser, lang)
SRC = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'abs_ratings.py'), encoding='utf-8').read()
LIB = 'lib1'


def _library(books):
    """books: (key, series, num, title, subtitle, audible title, audible subtitle) -> SERIES_BOOKS / SOURCE_STATE of a listing."""
    A.SERIES_BOOKS.clear(); A.SOURCE_STATE.clear()
    for k, ser, q, t, s, at, asub in books:
        A.SERIES_BOOKS.setdefault((LIB, ser.lower()), []).append({'key': k, 'num': q, 'title': t, 'subtitle': s, 'name': ser})
        A.SOURCE_STATE[k] = {'aud': {'title_raw': at, 'subtitle_raw': asub}}


def test_f563_volume_name_series_all_volumes():
    _library([('k2', '12 Miles Below', '2', 'A House Reborn', 'A Progression Fantasy Epic', '12 Miles Below II: A House Reborn', 'A Progression Fantasy Epic'),
              ('k6', '12 Miles Below', '6', '12 Miles Below VI: The Icon of Stars', '', '12 Miles Below VI: The Icon of Stars', '12 Miles Below, Book 6')])
    ser = S(('12 Miles Below', '6'))
    assert A.volume_name_series563(LIB, 'k6', ser)
    assert A.label_prefix_volume563('12 Miles Below VI: The Icon of Stars', '', ser, '12 Miles Below VI: The Icon of Stars', None) == ('The Icon of Stars', '')
    assert A.label_prefix_volume563('Mark of the Crijik 4: The Burning Lake', '', S(('Mark of the Crijik', '4')), None, None) == ('The Burning Lake', '')
    # the bare label + the name in the subtitle, as Audible has it -> the name; the genre tagline stays as subtitle
    assert A.label_prefix_volume563('Chrysalis 4', 'Between a Rock and a Carapace: A LitRPG Adventure', S(('Chrysalis', '4')), 'Chrysalis 4',
                                    'Between a Rock and a Carapace: A LitRPG Adventure') == ('Between a Rock and a Carapace', 'A LitRPG Adventure')


def test_f563_uniform_series_and_taglines_stay():
    # Hell Divers: every volume 'Hell Divers N: Name' (no volume carries only the name) - the series' form, kept
    _library([('h2', 'Hell Divers Series', '2', 'Hell Divers II: Ghosts', '', 'Hell Divers II: Ghosts', 'Hell Divers Series, Book 2'),
              ('h3', 'Hell Divers Series', '3', 'Hell Divers III: Deliverance', '', 'Hell Divers III: Deliverance', 'Hell Divers Series, Book 3')])
    assert not A.volume_name_series563(LIB, 'h3', S(('Hell Divers Series', '3')))
    # a genre tagline is no volume name ('The House Witch 3: A Humorous Romantic Fantasy'), another number is no own label
    assert A.label_prefix_volume563('The House Witch 3: A Humorous Romantic Fantasy', '', S(('The House Witch Series', '3')), None, None) is None
    assert A.label_prefix_volume563('Mark of the Crijik 4: The Burning Lake', '', S(('Mark of the Crijik', '5')), None, None) is None
    # the bare label without the name in Audible's form (another subtitle) stays
    assert A.label_prefix_volume563('Chrysalis 4', 'Between a Rock and a Carapace', S(('Chrysalis', '4')), 'Chrysalis 4: Other', 'Other') is None
    # the call site: F563 needs the series' volume-name sibling and respects the sibling rule / lock_subtitle
    assert 'and volume_name_series563(lib_id, key, ser_now):' in SRC and "or 'lock_subtitle' not in tags) \\" in SRC


def test_f564_bare_label_series_gets_the_arc_as_subtitle():
    i = SRC.index('# F564 (user 2026-12-06')
    blk = SRC[i - 400:i + 900]
    assert "if not label_title_siblings(lib_id, key, ser_now): new_t = vol_t" in blk
    assert "abs_updates['subtitle'] = vol_t" in blk and "'lock_subtitle' not in tags" in blk


def test_f565_audible_volume_subtitle_like_the_siblings():
    _library([('o2', 'Overlord', '2', 'Overlord, Vol. 2', 'The Dark Warrior', 'Overlord, Vol. 2', 'The Dark Warrior'),
              ('o3', 'Overlord', '3', 'Overlord, Vol. 3', 'The Bloody Valkyrie', 'Overlord, Vol. 3', 'The Bloody Valkyrie'),
              ('o1', 'Overlord', '1', 'Overlord', '', 'Overlord, Vol. 1', 'The Undead King')])
    assert A.subtitle_siblings565(LIB, 'o1', S(('Overlord', '1')))
    # siblings without their Audible subtitle -> no
    _library([('r1', 'Reckoners', '1', 'Steelheart', '', 'Steelheart', 'The Reckoners, Book 1'),
              ('r2', 'Reckoners', '2', 'Firefight', '', 'Firefight', 'The Reckoners, Book 2'),
              ('r4', 'Reckoners', '4', 'Lux', '', 'Lux', 'A Texas Reckoners Novel')])
    assert not A.subtitle_siblings565(LIB, 'r4', S(('Reckoners', '4')))
    # one sibling is not enough
    _library([('a1', 'X', '1', 'One', 'Sub One', 'One', 'Sub One'), ('a2', 'X', '2', 'Two', '', 'Two', 'Sub Two')])
    assert not A.subtitle_siblings565(LIB, 'a2', S(('X', '2')))
    i = SRC.index('# F565 (field loop titles round 2)')
    blk = SRC[i:i + 3200]  # F586 (round 6) put the genre tagline branch in front
    for g in ("not re.match(r'(?i)^an?\\s', a565)", "not re.search(r'\\d|[()\\[\\]]', a565)", "{'lock_subtitle', 'lock_title'}", 'same_recording(abs_dur'):
        assert g in blk, g
    A.SERIES_BOOKS.clear(); A.SOURCE_STATE.clear()


def test_f566_more_spellings_of_the_own_series():
    assert csl('The Fallen and the Faithful, Book 3', S(('The Faithful and the Fallen', '3'))) == ''
    assert csl('Black Company Series, Book 11', S(('Chronicles of the Black Company', '11'))) == ''
    assert csl('Percy Jackson, Book 5', S(('Percy Jackson and the Olympians', '5'))) == ''
    assert csl('Harper Hall Trilogy, Volume 2', S(('Harper Hall of Pern', '2'), ('Pern', '4'))) == ''
    assert csl('The Old Kingdom, Book 6', S(('Abhorsen/The Old Kingdom', '6'))) == ''
    # sub-series / other words / another number stay
    for s, ser in [('The Last Chronicles of Thomas Covenant, Book 3', S(('The Chronicles of Thomas Covenant', '9'))),
                   ('Shadow of Terra, Book 2', S(('The Duchy of Terra', '8'))),
                   ('Percy Jackson, Book 4', S(('Percy Jackson and the Olympians', '5'))),
                   ('Kingsbridge, Book 4', S(('The Kingsbridge Novels', '0'))),
                   ('Iron Covenant, Book 1', S(('Kate Daniels', '11')))]:
        assert csl(s, ser) == s, s


def test_f567_tagline_with_own_number():
    assert csl('A LitRPG Adventure, Book 1', S(('Second Chance Swordsman', '1'))) == 'A LitRPG Adventure'
    assert csl('A Xianxia Cultivation Series, Book 1', S(('A Thousand Li', '1'))) == 'A Xianxia Cultivation Series'
    assert csl('Book 6: A Deck-Building LitRPG', S(('All the Skills', '6'))) == 'A Deck-Building LitRPG'
    assert csl('The Ripple System, Book 1 (A Fantasy LitRPG Series)', S(('The Ripple System', '1'))) == 'A Fantasy LitRPG Series'
    assert csl('An Amina al-Sirafi Adventure, Book Two', S(('Amina al-Sirafi', '2'))) == ''
    # another number, a tagline of a series with another number, no tagline: unchanged
    assert csl('A LitRPG Adventure, Book 2', S(('Second Chance Swordsman', '1'))) == 'A LitRPG Adventure, Book 2'
    sh = S(('The Original Shannara Trilogy', '1'), ('Shannara (Chronological Order)', '11'))
    assert csl('The Shannara Series, Book 1', sh) == 'The Shannara Series, Book 1'
    assert csl('A Novel (Kingsbridge, Book 5)', S(('The Kingsbridge Novels', '4'))) == 'A Novel (Kingsbridge, Book 5)'


def test_f568_own_label_after_colon():
    assert csl('Dragonlady of Pern: Dragonriders of Pern, Book 7', S(('Pern', '7'))) == 'Dragonlady of Pern'
    cc = S(('Companions Codex', '2'), ('Legend of Drizzt', '29'))
    assert csl('Legend of Drizzt: Companions Codex, Book 2', cc) == ''
    assert csl('Legend of Drizzt: Companions Codex, Book I', S(('Companions Codex', '1'), ('Legend of Drizzt', '28'))) == ''
    # sub-series labels (not an ABS series of the book), another number: unchanged. F578 (user 2026-12-07, confirmation round 2): a
    # one-word head is the universe in front of the own series label ('Warformed: Stormweaver, Book 2') -> '' (tests/test_behaviour_r99.py)
    assert csl('Warformed: Stormweaver, Book 2', S(('Stormweaver Series', '2'))) == ''
    for s, ser in [('Legend of Drizzt: Dark Elf Trilogy, Book 3', S(('Legend of Drizzt', '3'))),
                   ('Legend of Drizzt: Homecoming, Book I', S(('Legend of Drizzt', '31'))),
                   ('New Era Online: Life Reset, Book 3', S(('New Era Online', '3'))),
                   ('Dragonlady of Pern: Dragonriders of Pern, Book 7', S(('Pern', '6'))),
                   ('Tales from Alagaësia, Volume 1: Eragon', S(('Tales from Alagaesia', '1')))]:
        assert csl(s, ser) == s, s


def test_f569_title_tails():
    f = A.title_series_tail
    assert f('Dragonsong: Harper Hall Trilogy, Volume 1', S(('Harper Hall of Pern', '1'), ('Pern', '3')), 'Dragonsong: Harper Hall Trilogy, Volume 1') == 'Dragonsong'
    assert f('Antimatter Blues: A Mickey7 Novel', S(('Mickey7', '2')), 'Antimatter Blues: A Mickey7 Novel') == 'Antimatter Blues'
    assert B.series_tagline558('A Mickey7 Novel', S(('Mickey7', '2')))
    assert not B.series_tagline558('A Mickey8 Novel', S(('Mickey7', '2')))
    # kept: the series name alone after ':' (no tagline form), another number, a genre tagline
    assert f('Children of Time, Book 1: Children of Time', S(('Children of Time', '1')), 'Children of Time') is None
    assert f('Dragonsong: Harper Hall Trilogy, Volume 2', S(('Harper Hall of Pern', '1')), None) is None
    assert f('Antimatter Blues: A Humorous Novel', S(('Mickey7', '2')), None) is None


def test_fl1_r1_skipped_books_are_cleaned_by_the_rules():
    # fl1-r1 (2026-12-06) did not write these three: their keys were not in the run's book list (all three titles hold an apostrophe)
    assert csl("An Old Man's War Novel", S(('Old Man’s War', '4'))) == ''
    assert csl('Dragonriders of Pern, Book 18', S(('Pern', '18'))) == ''
    assert csl('The First Book of Nampeshiweisit', S(('Nampeshiweisit', '1'))) == ''
