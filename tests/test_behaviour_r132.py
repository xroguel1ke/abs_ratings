"""F629 (pre-embed check 2026-12-08): six findings of the last check before the full-library embed.
1 'Mistborn' #1 of 'The Mistborn Saga' = Audible 'The Final Empire' (title_is_series_name via the series key), 2 Percy Jackson and the
Olympians: '<hero> and the <name>' -> the bare volume name like the other volumes, 3 'Working for Bigfoot' 'The Dresden Files #1-3': a
range on a book that is no omnibus while other volumes hold those numbers, 4 Illuminae: Audible's whole cast like Gemina / Obsidio,
5 'Instrument Of Omens' -> Audible's 'Instrument of Omens' (case of a minor word, the merge step's case path), 6 Battle Mage Farmer #6:
the series' tagline when Audible gives the volume none. Forge Master (Tower #1) stays: the Tower series' form is no tagline."""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A
import abs_series as B

S = lambda *p: [{'name': n, 'sequence': q} for n, q in p]
LIB = 'L132'
SRC = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()


def _library(books):
    """books: (key, series, num, title, subtitle, audible title, audible subtitle[, narrators, audible narrators])."""
    A.SERIES_BOOKS.clear(); A.SOURCE_STATE.clear()
    for b in books:
        k, ser, q, t, s, at, asub = b[:7]
        A.SERIES_BOOKS.setdefault((LIB, ser.lower()), []).append({'key': k, 'num': q, 'title': t, 'subtitle': s, 'name': ser,
                                                                  'narr': ', '.join(b[7]) if len(b) > 7 else None})
        A.SOURCE_STATE[k] = {'aud': {'title_raw': at, 'subtitle_raw': asub, 'narrators_raw': b[8] if len(b) > 8 else []}}


# ------------------------------------------------------------------------------------------------------------------- 1 Mistborn
def test_title_is_the_series_key():
    ser = S(('The Cosmere', None), ('The Mistborn Saga', '1'), ('Mistborn, Era 1: Original Trilogy', '1'))
    aud = [{'name': 'The Mistborn Saga', 'part': '1'}, {'name': 'The Cosmere', 'part': ''}]
    assert A.title_is_series_name('Mistborn', ser, 'The Final Empire', aud)
    # controls: Audible files it under another number / not under that series; a title that is no series name
    assert not A.title_is_series_name('Mistborn', ser, 'The Well of Ascension', [{'name': 'The Mistborn Saga', 'part': '2'}])
    assert not A.title_is_series_name('Mistborn', S(('The Mistborn Saga', '1')), 'The Final Empire', [{'name': 'The Cosmere', 'part': '3'}])
    assert not A.title_is_series_name('Elantris', ser, 'The Final Empire', aud)
    # Audible's title = the name + a marketing / label tail stays (unchanged rule)
    assert not A.title_is_series_name('Mistborn', ser, 'Mistborn: Book 1', aud)
    # the old exact-name path unchanged
    assert A.title_is_series_name('Ends of Magic', S(('Ends of Magic', '4')), 'Anarchist', [{'name': 'Ends of Magic', 'part': '4'}])


# ------------------------------------------------------------------------------------------------------------------- 2 Percy Jackson
PJ = 'Percy Jackson and the Olympians'


def _pj(with_series_title=True):
    _library([('k1', PJ, '1', 'Percy Jackson and the Lightning Thief', None, 'Percy Jackson and the Lightning Thief', 'Percy Jackson, Book 1'),
              ('k2', PJ, '2', 'Percy Jackson and the Sea of Monsters', None, 'Percy Jackson and the Sea of Monsters', 'Percy Jackson, Book 2'),
              ('k3', PJ, '3', "The Titan's Curse", None, "The Titan's Curse", 'Percy Jackson and the Olympians, Book 3'),
              ('k4', PJ, '4', 'The Battle of the Labyrinth', None, 'The Battle of the Labyrinth', None),
              ('k5', PJ, '5', 'Percy Jackson and the Last Olympian', None, 'Percy Jackson and the Last Olympian', None),
              ('k6', PJ, '6', 'The Chalice of the Gods', None,
               (PJ + ': The Chalice of the Gods') if with_series_title else 'The Chalice of the Gods', None),
              ('k7', PJ, '7', 'Wrath of the Triple Goddess', None, 'Wrath of the Triple Goddess', PJ)])


def test_hero_prefix_title():
    _pj()
    assert A.hero_prefix_title629('Percy Jackson and the Lightning Thief', S((PJ, '1')), LIB, 'k1') == 'The Lightning Thief'
    assert A.hero_prefix_title629('Percy Jackson and the Last Olympian', S((PJ, '5')), LIB, 'k5') == 'The Last Olympian'
    assert A.hero_prefix_title629('The Battle of the Labyrinth', S((PJ, '4')), LIB, 'k4') is None  # bare already
    # control: no Audible '<series>: <name>' title on a library volume
    _pj(with_series_title=False)
    assert A.hero_prefix_title629('Percy Jackson and the Lightning Thief', S((PJ, '1')), LIB, 'k1') is None


def test_hero_prefix_keeps_series_that_carry_the_prefix():
    hp = 'Harry Potter and the Order'  # a series name of the '<hero> and the <X>' shape, but its volumes carry the prefix
    _library([(f'h{i}', hp, str(i), f'Harry Potter and the {t}', None, f'{hp}: Harry Potter and the {t}', None)
              for i, t in enumerate(['Stone', 'Chamber', 'Prisoner', 'Goblet'], 1)])
    assert A.hero_prefix_title629('Harry Potter and the Stone', S((hp, '1')), LIB, 'h1') is None
    # the series name does not start with '<hero> and the'
    _pj()
    assert A.hero_prefix_title629('Percy Jackson and the Lightning Thief', S(('Camp Half-Blood', '1')), LIB, 'k1') is None
    assert 'hero_prefix_title629(new_t, ser_now, lib_id, key)' in SRC


# ------------------------------------------------------------------------------------------------------------------- 3 Bigfoot
def test_range_clash():
    A.SEQ_TITLES.clear()
    A.SEQ_TITLES[(LIB, 'the dresden files', '1')] = {'storm front|B001'}
    A.SEQ_TITLES[(LIB, 'the dresden files', '1-3')] = {'working for bigfoot|B0128B9MHK'}
    aud = {'title_raw': 'Working for Bigfoot', 'subtitle_raw': None}
    assert A.range_clash629(LIB, 'The Dresden Files', '1-3', 'Working for Bigfoot', aud)
    # controls: an omnibus / box set keeps its range; no other volume holds a number of the range; a single number
    assert not A.range_clash629(LIB, 'The Dresden Files', '1-3', 'The Dresden Files Collection 1-3', aud)
    assert not A.range_clash629(LIB, 'The Dresden Files', '1-3', 'Working for Bigfoot', {'title_raw': "Dresden Files Publisher's Pack 1"})
    assert not A.range_clash629(LIB, 'The Dresden Files', '4-6', 'Working for Bigfoot', aud)
    assert not A.range_clash629(LIB, 'The Dresden Files', '1', 'Working for Bigfoot', aud)
    assert not A.range_clash629(LIB, 'The Dresden Files', '0.1-0.5', 'Working for Bigfoot', aud)
    A.SEQ_TITLES.clear()
    assert 'lib_ok_ and ver and not rng_ and range_clash629(' in SRC


# ------------------------------------------------------------------------------------------------------------------- 4 Illuminae
GEM = ['Carla Corvo', 'Lincoln Hoppe', 'MacLeod Andrews', 'Lisa Cordileone', 'Full Cast']
OBS = ['Lincoln Hoppe', 'Olivia Taylor Dudley', 'Johnathan McClain', 'Carla Corvo', 'Full Cast']


def test_sibling_casts():
    _library([('i1', 'The Illuminae Files', '1', 'Illuminae', None, 'Illuminae', None, ['Olivia Taylor Dudley'], OBS),
              ('i2', 'The Illuminae Files', '2', 'Gemina', None, 'Gemina', None, GEM, GEM),
              ('i3', 'The Illuminae Files', '3', 'Obsidio', None, 'Obsidio', None, OBS, OBS)])
    assert A.sibling_casts629(LIB, 'i1', S(('The Illuminae Files', '1')))
    # control: a sibling with only part of its Audible cast
    _library([('i1', 'The Illuminae Files', '1', 'Illuminae', None, 'Illuminae', None, ['Olivia Taylor Dudley'], OBS),
              ('i2', 'The Illuminae Files', '2', 'Gemina', None, 'Gemina', None, GEM[:2], GEM),
              ('i3', 'The Illuminae Files', '3', 'Obsidio', None, 'Obsidio', None, OBS, OBS)])
    assert not A.sibling_casts629(LIB, 'i1', S(('The Illuminae Files', '1')))
    # control: no sibling with an Audible cast (single readers) - nothing to go by
    _library([('i1', 'X', '1', 'A', None, 'A', None, ['P One'], ['P One', 'P Two', 'P Three']),
              ('i2', 'X', '2', 'B', None, 'B', None, ['P One'], ['P One'])])
    assert not A.sibling_casts629(LIB, 'i1', S(('X', '1')))
    assert "and sibling_casts629(lib_id, key, meta.get('series'))" in SRC and "'narr': md_.get('narratorName')" in SRC


# ------------------------------------------------------------------------------------------------------------------- 5 Instrument of Omens
def _rec(i, series, seq, tags=()):
    return {'id': str(i), 'lib': 'l', 'title': f't{i}', 'authors': ['Jeffrey L. Kohanek'], 'narrators': ['N'], 'series': [{'name': series, 'sequence': seq}],
            'tags': set(tags), 'media_tags': list(tags)}


def _merges(recs, pref):
    m, _ = B.find_merges(recs, {}, pref)
    return sorted((x['target'].name, sorted(s.name for s in x['members'])) for x in m)


def test_case_rename_to_audible_minor_word():
    recs = [_rec(i, 'Instrument Of Omens', str(i)) for i in range(1, 5)]
    assert _merges(recs, {'Instrument of Omens', 'Other'}) == [('Instrument of Omens', ['Instrument Of Omens'])]
    # controls: Audible's capitalised minor word, a non-minor word, the first word, another word, locked books, no Audible name
    assert _merges([_rec(i, 'The Bound and the Broken', str(i)) for i in (1, 2)], {'The Bound and The Broken'}) == []
    assert _merges([_rec(i, 'Red Rising', str(i)) for i in (1, 2)], {'Red rising'}) == []
    assert _merges([_rec(i, 'The Expanse', str(i)) for i in (1, 2)], {'the Expanse'}) == []
    assert _merges([_rec(i, 'Instrument Of Omens', str(i)) for i in (1, 2)], {'Instruments of Omens'}) == []
    assert _merges([_rec(1, 'Instrument Of Omens', '1', ('lock_series',)), _rec(2, 'Instrument Of Omens', '2')], {'Instrument of Omens'}) == []
    assert _merges(recs, None) == [] and _merges(recs, {'Instrument Of Omens'}) == []


def test_case_rename_applies_through_the_case_path():
    recs = [_rec(i, 'Instrument Of Omens', str(i)) for i in (1, 2)]
    m, _ = B.find_merges(recs, {}, {'Instrument of Omens'})
    calls = []
    ctx = {'abs_update': lambda iid, key, t, upd, old, src, *a, **k: calls.append((iid, upd.get('series'))) or True, 'dry_run': True}
    B.apply_merges(ctx, m)
    assert [c for c in calls if c[0] == '1'] == [('1', []), ('1', [{'name': 'Instrument of Omens', 'sequence': '1'}])], calls


# ------------------------------------------------------------------------------------------------------------------- 6 taglines
BMF = 'Battle Mage Farmer'


def test_sibling_tagline_when_audible_has_none():
    _library([(f'b{i}', BMF, str(i), f'T{i}', 'A Fantasy LitRPG Adventure', f'T{i}', f'A Fantasy LitRPG Adventure ({BMF}, Book {i})') for i in (1, 2, 3, 4, 5, 7, 8, 9)]
             + [('b6', BMF, '6', 'Preservation', None, 'Preservation', f'{BMF}, Book 6')])
    ser = S((BMF, '6'))
    assert A.sibling_tagline629(LIB, 'b6', ser, 'Preservation', 'Preservation', f'{BMF}, Book 6', 'English') == 'A Fantasy LitRPG Adventure'
    assert A.genre_tagline586(LIB, 'b6', ser, 'Preservation', 'Preservation', f'{BMF}, Book 6', 'English') == 'A Fantasy LitRPG Adventure'
    assert A.sibling_tagline629(LIB, 'b6', ser, 'Preservation', 'Preservation', None, 'English') == 'A Fantasy LitRPG Adventure'
    # controls: Audible's own other subtitle; Audible's title is another one
    assert A.sibling_tagline629(LIB, 'b6', ser, 'Preservation', 'Preservation', 'The Harvest Moon', 'English') is None
    assert A.sibling_tagline629(LIB, 'b6', ser, 'Preservation', 'Something Else', None, 'English') is None


def test_sibling_tagline_needs_all_siblings():
    # Tower (Forge Master): only #2 of 8 other volumes carries 'A LitRPG Adventure' - the series' form is no tagline
    _library([('t2', 'Tower', '2', 'Reforged', 'A LitRPG Adventure', 'Reforged', 'A LitRPG Adventure (The Tower Series, Book 2)')]
             + [(f't{i}', 'Tower', str(i), f'T{i}', None, f'T{i}', f'The Tower Series, Book {i}') for i in range(3, 10)]
             + [('t1', 'Tower', '1', 'Forge Master', None, 'Forge Master', 'A LitRPG Adventure (The Tower Series, Book 1)')])
    assert A.genre_tagline586(LIB, 't1', S(('Tower', '1')), 'Forge Master', 'Forge Master', 'A LitRPG Adventure (The Tower Series, Book 1)', 'English') is None
    assert A.sibling_tagline629(LIB, 't1', S(('Tower', '1')), 'Forge Master', 'Forge Master', None, 'English') is None
    # two different taglines / only 2 siblings / no genre phrase
    _library([('a1', 'Y', '1', 'A', 'A LitRPG Adventure', 'A', None), ('a2', 'Y', '2', 'B', 'A Progression Fantasy', 'B', None),
              ('a3', 'Y', '3', 'C', 'A LitRPG Adventure', 'C', None), ('a4', 'Y', '4', 'D', None, 'D', None)])
    assert A.sibling_tagline629(LIB, 'a4', S(('Y', '4')), 'D', 'D', None, 'English') is None
    _library([('a1', 'Y', '1', 'A', 'A LitRPG Adventure', 'A', None), ('a2', 'Y', '2', 'B', 'A LitRPG Adventure', 'B', None), ('a4', 'Y', '4', 'D', None, 'D', None)])
    assert A.sibling_tagline629(LIB, 'a4', S(('Y', '4')), 'D', 'D', None, 'English') is None
    _library([(f'a{i}', 'Y', str(i), f'T{i}', 'The Kingdom Falls', f'T{i}', None) for i in (1, 2, 3)] + [('a4', 'Y', '4', 'D', None, 'D', None)])
    assert A.sibling_tagline629(LIB, 'a4', S(('Y', '4')), 'D', 'D', None, 'English') is None
    A.SERIES_BOOKS.clear(); A.SOURCE_STATE.clear()
