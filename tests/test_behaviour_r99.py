"""Field loop TITLES round 5 (confirmation round 2, user 2026-12-07): F577 own-series label with the series' number RANGE as subtitle,
F578 '<universe>: <own series>, Book N' subtitle, F579 genre tagline in the TITLE -> subtitle (library-wide, also in brackets),
F580 narrator / edition marker at the end of the title; audit error groups in tools/field_audit_titles.py."""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))
import abs_ratings as A
import abs_series as B
from test_shadow_p1 import run_book, _product, last

S = lambda *p: [{'name': n, 'sequence': q} for n, q in p]
csl = lambda s, ser: B.clean_series_label_subtitle(s, ser, 'English')
AM = 'Legend of the Arch Magus'


def test_f577_range_label_goes():
    for sub, q in (('Legend of the Arch Magus, Book 11-12', '11-12'), ('Legend of the Arch Magus, Books 13 and 14', '13-14'),
                   ('Legend of the Arch Magus, Book 1, 2', '1-2'), ('Books 7-8', '7-8'), ('Legend of the Arch Magus, Books 9-10', '9-10')):
        assert B.range_label577(sub, S((AM, q))), sub
        assert csl(sub, S((AM, q))) == '', sub
    assert csl('The Beginning After the End, Book 3, 4', S(('The Beginning After the End', '3-4'))) == ''


def test_f577_guards():
    assert csl('Book 3, 4', S(('Discworld', '3'))) == 'Book 3, 4'  # a single series number: no range of the book
    assert not B.range_label577('Legend of the Arch Magus, Book 11-12', S((AM, '13-14')))  # another range
    assert not B.range_label577('Other Series, Book 11-12', S((AM, '11-12')))  # another series
    assert not B.range_label577('A LitRPG Adventure Bundle', S(('Blessed Time', '1-4')))
    # F577 itself needs the range in the series field; F608 (field loop titles round 12, tests/test_behaviour_r106.py) clears this pack label
    assert not B.range_label577('Die Chroniken von Waldsee Trilogie 1-3', S(('Die Chroniken von Waldsee', None)))
    assert csl('Die Chroniken von Waldsee Trilogie 1-3', S(('Die Chroniken von Waldsee', None))) == ''
    # the pack's title keeps its prefix (F574 never cuts packs)
    assert A.own_prefix_title574("Legend of the Arch Magus: Publisher's Pack 6", S((AM, '11-12'))) is None


def test_f578_universe_prefixed_own_label():
    assert csl('Warformed: Stormweaver, Book 2', S(('Stormweaver Series', '2'))) == ''
    # kept: another number, sub-series labels, a real 2+ word subtitle before the label (F568), a digit in the head
    for s, ser in (('Warformed: Stormweaver, Book 2', S(('Stormweaver Series', '3'))),
                   ('Legend of Drizzt: Dark Elf Trilogy, Book 3', S(('Legend of Drizzt', '3'))),
                   ('Legend of Drizzt: Homecoming, Book I', S(('Legend of Drizzt', '31'))),
                   ('New Era Online: Life Reset, Book 3', S(('New Era Online', '3'))),
                   ('Dragonlady: Of Pern - Book 7', S(('Pern', '7'))),  # a volume name before a loose label (only Audible's ', Book N' form)
                   ('Tales from Alagaësia, Volume 1: Eragon', S(('Tales from Alagaesia', '1')))):
        assert csl(s, ser) == s, s
    assert csl('Dragonlady of Pern: Dragonriders of Pern, Book 7', S(('Pern', '7'))) == 'Dragonlady of Pern'  # F568 as before


def test_goldens_follow_the_new_rules():
    import json
    d = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'synthetic')
    for n, k, t in ((74, 'syn-74-en25', 'Down Among the Deadman'), (93, 'syn-93-en63', 'Knight Life'), (90, 'syn-90-en18', 'Bunnygirls'),
                    (104, 'syn-104-en12', 'Tangled Truths'), (108, 'syn-108-en27', 'Succubus Forest 3')):
        e = json.load(open(os.path.join(d, f'batch_{n}.json'), encoding='utf-8'))['expected']
        assert next(v for kk, v in e.items() if kk.endswith('_' + k))['expect_title'] == t, k


def test_f579_title_tagline_helper():
    f = A.title_tagline579
    assert f('Stars Awoken (A LitRPG Apocalypse)') == ('Stars Awoken', 'A LitRPG Apocalypse')
    assert f('The House Witch: A Humorous Romantic Fantasy') == ('The House Witch', 'A Humorous Romantic Fantasy')
    assert f('Axiom: A Divine Dungeon Series') == ('Axiom', 'A Divine Dungeon Series')
    assert f('A Thousand Li: The Third Cut: A Xianxia Cultivation Novel') == ('A Thousand Li: The Third Cut', 'A Xianxia Cultivation Novel')
    for t in ('The Sword of Kaigen: A Theonite War Story', 'Spirit Hunter', 'We Are Legion (We Are Bob)', 'A LitRPG Adventure',
              'Rivers of London (Midnight Riot)', 'Antimatter Blues: A Mickey7 Novel', 'Chrysalis 4: Between a Rock and a Carapace'):
        assert f(t) is None, t


def test_f580_title_edition_marker():
    f = A.title_edition580
    for t, r in (('Harry Potter and the Prisoner of Azkaban (Narrated by Stephen Fry)', 'Harry Potter and the Prisoner of Azkaban'),
                 ('Transcendence (Dramatized Adaptation)', 'Transcendence'), ('Witch King (Unabridged)', 'Witch King'),
                 ('Dune (Full Cast)', 'Dune'), ('Harry Potter and the Goblet of Fire (Full-Cast Edition)', 'Harry Potter and the Goblet of Fire'),
                 ('Fire & Blood (HBO Tie-in Edition)', 'Fire & Blood'), ('Station Eleven (Television Tie-In)', 'Station Eleven'),
                 ('Dragon Day (Binaural)', 'Dragon Day'), ('Lock In (Narrated by Wil Wheaton)', 'Lock In')):
        assert f(t) == r, t
    for t in ('The Wandering Inn (Rewrite)', 'We Are Legion (We Are Bob)', 'Rivers of London (Midnight Riot)', '(Full Cast)',
              'The Full Cast Recording of X', 'Dune (Abridged)', 'Enemy A[n]t the Gates'):
        assert f(t) is None, t


def test_f579_f580_library_book_end_to_end():
    p = _product('B0R99T0001', 'Stars Awoken (A LitRPG Apocalypse)', ['Tao Wong'], ['Ryan Kennard Burke'], 700, sub='The System Apocalypse, Book 7',
                 series=[('The System Apocalypse', '7', 'S991')])
    c = run_book('Tao Wong/The System Apocalypse/07 - Stars Awoken {Ryan Kennard Burke}',
                 {'title': 'Stars Awoken (A LitRPG Apocalypse)', 'authors': [{'name': 'Tao Wong'}], 'narrators': ['Ryan Kennard Burke'], 'asin': p['asin'],
                  'series': [{'id': 's991', 'name': 'The System Apocalypse', 'sequence': '7'}]}, p, new=False)
    assert last(c, 'title') == 'Stars Awoken' and last(c, 'subtitle') == 'A LitRPG Apocalypse', c
    p = _product('B0R99T0002', 'The House Witch: A Humorous Romantic Fantasy', ['Delemhach'], ['Kelsey Navarro'], 700, sub='The House Witch, Book 1',
                 series=[('The House Witch Series', '1', 'S992')])
    c = run_book('Delemhach/The House Witch/01 - The House Witch {Kelsey Navarro}',
                 {'title': 'The House Witch: A Humorous Romantic Fantasy', 'authors': [{'name': 'Delemhach'}], 'narrators': ['Kelsey Navarro'], 'asin': p['asin'],
                  'series': [{'id': 's992', 'name': 'The House Witch Series', 'sequence': '1'}]}, p, new=False)
    assert last(c, 'title') == 'The House Witch' and last(c, 'subtitle') == 'A Humorous Romantic Fantasy', c
    t = 'Harry Potter and the Prisoner of Azkaban (Narrated by Stephen Fry)'
    p = _product('B0R99T0003', t, ['J.K. Rowling'], ['Stephen Fry'], 700, series=[('Harry Potter (Narrated by Stephen Fry)', '3', 'S993')])
    c = run_book('J.K. Rowling/Harry Potter/03 - Prisoner of Azkaban {Stephen Fry}',
                 {'title': t, 'authors': [{'name': 'J.K. Rowling'}], 'narrators': ['Stephen Fry'], 'asin': p['asin'],
                  'series': [{'id': 's993', 'name': 'Harry Potter (Narrated by Stephen Fry)', 'sequence': '3'}]}, p, new=False)
    assert last(c, 'title') == 'Harry Potter and the Prisoner of Azkaban', c
    assert not any('series' in u for _, u in c if u.get('series') and 'Narrated by' not in str(u['series']))  # series field untouched


def test_f577_f578_library_book_end_to_end():
    p = _product('B0R99T0004', "Legend of the Arch Magus: Publisher's Pack 6", ['Michael Head'], ['Jim Dale'], 1400, sub='Legend of the Arch Magus, Book 11-12',
                 series=[(AM, '11-12', 'S994')])
    c = run_book("Michael Head/Legend of the Arch Magus/11-12 - Publisher's Pack 6 {Jim Dale}",
                 {'title': "Legend of the Arch Magus: Publisher's Pack 6", 'subtitle': 'Legend of the Arch Magus, Book 11-12', 'authors': [{'name': 'Michael Head'}],
                  'narrators': ['Jim Dale'], 'asin': p['asin'], 'series': [{'id': 's994', 'name': AM, 'sequence': '11-12'}]}, p, new=False)
    assert last(c, 'subtitle') == '' and last(c, 'title') in (None, "Legend of the Arch Magus: Publisher's Pack 6"), c
    p = _product('B0R99T0005', 'Fire and Song', ['Dawn Chapman'], ['Emma Bering'], 700, sub='Warformed: Stormweaver, Book 2', series=[('Stormweaver Series', '2', 'S995')])
    c = run_book('Dawn Chapman/Stormweaver/02 - Fire and Song {Emma Bering}',
                 {'title': 'Fire and Song', 'subtitle': 'Warformed: Stormweaver, Book 2', 'authors': [{'name': 'Dawn Chapman'}], 'narrators': ['Emma Bering'],
                  'asin': p['asin'], 'series': [{'id': 's995', 'name': 'Stormweaver Series', 'sequence': '2'}]}, p, new=False)
    assert last(c, 'subtitle') == '', c


def test_locks_respected():
    t = 'Transcendence (Dramatized Adaptation)'
    p = _product('B0R99T0006', t, ['R.A. Salvatore'], ['Full Cast'], 700, series=[('The DemonWars Saga', '6', 'S996')])
    meta = {'title': t, 'authors': [{'name': 'R.A. Salvatore'}], 'narrators': ['Full Cast'], 'asin': p['asin'],
            'series': [{'id': 's996', 'name': 'The DemonWars Saga', 'sequence': '6'}]}
    c = run_book('R.A. Salvatore/DemonWars/06 - Transcendence {Full Cast}', meta, p, new=False)
    assert last(c, 'title') == 'Transcendence', c
    orig = A.item_tags
    A.item_tags = lambda it: ['lock_title']
    try: c = run_book('R.A. Salvatore/DemonWars/06 - Transcendence {Full Cast}', meta, dict(p, asin='B0R99T0007'), new=False)
    finally: A.item_tags = orig
    assert last(c, 'title') is None, c
    p = _product('B0R99T0008', 'Axiom: A Divine Dungeon Series', ['Dakota Krout'], ['Vincent Mai'], 700, series=[("Artorian's Archives", '1', 'S997')])
    meta = {'title': 'Axiom: A Divine Dungeon Series', 'authors': [{'name': 'Dakota Krout'}], 'narrators': ['Vincent Mai'], 'asin': p['asin'],
            'series': [{'id': 's997', 'name': "Artorian's Archives", 'sequence': '1'}]}
    A.item_tags = lambda it: ['lock_subtitle']  # F579 never moves the tagline out of the title when the subtitle cannot take it
    try: c = run_book("Dakota Krout/Artorian's Archives/01 - Axiom {Vincent Mai}", meta, p, new=False)
    finally: A.item_tags = orig
    assert last(c, 'title') is None and last(c, 'subtitle') is None, c


def test_audit_groups():
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'tools'))
    import field_audit_titles as F
    for g in ('sub_own_label_range', 'sub_universe_own_label', 'title_genre_tagline', 'title_edition_marker'):
        assert F.JUDGEMENT[g][0] == 'error', g
    base = {'key': 'k', 'aud_series': [], 'aud_sub': None, 'aud_domain': 'com', 'tags': set(), 'language': 'English'}
    cases = (({'title': 'Stars Awoken (A LitRPG Apocalypse)', 'subtitle': '', 'series': [{'id': 's', 'name': 'The System Apocalypse', 'sequence': '7'}]}, 'title_genre_tagline'),
             ({'title': 'Lock In (Narrated by Wil Wheaton)', 'subtitle': '', 'series': [{'id': 's', 'name': 'Lock In Series', 'sequence': '1'}]}, 'title_edition_marker'),
             ({'title': "Legend of the Arch Magus: Publisher's Pack 4", 'subtitle': 'Books 7-8', 'series': [{'id': 's', 'name': AM, 'sequence': '7-8'}]}, 'sub_own_label_range'),
             ({'title': 'Fire and Song', 'subtitle': 'Warformed: Stormweaver, Book 2', 'series': [{'id': 's', 'name': 'Stormweaver Series', 'sequence': '2'}]}, 'sub_universe_own_label'))
    for b, g in cases:
        bk = {**base, **b, 'aud_title': b['title'], 'folder': b['title']}
        F.audit([bk])
        assert g in {f['flag'] for f in bk['flags']}, (g, bk['flags'])
        bk = {**bk, 'tags': {'lock_title', 'lock_subtitle'}}
        F.audit([bk])
        assert g not in {f['flag'] for f in bk['flags']}, g
