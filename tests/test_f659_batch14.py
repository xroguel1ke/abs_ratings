"""F659 (corpus batch 14, manual review of 300 fresh imports review300_g11, run g11b; and the first run over the 'Non-Fiction
Audiobooks' library, 73 books): label-vs-series matching with kind words / tag brackets / 'Vol N of M' / an unnumbered series, '<X> (<X> 1)',
radio-play sub-series forms, German blurb lines, garbled series names, edition text in titles, children's shelf cross-listings, comedian
memoirs with a bare root, CamelCase pen names - and the conservative Non-Fiction rules (no overwrite from an unconfirmed product or another
recording, the ISBN field's other ASIN kept, folder author first, Dr. prefix, Great Courses, category tags, VSI)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/f659_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402


def ser(name, q):
    return [{'name': name, 'sequence': q}]


def aud(name, q):
    return [{'name': name, 'part': q}]


def test_label_subtitles():
    nbs = A.new_book_subtitle
    assert nbs('Deepest Dungeon, Book 1 (LitRPG)', ser('Deepest Dungeon', '1'), aud('Deepest Dungeon', '1'), 'english', 'Dungeons of Strata') == ''
    assert nbs('In Darkness Series, Book 3', ser('In Darkness', ''), aud('In Darkness', ''), 'english', 'Deception in Darkness') == ''
    assert nbs('A Jonathan Hunt Thriller, Book 8 (Jonathan Hunt Thriller Series)', ser('Jonathan Hunt', '8'), aud('Jonathan Hunt', '8'), 'english', 'X') == ''
    assert nbs('Untouched Vol 2 of 6', ser('Untouched', '2'), aud('Untouched', '2'), 'english', 'Their Twisted Rules') == ''
    assert nbs('A DC Ruth Hunter Murder Case Book 2', ser('DC Ruth Hunter Murder Files', '2'), aud('DC Ruth Hunter Murder Files', '2'), 'english', 'X') == ''
    assert nbs('Die Allianz [The Alliance, Book 4]', ser('The Die Allianz', '4'), aud('The Die Allianz', '4'), 'german', 'Sabers Herausforderung') == ''
    # another number / another series stays
    assert nbs('Deepest Dungeon, Book 2 (LitRPG)', ser('Deepest Dungeon', '1'), aud('Deepest Dungeon', '1'), 'english', 'X') != ''
    assert A.label659('Shadow of Terra, Book 2', ser('The Duchy of Terra', '8')) is None
    assert A.label659('Jonathan Hunt Thriller, Book 9', ser('Jonathan Hunt', '8')) is None
    assert A.label_num659(('In Darkness Series, Book 3', 'Deception in Darkness'), {'name': 'In Darkness', 'sequence': ''}) == '3'
    assert A.label_num659(('A Novel',), {'name': 'In Darkness', 'sequence': ''}) is None


def test_title_labels():
    tst = lambda t, s: A.title_series_tail(t, s, None, new650=True)
    assert tst('The Verdant Cage (The Verdant Cage 1)', ser('The Verdant Cage', '1')) == 'The Verdant Cage'
    assert tst('The Verdant Cage (The Verdant Cage 2)', ser('The Verdant Cage', '1')) is None
    assert tst('The Desert Reckoning: A Jonathan Hunt Thriller Book 10 (Jonathan Hunt Thriller Series)', ser('Jonathan Hunt', '10')) == 'The Desert Reckoning'
    assert tst('The Razor Gang Murder: A DC Ruth Hunter Murder Case Book 2', ser('DC Ruth Hunter Murder Files', '2')) == 'The Razor Gang Murder'
    assert tst('Deep Impact: An M/M Hurt Comfort Romance (Guardians Book 4)', ser('Wrecked: Guardians', '4')) == 'Deep Impact: An M/M Hurt Comfort Romance'
    assert tst('Girl out of Time: Book 3', ser('Time Jumper Series', '3')) == 'Girl out of Time'
    assert tst('Girl out of Time: Book 3', ser('Time Jumper Series', '4')) is None
    # library check / corpus: light-novel volumes, plain '<series>, Book N' tails, heads that are the series stay with the older rules
    assert tst('Forge of Destiny: Volume 2', ser('Destiny Cycle', '2')) is None
    assert tst('Reborn as a Space Mercenary: I Woke Up Piloting the Strongest Starship! Vol. 6',
               ser('Reborn as a Space Mercenary: I Woke Up Piloting the Strongest Starship!', '6')) is None
    assert A.title_label659('Theft of Decks 3: Theft of Decks, Book 3', ser('Theft of Decks', '3')) is None  # the older rules decide
    assert A.title_label659('Defiance of the Fall 5: A LitRPG Adventure (Defiance of the Fall, Book 5)', ser('Defiance of the Fall', '5')) is None
    assert tst('Rapid German: Volume 2', ser('BK_EWUK_000022', '2')) is None
    # library titles are not cut (new650 off)
    assert A.title_series_tail('The Verdant Cage (The Verdant Cage 1)', ser('The Verdant Cage', '1')) is None


def test_radio_play_forms():
    tst = lambda t, s: A.title_series_tail(t, s, None, new650=True)
    assert tst('Bibi Blocksberg, Bibi erzählt, Folge 13: Schneegeschichten', ser('Bibi Blocksberg erzählt - Kurzhörspiel', '13.1-3')) == 'Schneegeschichten'
    assert tst('Benjamin Blümchen, Benjamin Minis, Folge 1: Hallo Lea!', ser('Benjamin Blümchen Minis', '1')) == 'Hallo Lea!'
    assert tst('Benjamin Blümchen, Benjamin Minis, Folge 2: Hallo Lea!', ser('Benjamin Blümchen Minis', '1')) is None
    assert tst('Die Schule der magischen Tiere ermittelt: Die Erdbeer-Spur (Folge 8)', ser('Die Schule der magischen Tiere ermittelt Neuausgabe', '8')) == 'Die Erdbeer-Spur'
    assert tst('Die Schule der magischen Tiere ermittelt: Die Erdbeer-Spur (Folge 8)', ser('Die Schule der magischen Tiere ermittelt Neuausgabe', '9')) is None


def test_series_names_and_titles():
    assert A.series_name_fix659('The Die Allianz', ('Die Allianz [The Alliance, Book 4]',)) == 'Die Allianz'
    assert A.series_name_fix659("Die Besessenheit des [Fae's Captive]", ("Die Besessenheit des Fee 1 [Fae's Captive, Book 1]",)) == 'Die Besessenheit des Fee'
    assert A.series_name_fix659('BK_EWUK_000022') == ''
    assert A.series_name_fix659('The Expanse', ('Book 1',)) is None
    assert A.series_name_fix659('Die Chroniken von', ()) is None
    assert A.title_tail653('Stranger Things: Finsternis DIE OFFIZIELLE DEUTSCHE AUSGABE – ein NETFLIX-Original') == 'Stranger Things: Finsternis'
    assert A.title_tail653('Die grauen Engel (Hörbuch)') == 'Die grauen Engel'
    assert A.title_tail653('Das Hörbuch der Natur') == 'Das Hörbuch der Natur'


def test_blurb_lines():
    assert S.shop_cut642('Der mitreißende Roman der Musiker Jan Müller (Tocotronic) und Rasmus Engler', 'german') == ''
    assert S.shop_cut642('Eine bewegende und berührende Liebesgeschichte in der Provence – der große Sommerbestseller', 'german') == ''
    assert S.shop_cut642('Roman über eine Musikerfamilie', 'german') != ''


def test_genres():
    kids = [["Children's Audiobooks", 'Animals & Nature', 'Animals', 'Dogs'], ['Home & Garden', 'Pets & Animal Care'],
            ['Science & Engineering', 'Science', 'Biological Sciences', 'Animals'], ['Sports & Outdoors', 'Outdoors & Nature']]
    assert S.kids_xlist659(kids, 'Dog Training Book Bundle for Pack Leaders: Volumes 1-3 | The Cesar Millan & Konrad Lorenz Revolution') == kids[1:]
    assert S.kids_xlist659(kids, 'Dog Training for Kids') == kids  # names its audience
    wut = [["Children's Audiobooks", 'Growing Up & Facts of Life', 'Social Skills'],
           ['Relationships, Parenting & Personal Development', 'Parenting & Families', 'School-Age Children'],
           ['Relationships, Parenting & Personal Development', 'Relationships']]
    assert S.kids_xlist659(wut, 'Wenn die Wut brüllt') == wut  # the parenting shelf is the children's book's cross-listing
    horse = [['Children\'s Audiobooks', 'Literature & Fiction', 'Animals'], ['Home & Garden', 'Pets & Animal Care', 'Horses'], ['Science & Engineering', 'Science']]
    assert S.kids_xlist659(horse, 'Septembersturm | Pferdeinternat Bachhaupt 1') == horse  # 2 adult ladders are not enough (corpus train)
    assert S.comedy_memoir658([['Sports & Outdoors', 'Tennis'], ['Comedy & Humor', 'Performing Arts'], ['Comedy & Humor', 'Biographies & Memoirs']]) == \
        [['Sports & Outdoors', 'Tennis'], ['Biographies & Memoirs'], ['Arts & Entertainment', 'Performing Arts']]
    assert S.comedy_memoir658([['Biographies & Memoirs'], ['Comedy & Humor', 'Performing Arts']]) == [['Biographies & Memoirs'], ['Arts & Entertainment', 'Performing Arts']]
    lad = [['Romance', 'Contemporary'], ['Comedy & Humor', 'Performing Arts'], ['Comedy & Humor', 'Biographies & Memoirs']]
    assert S.comedy_memoir658(lad) == lad  # fiction: unchanged


def test_authors():
    recs = [{'authors': ['TheFirstDefier'], 'series': [], 'title': 'A', 'narrators': [], 'tags': set()}] + \
           [{'authors': ['Thefirstdefier'], 'series': [], 'title': f'B{i}', 'narrators': [], 'tags': set()} for i in range(4)]
    fixes, _, _ = S.find_author_fixes(recs)
    assert fixes == {'Thefirstdefier': 'TheFirstDefier'}
    recs = [{'authors': ['Neil deGrasse Tyson'], 'series': [], 'title': 'A', 'narrators': [], 'tags': set()},
            {'authors': ['Neil DeGrasse Tyson'], 'series': [], 'title': 'B', 'narrators': [], 'tags': set()},
            {'authors': ['Neil deGrasse Tyson'], 'series': [], 'title': 'C', 'narrators': [], 'tags': set()}]
    assert S.find_author_fixes(recs)[0] == {'Neil DeGrasse Tyson': 'Neil deGrasse Tyson'}  # both CamelCase: the majority as before
    recs = [{'authors': ['Dr. Elen Feuerriegel'], 'series': [], 'title': 'A', 'narrators': [], 'tags': set()},
            {'authors': ['Dr Paul Goldsmith'], 'series': [], 'title': 'B', 'narrators': [], 'tags': set()},
            {'authors': ['Dr. Seuss'], 'series': [], 'title': 'C', 'narrators': [], 'tags': set()}]
    # F659b: no library-wide 'Dr' rename (existing library authors need the user's OK; regress merge batches 10/11 'Dr Tom Smith')
    assert S.find_author_fixes(recs)[0] == {}
    assert S.HONORIFIC659_RE.sub('', 'Dr Paul Goldsmith') == 'Paul Goldsmith' and S.HONORIFIC659_RE.sub('', 'Dr. Seuss') == 'Dr. Seuss'
    assert A.publisher_credit('The Great Courses', 'The Teaching Company') and not A.publisher_credit('Carol Symes', 'The Great Courses')
    item = {'relPath': 'Neil deGrasse Tyson/Origins, Revised and Updated {JD Jackson}'}
    assert A.folder_lead659(item, ['Neil deGrasse Tyson', 'Donald Goldsmith'])
    assert not A.folder_lead659(item, ['Donald Goldsmith', 'Neil deGrasse Tyson'])
    assert not A.folder_lead659({'relPath': 'Origins'}, ['Neil deGrasse Tyson'])


def test_unconfirmed_product():
    p = {'authors_raw': [], 'narrators_raw': [], 'runtime_sec': 3180}
    assert A.unconfirmed659(['James Johnson'], ['Jerome Ferguson'], p)
    assert not A.unconfirmed659(['James Johnson'], ['Jerome Ferguson'], dict(p, authors_raw=['James Johnson']))
    assert not A.unconfirmed659(['X Y'], ['Jerome Ferguson'], dict(p, narrators_raw=['Jerome Ferguson']))
    assert not A.unconfirmed659(['Jerome Ferguson'], [], dict(p, authors_raw=['Jerome Ferguson']))
    assert not A.unconfirmed659(['A B'], [], None)


def test_vsi_and_collections():
    assert A.RE_VSI_SUB659.fullmatch('A Very Short Introduction') and A.RE_VSI_SUB659.fullmatch('A Very Short Introduction (Very Short Introductions)')
    assert not A.RE_VSI_SUB659.fullmatch('A Very Short Introduction to Physics')
    assert S.publisher_collection659('Very Short Introductions', [51, 88, 709])
    assert S.publisher_collection659('Some Series', [3, 250, 400])
    assert not S.publisher_collection659('Perry Rhodan', list(range(1, 40)))
    assert not S.publisher_collection659('Discworld', [1, 2, 5, 41])


def test_hardcover_main_title():
    A.HC_CTX['lang'] = 'English'
    book = {'title': "Nature's Last Dance: Tales of Wonder in an Age of Extinction", 'author_names': ['Natalie Kyriacou']}
    ok, score, why = A.hc_acceptable(["Nature's Last Dance"], ['Natalie Kyriacou'], book, 0.85, pure=True)
    assert score >= 0.85, why
    ok2, score2, _ = A.hc_acceptable(["Nature's Last Dance"], ['Someone Else'], book, 0.85, pure=True)
    assert not ok2
    _, score3, _ = A.hc_acceptable(["Nature's Last Dance: Another Subtitle"], ['Natalie Kyriacou'], book, 0.85, pure=True)
    assert score3 < 0.85  # our own subtitle: no main-title shortcut
    bundle = {'title': "Crown Vic: Ray Boyd isn't Stupid / Occasional Risk", 'author_names': ['Lee Goldberg']}
    assert A.hc_acceptable(['Crown Vic'], ['Lee Goldberg'], bundle, 0.85, pure=True)[1] < 0.85  # a bundle, hand-checked batch 51
    A.HC_CTX['lang'] = 'German'
    assert A.hc_acceptable(['So dunkel der Wald'], ['Michaela Kastel'], {'title': 'So dunkel der Wald: Thriller', 'author_names': ['Michaela Kastel']}, 0.85, pure=True)[1] < 0.85
