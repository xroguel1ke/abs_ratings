"""F654 (corpus batch 9, manual review of 300 fresh imports review300_g6, run g6b): an unnumbered own series name in front of a
subtitle-shaped rest keeps the name, UTF-8 mojibake is repaired (no code-page misfire), '(Buch N)' with the own number, the radio-play label
bracket in the middle, '<tagline>: <own series> -Serie N', duplicate / joined credit names, '(Annotated)', ': (<tagline>)', '(German
Editon)', 'creator' / 'div.' / '<words> Series' credits, and all-caps English titles of new books."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/f654_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402

SRC = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'abs_ratings.py'), encoding='utf-8').read()


def ser(name, q):
    return [{'name': name, 'sequence': q}]


def test_unnumbered_series_name_kept():
    raw = "The New Father: A Dad's Guide to the First Year (New Father Series)"
    assert A.own_title_series652('New Father', raw)
    assert A.own_title_series652('The Leadership Alchemy Series', 'Leadership Alchemy: Essential Truths (The Leadership Alchemy Series)')
    assert not A.own_title_series652('Other', raw)
    assert A.unnum_desc_rest654("The New Father: A Dad's Guide to the First Year")
    assert A.unnum_desc_rest654('Wings of Fire: A Guide to the Dragon World')
    assert A.unnum_desc_rest654('The Land of Stories: A Treasury of Classic Fairy Tales')
    for t in ('The Sleeping World: Singing with a Humpback Whale', 'Star Wars: Padawan\'s Pride', 'Guts & Glory: The American Civil War',
              'Listen In: A Conversation with Zarna Garg', 'Ladybird Audio Adventures: Rainforests'):
        assert not A.unnum_desc_rest654(t), t
    assert A.unnum_prefix_split652("The New Father: A Dad's Guide to the First Year", ser('New Father', None)) == \
        ('The New Father', "A Dad's Guide to the First Year")
    assert 'or unnum_desc_rest654(new_t)' in SRC


def test_mojibake():
    assert A.title_tail652('Spanisch lernen fÃ¼r AnfÃ¤nger und Fortgeschrittene') == 'Spanisch lernen für Anfänger und Fortgeschrittene'
    assert A.title_tail652('El Ballet Folkl¢rico') == 'El Ballet Folklórico'  # the code-page fix still works
    assert A.mojibake654('SÃO PAULO') == 'SÃO PAULO'  # a real 'Ã' does not re-decode
    assert A.mojibake654('Donâ€™t Stop') == 'Don’t Stop'
    assert A.mojibake654('Für Anfänger') == 'Für Anfänger'


def test_own_number_bracket():
    assert A.own_num_bracket654('Die Reise des Wächters (Buch 1)', ser('Die Reise des Wächters', '1')) == 'Die Reise des Wächters'
    assert A.own_num_bracket654('Der letzte Paladin (Buch 4)', ser('Der letzte Paladin', '4')) == 'Der letzte Paladin 4'  # F655: '<series> N' for N > 1
    assert A.own_num_bracket654('Manifesting Money Hypnosis (Book 5)', ser('Manifesting Money Hypnosis', '5')) == 'Manifesting Money Hypnosis 5'
    assert A.own_num_bracket654('Der letzte Paladin (Buch 4)', ser('Der letzte Paladin', '3')) is None  # another number
    assert A.own_num_bracket654('LIFE INSURANCE FOR BEGINNERS (Book 1)', []) is None  # no series
    assert A.own_num_bracket654('Sunset (Part 2 of 2)', ser('Sunset', '2')) is None
    assert A.own_num_bracket654('Sunset (1 of 2)', ser('Sunset', '1')) is None


def test_title_tails():
    c = A.title_edition_cut639
    assert c('All Quiet on the Western Front (Annotated)', 'English') == 'All Quiet on the Western Front'
    assert c('Pride and Prejudice (Illustrated)', 'English') == 'Pride and Prejudice'
    assert c('Die Werkel-Ferkel (Das Original-Hörspiel zur TV-Serie), Folge 2', 'German') == 'Die Werkel-Ferkel, Folge 2'
    assert c('Monster High - New Animated (Das Original-Hörspiel zur TV-Serie), Folge 3', 'German') == 'Monster High - New Animated, Folge 3'
    assert c('Richard oder Harald? (Das Original-Hörspiel zur TV-Serie)', 'German') == 'Richard oder Harald?'
    assert c('We Are Legion (We Are Bob)', 'English') == 'We Are Legion (We Are Bob)'
    assert A.title_tagline647('Shifter Wolves of Pleasant Valley: (Paranormal Small Town Shifter Romance)') == \
        ('Shifter Wolves of Pleasant Valley', 'Paranormal Small Town Shifter Romance', None)
    assert A.title_tagline647('Ivanhoe: (Annotated)') is None


def test_series_tail_subtitle():
    sr = ser('Die Totengräber', '4')
    assert S.own_label650('Eine militärische Zombie-Survival-Thriller-Serie: Die Totengräber -Serie 4', sr) == ''
    assert S.own_label650('Das Erwachen: Die Totengräber-Serie 4', sr) == 'Das Erwachen'
    assert S.own_label650('Das Erwachen: Die Totengräber-Serie 5', sr) is None  # another number stays
    assert S.own_label650('The explosive new novel in the Red Rising series: Red Rising Series 4', ser('Red Rising', '4')) == ''


def test_credits():
    assert A.dedup_names654(['A B', 'C D', 'a b', 'E F'], A.name_key) == ['A B', 'C D', 'E F']
    assert A.real_author_filter(['Michael Ende', 'Michael Ende']) == ['Michael Ende']
    assert A.narr_list_fix(['Caitlin Kelly', 'Tim Campbell', 'Tim Campbell'])[0] == ['Caitlin Kelly', 'Tim Campbell']
    assert "re.split(r'\\s*;\\s*', x_)" in SRC  # 'Will Damron; Tim Campbell' as one narrator name is split
    assert S.is_role_credit('Jennifer Beals - creator')
    assert A.real_author_filter(['div.']) == []
    assert A.real_author_filter(['Siegfried Lenz', 'div.']) == ['Siegfried Lenz']
    q = 'Spencer 100 Quotes Series'
    assert A.real_author_filter(['A Person', q], None, (), [q]) == ['A Person']
    assert A.real_author_filter([q], None, (), [q]) == [q]  # the only credit stays
    assert A.real_author_filter(['Lemony Snicket Series'], None, (), []) == ['Lemony Snicket Series']  # with an author page: no proof
    f = S.strip_series_format
    assert f('Villains & Virtues (German Editon)') == 'Villains & Virtues'
    assert f('Die vier apokalyptischen Reiter[The Four Horsemen] German Edition') == 'Die vier apokalyptischen Reiter[The Four Horsemen]'
    assert f('German Edition') == 'German Edition'


def test_caps_titles():
    c = A.caps_title654
    assert c('LINKEDIN MARKETING BUSINESS', 'English') == 'LinkedIn Marketing Business'
    assert c('ISA CERTIFIED ARBORIST EXAM', 'English') == 'ISA Certified Arborist Exam'
    assert c('PLC PROGRAMMING FOR BEGINNERS', 'English') == 'PLC Programming for Beginners'
    assert c('EXOSKELETON III: OMNISCIENT', 'English') == 'Exoskeleton III: Omniscient'
    assert c('A TECHNICAL HISTORY OF AMERICA’S NUCLEAR WEAPONS', 'English') == 'A Technical History of America’s Nuclear Weapons'
    assert c('LET US EXPLORE THE BOOK OF 1 JOHN', 'English') == 'Let Us Explore the Book of 1 John'
    assert c('CATCH-22', 'English') is None and c('META', 'English') is None and c('THE BIG', 'English') is None  # 1-2 words
    assert c('THE END - DIE NEUE WELT', 'German') is None  # German: never
    assert c('SACRIFICE: Let Him Sin (Book 7) FINALE', 'English') is None  # lower case letters
    assert c('THE SMUGGLER´S WIFE. THE UNTOLD STORY', 'English') == 'The Smuggler´s Wife. The Untold Story'
    assert A.title_edition_cut639('Peder Victorious : (Annotated)', 'English') == 'Peder Victorious'
    assert 'caps_title654(new_t, meta.get' in SRC
