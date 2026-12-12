"""F650 (corpus batch 5, manual review of 300 fresh imports review300_g2, run g2b): own-series labels as subtitle under more spellings,
a guard for the own-series title cut (ad copy / world tagline as the rest), a tagline after a dropped label subtitle, ': <own series>' and
'(<own series>)' tails of NEW titles, narrator role text / 'div.' / squashed spellings, '<Name> N' / '#N' / ' - X Serie' labels on books
without a series, a degree as author, 'ARCHIVED' / '®' in series names, '. Eine X Serie' / 'Nach einer Idee von' / '? Revised Edition'
title tails, descriptive series names, a memoir with one stray fiction ladder, the last-resort Literary Fiction genre."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/f650_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402


def ser(name, q):
    return [{'name': name, 'sequence': q}]


def test_own_label_subtitles():
    ol = S.own_label650
    pr = ser('Perry Rhodan Silber Edition. Der 5. Zyklus.\xa0Die Meister der Insel', '26')
    assert ol('Perry Rhodan Silber Edition 26. Der 5. Zyklus. Die Meister der Insel', pr) == ''
    assert ol('Perry Rhodan Silber Edition 27. Der 5. Zyklus. Die Meister der Insel', pr) is None  # another volume's number
    assert ol('Die Origin-Trilogie Band 3. Roman', ser('Origin', '3')) == ''
    assert ol('Die Origin-Trilogie Band 4. Roman', ser('Origin', '3')) is None
    opp = ser('Ein Fall für Kommissar Oppenheimer', '9')
    assert ol('Band 9 der historisch-spannenden Krimi-Reihe um Kommissar Oppenheimer', opp) == ''
    assert ol('Band 9 der Reihe um Kommissar Dupin', opp) is None  # 'Kommissar' alone is no evidence
    assert ol('Band 8 der Reihe um Kommissar Oppenheimer', opp) is None
    assert ol('Epic LitRPG Boxset (Die Welt aufleveln Boxset 1)', ser('Die Welt Aufleveln [Level Up the World]', '1-3')) == ''
    assert ol('Perry Rhodan, Band 2960 - 2969', ser('Perry Rhodan 2950-2999', '2960-2969'), 'PERRY RHODAN Zyklus: Genesis') == ''
    # F80: a pack keeps its range label (library convention)
    wf = ser('Wunderfrauen-Trilogie (gekürzt)', '1-3')
    assert ol('Wunderfrauen-Trilogie, Band 1 - 3', wf, 'Die Wunderfrauen - Hörbuch-Bundle') is None
    assert ol('Wunderfrauen-Trilogie, Band 1 - 3', wf, 'Die Wunderfrauen') == ''
    assert ol('Legend of the Arch Magus, Books 9-10', ser('Legend of the Arch Magus', '9-10'), "Legend of the Arch Magus: Publisher's Pack 5") is None
    assert ol('A Novel', ser('Origin', '3')) is None
    # through the new-book subtitle checks
    assert A.sub_new647('Die Origin-Trilogie Band 3. Roman', ser('Origin', '3')) == ''
    assert A.new_book_subtitle('Perry Rhodan Silber Edition 47. Der 7. Zyklus. Die Cappins',
                               ser('Perry Rhodan Silber Edition. Der 7. Zyklus.\xa0Die Cappins', '47'), [], 'German', 'Die Cappins') == ''


def test_title_rest_guard_and_split():
    hyp = ser('Manifesting Money Hypnosis', '4')
    t = ('Manifesting Money Hypnosis (Book 4): Eliminate Hesitation, Build Relentless Discipline, Take Immediate Action on Opportunities, '
         '& Build Consistent Income & Financial Momentum That Compounds Daily')
    assert A.title_series_tail(t, hyp) is None
    assert A.own_label_split650(t, hyp) == ('Manifesting Money Hypnosis 4', t.split(': ', 1)[1])
    zg = ser('Zoe & Glico', '1')
    t2 = 'Zoe & Glico Band 1: Aus der Welt von Steve Wilds LitRPG "Klassenlos"'
    assert A.title_series_tail(t2, zg) is None and A.own_num_prefix649(t2, zg) is None
    assert A.own_label_split650(t2, zg) == ('Zoe & Glico 1', 'Aus der Welt von Steve Wilds LitRPG "Klassenlos"')
    # a real volume name is cut as before; no split
    assert A.own_num_prefix649('The Agency 2: The Body at the Tower', ser('The Agency', '2')) == 'The Body at the Tower'
    assert A.own_label_split650('The Agency 2: The Body at the Tower', ser('The Agency', '2')) is None
    assert not A.rest_not_name650('The Way of the Apprentice')
    assert A.rest_not_name650('A Tale from the World of Cradle') and A.rest_not_name650('Reborn Predator Monster Evolution LITRPG Survival')


def test_new_title_tails():
    pf = ser("Patricia Fisher: Ship's Detective", '10')
    assert A.title_series_tail("Prime Shot: Patricia Fisher: Ship's Detective", pf, new650=True) == 'Prime Shot'
    assert A.title_series_tail("Prime Shot: Patricia Fisher: Ship's Detective", pf) is None  # library: unchanged
    assert A.title_series_tail('Star Wars: Thrawn', ser('Thrawn', '1'), new650=True) is None  # a short tail stays
    assert A.title_series_tail('Captured in Marriage: Gebunden an den Fae', ser('Gebunden an den Fae [Captured in Marriage]', '1'), new650=True) is None
    prh = ser('Pacific Rugby Hearts', '2')
    assert A.title_series_tail('No Hard Contact: MM Rugby Sports Romance (Pacific Rugby Hearts)', prh, new650=True) == 'No Hard Contact: MM Rugby Sports Romance'
    assert A.title_series_tail('No Hard Contact: MM Rugby Sports Romance (Pacific Rugby Hearts)', prh) is None
    assert A.title_tagline647('No Hard Contact: MM Rugby Sports Romance (Pacific Rugby Hearts)', prh) == ('No Hard Contact', 'MM Rugby Sports Romance', None)
    assert A.title_tagline647('No Hard Contact: MM Rugby Sports Romance (Other Name)', prh) is None
    assert A.title_tagline647('Spark the Flames: A Romantasy')[:2] == ('Spark the Flames', 'A Romantasy')
    assert A.title_edition_cut639('Der Weg des Heilers. Eine Portal Progression-Fantasy Serie', 'German') == 'Der Weg des Heilers'
    assert A.title_edition_cut639('Todesrauschen - Auris. Nach einer Idee von Sebastian Fitzek', 'German') == 'Todesrauschen - Auris'
    assert A.title_edition_cut639('Was America Founded as a Christian Nation? Revised Edition', 'English') == 'Was America Founded as a Christian Nation?'
    assert A.title_edition_cut639('Die Idee', 'German') == 'Die Idee'


def test_narrators():
    assert S.narr_role650('Malcolm Gladwell -Contributor') == 'Malcolm Gladwell'
    assert S.narr_role650('Tom Hanks (introduction)') == 'Tom Hanks'
    assert S.narr_role650('Mary-Kate Contributor') == 'Mary-Kate Contributor'
    assert S.narr_role650('Jean-Luc Picard') == 'Jean-Luc Picard'
    assert A.narr_list_fix(['div.'])[0] == []
    assert A._narr_squashed650('GillMills', ['Gill Mills', 'GillMills'])
    assert not A._narr_squashed650('J.R.R. Tolkien', ['J. R. R. Tolkien'])
    assert not A._narr_squashed650('DeVito', ['De Vito'])
    assert not A._narr_squashed650('Belinda Zettelmeier-Jürga', ['Belinda Zettelmeier- Jürga'])
    from collections import Counter
    key = A.narr_fold('Gill Mills')
    old = A.NARR_SPELL.get(key)
    try:
        A.NARR_SPELL[key] = Counter({'GillMills': 3, 'Gill Mills': 1})
        assert A.narrator_canonical('GillMills') == 'Gill Mills'
    finally:
        A.NARR_SPELL.pop(key, None)
        if old is not None: A.NARR_SPELL[key] = old


def test_noseries_shapes():
    nl = S.noseries_label644
    assert nl('Einfach Programmieren lernen 7 [Easy to Learn Programming 7]') == ('', 'Einfach Programmieren lernen', '7')
    assert nl("A collection of St. Patrick's Day and Valentine's Day Fairy Tales #4") == ('', "A collection of St. Patrick's Day and Valentine's Day Fairy Tales", '4')
    assert nl('Wege in die Freiheit - The Power of Now! Serie') == ('Wege in die Freiheit', None, None)
    assert nl('Karl Mays Gesammelte Werke 56') == ('', 'Karl Mays Gesammelte Werke', '56')
    for s in ('Erotische Kurzgeschichten ab 18', 'Why Life Gets Better After 50', 'Getting started with Python 3', 'Staffel 1',
              'SPIEGEL-Bestseller #1', 'An Illustrated History of Formula 1', "A Parents' Guide for Kids 3 to 23"):
        assert nl(s) is None, s
    assert S.desc_series650('Viktorianische Mystery-Krimireihe') and S.desc_series650('Cozy Mystery Series')
    assert not S.desc_series650('Kommissar Dupin') and not S.desc_series650('Harry Bosch Mystery Series')


def test_authors_and_series_names():
    assert A.real_author_filter(['Judy Corcoran', 'Julie A. Ross', 'MA']) == ['Judy Corcoran', 'Julie A. Ross']
    assert A.real_author_filter(['PhD']) == ['PhD']  # nobody else: nothing to drop
    assert S.strip_series_format('ARCHIVED The Quiet Strength Series') == 'The Quiet Strength Series'
    assert S.strip_series_format('Dirty Angels MC®: Next Gen') == 'Dirty Angels MC: Next Gen'
    assert S.strip_series_format("Earth's Children®") == "Earth's Children"
    assert S.strip_series_format("OLD MAN'S WAR") == "OLD MAN'S WAR"


def test_genres():
    lads = [['Biographies & Memoirs', 'True Crime', 'Kidnapping & Missing Persons'], ['Biographies & Memoirs', 'True Crime', 'Sexual Crimes & Assault'],
            ['Biographies & Memoirs', 'Women'], ['Mystery, Thriller & Suspense', 'Thriller & Suspense']]
    g = S.rebuild_genres(['Audiobook'], lads, 6, set(), None)
    assert 'Biographies & Memoirs' in g and 'Thriller' not in g
    # one Biographies ladder next to a fiction ladder: unchanged (a true-crime novel)
    assert S.memoir_majority650(lads[2:]) == lads[2:]
    assert S.rebuild_genres(['Audiobook'], [['Literature & Fiction', 'Genre Fiction', 'Friendship']], 6, set(), None) == ['Literary Fiction']
