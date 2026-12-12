"""F651 (corpus batch 6, manual review of 300 fresh imports review300_g3, run g3b): the own series in title brackets of other forms, a
'<Name> #N' title on a book without series, imprint tails / umbrella prefixes / '<series> Vol. N - <genre line>' titles, a doubled or
cut-off subtitle, a misspelt own label, bare 'Book N' / 'A <Brand> Title' subtitles, the own series name as author, the publisher's audio
label as narrator, a 'featuring-' narrator prefix, a non-fiction imprint's single fiction ladder."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/f651_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402


def ser(name, q):
    return [{'name': name, 'sequence': q}]


def test_own_series_brackets():
    ob = A.own_bracket651
    assert ob('Loremeister (Aufstieg eines Straßendiebs Buch 1): Eine Progression-Fantasy Abenteuer Serie',
              ser('Aufstieg eines Straßendiebs', '1')) == ('Loremeister', None)
    # a real volume name after the bracket stays (only the bracket goes)
    assert ob('Loremeister (Aufstieg eines Straßendiebs Buch 1): Die Rückkehr', ser('Aufstieg eines Straßendiebs', '1')) == ('Loremeister: Die Rückkehr', None)
    assert ob('Loremeister (Aufstieg eines Straßendiebs Buch 2): Eine Serie', ser('Aufstieg eines Straßendiebs', '1')) is None  # another volume
    assert ob('Pages of Dust: The Complete Tales of Terror (Pages of Dust: The Nightmare Collection)', ser('Pages of Dust', '1-4')) \
        == ('Pages of Dust: The Complete Tales of Terror', 'The Complete Tales of Terror')
    assert ob('The Witches of Scotland Romance Series: The Enchanted Cup (The Gathering of the Seven Book 9)',
              ser('The Witches of Scotland Romance Series', '9')) == ('The Witches of Scotland Romance Series: The Enchanted Cup', None)
    assert ob('The Witches of Scotland Romance Series: The Enchanted Cup (The Gathering of the Seven Book 8)', ser('The Witches of Scotland Romance Series', '9')) is None
    assert ob('The Enchanted Cup (The Gathering of the Seven Book 9)', ser('The Witches of Scotland Romance Series', '9')) is None  # no own prefix
    t = 'Bedtime Stories for Kids (5 in 1): 100+ Hours of Calming Short Stories of Animals, Dinosaurs, Unicorns, Pirates & Princesses to Help Children Have Deep ... Night'
    b = ob(t + ' (Bedtime Stories for Kids Series)', ser('Bedtime Stories for Kids', ''))
    assert b == (t, None)
    assert ob(t + ' (Bedtime Stories for Kids Series)', ser('Bedtime Stories for Kids', '3')) is None  # numbered: F650's own rules
    assert A.own_label_split650(t, ser('Bedtime Stories for Kids', ''))[0] == 'Bedtime Stories for Kids (5 in 1)'
    assert ob('Dune (Dune)', ser('Dune', '')) is None  # never only the series name


def test_title_shapes():
    assert A.title_edition_cut639('Blutgeboren. Warhammer Chronicles', 'German') == 'Blutgeboren'
    assert A.title_edition_cut639('Mr. Penumbra Chronicles', 'English') == 'Mr. Penumbra Chronicles'  # an abbreviation is no stop
    assert A.title_edition_cut639('Once Upon a Contract, a spicy fairytale series: Prince of the Deep', 'English') == 'Prince of the Deep'
    tg = A.title_tagline647("Terrifying Towns: Dead Man's Gulch Vol. 2 - Creepy Small Town Horror Stories", ser("Terrifying Towns: Dead Man's Gulch", '2'))
    assert tg[:2] == ("Terrifying Towns: Dead Man's Gulch Vol. 2", 'Creepy Small Town Horror Stories')
    assert A.title_tagline647("Terrifying Towns: Dead Man's Gulch Vol. 3 - Creepy Small Town Horror Stories", ser("Terrifying Towns: Dead Man's Gulch", '2')) is None
    assert A.title_tagline647('Neon Genesis Evangelion: ANIMA, Vol. 2: Light Novel', ser('Neon Genesis Evangelion: ANIMA', '2')) is None
    assert A.hash_title651('Strategist from Nowhere #1') == ('Strategist from Nowhere', '1')
    assert A.hash_title651('Bestseller Book #1') is None and A.hash_title651('Dune #1') is None
    # ': <own series>' tail after a pack word stays (F650 nit)
    assert A.title_series_tail('EMP Survival Box Set: Seven Cows, Ugly and Gaunt', ser('Seven Cows, Ugly and Gaunt', '1-4'), new650=True) is None


def test_subtitles():
    sc = S.shop_cut642
    assert sc('Ein Fall für Hercule Poirot - Ein Fall für Hercule Poirot', 'German') == 'Ein Fall für Hercule Poirot'
    assert sc('Roman - Die Fortsetzung der epischen Enemies-to-Lovers-Romantasy von BookTok-Sensation Lauren Roberts! - Die Fortsetzung der '
              'epischen Enemies-to-Lovers-Romantasy von', 'German') == ''
    assert sc('Familienchaos ahoi - Roman', 'German') == 'Familienchaos ahoi'  # unchanged F642 behaviour
    assert sc('Ein Märchen von Goethe', 'German') == 'Ein Märchen von Goethe'
    nb = A.new_book_subtitle
    assert nb("Anne Rule's Crime Files, #2", [], [{'name': "Ann Rule's Crime Files", 'part': '2'}], 'English', 'You Belong to Me') == ''
    assert nb("Anne Rule's Crime Files, #3", [], [{'name': "Ann Rule's Crime Files", 'part': '2'}], 'English', 'You Belong to Me') != ''
    assert S._typo651("Anne Rule's Crime Files", "Ann Rule's Crime Files") and not S._typo651('Dark Tower', 'Dark Power Saga') and not S._typo651('Ann Rules Crime Files', 'Anne Rule Crime Files')
    assert nb('Book 2', [], [], 'English', 'Terror Time') == '' and nb('A FranklinCovey Title', [], [], 'English', 'X') == ''
    assert nb('A Novel', [], [], 'English', 'X') == 'A Novel'
    assert nb('Band 1 der erfolgreichen LitRPG-Fantasy-Serie', ser('Deadworld Isekai (German)', '1'), [], 'German', 'Deadworld Isekai 1') == ''
    assert S.own_label650('Band 2 der erfolgreichen LitRPG-Fantasy-Serie', ser('Deadworld Isekai (German)', '1')) is None
    assert S.own_label650('Band 1 der Harry-Potter-Serie', ser('Deadworld Isekai (German)', '1')) is None  # names a series
    assert S.bare_volume651('Volume 2') == '2' and S.bare_volume651('Volume 2: Lessons') is None


def test_credits():
    assert S.narr_role650('featuring-Jacob Morgan') == 'Jacob Morgan' and S.narr_role650('Featuring Shane East') == 'Shane East'
    assert S.narr_role650('Jacob Morgan') == 'Jacob Morgan'
    assert S.narr_label651('Harper Audio', 'HarperCollins') and not S.narr_label651('Harper Audio', None)
    assert not S.narr_label651('Harper Audio', 'Penguin Random House') and not S.narr_label651('Stephen Fry', 'HarperCollins')
    assert A.narr_list_fix(['Harper Audio'], [], ['Sarah Morgan'], False, publisher=['HarperCollins'])[0] == []
    assert A.real_author_filter(['Erin Hunter', 'Warrior Cats'], 'Beltz', ['Warrior Cats'], ['Warrior Cats']) == ['Erin Hunter']
    assert A.real_author_filter(['Erin Hunter', 'Warrior Cats'], 'Beltz', ['Warrior Cats']) == ['Erin Hunter', 'Warrior Cats']  # with an author page: kept
    assert A.real_author_filter(['Loriot', 'Evelyn Hamann'], 'X', ['Loriot'], ['Loriot']) == ['Loriot', 'Evelyn Hamann']  # one word: a pen name


def test_nonfiction_imprint():
    lads = [['Science & Engineering', 'Science'], ['Science Fiction & Fantasy', 'Science Fiction', 'Space Exploration']]
    assert S.rebuild_genres(['Audiobook'], S.nf_publisher651(lads, 'argon Sachhörbuch'), 6, set(), None)[0] == 'Science'
    assert S.nf_publisher651(lads, 'Argon Verlag') == lads
    two = [['Biographies & Memoirs', 'Authors'], ['Literature & Fiction', 'Genre Fiction', 'Psychological']]
    assert S.nf_publisher651(two, {'name': 'argon Sachhörbuch'}) == two  # a Literature & Fiction ladder keeps the old reading
