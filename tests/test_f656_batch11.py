"""F656 (corpus batch 11, manual review of 300 fresh imports review300_g8, run g8b): series labels under any of Audible's series names /
with a range / after the own series + ':' / after an imprint line, doubled title heads, ' | ' titles, volume brackets on books without a
series, '<series> N' for a bare series-name title with Audible's 'Book N' label, '<own series>: <name>: <subtitle>', non-fiction majority
ladders, contributor ids / production credits in names, '(Unabridged)' after a subtitle and the caps casing nits."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/f656_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402


def ser(name, q):
    return [{'name': name, 'sequence': q}]


def test_label_any_audible_series():
    aud = [{'name': 'Eifel-Krimi: Ein Fall für Siggi Baumeister', 'part': ''}, {'name': 'Siggi-Baumeister-Krimi', 'part': '20'}]
    own = ser('Siggi-Baumeister-Krimi', '20')
    assert S.own_label656('Eifel-Krimi - Ein Fall für Siggi Baumeister 20', own, aud)
    assert S.own_label656('Ein Fall für Siggi Baumeister 20', own, aud)
    assert not S.own_label656('Ein Fall für Siggi Baumeister 21', own, aud)  # another number
    assert A.new_book_subtitle('Eifel-Krimi - Ein Fall für Siggi Baumeister 20', own, aud, 'German', 'Die Eifel-Connection') == ''
    # a numbered series' name only with its own number (F373: a sub-series label stays)
    assert not S.own_label656('Ring of Fire, Book 25', ser('1632: Ring of Fire', '33'), [{'name': '1632: Ring of Fire', 'part': '33'}])


def test_label_range_and_forms():
    ln = ser('Lego NINJAGO (German Edition)', '241-242')
    assert S.own_label656('LEGO Ninjago - Folgen 241-242', ln, [{'name': 'Lego NINJAGO', 'part': '241-242'}])
    assert not S.own_label656('LEGO Ninjago 10-12', ser('Lego NINJAGO (German Edition)', '4'), [])
    assert not S.own_label656('Grimms Märchen Box - Folgen 13, 14, 15', ser('Grimms Märchen Box', '5'), [])
    assert S.own_label656('Cirque du Freak: The Saga of Darren, 9', ser('Cirque du Freak', '9'))
    assert not S.own_label656('Cirque du Freak: The Saga of Darren, 8', ser('Cirque du Freak', '9'))
    assert S.own_label656('Edgar Rice Burroughs Authorized Library / Barsoom Saga 3', ser('Barsoom', '3'), [], ['Edgar Rice Burroughs'])
    assert not S.own_label656('The Dark Side of Love / Barsoom 3', ser('Barsoom', '3'), [], ['Edgar Rice Burroughs'])  # a real subtitle in front


def test_titles():
    assert A.dup_head656("The Cross The Cross: God's Way of Salvation") == ('The Cross', "God's Way of Salvation")
    assert A.dup_head656('Bora Bora: A Travel Guide') is None  # one word: a real name
    assert A.dup_head656('The Cross: God and The Cross') is None
    assert A.title_edition_cut639("Truths Behind History's Greatest Myths Vol 1 | 2nd Edition | Everything You Thought You Knew About History—Revealed!",
                                  'English') == "Truths Behind History's Greatest Myths, Vol 1"
    s = [{'name': "Fortson's Lost Cities and Forgotten Civilizations", 'sequence': ''}]
    assert A.own_prefix_rest656("Fortson's Lost Cities & Forgotten Civilizations: Cahokia: The Lost Mound City of North America", s) == \
        ('Cahokia', 'The Lost Mound City of North America')
    assert A.own_prefix_rest656("Other Series: Cahokia: The Lost Mound City of North America", s) is None
    assert A.series_num_name656("The Healer's Way", ser("The Healer's Way", '16'), '16') == "The Healer's Way 16"
    assert A.series_num_name656('The Magic Faraway Tree', ser('The Magic Faraway Tree', '2')) is None  # no 'Book N' label: the real title
    assert A.series_num_name656('Dune', ser('Dune', '1'), '1') is None


def test_noseries_volume_bracket():
    nb = A.nosers_vol_bracket656
    assert nb('The Surprise Wedding in Cape May (Book 3 Shipwreck Cove Mystery)') == ('The Surprise Wedding in Cape May', 'Shipwreck Cove Mystery', '3')
    assert nb('Seriously Silly Jokes for Kids (Volume 3)') == ('Seriously Silly Jokes for Kids 3', 'Seriously Silly Jokes for Kids', '3')
    assert nb('Rebirth: How To Make A Villainess (Volume 3)') is None
    assert nb('Mountain Man Romance in Wyoming--Dumped on His Mountain (Book 1)') is None


def test_genres_majority():
    l83 = [['Health & Wellness', 'Alternative & Complementary Medicine', 'Meditation'], ['Literature & Fiction', 'Poetry'],
           ['Relationships, Parenting & Personal Development', 'Personal Development', 'Personal Success'],
           ['Relationships, Parenting & Personal Development', 'Personal Development', 'Stress Management'],
           ['Religion & Spirituality', 'Spirituality', 'Meditation']]
    assert ['Literature & Fiction', 'Poetry'] not in S.nf_majority656(l83, 'The Monk Who Sold His Ferrari')
    assert S.rebuild_genres(['Audiobook'], S.nf_majority656(l83, ''))[:3] == ['Meditation', 'Personal Success', 'Stress Management']
    lh = [['Literature & Fiction', 'Horror'], ['Science & Engineering', 'Science', 'Nature & Ecology'], ['Sports & Outdoors', 'Outdoors & Nature'],
          ['Sports & Outdoors', 'Walking']]
    assert S.nf_majority656(lh, 'True Scary Cryptid Encounter Horror Stories') == lh  # the title names the fiction leaf
    l56 = [['Literature & Fiction', 'Ancient, Classical & Medieval Literature', 'Poetry'], ['Literature & Fiction', 'Poetry', 'Themes & Styles', 'Religious'],
           ['Mystery, Thriller & Suspense', 'Mystery', 'Private Investigators']]
    assert ['Mystery, Thriller & Suspense', 'Mystery', 'Private Investigators'] not in S.nf_majority656(l56, 'Rumi Eternal Love Poems')
    novel = [['Literature & Fiction', 'Historical Fiction'], ['History', 'Europe'], ['History', 'Military']]
    assert S.nf_majority656(novel, 'X') == novel  # 2 non-fiction ladders: no majority


def test_credits():
    c = A.credit_names656
    assert c('Kim Stanley Robinson 84594072') == ['Kim Stanley Robinson']
    assert c('Agent 47') == ['Agent 47'] and c('Apollo 13') == ['Apollo 13']
    assert c('Chris Boucher & Kitty Perrelli an Actors Everywhere Production') == ['Chris Boucher', 'Kitty Perrelli']
    assert c('Simon & Schuster') == ['Simon & Schuster']
    p = A._unescape647({'authors': [{'name': 'Kim Stanley Robinson 84594072'}], 'narrators': [{'name': 'Chris Boucher & Kitty Perrelli an Actors Everywhere Production'}]})
    assert [x['name'] for x in p['authors']] == ['Kim Stanley Robinson']
    assert [x['name'] for x in p['narrators']] == ['Chris Boucher', 'Kitty Perrelli']


def test_small():
    assert S.shop_cut642('A Pride & Prejudice Variation (Unabridged)', 'English') == 'A Pride & Prejudice Variation'
    assert A.caps_title654('THE FIX IS IN', 'English') == 'The Fix Is In'
    assert A.caps_title654('10 EXECUTIONS THAT WENT HORRIBLY WRONG', 'English') == '10 Executions That Went Horribly Wrong'


def test_two_series_keep_label():
    # library convention (F373): a label of one of TWO numbered own series stays
    own = [{'name': 'Forgotten Realms - Sellswords', 'sequence': '3'}, {'name': 'Legend of Drizzt', 'sequence': '18'}]
    assert not S.own_label656('Forgotten Realms: The Sellswords, Book 3', own, [])


def test_guards_from_the_corpus_compare():
    sw = [{'name': 'Star Wars', 'sequence': ''}, {'name': 'Star Wars Adventures: Audible Originals', 'sequence': ''}]
    assert A.own_prefix_rest656('Star Wars: The High Republic: Seeds of Starlight', sw) is None  # franchise + sub-series
    la = [{'name': "The Collected Short Stories of Louis L'Amour", 'sequence': ''}]
    assert A.own_prefix_rest656("The Collected Short Stories of Louis L'Amour: Unabridged Selections from the Adventure Stories: Volume 4", la) is None
    ls = [{'name': 'The Land of Stories', 'sequence': '1'}]
    assert A.own_prefix_rest656('The Land of Stories: The Wishing Spell: Booktrack Edition', ls) == ('The Wishing Spell', '')
    lu = [{'name': 'Lucent Academy', 'sequence': '1'}]
    assert A.own_prefix_rest656('Lucent Academy: Trinity Awakens: Reverse Harem Romantasy', lu) == ('Trinity Awakens', 'Reverse Harem Romantasy')
    assert A.pipe_title656('Abenteuergeschichten für Kinder ab 5 Jahren | Goldi & Hubi – Goldi sucht ein neues Zuhause') is None
    hf = [['Literature & Fiction', 'Historical Fiction'], ['History', 'Europe', 'Great Britain'], ['Home & Garden', 'Crafts & Hobbies'],
          ['Travel & Tourism', 'Adventure Travel']]
    assert S.nf_majority656(hf, 'A Time for Swords') == hf  # a historical novel (F650)
    ro = [['Romance', 'Contemporary'], ['Arts & Entertainment', 'Entertainment & Performing Arts'], ['Computers & Technology', 'Programming & Software Development'],
          ['Computers & Technology', 'Programming & Software Development']]
    assert S.nf_majority656(ro, 'An Liebe führt kein Weg vorbei') == ro  # a genre shelf; and only 2 different non-fiction ladders
    dh = [['Literature & Fiction', 'Genre Fiction', 'Magical Realism'], ['Relationships, Parenting & Personal Development', 'Personal Development', 'Dream Analysis'],
          ['Religion & Spirituality', 'Occult', 'Magic Studies'], ['Religion & Spirituality', 'Spirituality', 'Dreams']]
    assert S.nf_majority656(dh, 'The Dream Haunters | A Metaphysical Mystery of Magick') == dh  # the subtitle calls it a mystery
    assert A.pipe_title656('Ancient Time | What Roman PUBLIC TOILETS Were Actually Like') is None  # a short brand first
    assert A.pipe_title656('Rainforest Rain | Natural Rainforest Sounds') == 'Rainforest Rain'
