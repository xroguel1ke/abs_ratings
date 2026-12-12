"""F657 (corpus batch 12, manual review of 300 fresh imports review300_g9, run g9b): the two F656 regressions (novels lost their only
fiction genre), LGBTQ+ as a theme root, own-series volume tails / German KDP krimi titles / award lines in titles, more own-label forms,
series from 'Book One of the X Series' / '<X> Series' subtitles, Audible's garbled '<N>, <other series>' sequence, 2-word caps titles."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/f657_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402


def ser(name, q):
    return [{'name': name, 'sequence': q}]


def test_nf_majority_novels_keep_fiction():
    # Knausgaard 'Spring': bare 'Biographies & Memoirs' is no vote, the summary calls it a novel
    spring = [['Biographies & Memoirs'], ['Literature & Fiction', 'Essays'], ['Literature & Fiction', 'Genre Fiction', 'Literary Fiction'],
              ['Science & Engineering', 'Science', 'Nature & Ecology'], ['Sports & Outdoors', 'Outdoors & Nature']]
    assert S.nf_majority656(spring, 'Spring | ', 'Spring is a deeply moving novel about family', 'english', '') == spring
    bare = [['Biographies & Memoirs'], ['History'], ['Literature & Fiction', 'Short Stories'], ['Science & Engineering', 'Science'], ['Sports & Outdoors', 'Walking']]
    assert S.nf_majority656(bare, 'X | ', '', 'english', 'Y') == bare  # bare roots are no votes: only 2 non-fiction ladders
    three = spring + [['History', 'Europe']]
    assert ['Literature & Fiction', 'Genre Fiction', 'Literary Fiction'] not in S.nf_majority656(three, 'Spring | ', '', 'english', 'X')
    assert S.nf_majority656(three, 'Spring | ', 'Spring is a deeply moving novel about family', 'english', 'X') == three
    assert ['Literature & Fiction', 'Genre Fiction', 'Literary Fiction'] not in \
        S.nf_majority656(three, 'X | ', "In Umberto Eco's first novel, The Name of the Rose", 'english', 'X')  # about another book
    # 'Ein neues Blau': a novel shelf, no subtitle, only topic roots (History / Religion)
    blau = [['Literature & Fiction', 'Genre Fiction', 'Sagas'], ['History', 'Military'], ['History', 'Modern'], ['Religion & Spirituality', 'Judaism']]
    assert S.nf_majority656(blau, 'Ein neues Blau | ', '', 'german', '') == blau
    assert S.rebuild_genres([], S.nf_majority656(blau, 'Ein neues Blau | ', '', 'german', '')) == ['Sagas']
    # self-help with a stray Literary Fiction shelf and a subtitle loses it as before (F656)
    sh = [['Business & Careers', 'Career Success', 'Decision-Making & Problem Solving'], ['Literature & Fiction', 'Genre Fiction', 'Literary Fiction'],
          ['Relationships, Parenting & Personal Development', 'Personal Development', 'Emotions'],
          ['Relationships, Parenting & Personal Development', 'Personal Development', 'Self-Esteem']]
    assert ['Literature & Fiction', 'Genre Fiction', 'Literary Fiction'] not in \
        S.nf_majority656(sh, 'Master the Art of Critical Thinking | How to Think Smarter', '', 'english', 'How to Think Smarter')
    assert S.novel_summary657('Ein bewegender Familienroman über drei Generationen', 'german')
    assert not S.novel_summary657('Ein Sachbuch über das Roman Empire', 'english')


def test_lgbtq_theme_root():
    assert not S.fiction_ladder646(['LGBTQ+', 'Parenting & Families'])
    assert not S.fiction_ladder646(['LGBTQ+', 'Biographies & Memoirs'])
    assert not S.fiction_ladder646(['LGBTQ+', 'LGBTQ+ Studies'])
    assert S.fiction_ladder646(['LGBTQ+', 'Literature & Fiction', 'Genre Fiction'])
    assert S.fiction_ladder646(['LGBTQ+', 'Romance'])
    dating = [['LGBTQ+', 'Parenting & Families'], ['Relationships, Parenting & Personal Development', 'Personal Development', 'Self-Esteem'],
              ['Relationships, Parenting & Personal Development', 'Relationships', 'Love, Dating & Attraction']]
    g = S.rebuild_genres([], S.theme_last657(dating))
    assert g[:2] == ['Self-Esteem', 'Love, Dating & Attraction']
    als = [['Biographies & Memoirs'], ['LGBTQ+', 'Parenting & Families'], ['Relationships, Parenting & Personal Development', 'Relationships']]
    assert S.rebuild_genres([], S.theme_last657(als))[0] == 'Biographies & Memoirs'


def test_titles():
    tst = A.title_series_tail
    assert tst('Their Wicked Secrets: Untouched Vol 5 of 6', ser('Untouched', '5'), None, new650=True) == 'Their Wicked Secrets'
    assert tst('Their Wicked Secrets: Untouched Vol 5 of 6', ser('Untouched', '6'), None, new650=True) is None  # not the own number
    assert tst('Their Wicked Secrets: Untouched Vol 5 of 6', ser('Untouched', '5')) is None  # library: unchanged
    assert tst("The Dirty Birds' Book Club: Book 3 The Carrington Series", ser('The Carrington', '3'), None, new650=True) == "The Dirty Birds' Book Club"
    assert tst('The Lost Squad: Band 3 - Invasion', ser('The Lost Squad (German Edition)', '3'), None, new650=True) == 'Invasion'
    assert A.kdp_krimi657('SYLTKRIMI Grablicht: Nordseekrimi (KÜSTENKRIMI)', [{'name': 'SYLTKRIMI'}]) == 'Grablicht'
    assert A.kdp_krimi657('SYLTKRIMI Grablicht: Nordseekrimi (KÜSTENKRIMI)', [{'name': 'Nordsee'}]) is None
    assert A.kdp_krimi657('SYLTKRIMI Grablicht: Nordseekrimi', [{'name': 'SYLTKRIMI'}]) is None  # no caps genre bracket
    assert A.title_edition_cut639('Jimmy Anderson: Finding the Edge: SHORTLISTED FOR THE WILLIAM HILL SPORTS BOOK OF THE YEAR AWARD 2025',
                                  'English') == 'Jimmy Anderson: Finding the Edge'
    assert A.title_edition_cut639('The Prize: The Epic Quest for Oil, Money & Power', 'English') == 'The Prize: The Epic Quest for Oil, Money & Power'


def test_labels():
    ol = S.own_label656
    assert ol('Die Zwerge Saga 1', ser('Die Zwerge Saga', '1.2'), [{'name': 'Die Zwerge Saga', 'part': '1.2'}])
    assert not ol('Die Zwerge Saga 1', ser('Die Zwerge Saga', '11'), [])
    assert ol('Carl Mørck, Sonderdezernat Q - Band 2', ser('Carl Mørck', '2'), [{'name': 'Carl Mørck', 'part': '2'}])
    assert not ol('Carl Mørck, Sonderdezernat Q - Band 3', ser('Carl Mørck', '2'), [])
    assert ol('Robin Hood 4, Folge 45', ser('Robin Hood (German Edition)', '45'), [])
    assert not ol('Robin Hood 4 45', ser('Robin Hood (German Edition)', '45'), [])
    assert ol('Dragons - Auf zu neuen Ufern 31', ser('Dragons. Das Original-Hörspiel zur Serie', '31'), [])
    assert not ol('Ring of Fire, Book 25', ser('1632: Ring of Fire', '33'), [{'name': '1632: Ring of Fire', 'part': '33'}])


def test_series_from_labels_and_sequence():
    assert S.noseries_label644('Book One of the Red Storm Series') == ('', 'Red Storm', '1')
    assert S.noseries_label644('Clean Sweep Cozy Mystery Series') == ('', None, None)
    assert S.noseries_name657('Clean Sweep Cozy Mystery Series') == 'Clean Sweep Cozy Mystery'
    assert S.noseries_name657('Cozy Mystery Series') is None  # a kind line
    assert S.noseries_name657('A Cozy Mystery Series') is None
    aud = [{'name': 'Warhammer 40,000', 'part': None}, {'name': 'Black Legion: Warhammer 40,000', 'part': '2'}]
    assert A.seq_named657('2, Black Legion: Warhammer 40,000', 'Warhammer 40,000', aud) == ('Black Legion: Warhammer 40,000', '2')
    assert A.seq_named657('1, The Stolen Heir', 'The Folk of the Air', [{'name': 'The Stolen Heir', 'part': '1'}]) is None
    assert A.aud_part('1, The Stolen Heir') is None  # unchanged


def test_caps_two_words():
    assert A.caps_title654('TWO FACE', 'English') is None
    assert A.caps_title654('TWO FACE', 'English', min_words=2) == 'Two Face'


def test_noseries_name_guards():
    assert S.noseries_name657('EMP Apocalyptic Fiction Series') is None
    assert S.noseries_name657('New Classics Series') is None
    assert S.noseries_name657('MIT Press Essential Knowledge Series') == 'MIT Press Essential Knowledge'
    assert S.noseries_label644('Book 5 in the Durham Secrets series') == ('', 'Durham Secrets', '5')
