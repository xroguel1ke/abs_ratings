"""F653 (corpus batch 8, manual review of 300 fresh imports review300_g5, run g5b): a bare pack word is never left as the title, real
subtitles survive an ad word in a dropped ' | ' part / 'groundbreaking' inside / a long subtitle in the title's own language, a format
word after the series number, Audible's title tails (own series bracket + '(Volume N)', a bracket repeating the head, ', The' at the end,
long edition brackets, '. Hörbuchklassiker'), publisher-line subtitles, 'Buch N einer ...-Serie', and placeholder / role / brand credits."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/f653_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402


def ser(name, q):
    return [{'name': name, 'sequence': q}]


def test_pack_word_is_never_the_title():
    for p in ('Die Komplette Reihe', 'The Complete Series', 'Gesamtausgabe', 'Box Set', 'Omnibus', 'die komplette Reihe', 'Sammelband'):
        assert A.pack_only653(p), p
    for p in ('Die Reihe der Könige', 'The Hollow Boy', 'Complete Works of Shakespeare'):
        assert not A.pack_only653(p), p
    assert A.own_prefix_title574('Raw: Die Komplette Reihe', [{'name': 'Raw (German Edition)'}, {'name': 'Raw'}]) is None
    assert A.own_prefix_title574('Lockwood & Co.: The Hollow Boy', [{'name': 'Lockwood & Co.'}]) == 'The Hollow Boy'
    assert A.unnum_prefix_split652('Raw: Die Komplette Reihe', ser('Raw', '')) is None


def test_real_subtitles_kept():
    nb = A.new_book_subtitle
    assert nb('Zeilen aus Sturm und Stille | Der #1 New York Times-Bestseller auf Deutsch', [], [{'name': 'A Study in Drowning', 'part': '1'}],
              'German', 'A Study in Drowning') == 'Zeilen aus Sturm und Stille'
    # a kind line as the kept part stays dropped
    assert nb('Roman nach einer wahren Geschichte | Der große neue Tatsachenroman der Nr.-1-Spiegel-Bestseller-Autorin', [], None, 'German',
              'Das letzte Versprechen') == ''
    assert nb('Bewegend, empathisch, tiefgründig | Der SPIEGEL-Bestseller', [], None, 'German', 'Ein Herz aus Papier und Sternen') == ''
    assert nb('Zeitgeschichtlicher Roman über drei Frauen | Der neue Bestseller', [], None, 'German', 'Lebensbande') == ''
    assert nb('Endlich: Spekulatius macht Sommerferien | Der neue Bestseller', [], None, 'German', 'Spekulatius') == ''
    assert nb('0 | Der SPIEGEL-Bestseller', [], None, 'German', '1995 Lichterfelde') == ''
    sw = 'Five Black Ballerinas, Fifty Years of Sisterhood, and Their Reclamation of a Groundbreaking History'
    assert nb(sw, [], None, 'English', 'The Swans of Harlem') == sw
    assert S._MARKETING.search('The groundbreaking new novel from the author of X')
    me = 'El método estoico para pensar con claridad, actuar con serenidad y mantenerte firme cuando la vida se complica'
    assert nb(me, [], None, 'English', 'Mente Inquebrantable') == me
    assert nb('La révolte', [], None, 'English', 'Mockingjay') == ''  # the translated-title case stays


def test_series_number_format_word():
    assert A.seq_fmt653('2, Dramatized Adaptation') == '2'
    assert A.seq_fmt653('1, The Stolen Heir') is None
    assert A.aud_part('6, Dramatized Adaptation') == '6'
    assert A.aud_part('1, The Stolen Heir') is None
    assert A.new_book_subtitle('The Generations Trilogy, Book 2', ser('Generations', '2, Dramatized Adaptation'),
                               [{'name': 'Generations', 'part': A.aud_part('2, Dramatized Adaptation')}], 'English', 'Alight') == ''
    assert A.new_book_subtitle('Rogue Clone, Book 6', [], [{'name': 'Rogue Clone', 'part': A.aud_part('6, Dramatized Adaptation')}], 'English', 'The Clone Empire') == ''


def test_title_tails():
    c = A.title_edition_cut639
    assert c('The Game of Life and How to Play It (The Original Unabridged and Complete Edition)', 'English') == 'The Game of Life and How to Play It'
    assert c('Astrid Lindgrens Märchen. Hörbuchklassiker', 'German') == 'Astrid Lindgrens Märchen'
    assert c('Rogue Squadron: Star Wars Legends (Rogue Squadron)', 'English') == 'Rogue Squadron'
    assert c('Defiance of the Fall 5: A LitRPG Adventure (Defiance of the Fall, Book 5)', 'English') != 'Defiance of the Fall 5'  # a numbered label
    assert c('Rogue Squadron: Star Wars Legends (X-Wing)', 'English') == 'Rogue Squadron: Star Wars Legends (X-Wing)'  # new words stay
    assert c("Fortson’s Signs, Symbols, and Secret Societies: The All Seeing Eye (Fortson's Signs, Symbols, and Secret Societies)", 'English') \
        == 'Fortson’s Signs, Symbols, and Secret Societies: The All Seeing Eye'
    assert c('Black Water, The', 'English') == 'The Black Water'
    assert c('Love, The', 'English') == 'Love, The'  # one word: no swap
    assert c('Hearts, Minds, The', 'English') == 'Hearts, Minds, The'  # another comma
    assert c('Raw: Die Komplette Reihe [Raw: The Complete Series]', 'German') == 'Raw: Die Komplette Reihe'


def test_own_series_bracket_with_volume():
    t = 'Dreamstate: A Conspiracy Theory (The Dreamstate Trilogy) (Volume 2)'
    assert A.own_vol_bracket653(t, ser('The Dreamstate Trilogy', '')) == ('Dreamstate: A Conspiracy Theory (The Dreamstate Trilogy)', ('2', 'The Dreamstate Trilogy'))
    assert A.own_vol_bracket653(t, ser('The Dreamstate Trilogy', '3')) is None  # numbered: nothing
    assert A.own_vol_bracket653(t, ser('Other', '')) is None
    assert A.own_bracket651('Dreamstate: A Conspiracy Theory (The Dreamstate Trilogy)', ser('The Dreamstate Trilogy', '')) == ('Dreamstate: A Conspiracy Theory', None)


def test_publisher_line_subtitles():
    nb = A.new_book_subtitle
    assert nb('Compact SilverLine', [], [{'name': 'Compact SilverLine - Französisch', 'part': ''}], 'German', 'Sofort Französisch sprechen') == ''
    assert nb('Compact SilverLine', [], None, 'German', 'Sofort Französisch sprechen') == 'Compact SilverLine'  # no such series
    assert nb('Florence Scovel Shinn Classics', [], None, 'English', 'The Game of Life', authors=['Florence Scovel Shinn']) == ''
    assert nb('A Guide to the Classics', [], None, 'English', 'X', authors=['Florence Scovel Shinn']) == 'A Guide to the Classics'
    assert nb('1LIVE KLubbing Hörbuchedition', [], None, 'German', 'Naked') == ''
    assert nb('Buch 4 einer magischen Progression-Fantasy-Serie', ser('Der Heiler', '4'), [{'name': 'Der Heiler', 'part': '4'}], 'German', 'Der Heiler') == ''


def test_credits():
    assert A.real_author_filter(['not specified'], None, []) == []
    assert A.real_author_filter(['not specified', 'Collins'], 'Collins', []) == []
    assert A.real_author_filter(['Charles River Editors'], 'Charles River Editors', []) == ['Charles River Editors']  # the only credit stays
    assert S.is_role_credit('Norina Rüther - Einführung')
    assert S.is_role_credit('Yuri Rasovsky - adaptation from translation')
    assert A.real_author_filter(['G. M. Taboas Zayas', 'Who HQ'], 'Listening Library', ['Who-? by Who HQ']) == ['G. M. Taboas Zayas']
    assert A.real_author_filter(['Marcus Aurelius', 'Audible Sleep'], 'Audible Originals', []) == ['Marcus Aurelius']
    assert A.real_author_filter(['Disney Press', 'Suzanne Francis'], 'Audible Originals', []) == ['Suzanne Francis']
    assert A.real_author_filter(['Ully Arndt Studios', 'Frauke Nahrgang'], 'EUROPA', []) == ['Frauke Nahrgang']
    assert A.real_author_filter(['Ully Arndt Studios'], 'EUROPA', []) == ['Ully Arndt Studios']  # nobody else: it stays
    assert S.strip_series_format('A Study in Drowning (German)') == 'A Study in Drowning'
    assert S.strip_series_format('Germany (German)') == 'Germany'
