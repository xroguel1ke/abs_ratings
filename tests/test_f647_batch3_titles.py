"""F647 (corpus batch 3, manual review of 300 holdout imports of run h2; categories B, C, D, E, F, G, M, O): shop lines as subtitles,
own-series labels under another spelling, KDP title tails, a genre-line series name, company / radio credits, credits that name
nobody, HTML entities from Audible."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/f647_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402


def ser(name, q):
    return [{'name': name, 'sequence': q}]


def test_title_shop_tails_new_books():
    cut = lambda t, lang='German': A.title_edition_cut639(t, lang)
    assert cut('Nordsee Magd. Küstenkrimi') == 'Nordsee Magd'
    assert cut('Caffè Latte mit Schuss. Gardasee-Krimi') == 'Caffè Latte mit Schuss'
    assert cut('Ich will es noch mal unanständig! Anregende Geschichten für heiße Nächte. Erotisches Hörbuch') == 'Ich will es noch mal unanständig!'
    assert cut('Fade to Black: An AFK Book', 'English') == 'Fade to Black'
    assert cut('PREMIUM-BUNDLE - Rhetorik, Kommunikation, Selbstbewusstsein') == 'Rhetorik, Kommunikation, Selbstbewusstsein'
    # no such tail
    for t in ('Mr. Mercedes', 'Rehragout-Rendezvous. Filmhörspiel', 'Der Krimi', 'Weight Loss Hypnosis Bundle for Women', 'Dr. No'):
        assert cut(t) == t, t


def test_title_tagline_split():
    tg = A.title_tagline647
    assert tg('Sturmherzen: eine Smalltown MM Romance mit heißen Handwerkern') == ('Sturmherzen', 'eine Smalltown MM Romance mit heißen Handwerkern', None)
    assert tg('Wiedergeburt des Magus 2: Ein Progression-Fantasy-Abenteuer') == ('Wiedergeburt des Magus 2', 'Ein Progression-Fantasy-Abenteuer', None)
    assert tg('The Last Happy Summer: An Emotional Family Drama set in Boston during World War Two')[1].startswith('An Emotional Family Drama')
    # a series label bracket after the tagline is returned on its own (the loop's bracket cut comes later)
    assert tg('The Last Happy Summer: An Emotional Family Drama set in Boston during World War Two (The Days of War Series Book 1)') == \
        ('The Last Happy Summer', 'An Emotional Family Drama set in Boston during World War Two', 'The Days of War Series Book 1')
    for t in ('Ireland: A Short History', 'Deutschland: Ein Wintermärchen', 'Star Wars: A New Hope', 'Ivanhoe: A Romance (Annotated)',
              'Baldwin: A Love Story', 'You Shook Me All Night Long: A Jack Reacher Story', 'Sapphic in the Shadows: A 1920s New York Mystery'):
        assert tg(t) is None, t


def test_bookword_title():
    assert A.bookword_title647('Jo and Riley Book Two The Weight of Light') == ('The Weight of Light', 'Jo and Riley', '2')
    for t in ('The Book Thief', 'Book Two', 'The Jungle Book', 'My Book of Life'):
        assert A.bookword_title647(t) is None, t


def test_title_series_tail_dash_series_and_numbered_name():
    assert A.title_series_tail('Schleier aus Lügen - Bunburry: Ein Idyll zum Sterben', ser('Bunburry - Ein Idyll zum Sterben', '21')) == 'Schleier aus Lügen'
    assert A.title_series_tail('Conni 15 1: Mein Leben, die Liebe und der ganze Rest', ser('Conni 15', '1')) == 'Mein Leben, die Liebe und der ganze Rest'
    # another number / a series name without a digit of its own / a tagline rest stay
    assert A.title_series_tail('Conni 15 2: Mein Leben', ser('Conni 15', '1')) is None
    assert A.title_series_tail('Fonk 1: Geheimagent aus dem All', ser('Fonk', '1')) is None
    assert A.title_series_tail('Bunburry - Ein Idyll zum Sterben', ser('Bunburry - Ein Idyll zum Sterben', '21')) is None


def test_own_variant_label():
    ov = S.own_variant_label647
    for sub, sr in (('Taxi, Tod und Teufel 15', ser('Mord auf Friesisch', '15')), ('Bibi und Tina 6', ser('Bibi und Tina 1-50', '6')),
                    ('Pendergast 4', ser('Aloysius Pendergast', '4')), ('Robert Langdon 3', ser('Robert Langdon (gekürzt)', '3')),
                    ('Gezeitensternsaga 3', ser('Gezeitenstern-Saga', '3')), ('Der Weg des Waldläufers, Buch 9', ser('Der Weg des Waldläufers', '9')),
                    ('Kommissar Kluftinger 12', ser('Kommissar Kluftinger (Ungekürzt)', '12')), ('Staffel 1', ser('Die Stimme der Toten', '1')),
                    ('Harper Hall Trilogy, Volume 3', ser('Harper Hall of Pern', '3'))):
        assert ov(sub, sr), sub
    for sub, sr in (('Legend of Drizzt: Dark Elf Trilogy, Book 3', ser('Legend of Drizzt', '3')), ('Life Reset - Neo, Book 5', ser('New Era Online', '5')),
                    ('Star Trek Vanguard 1', ser('Vanguard', '1')), ('Die schnelle Hilfe 1', ser('Die schnelle Hilfe', '15')),
                    ('Apollo 13', ser('Apollo', '12')), ("Publisher's Pack 1", ser('Legend of the Arch Magus', '1')),
                    ('Movers, Shakers, and History Makers', [])):
        assert not ov(sub, sr), sub


def test_subtitle_shop_and_author_lines():
    sh = S.sub_shop647
    for sub in ('Gekürzte Hörfassung', 'Komplette Reihe', 'Das Original-Hörspiel zum Kinofilm', 'Die komplette Reihe in einem Buch',
                'Ungekürztes Hörbuch', 'Die vollständige Lesung', 'Das ungekürzte Hörspiel', 'Originally published as Do Androids Dream of Electric Sheep?'):
        assert sh(sub) == '', sub
    assert sh('How Markets Shape Cities (The MIT Press)') == 'How Markets Shape Cities'
    assert sh('Crime and Punishment at an Opioid Startup Originally published as The Hard Sell') == 'Crime and Punishment at an Opioid Startup'
    for sub in ('The Press Gang (A Novel)', 'Die Kunst des Lesens', 'A History of the Press'):
        assert sh(sub) == sub, sub
    au = S.author_sub647
    assert au('A Leo Tolstoy Short Story', ['Leo Tolstoy']) and au('Ein Porträt von Simon Graf', ['Simon Graf'])
    assert not au('A Portrait of Simon Graf', ['Simon Graf']) and not au('A Short Story', ['Leo Tolstoy'])
    assert A.sub_new647('Hypnosis & Subliminal', [], ['Erick Brown Hypnosis'], 'Hypnosis & Subliminal LLC') == ''
    assert A.sub_new647('Taxi, Tod und Teufel 15', ser('Mord auf Friesisch', '15')) == ''
    assert A.sub_new647('The Autobiography', [], ['Kieran Read'], 'Headline') == 'The Autobiography'
    # the new-book path
    assert A.new_book_subtitle('Gekürzte Hörfassung', [], None, 'German', 'Die Schuld') == ''
    assert A.new_book_subtitle('A Leo Tolstoy Short Story', [], None, 'English', 'The Death of Ivan Ilyich', authors=['Leo Tolstoy']) == ''


def test_genre_line_series():
    g = S.genre_series_label647
    assert g('Ein Wolf-Gestaltwandler-Liebesroman', '2', 'Rune Moon Wolves, Book 2') == 'Rune Moon Wolves'
    assert g('Ein Polarkreis-Krimi', '5', 'Die Åre-Morde, Band 5') == 'Die Åre-Morde'
    assert g('Ein Polarkreis-Krimi', '4', 'Die Åre-Morde, Band 5') is None  # numbers must match
    assert g('Die Åre-Morde', '5', 'Ein Polarkreis-Krimi, Band 5') is None  # a real name stays


def test_company_and_radio_credits():
    f = A.real_author_filter
    assert f(['Adrienne Kress', 'Artful Doodlers Ltd.'], 'Scholastic Audio Books') == ['Adrienne Kress']
    assert f(['Janna Scharfenberg', 'DK Verlag'], 'Dorling Kindersley Verlag') == ['Janna Scharfenberg']
    assert f(['Jim French', 'Original Radio Broadcast'], 'Radio Spirits') == ['Jim French']
    assert f(['Original Radio Broadcast'], 'Radio Spirits') == []
    assert f(['Wolfe Locke'], 'Wolfe Locke') == ['Wolfe Locke']
    assert f(['Hans Meyer', 'Peter Ag'], 'X') == ['Hans Meyer', 'Peter Ag']  # 'AG' only in capitals


def test_nonperson_narrators():
    assert A.narr_list_fix(['uncredited'])[0] == []
    assert A.narr_list_fix(['anonymous'])[0] == []
    assert A.narr_list_fix(['George Burns', 'Gracie Allen', 'Old Time Radio'])[0] == ['George Burns', 'Gracie Allen']
    assert A.narr_list_fix(['Full Cast'])[0] == ['Full Cast']


def test_own_series_taglines_under_other_names():
    cl = S.clean_series_label_subtitle
    for sub, sr in (('An Orphan X Novel (Evan Smoak, Book 4)', ser('An Orphan X Novel', '4')),
                    ('A Prosecution Force Thriller (The Prosecution Force Thrillers, Book 8)', ser('Prosecution Force', '8')),
                    ('A DJ Slaughter Action Adventure Thriller', ser('DJ Slaughter', '6')), ('A Detective Hole Novel', ser('Harry Hole Series', '14')),
                    ('A DS George Cross Mystery', ser('George Cross Mysteries', '8')), ('Ein neuer Fall für Tempe Brennan', ser('Tempe Brennan (gekürzt)', '20')),
                    ('Ein Fall für Thomas Andreasson', ser('Thomas Andreasson ermittelt', '4')),
                    ('Ein Fall für Juncker und Kristiansen', ser('Juncker & Kristiansen', '1'))):
        assert cl(sub, sr) == '', sub
    for sub, sr in (('A Hockey Romance', ser('Moonshot Hockey', '4')), ('A Scottish Crime Thriller', ser('DCI Logan Crime Thrillers', '3')),
                    ('A Detective Novel', ser('Harry Hole', '2')), ('Ein Fall für Hanna', ser('Hanna Ahlander', '1')),
                    ('An Orphan X Novel (Evan Smoak, Book 5)', ser('An Orphan X Novel', '4'))):
        assert cl(sub, sr) != '', sub


def test_html_entities_from_audible():
    p = {'asin': 'B0BSVLP444', 'title': 'Undersea Warrior', 'subtitle': 'The World War II Story of &quot;Mush&quot; Morton',
         'authors': [{'name': 'Don Keith'}], 'narrators': [{'name': 'David de Vries'}], 'publisher_name': 'Hypnosis &amp; Subliminal LLC',
         'series': [{'title': 'R&amp;B', 'sequence': '1'}]}
    r = A.audible_result(p, 'B0BSVLP444', 'com')
    assert r['subtitle_raw'] == 'The World War II Story of "Mush" Morton'
    assert r['meta_raw']['publisher']['name'] == 'Hypnosis & Subliminal LLC' and r['meta_raw']['series'][0]['name'] == 'R&B'
    assert p['subtitle'].endswith('&quot; Morton')  # the recorded answer itself stays
