"""F644 (corpus batch 2, manual review of 300 replayed imports): title / subtitle / series-name shop conventions - format and shop tails
of Audible's title, Audible.de episode forms, series / imprint labels as the subtitle of a book without series, other series' labels around
the own number, ad-copy / box-set subtitles, series-name shop marks, Hardcover's '<own title> Collection' series, the corpus replay's
embed simulation for the file-tag subtitle guard."""
import os

import abs_ratings as A
import abs_series as S

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = open(os.path.join(ROOT, 'abs_ratings.py'), encoding='utf-8').read()


def ser(*xs):
    return [{'name': n, 'sequence': q} for n, q in xs]


def test_title_shop_tails():
    c = A.title_edition_cut639
    assert c('Der Revolverheld / Der Gefangene. Hörspiel zur Star Wars-TV-Serie', 'German') == 'Der Revolverheld / Der Gefangene'
    assert c('Mit vereinter Macht / Der Weg der Jedi. Das Original-Hörspiel zur Star Wars-TV-Serie', 'German') == 'Mit vereinter Macht / Der Weg der Jedi'
    assert c('Cinderella 2 - Träume werden wahr (Hörspiel zum Disney Film)', 'German') == 'Cinderella 2 - Träume werden wahr'
    assert c('Good Dog (Scholastic Gold)', 'English') == 'Good Dog'
    assert c('How to Win in the Government Market - Second Edition (Nov 2024)', 'English') == 'How to Win in the Government Market'
    assert c('Haus Ashford - Magisches Erbe -', 'German') == 'Haus Ashford - Magisches Erbe'
    assert c('Welcome to Hebrew | Prolog.co.il (3421): A Complete Self-Study Course', 'English') == 'Welcome to Hebrew: A Complete Self-Study Course'
    # KDP ad line after ': ' (with or without the series bracket behind it)
    assert c('When the Wicked Prosper: An absolutely addictive FBI thriller with a jaw-dropping twist (Maya Frost FBI Thriller Book 2)', 'English') == 'When the Wicked Prosper'
    # a retelling tagline is no ad: it stays in the title here and goes to an empty subtitle in the new-book step (F579's way)
    lt = 'Lady in the Tower: A Rapunzel retelling with dragons, curses, and daring escape.'
    assert c(lt, 'English') == lt
    m = A.RE_RETELLING644.match(lt)
    assert m and m.group(1) == 'Lady in the Tower' and m.group(2) == 'A Rapunzel retelling with dragons, curses, and daring escape'
    assert A.RE_RETELLING644.match('The Sixth: A Modern Retelling of Faust').group(2) == 'A Modern Retelling of Faust'
    assert not A.RE_RETELLING644.match('Retelling: A Novel')
    # kept: real subtitles in the title, a box-set word, a lone radio-play word, other brackets
    assert c('Son of Hamas: A Gripping Account of Terror, Betrayal', 'English') == 'Son of Hamas: A Gripping Account of Terror, Betrayal'
    assert c('Apollo 8: The Thrilling Story of the First Mission to the Moon', 'English') == 'Apollo 8: The Thrilling Story of the First Mission to the Moon'
    assert c('Behind the Gates: Series Box Set', 'English') == 'Behind the Gates: Series Box Set'
    assert c('Die drei ??? Kids - Das Hörspiel', 'German') == 'Die drei ??? Kids - Das Hörspiel'
    assert c('Pride and Prejudice (Annotated)', 'English') == 'Pride and Prejudice'  # F654: a bracket of one edition word goes (was kept up to F653)
    assert c('Catch-22', 'English') == 'Catch-22'


def test_title_episode_forms():
    t = A.title_series_tail
    assert t('Der dunkle Turm – Schwarz (1)', ser(('Der dunkle Turm', '1'))) == 'Der dunkle Turm – Schwarz'
    assert t('Luzifer junior (Band 6) - Schule ist die Hölle', ser(('Luzifer junior', '6'))) == 'Schule ist die Hölle'
    assert t('Leo und die Abenteuermaschine, Folge 14: Leo und das bewegte Bild', ser(('Leo und die Abenteuermaschine', '14'))) == 'Leo und das bewegte Bild'
    assert t('Bibi & Tina, Folge 103: Die Schlossrenovierung', ser(('Bibi und Tina 101-', '103'))) == 'Die Schlossrenovierung'
    # kept: a lower-case rest is one title, another number, the bare series name
    assert t('Benjamin Blümchen, Folge 160: als Höhlenforscher', ser(('Benjamin Blümchen', '160'))) is None
    assert t('Der dunkle Turm – Schwarz (2)', ser(('Der dunkle Turm', '1'))) is None
    assert t('Rabenschatten (3)', ser(('Rabenschatten', '3'))) is None
    assert t('Luzifer junior (Band 6) - Schule ist die Hölle', ser(('Luzifer junior', '7'))) is None


def test_own_prefix_kind_rest():
    # F574 cuts the own series name in front - not when only the kind of book is left
    assert A.own_prefix_title574('Ein Wochenendtrip: Kurzroman', ser(('Ein Wochenendtrip', '1'))) is None
    assert A.own_prefix_title574('Nordleuchten: Filippa & Kian', ser(('Nordleuchten', '2'))) == 'Filippa & Kian'


def test_noseries_label():
    nl = S.noseries_label644
    assert nl('Joyce McPherson Biographies') == ('', None, None)
    assert nl('Made for Success Collection') == ('', None, None)
    assert nl('MIT Press Essential Knowledge Series') == ('', None, None)
    assert nl('The Neville Collection, Book 2') == ('', 'The Neville Collection', '2')
    assert nl('Nonprofit Law Series, Book 1') == ('', 'Nonprofit Law Series', '1')
    assert nl('The Pack Series Book Five Part II: The Trafficking Ring') == ('The Trafficking Ring', 'The Pack Series', None)
    assert nl('The Drowned Choir - Book Two') == ('', 'The Drowned Choir', '2')
    assert nl('Hard Case Crime, Book 65') == ('', 'Hard Case Crime', '65')
    # genre taglines and real subtitles are no labels
    assert nl('A Historical Regency Romance Collection') is None
    assert nl('The Story of Albrecht Dürer') is None
    assert nl('A Life in Art') is None
    assert nl('Advanced Trading Strategies for Breakouts, Reversals, and Major Trend Changes') is None


def test_new_book_subtitle_labels():
    nb = A.new_book_subtitle
    # no series anywhere: the label goes, the rest after ': ' stays
    assert nb('Joyce McPherson Biographies', [], [], 'English') == ''
    assert nb('The Neville Collection, Book 2', [], [], 'English') == ''
    assert nb('The Pack Series Book Five Part II: The Trafficking Ring', [], [], 'English') == 'The Trafficking Ring'
    # the book HAS a series: the no-series rule does not apply (F373: a sub-series label is its only mention)
    assert nb('Forgotten Realms: Transitions, Book 2', ser(('Legend of Drizzt', '21')), [], 'English') == 'Forgotten Realms: Transitions, Book 2'
    # only other series' labels around the own number (The Reversal)
    aud = [{'name': 'A Lincoln Lawyer Novel', 'part': '3'}]
    assert nb('Harry Bosch, Book 16 (Mickey Haller, Book 3)', ser(('A Lincoln Lawyer Novel', '3')), aud, 'English') == ''
    assert S.other_labels644('Harry Bosch, Book 16', ser(('A Lincoln Lawyer Novel', '3'))) is False
    assert S.other_labels644('Harry Bosch, Book 16 (Mickey Haller, Book 4)', ser(('A Lincoln Lawyer Novel', '3'))) is False
    # F611's form (a part names the own series): not this rule
    assert S.other_labels644('Light of Terra, Book 4 (The Duchy of Terra, Book 1)', ser(('The Duchy of Terra', '4'))) is False
    # real subtitles stay
    assert nb('A Life in Art', [], [], 'English') == 'A Life in Art'
    assert nb('The Story of Albrecht Dürer', [], [], 'English') == 'The Story of Albrecht Dürer'


def test_ad_and_edition_subtitles():
    sc = S.shop_cut642
    assert sc('Building the Spatial Internet / Fully Revised and Updated Edition', 'English') == 'Building the Spatial Internet'
    assert sc('Four-Book Series', 'English') == ''
    assert sc('12 Book Mail Order Bride Boxset', 'English') == ''
    assert sc('25 Book Box Set', 'English') == ''
    assert sc('The Complete Four Book Collection', 'English') == ''
    assert sc('A thrilling read of corruption, danger and revenge by Andrew Warren', 'English') == ''
    assert sc('The masterpiece of historical fiction perfect for fans of ALEXANDER: GOD, KING, MAN', 'English') == ''
    assert sc('An absolutely gripping and twisty psychological thriller', 'English') == ''
    assert sc('the gripping biopunk murder mystery sequel to The Tainted Cup', 'English') == ''
    assert sc("Blake Franklin's Early Cases (Box Set)", 'English') == "Blake Franklin's Early Cases"
    assert sc('Body Swap Gender Swap Breeding Erotica Box Set', 'English') == ''
    assert sc('Erlebe, wie sich der Sohn des Teufels in der Schule schlägt! Höllisch lustiges Hörbuch für Kinder ab 10 Jahren', 'German') == ''
    assert sc('Mit Frida in die Schule | Für Kinder ab 5 Jahren', 'German') == 'Mit Frida in die Schule'
    assert sc('Ein Zeitreise-Abenteuer - Abenteuer-Hörbuch für Kinder ab 8 Jahren', 'German') == 'Ein Zeitreise-Abenteuer'
    assert sc('5 Funny Stories and Jokes for Kids Ages 6–10', 'English') == '5 Funny Stories and Jokes for Kids Ages 6–10'
    # real subtitles with a strong-looking word stay
    for keep in ('A Gripping Account of Terror, Betrayal, Political Intrigue, and Unthinkable Choices',
                 'The Thrilling Story of the First Mission to the Moon', 'The Story of His Final Years and Greatest Masterpiece',
                 'A Memoir', 'Generate Monthly Cash Flow by Selling Options'):
        assert sc(keep, 'English') == keep


def test_series_name_marks():
    f = S.strip_series_format
    assert f("Earth's Children®") == "Earth's Children"
    assert f('Bibi und Tina 101-') == 'Bibi und Tina'
    assert f('Die Heavenly Bodies - Reihe') == 'Die Heavenly Bodies'
    assert f('Nightingales-Reihe') == 'Nightingales-Reihe'
    assert f('Catch-22') == 'Catch-22'
    assert f('Andrea Schnidt (gekürzt)') == 'Andrea Schnidt (gekürzt)'  # F179: an edition, it stays
    lg = S.series_name_lang644
    assert lg('Weiße Nächte [White Nights]', 'German') == 'Weiße Nächte'
    assert lg('Die Interstellare Bräute Programm [The Interstellar Brides Program]', 'German') == 'Die Interstellare Bräute Programm'
    assert lg('Ascend Online [publication order]', 'German') == 'Ascend Online [publication order]'
    assert lg('Weiße Nächte [White Nights]', 'English') == 'Weiße Nächte [White Nights]'


def test_hardcover_own_title_series():
    assert A.own_title_series644('The Kite Runner Collection', 'The Kite Runner')
    assert A.own_title_series644('Kite Runner Collection', 'The Kite Runner')
    assert not A.own_title_series644('The Kite Runner', 'A Thousand Splendid Suns')
    assert not A.own_title_series644('Outlander Collection Two', 'Outlander')
    assert 'own_title_series644(hs_name, title)' in SRC


def test_embed_sim_only_offline(monkeypatch):
    calls = []
    monkeypatch.setattr(A, 'embed_why_not', lambda *a, **k: calls.append(a) or None)
    monkeypatch.setattr(A, 'embed_on', lambda: False)
    monkeypatch.setattr(A, 'EMBED_SIM', True)
    monkeypatch.setattr(A.recorder, 'REPLAY_DIR', None)
    assert A.embed_clears_subtitle('k', {}, 'B000000000') is False  # live (no replay): the switch decides as before
    monkeypatch.setattr(A.recorder, 'REPLAY_DIR', '/rec')
    assert A.embed_clears_subtitle('k', {}, 'B000000000') is True
    assert 'k' not in A.EMBED_JOBS  # nothing is planned for a real embed
    monkeypatch.setattr(A, 'embed_why_not', lambda *a, **k: ('open review entry (title)', False))
    assert A.embed_clears_subtitle('k', {}, 'B000000000') is False  # not eligible: the guard keeps the subtitle as live
