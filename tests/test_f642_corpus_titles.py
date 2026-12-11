"""F642 (corpus test 2026-12-11: 20,000 real Audible books replayed offline as new imports): title / subtitle shop conventions -
own-series labels in more spellings, shop parts of a subtitle, edition notes, Audible.de's English translation in brackets, the own
series name in front of a non-volume rest, a title written twice; tools/plaus_rules.py no longer flags the kept forms."""
import os
import sys

import abs_ratings as A
import abs_series as S

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, 'tools'))
import plaus_rules as PL  # noqa: E402

SRC = open(os.path.join(ROOT, 'abs_ratings.py'), encoding='utf-8').read()


def ser(*xs):
    return [{'name': n, 'sequence': q} for n, q in xs]


# own-series labels: cleared by clean_series_label_subtitle (new books and the library, like F558 / F577)
def test_own_series_label_spellings():
    csl = S.clean_series_label_subtitle
    assert csl('Tee? Kaffee? Mord! 4-6', ser(('Tee? Kaffee? Mord!', '4-6'))) == ''
    assert csl('Die ISombies 1-6', ser(('Die ISombies', '1-6'))) == ''
    assert csl('Tee? Kaffee? Mord! 1-3', ser(('Tee? Kaffee? Mord!', '4-6'))) != ''  # another range
    assert csl('An Unlucky 13 Standalone', ser(('Unlucky 13', None))) == ''
    assert csl('A Single Dad Society Standalone', ser(('Single Dad Society', None))) == ''
    assert csl('A Moo U Hockey Romance', ser(('Moo U Hockey', '1'))) == ''
    assert csl('A Stephanie Plum Holiday Novel', ser(('Stephanie Plum', '8.5'))) == ''
    assert csl('A Sigma Force Short Story', ser(('Sigma Force', '10.5'))) == ''
    assert csl('A Mitch Rapp Novel by Don Bentley', ser(('Mitch Rapp', '23'))) == ''
    assert csl('China Bayles Mysteries', ser(('China Bayles', '28'))) == ''
    assert csl('Ein Fall für Sebastian Bergman 6', ser(('Sebastian Bergman', '6'))) == ''
    assert csl('Ein Fall für Cormoran Strike', ser(('Cormoran Strike', '6'))) == ''
    assert csl('Ein Nina-Portland-Thriller 1', ser(('Nina Portland', '1'))) == ''
    assert csl('Dr. Siri ermittelt 5', ser(('Dr. Siri', '5'))) == ''
    assert csl('Rabenschatten (3)', ser(('Rabenschatten', '3'))) == ''
    # kept: genre taglines, other numbers, other series, real subtitles
    assert csl('A Christmas Novel', ser(('Stephanie Plum', '8'))) == 'A Christmas Novel'
    assert csl('A Historical Regency Romance Novel', ser(('Moo U Hockey', '1'))) == 'A Historical Regency Romance Novel'
    assert csl('Die schnelle Hilfe 1', ser(('Die schnelle Hilfe', '15'))) == 'Die schnelle Hilfe 1'
    assert csl('Ein Fall für Sebastian Bergman 6', ser(('Sebastian Bergman', '5'))) != ''
    assert csl('A Memoir by Lady Trent', ser(('Memoirs by Lady Trent', '1'))) == ''  # F558 as before
    assert csl('A Novel by the Author of The Silence of the Lambs', ser(('Hannibal Lecter', '0.5'))) != ''
    assert csl('Die Online-Omi räumt auf', ser(('Die Online-Omi', None))) == 'Die Online-Omi räumt auf'
    assert csl('Stories from Joe Pickett Country', ser(('Joe Pickett', None))) == 'Stories from Joe Pickett Country'


def test_shop_cut():
    sc = S.shop_cut642
    assert sc('Roman | Österreichischer Buchpreis 2022', 'German') == ''
    assert sc('Roman - Der ultra spicy BookTok-Hype – verboten heiß und ein absolutes Guilty Pleasure!', 'German') == ''
    assert sc('Thriller - »Einfach unvergesslich.« Karin Slaughter', 'German') == ''
    assert sc('Ein Jack-Reacher-Roman - Jetzt auf Amazon Prime Video! Verfilmt als »Reacher – Staffel 3«', 'German') == ''
    assert sc('Zwei Männer, Kilts und jede Menge Whisky | Mit einem Vorwort von Diana Gabaldon', 'German') == 'Zwei Männer, Kilts und jede Menge Whisky'
    assert sc('Familienchaos ahoi - Roman', 'German') == 'Familienchaos ahoi'
    assert sc('Manche Bücher liest du nicht. Manche Bücher lesen dich. (Roman)', 'German') == 'Manche Bücher liest du nicht. Manche Bücher lesen dich.'
    assert sc('100 Remarkable Remedies for the Curious Gardener | THE PERFECT CHRISTMAS GIFT', 'English') == '100 Remarkable Remedies for the Curious Gardener'
    # edition notes
    assert sc('The New Strategy of Negotiauctions (Second Edition)', 'English') == 'The New Strategy of Negotiauctions'
    assert sc('A Practical Approach to Enhancing Organizational Performance 2nd Edition', 'English') == 'A Practical Approach to Enhancing Organizational Performance'
    assert sc('Concepts and Guidance, Fifth Edition', 'English') == 'Concepts and Guidance'
    assert sc('20th Anniversary Edition', 'English') == ''
    assert sc('Deutsche Ausgabe', 'German') == ''
    assert sc('More Heroes! More Villains! More Science! Spectacular Second Edition', 'English') == 'More Heroes! More Villains! More Science! Spectacular Second Edition'
    assert sc("A Quarterback's Journey: Young Reader's Edition", 'English') == "A Quarterback's Journey: Young Reader's Edition"
    # Audible.de's English translation in brackets - German books only, never a German bracket or one with its own numbers
    assert sc('Von den Anfängen bis zur Gegenwart [From the Beginnings to the Present Day]', 'German') == 'Von den Anfängen bis zur Gegenwart'
    assert sc('Von den Anfängen bis zur Gegenwart [From the Beginnings to the Present Day]', 'English').endswith('Day]')
    # unchanged: real subtitles and labels (the label rules decide those)
    for x in ('Mit dem Rucksack durch Indien', 'The Dragon King Trilogy - Book 3', 'Lies meinen Text! - Folge 1', 'A Psychological Thriller',
              'Die Rückkehr des Königs. Deutsche Ausgabe'):
        assert sc(x, 'German') == x
    assert sc(None) is None and sc('') == ''


def test_new_book_subtitle_uses_shop_cut():
    nb = A.new_book_subtitle
    s = ser(('Kommissarin Bernstein', '2'))
    assert nb('Kommissarin Bernstein 2 [Inspector Bernstein, Book 2]', s, [{'name': 'Kommissarin Bernstein', 'part': '2'}], 'German') == ''
    assert nb('Roman | Österreichischer Buchpreis 2022', [], [], 'German') == ''
    assert nb('Entführung, Verrat und Geheimnisse', [], [], 'German') == 'Entführung, Verrat und Geheimnisse'
    assert "(sc642_ := _sc642(meta['subtitle'], meta.get('language') or lang)) != meta['subtitle']" in SRC


def test_title_edition_and_translation_cut():
    c = A.title_edition_cut639
    assert c('The High-Velocity Edge (Second Edition)') == 'The High-Velocity Edge'
    assert c('Change Your Brain, Change Your Life (Revised and Expanded)') == 'Change Your Brain, Change Your Life'
    assert c('Anam Cara [Twenty-fifth Anniversary Edition]') == 'Anam Cara'
    assert c('Cured by Love (Twisted Hearts 2) (German Edition)', 'German') == 'Cured by Love (Twisted Hearts 2)'
    assert c("Hunters Entscheidung [Hunter's Decision]", 'German') == 'Hunters Entscheidung'
    assert c("Hunters Entscheidung [Hunter's Decision]", 'English') == "Hunters Entscheidung [Hunter's Decision]"
    assert c('Mimic & Ich: Ein LitRPG Abenteuer [Mimic & Me: A LitRPG Adventure]', 'German') == 'Mimic & Ich: Ein LitRPG Abenteuer'
    for t in ('Was ist Materie? [Originaltonaufnahmen 1949/1952]', 'Die drei ??? und das versunkene Schiff [Kopfhörer-Hörspiel]',
              'Dunkle Psychologie Komplettset [9-in-1]', 'The Complete Plays of Aeschylus (Annotated)', 'A Tale of Two Cities [Tantor]',
              'Defiance (Rewrite)', 'We Are Legion (We Are Bob)'):
        assert c(t, 'German' if '[' in t and 'Tantor' not in t else 'English') == t
    assert 'title_edition_cut639(fmt0_(x), meta.get' in SRC


def test_own_prefix_rest_must_be_a_volume_name():
    p = A.own_prefix_title574
    assert p('The Lost Stories: Based on true holiday events that changed the course of history', [{'name': 'Lost Stories'}]) is None
    assert p('Power of Five: Reverse Harem Fantasy', [{'name': 'Power of Five'}]) is None
    assert p('Mimic & Ich: Ein LitRPG Abenteuer [Mimic & Me', [{'name': 'Mimic & Ich'}]) is None
    assert p('Lockwood & Co.: The Hollow Boy', [{'name': 'Lockwood & Co.'}]) == 'The Hollow Boy'
    assert p('Syl: Nucleus', [{'name': 'Syl'}]) == 'Nucleus'


def test_title_twice():
    assert "new_t = dup642 = m642.group(1).strip()" in SRC
    assert "'the title twice' if dup642" in SRC


def test_plaus_rules_kept_forms():
    chk = lambda *a: {r for r, _, _ in PL.check(*a)}
    # genre taglines / content words are no shop line; marketing in a tagline still is
    assert 'plaus: subtitle looks like a shop line' not in chk('T', 'A Historical Regency Romance Novel', [], [], ['Romance'], '2020')
    assert 'plaus: subtitle looks like a shop line' not in chk('T', 'A Novel of Abigail Adams', [], [], ['X'], '2020')
    assert 'plaus: subtitle looks like a shop line' not in chk('T', 'Jesus and the Roman Empire in 33 AD', [], [], ['X'], '2020')
    assert 'plaus: subtitle looks like a shop line' not in chk('T', 'How to Pick and Use the 45 Most Powerful Herbal Antibiotics', [], [], ['X'], '2020')
    assert 'plaus: subtitle looks like a shop line' in chk('T', 'A totally unputdownable crime thriller', [], [], ['X'], '2020')
    assert 'plaus: subtitle looks like a shop line' in chk('T', 'Roman | Österreichischer Buchpreis 2022', [], [], ['X'], '2020')
    assert 'plaus: subtitle looks like a shop line' in chk('T', 'A Novel', [], [], ['X'], '2020')
    assert 'plaus: subtitle looks like a shop line' in chk('T', 'Gentleman Bastard, Book 1', [], [], ['X'], '2020')
    # the series named inside real content
    assert 'plaus: subtitle names the series' not in chk('T', 'Stories from Joe Pickett Country', [], [('Joe Pickett', None)], ['X'], '2020')
    assert 'plaus: subtitle names the series' in chk('T', 'Camino, Book 2', [], [('Camino', '2')], ['X'], '2020')
    assert 'plaus: subtitle names the series' in chk('T', 'A Discworld Novel', [], [('Discworld', '2')], ['X'], '2020')
    # volume words in the series' own form; a bracketed label stays flagged
    assert 'plaus: volume word in title' not in chk('Bibi Blocksberg, Folge 2: Hexerei in der Schule', None, [], [('Bibi Blocksberg', '2')], ['X'], '2020')
    assert 'plaus: volume word in title' not in chk('That Time I Got Reincarnated as a Slime, Vol. 9', None, [], [('That Time I Got Reincarnated as a Slime', '9')], ['X'], '2020')
    assert 'plaus: volume word in title' in chk('Dragon Savior (Dragon Tamers of Pyralis Book 4)', None, [], [], ['X'], '2020')
    # brackets of Audible's split parts / the series name are fine
    assert 'plaus: bracket or | in title' not in chk('A Court of Thorns and Roses (Part 1 of 2)', None, [], [('A Court of Thorns and Roses', '1')], ['X'], '2020')
    assert 'plaus: bracket or | in title' not in chk('Pimsleur Chinese (Mandarin) Level 4', None, [], [('Pimsleur Chinese (Mandarin)', '23')], ['X'], '2020')
    assert 'plaus: bracket or | in title' in chk('Cured by Love (Twisted Hearts 2)', None, [], [('Twisted Hearts', '2')], ['X'], '2020')
    # an author in the title: only the folder / tag forms
    assert 'plaus: author name in title' in chk('Brandon Sanderson - Mistborn', None, ['Brandon Sanderson'], [], ['X'], '2020')
    assert 'plaus: author name in title' in chk('Mistborn (Brandon Sanderson)', None, ['Brandon Sanderson'], [], ['X'], '2020')
    assert 'plaus: author name in title' not in chk("Allen Carr's Easy Way to Quit Vaping", None, ['Allen Carr'], [], ['X'], '2020')
    assert 'plaus: author name in title' not in chk('The Letters of J. R. R. Tolkien', None, ['J. R. R. Tolkien'], [], ['X'], '2020')
