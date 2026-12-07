"""Field loop titles / subtitles round 3 (user decisions 2026-12-06): F570 own-series label with ANOTHER number than the series field
goes, F571 bare own label + the title as subtitle, F572 ' - Book N' tail of a real subtitle, F573 own series name + (tagline, own
number). Library-wide last title / subtitle step, locks + file-tag guard as before."""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A
import abs_series as B

S = lambda *p: [{'name': n, 'sequence': q} for n, q in p]
csl = lambda s, ser, lang='English': B.clean_series_label_subtitle(s, ser, lang)
SRC = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'abs_ratings.py'), encoding='utf-8').read()


def test_f570_own_label_with_another_number_goes():
    f = B.other_number_label570
    assert f('Awaken Online, Book 12', S(('Awaken Online', '8')))  # the label counts the universe incl. the Tarot spin-off
    assert f('Awaken Online, Book 8', S(('Awaken Online', '5')))
    assert f('Dragonriders of Pern, Book 3', S(('Pern', '5')))  # another spelling (F561) + another number
    assert f('Kingsbridge, Book 4', S(('The Kingsbridge Novels', '0')))
    assert f('A Novel (Kingsbridge, Book 5)', S(('The Kingsbridge Novels', '4')))  # behind a bare 'A Novel'
    assert f('Book One Of The Spellmonger Series', S(('The Spellmonger', '17.5')))
    assert f('Legends & Lattes, Book 2', S(('Legends & Lattes', '0')))
    assert not f('Legends & Lattes, Book 0', S(('Legends & Lattes', '0')))  # own number: the older rules
    i = SRC.index("new_s, sub_why_ = '', 'own label + the title'")
    assert "if new_s and _onl570(new_s, abs_updates.get('series') or meta.get('series') or []):" in SRC[i:i + 400]


def test_f570_sub_series_other_series_and_bare_numbers_stay():
    f = B.other_number_label570
    for sub, ser in (('Legend of Drizzt: Dark Elf Trilogy, Book 3', S(('Legend of Drizzt', '3'))),
                     ('Legend of Drizzt: Legacy of the Drow, Book 1', S(('Legend of Drizzt', '7'))),
                     ('Transitions, Book I', S(('Legend of Drizzt', '20'))), ('Shadow of Terra, Book 3', S(('The Duchy of Terra', '9'))),
                     ('Light of Terra, Book 4 (The Duchy of Terra, Book 1)', S(('The Duchy of Terra', '4'))),  # bracket part: no whole label
                     ('Kingfountain, Book 0', S(('The Poisoner of Kingfountain Series', '1'))),  # another series
                     ('Eragon 3', S(('Eragon', '2'))), ('Dark Tower V', S(('The Dark Tower', '4'))),  # no label word
                     ('Awaken Online, Book 12', S(('Awaken Online', None))),  # no number to contradict
                     ('The Beginning After the End, Book 3, 4', S(('The Beginning After the End', '3-4'))),
                     ('A Thriller (Kingsbridge, Book 5)', S(('The Kingsbridge Novels', '4')))):
        assert not f(sub, ser), sub
    # imports / identity / Hardcover tails keep another number as before (clean_series_label_subtitle unchanged for it)
    assert csl('Awaken Online, Book 12', S(('Awaken Online', '8'))) == 'Awaken Online, Book 12'


def test_f571_bare_label_plus_title():
    ser = S(('The Wandering Inn', '11'))
    assert A.label_title_sub571('Book 11 - The Titan of Baleros', 'The Titan of Baleros', ser)
    assert A.label_title_sub571('Book 11: The Titan of Baleros', 'The Titan of Baleros', ser)
    assert not A.label_title_sub571('Book 12 - The Titan of Baleros', 'The Titan of Baleros', ser)  # another number
    assert not A.label_title_sub571('Book 11 - The Witch of Webs', 'The Titan of Baleros', ser)  # not the title
    assert not A.label_title_sub571('Book 11 - The Titan of Baleros', '', ser)
    i = SRC.index("new_s, sub_why_ = '', 'repeats the title'")
    assert "if new_s and label_title_sub571(new_s, t_fin, ser_now):" in SRC[i:i + 300]


def test_f572_book_number_tail_of_a_real_subtitle():
    cozy = 'A Cozy Guide to Annoying the Cults, Outsmarting the Fish, and Alienating Oneself'
    assert csl(cozy + ' - Book 1', S(('Heretical Fishing', '1'))) == cozy
    assert csl(cozy + ' - Book 2', S(('Heretical Fishing', '1'))) == cozy + ' - Book 2'  # another number
    assert csl('Heretical Fishing - Book 1', S(('Heretical Fishing', '1'))) == ''  # the series name: the older rules
    assert csl('Two Words - Book 1', S(('Other', '1'))) == 'Two Words - Book 1'  # too short to be a real subtitle
    assert csl('Dragonlady: Of Pern - Book 7', S(('Pern', '7'))) == 'Dragonlady: Of Pern - Book 7'  # ':' in the head: not this rule


def test_f573_series_name_with_tagline_and_own_number_in_brackets():
    ser = S(('This Trilogy is Broken', '3'))
    assert csl('This Trilogy Is Broken (A Comedy LitRPG Adventure, Book 3)', ser) == 'A Comedy LitRPG Adventure'
    assert csl('This Trilogy Is Broken (A Comedy LitRPG Adventure, Book 4)', ser) == 'This Trilogy Is Broken (A Comedy LitRPG Adventure, Book 4)'
    assert csl('Another Name (A Comedy LitRPG Adventure, Book 3)', ser) == 'Another Name (A Comedy LitRPG Adventure, Book 3)'
