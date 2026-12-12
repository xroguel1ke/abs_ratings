"""F655 (corpus batch 10, manual review of 300 fresh imports review300_g7, run g7b): the bracket form of the tagline + own-series label
('<tagline> (Die Totengräber - Serie 1)'), no tagline as the title, '<series> N' for a later volume left with only the series name,
'(<own series> <word> <own number>)', subtitle = the cut title, any combination of edition adjectives, '. LitRPG-Serie' title tails,
press quotes on subtitles, the own label with a garbled series name, ' – <own series> (Teil N)', '<series> (Volume N): <tagline>' and
the casing nits of caps_title654."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/f655_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402

SRC = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'abs_ratings.py'), encoding='utf-8').read()


def ser(name, q):
    return [{'name': name, 'sequence': q}]


def test_tagline_series_bracket():
    tag = 'Eine militärische Zombie-Survival-Thriller-Serie'
    assert S.own_label650(f'{tag} (Die Totengräber - Serie 1)', ser('Die Totengräber', '1')) == ''
    assert S.own_label650(f'{tag} (Die Totengräber, Serie 2)', ser('Die Totengräber', '2')) == ''
    assert S.tag_serlabel655(f'{tag} (Die Totengräber - Serie 1)', ser('Die Totengräber', '1'))
    assert not S.tag_serlabel655(f'{tag} (Die Totengräber - Serie 3)', ser('Die Totengräber', '1'))  # another number
    assert not S.tag_serlabel655('Das Erwachen (Die Totengräber - Serie 1)', ser('Die Totengräber', '1'))  # a real name
    assert S.own_label650('Das Erwachen (Die Totengräber - Serie 1)', ser('Die Totengräber', '1')) == 'Das Erwachen'
    # a 'Book N' label keeps its tagline (library convention: 'Defiance of the Fall 5' + 'A LitRPG Adventure')
    assert S.own_label650('A LitRPG Adventure (Defiance of the Fall, Book 5)', ser('Defiance of the Fall', '5')) == 'A LitRPG Adventure'
    assert A.new_book_subtitle(f'{tag} (Die Totengräber - Serie 1)', [], [{'name': 'Die Totengräber', 'part': '1'}], 'German', 'Die Totengräber') == ''
    # F601 never makes a tagline the title
    assert A.series_name_title601('lib', 'k', ser('Die Totengräber', '1'), 'Die Totengräber', tag) is None


def test_series_name_volume_number():
    nb = A.own_num_bracket654
    assert nb('Geist im System (Buch 2)', ser('Geist im System', '2')) == 'Geist im System 2'
    assert nb('Geist im System (Buch 5)', ser('Geist im System', '5')) == 'Geist im System 5'
    assert nb('Kaiser der Grenzlande (Buch 1)', ser('Kaiser der Grenzlande', '1')) == 'Kaiser der Grenzlande'  # volume 1: the bare name
    assert nb('Die Reise des Wächters (Buch 1)', ser('Die Reise des Wächters', '1')) == 'Die Reise des Wächters'
    assert nb('Ein eigener Name (Buch 2)', ser('Geist im System', '2')) == 'Ein eigener Name'  # a volume name stays bare
    assert nb('Elfenkrone – Die Elfenkrone-Reihe (Teil 1)', ser('Die Elfenkrone-Reihe', '1')) == 'Elfenkrone'
    assert nb('Elfenkrone – Die Elfenkrone-Reihe (Teil 2)', ser('Die Elfenkrone-Reihe', '1')) is None
    assert A.own_vol_mid655('Ever Dark Academy (Volume 6): An M/M Vampire Romance', ser('Ever Dark Academy', '6')) == \
        ('Ever Dark Academy 6', 'An M/M Vampire Romance')
    assert A.own_vol_mid655('Ever Dark Academy (Volume 6): The Blood Moon', ser('Ever Dark Academy', '6')) is None  # no tagline
    assert A.own_vol_mid655('Ever Dark Academy (Volume 5): An M/M Vampire Romance', ser('Ever Dark Academy', '6')) is None


def test_own_series_word_bracket():
    ob = A.own_bracket651
    assert ob('Die Schuld des Vergessens (Kat und Lock ermitteln 2)', ser('Kat und Lock', '2')) == ('Die Schuld des Vergessens', None)
    assert ob('Die Schuld des Vergessens (Kat und Lock ermitteln 3)', ser('Kat und Lock', '2')) is None
    assert ob('Kat und Lock (Kat und Lock ermitteln 2)', ser('Kat und Lock', '2')) is None  # only the series name would be left
    assert "it only repeated the new title" in SRC  # 'Agricola: Invader' + subtitle 'Invader'


def test_title_tails():
    c = A.title_edition_cut639
    assert c('Daniel Defoe: Collected Works (Annotated and illustrated)', 'English') == 'Daniel Defoe: Collected Works'
    assert c('Emma (Illustrated & Annotated)', 'English') == 'Emma'
    assert c('Emma (Revised, Updated and Expanded)', 'English') == 'Emma'
    assert c('Emma (Annotated and Translated)', 'English') == 'Emma (Annotated and Translated)'  # a word outside the list
    assert c('Krieg der Clans. LitRPG-Serie', 'German') == 'Krieg der Clans'
    assert c('Gefahrenklasse A. LitRPG-Serie', 'German') == 'Gefahrenklasse A'
    assert c('Blutherrscher - Eine LitRPG-Serie', 'German') == 'Blutherrscher'
    assert c('Die Bernstein-Saga', 'German') == 'Die Bernstein-Saga'
    assert c('LitRPG-Serie', 'German') == 'LitRPG-Serie'


def test_subtitles():
    sc = S.shop_cut642
    assert sc("The Art of Thinking Strategically in a Complex World 'Wooldridge is like the teacher you wish you'd had' GUARDIAN", 'English') == \
        'The Art of Thinking Strategically in a Complex World'
    assert sc('A Memoir “A stunning and brave debut” NEW YORK TIMES', 'English') == 'A Memoir'
    assert sc("The Story of 'Good Night' BBC", 'English') == "The Story of 'Good Night' BBC"  # a short quoted name
    assert sc("'To be or not to be, that is the question' HAMLET", 'English') == "'To be or not to be, that is the question' HAMLET"  # nothing before
    g = ser("Der Trilogie,Apokalypse USA'", '2')
    assert S.own_label650('Buch 2 Der Trilogie, Apokalypse USA', g) == ''
    assert S.own_label650('Buch 3 Der Trilogie, Apokalypse USA', g) is None


def test_caps():
    c = A.caps_title654
    assert c('A COMING-OF-AGE SPACE ODYSSEY', 'English') == 'A Coming-of-Age Space Odyssey'
    assert c('MY MOTHER-IN-LAW AND ME', 'English') == 'My Mother-in-Law and Me'
    assert c('THE NEW STRAIN', 'English', min_words=2) == 'The New Strain'
    assert c('NEW STRAIN', 'English') is None and c('NEW STRAIN', 'English', min_words=2) == 'New Strain'
    assert 'min_words=2 if caps655_ else 3' in SRC  # F656: 3+ words also under a normal title


def test_guards():
    assert not S.tag_serlabel655('Ein Yorkshire-Krimi (Die Tom-Raven-Reihe 2)', ser('Die Tom-Raven-Reihe', '2'))  # a book tagline stays
    assert S.own_label650('Ein Yorkshire-Krimi (Die Tom-Raven-Reihe 2)', ser('Die Tom-Raven-Reihe', '2')) == 'Ein Yorkshire-Krimi'
    # the whole head is the series name: no cut inside it
    assert A.own_num_bracket654('Absolute Mastery: From Servant to Sovereign (BOOK 1)', ser('Absolute Mastery: From Servant to Sovereign', '1')) == \
        'Absolute Mastery: From Servant to Sovereign'
    assert A.own_num_bracket654('Aquilon: Der Wassermagier (Buch 1)', ser('Der Wassermagier', '1')) == 'Aquilon'
