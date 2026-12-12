"""F658 (corpus batch 13, manual review of 300 fresh imports review300_g10, run g10b): German radio-play / series prefixes in titles,
split radio-play titles, garbled Audible series names and sequences, German blurb / prize subtitles, wider F657 krimi / volume-tail /
label rules, series from title / subtitle labels, comedian memoirs ('Comedy & Humor > Performing Arts' is no fiction ladder)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/f658_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402


def ser(name, q):
    return [{'name': name, 'sequence': q}]


def test_titles():
    tst = A.title_series_tail
    assert tst('Was perfekt war 1: Was perfekt war', ser('Was perfekt war', '1'), None, new650=True) == 'Was perfekt war'
    assert tst('Was perfekt war 1: Was perfekt war', ser('Was perfekt war', '1')) is None  # library: unchanged
    assert tst('Ein Ausgestoßener in einer anderen Welt: Ein Fantasy-LitRPG-Abenteuer: Buch 7 – Abgrundtiefer Wahnsinn',
               ser('Ein Ausgestoßener in einer anderen Welt', '7'), None, new650=True) == 'Abgrundtiefer Wahnsinn'
    assert tst('Ein Ausgestoßener in einer anderen Welt: Ein Fantasy-LitRPG-Abenteuer: Buch 7 – Abgrundtiefer Wahnsinn',
               ser('Ein Ausgestoßener in einer anderen Welt', '6'), None, new650=True) is None  # not the own number
    assert tst('Bibi Blocksberg, Elea Eluanda, Folge 162: Der verhexte Eulenstaub', ser('Bibi Blocksberg', '162'), None, new650=True) == 'Der verhexte Eulenstaub'
    assert tst('Bibi Blocksberg, Elea Eluanda, Folge 162: Der verhexte Eulenstaub', ser('Bibi Blocksberg', '163'), None, new650=True) is None
    assert tst('Folge 88: Schatz aus dem All', ser('Die drei ??? Kids', '88'), None, new650=True) == 'Schatz aus dem All'
    assert tst('Folge 88: Schatz aus dem All', ser('Die drei ??? Kids', '87'), None, new650=True) is None
    assert tst('Das Reich der Grasländer (1)', ser('Der letzte König von Osten Ard', '2.1'), None, new650=True) == 'Das Reich der Grasländer'
    assert tst('Das Reich der Grasländer (1)', ser('Der letzte König von Osten Ard', '2'), None, new650=True) is None
    assert A.kdp_krimi657('SYLTKRIMI Hünengrab – Küstenkrimi: Nordseekrimi', [{'name': 'SYLTKRIMI'}]) == 'Hünengrab'
    assert A.kdp_krimi657('SYLTKRIMI Grablicht: Nordseekrimi', [{'name': 'SYLTKRIMI'}]) is None  # one genre tail only
    assert A.own_vol_bracket653('Heartbroken: Healing from the Loss of a Spouse (Good Grief Series) (Volume 2)', ser('Good Grief Series', '2')) == \
        ('Heartbroken: Healing from the Loss of a Spouse (Good Grief Series)', ('2', 'Good Grief Series'))
    assert A.own_vol_bracket653('Heartbroken (Good Grief Series) (Volume 2)', ser('Good Grief Series', '3')) is None


def test_radio_play():
    assert A.radio_split658('und die singende Schlange (Neufassung)', 'Die drei ???') == 'Die drei ??? und die singende Schlange (Neufassung)'
    assert A.radio_split658('Und die singende Schlange', 'Die drei ???') is None  # capital 'Und': a normal title
    assert A.radio_split658('und die Schlange', 'Ein Hörspiel: 2. Teil') is None
    aud = [{'name': 'Benjamin Blümchen, Band Hörspiel zur TV-Serie', 'part': ''}]
    assert A.radio_series658('Benjamin Blümchen, Folge 169: Die verrückte Reise', None, aud) == ('Die verrückte Reise', None, 'Benjamin Blümchen', '169')
    assert A.radio_series658('Die verrückte Reise', None, aud) is None
    pj = [{'name': 'PJ MASKS. Das Original Hörspiel zur TV-Serie', 'part': ''}]
    assert A.radio_series658('Immer Ärger mit den Dinos', 'PJ MASKS 47-52', pj) == (None, '', 'PJ MASKS', '47-52')
    assert A.radio_series658('Immer Ärger mit den Dinos', 'PJ MASKS 47-52', [{'name': 'PJ MASKS. Das Original Hörspiel zur TV-Serie', 'part': '3'}]) is None


def test_series_names_and_sequences():
    assert A.vol_word_series658('Band Der Gesammelten Werke', ['Karl May']) == 'Karl Mays Gesammelte Werke'
    assert A.vol_word_series658('Band Der Gesammelten Werke', ['Karl May', 'X Y']) is None
    assert A.vol_word_series658('Folge dem Fluss', ['Karl May']) is None
    assert A.seq_garbled658('Pummeleinhorns Abenteuer 16', 'Das Pummeleinhorn', ('Das Pummeleinhorn, Band 16',)) == '16'
    assert A.seq_garbled658('Pummeleinhorns Abenteuer 16', 'Das Pummeleinhorn', ('Das Pummeleinhorn, Band 15',)) is None
    assert A.seq_garbled658('Staffel III', 'Flüsterwald', ('Flüsterwald, Band 10',)) == '10'
    assert A.seq_garbled658('America Falls Box Set', 'America Falls', ()) == ''
    assert A.seq_garbled658('2, Black Legion', 'Warhammer 40,000', ()) is None
    assert A.seq_garbled658('12', 'X Y Z', ('X Y Z, Band 3',)) is None
    assert A.nosers_title_label658('Lydia of Sparrow Creek Book 10 of the Sparrow Creek Saga') == ('Lydia of Sparrow Creek', 'Sparrow Creek Saga', '10')
    assert A.nosers_title_label658('The Book of the New Sun') is None
    assert S.noseries_label644('A Whisper Island Mystery Novel - Book 3 (Whisper Island Mysteries)') == ('', 'Whisper Island Mysteries', '3')


def test_subtitles():
    nbs = A.new_book_subtitle
    assert nbs('Das Pummeleinhorn, Band 16', ser('Das Pummeleinhorn', 'Pummeleinhorns Abenteuer 16'),
               [{'name': 'Das Pummeleinhorn', 'part': 'Pummeleinhorns Abenteuer 16'}], 'german', 'X') == ''
    assert nbs('America Falls Mega Collections', ser('America Falls', ''), [{'name': 'America Falls', 'part': 'America Falls Box Set'}], 'english', 'X') == ''
    assert nbs('Der letzte König von Osten Ard (2)', ser('Der letzte König von Osten Ard', '2.1'), [], 'german', 'X') == ''
    assert nbs('Hanni und Nanni Klassiker 2 (1972)', ser('Hanni und Nanni Klassiker', '2'), [], 'german', 'X') == ''
    assert nbs('Hanni und Nanni Klassiker 2 (1972)', ser('Hanni und Nanni Klassiker', '3'), [], 'german', 'X') == 'Hanni und Nanni Klassiker 2 (1972)'
    assert nbs('Ein Atemberaubender Archäologie-Thriller (Eden Black Archäologie-Thriller (Buch 2))', ser('Eden Black Archäologie-Thriller', '2'),
               [], 'german', 'X') == 'Ein Atemberaubender Archäologie-Thriller'
    sc = S.shop_cut642
    assert sc('Mitreißend, spannend und berührend: Der Roman der Autorin von »Die Postkarte«', 'german') == ''
    assert sc('Der neue Roman des Autors von »Der Gesang der Flusskrebse«', 'german') == ''
    assert sc('Longlist Deutscher Buchpreis 2026', 'german') == ''
    assert sc('Ein Roman über die Liebe', 'german') == 'Ein Roman über die Liebe'
    assert sc('Die Geschichte des Deutschen Buchpreises', 'german') == 'Die Geschichte des Deutschen Buchpreises'


def test_comedy_memoir_genres():
    roseanne = [['Biographies & Memoirs', 'Entertainment & Celebrities'], ['Comedy & Humor', 'Performing Arts']]
    assert S.comedy_memoir658(roseanne) == [roseanne[0], ['Arts & Entertainment', 'Performing Arts']]
    g = S.rebuild_genres([], roseanne)
    assert g == ['Biographies & Memoirs', 'Entertainment & Celebrities', 'Performing Arts'] and S.rebuild_genres(g, roseanne) == g
    assert S.rebuild_genres([], [['Biographies & Memoirs'], ['Comedy & Humor', 'Performing Arts']]) == ['Biographies & Memoirs', 'Performing Arts']
    # fiction with the stand-up shelf keeps the old reading
    romance = [['Romance'], ['Comedy & Humor', 'Performing Arts']]
    assert S.comedy_memoir658(romance) == romance and S.rebuild_genres([], romance)[0] == 'Romance'
    assert S.comedy_memoir658([['Comedy & Humor', 'Performing Arts']]) == [['Comedy & Humor', 'Performing Arts']]
    assert S.fiction_ladder646(['Comedy & Humor', 'Performing Arts'])  # unchanged
