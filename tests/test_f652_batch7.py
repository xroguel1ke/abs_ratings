"""F652 (corpus batch 7, manual review of 300 fresh imports review300_g4, run g4b): an unnumbered own series named in the title bracket
keeps the book's name (no prefix cut, not dropped as a publisher line), a title that is only the own series + number takes the subtitle's
volume name, title tails (':' at the end, ' - <name already in the title>', DOS code-page letters), 'Romantic Suspense' / 'Cozy Mystery'
taglines, a 'Band N der <adjective> <genre> mit ...' label, a bare pack count before ' | ', role credits in brackets / with mixed-case
degrees / as a bare word, the publisher's audio label as author, and real subtitles with 'Netflix' / "Winner's" kept."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/f652_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402


def ser(name, q):
    return [{'name': name, 'sequence': q}]


LA = 'Leadership Alchemy: Essential Truths for Driving Transformational Change (The Leadership Alchemy Series)'


def test_unnumbered_own_series_keeps_the_name():
    assert A.own_title_series652('The Leadership Alchemy Series', LA)
    assert not A.own_title_series652('The Leadership Alchemy Series', 'Essential Truths (The Leadership Alchemy Series)')  # no own prefix
    assert not A.own_title_series652("BBC Children's Classics", "Classics: Treasure Island (BBC Children's Classics)")  # an imprint word
    assert not A.own_title_series652('Other Series', LA)
    sp = A.unnum_prefix_split652('Leadership Alchemy: Essential Truths for Driving Transformational Change', ser('The Leadership Alchemy Series', ''))
    assert sp == ('Leadership Alchemy', 'Essential Truths for Driving Transformational Change')
    # a numbered series is the F574 case (the volume name stays alone)
    assert A.unnum_prefix_split652('Lockwood & Co.: The Hollow Boy', ser('Lockwood & Co.', '3')) is None
    # the publisher line check alone would drop it (publisher 'Leadership Alchemy Publishing')
    assert A.publisher_line643('The Leadership Alchemy Series', '', 'Leadership Alchemy Publishing')


def test_series_number_title_takes_the_volume_name():
    f = A.series_num_title652
    w = ser('Warhammer 40.000: Sabbat Worlds Crusade', '1')
    assert f('Warhammer 40.000: Sabbat Worlds Crusade 1', w, 'Der Doppelte Adler') == 'Der Doppelte Adler'
    assert f('The 39 Clues, Book 7', ser('The 39 Clues', '7'), "The Viper's Nest") == "The Viper's Nest"
    assert f('Warhammer 40.000: Sabbat Worlds Crusade 2', w, 'Der Doppelte Adler') is None  # another number
    assert f('Warlock: Book Three', ser('Warlock', '3'), '') is None  # no volume name
    assert f('Warhammer 40.000: Sabbat Worlds Crusade 1', w, 'Ein Science-Fiction-Roman') is None  # a kind line
    assert f('Warhammer 40.000: Sabbat Worlds Crusade 1', w, 'Books 1-3') is None
    assert f('Der Doppelte Adler', w, 'Warhammer 40.000') is None
    assert f('Urlaub in der Apokalypse 2', ser('Urlaub in der Apokalypse', '2'), 'Endzeitthriller') is None  # a genre compound
    assert f('Dragon Bound 4', ser('Dragon Bound', '4'), 'A Legacy Building Fantasy') is None  # a tagline
    assert f('Die Sauna 2', ser('Die Sauna', '2'), 'Das Wiedersehen, Erotische Novelle') is None
    assert f('Overlord, Vol. 14', ser('Overlord', '14'), 'The Witch of the Doomed Kingdom') is None  # the light-novel form (F560)
    assert f('Naturklänge 2', ser('Naturklänge', '2'), 'Ozeanwellen, Waldgeräusche, Regentropfen, Vogelstimmen') is None


def test_title_tails():
    c = A.title_shop_cut644
    assert c('Seeing The Unseen Realm:') == 'Seeing The Unseen Realm'
    assert c('Bunny McGarrys letzte Runde - Bunny McGarry') == 'Bunny McGarrys letzte Runde'
    assert c('Mord in Venedig - Ein Krimi') == 'Mord in Venedig - Ein Krimi'  # new words stay
    assert c('Love Me - Love You') == 'Love Me - Love You'
    assert c('Danza!: Amalia Hernández and El Ballet Folkl¢rico de México') == 'Danza!: Amalia Hernández and El Ballet Folklórico de México'
    assert c('Price List: 5 £ and 10 ¢') == 'Price List: 5 £ and 10 ¢'  # not between letters


def test_taglines():
    t = A.title_tagline647
    assert t("Silence Between the Storms: A Small Town, Brother's Best Friend Romantic Suspense")[:2] == \
        ('Silence Between the Storms', "A Small Town, Brother's Best Friend Romantic Suspense")
    assert t('SEAL of Refuge: A Christian Romantic Suspense')[:2] == ('SEAL of Refuge', 'A Christian Romantic Suspense')
    assert t('Chocolate Crinkle Cookie Murder: Paranormal Cozy Mystery')[:2] == ('Chocolate Crinkle Cookie Murder', 'Paranormal Cozy Mystery')
    assert t('Ireland: A Short History') is None


def test_genre_line_label():
    d = ser('Dragons of Elements', '3')
    assert S.own_label650('Band 3 der epischen Drachen-Romantasy mit magischem Academy-Setting', d, 'X') == ''
    assert S.own_label650('Band 2 der epischen Drachen-Romantasy mit magischem Academy-Setting', d, 'X') is None  # another number
    assert S.own_label650('Band 1 der Harry-Potter-Serie', ser('Dragons of Elements', '1'), 'X') is None


def test_pack_count_before_bar():
    assert S.shop_cut642('7 Books | Romance Collection') == ''
    assert S.shop_cut642('2 in 1 Buch | Ratgeber') == ''
    assert S.shop_cut642('Ein Leitfaden | Ratgeber') == 'Ein Leitfaden'


def test_role_credits():
    assert S.is_role_credit('Zoe Heller (Foreword By)') and S.role_base('Zoe Heller (Foreword By)') == 'Zoe Heller'
    assert S.is_role_credit('Emily Dickinson - introduction MEd LPC') and S.role_base('Emily Dickinson - introduction MEd LPC') == 'Emily Dickinson'
    assert not S.is_role_credit('Lintao (LT) Lu')
    assert not S.is_role_credit('Midori-Nico Mavric (Der Hörbuchsprecher)')
    assert A.real_author_filter(['Robert K. Gordon', 'translator']) == ['Robert K. Gordon']
    assert A.real_author_filter(['Ronald Malfi', 'Crystal Lake Audio'], 'Crystal Lake Publishing') == ['Ronald Malfi']
    assert A.real_author_filter(['Ultimate Football Heroes'], 'X', ['Ultimate Football Heroes'], ['Ultimate Football Heroes']) == ['Ultimate Football Heroes']  # alone stays
    assert A.real_author_filter(['Matt & Tom Oldfield', 'Ultimate Football Heroes'], 'X', ['Ultimate Football Heroes'], ['Ultimate Football Heroes']) \
        == ['Matt & Tom Oldfield']


def test_real_subtitles_with_marketing_words():
    csl = S.clean_series_label_subtitle
    assert csl('Warum Netflix so erfolgreich ist', [], 'German') == 'Warum Netflix so erfolgreich ist'
    assert csl("Build Your Winner's Circle for Ultimate Success", [], 'English') == "Build Your Winner's Circle for Ultimate Success"
    assert csl('Now a Netflix series', [], 'English') == ''
    assert csl('Ein Netflix-Original', [], 'German') == ''
    assert csl('Das neue Buch, jetzt als große TV-Serienverfilmung auf Netflix', [], 'German') == ''
    assert csl('Winner of the Booker Prize', [], 'English') == ''


def test_english_translation_bracket_on_com():
    t = 'Danza!: Amalia Hernández and El Ballet Folkl¢rico de México [Dance!: Amalia Hernández and the Folkloric Ballet of Mexico]'
    assert A.title_edition_cut639(t, 'English') == 'Danza!: Amalia Hernández and El Ballet Folklórico de México'
    assert S.en_bracket652('The Book of Life [Revised]') is None
    assert S.en_bracket652('El Camino de la Vida [The Road of Life 2]') is None  # a number the title lacks
    assert S.en_bracket652('El Camino de la Vida [The Road]') is None  # no name in both
