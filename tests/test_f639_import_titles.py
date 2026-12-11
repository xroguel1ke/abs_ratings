"""F639 (import check 2026-12-11, 169 new books): title junk, marketing in titles / subtitles, series-label taglines, German and mood
genres, an omnibus range from the folder, franchise-name title prefixes."""
import os

import abs_ratings as A
import abs_series as S

SRC = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'abs_ratings.py'), encoding='utf-8').read()


# 1 - bracketed junk that normalize_title_text hides
def test_bracket_junk_title():
    assert A.bracket_junk639('[Cormoran Strike 08] - The Hallmarked Man', 'The Hallmarked Man')
    assert not A.bracket_junk639('Enemy A[n]t the Gates', 'Enemy A(n)t the Gates')  # F612: other bracket characters only
    assert not A.bracket_junk639('The Hallmarked Man', 'The Hallmarked Man')
    assert not A.bracket_junk639('Dune (Binaural)', 'Dune (Binaural)')
    assert not A.bracket_junk639('Foo [Bar]', 'Something Else')  # not the same title at all
    assert not A.title_drops_volume('[Cormoran Strike 08] - The Hallmarked Man', 'The Hallmarked Man',
                                    [{'name': 'A Cormoran Strike Novel', 'sequence': '8'}])
    assert 'brj_ = not same_lbl and bracket_junk639(cur_, aud_nb_)' in SRC


# 2 + 3 - marketing parenthesis / Signature Performance note in Audible's title
def test_title_marketing_and_signature_performance():
    assert A.title_edition_cut639('The Nickel Boys (Winner 2020 Pulitzer Prize for Fiction)') == 'The Nickel Boys'
    assert A.title_edition_cut639("Beloved (Oprah's Book Club)") == 'Beloved'
    assert A.title_edition_cut639('Foo (Booker Prize Winner)') == 'Foo'
    assert A.title_edition_cut639('Bar (A Read with Jenna Pick)') == 'Bar'
    assert A.title_edition_cut639('A Christmas Carol: A Signature Performance by Tim Curry') == 'A Christmas Carol'
    assert A.title_edition_cut639('Defiance (Rewrite)') == 'Defiance (Rewrite)'
    assert A.title_edition_cut639('Camp Half-Blood Confidential (Percy Jackson and the Olympians)') == \
        'Camp Half-Blood Confidential (Percy Jackson and the Olympians)'
    assert A.title_edition_cut639('The Prize') == 'The Prize'
    assert A.title_edition_cut639(None) == ''


# 4 - book-club / pick subtitles say nothing about the book
def test_book_club_subtitles_are_generic():
    for x in ("Reese's Book Club (A Novel)", 'A Read with Jenna Pick (A Novel)', "Oprah's Book Club", 'A GMA Book Club Pick (A Novel)',
              "A Novel (Reese's Book Club)", "Reese's Book Club: A Novel", 'A Novel', 'Roman'):
        assert A.RE_GENERIC_SUBTITLE.fullmatch(x), x
    for x in ('The Lock Pick', 'Book Club', 'The Book Club Murders', 'A Novel of the Dresden Files', 'Romane der Zwerge'):
        assert not A.RE_GENERIC_SUBTITLE.fullmatch(x), x


# 5 - own-series taglines and labels
def test_series_word_taglines():
    maid = [{'name': 'Molly the Maid', 'sequence': '3'}]
    assert A.new_book_subtitle('A Maid Novel', maid, [{'name': 'Molly the Maid', 'part': '3'}], 'English', "The Maid's Secret") == ''
    assert S.clean_series_label_subtitle('A Maid Novel', [{'name': 'Molly the Maid', 'sequence': '2'}], 'English') == ''  # The Mystery Guest
    shard = [{'name': 'Shardlake', 'sequence': '5'}]
    assert A.new_book_subtitle('A Matthew Shardlake Mystery', shard, [{'name': 'Shardlake', 'part': '5'}], 'English', 'Heartstone') == ''
    assert S.clean_series_label_subtitle('A Matthew Shardlake Mystery', shard, 'English') == ''
    # genre taglines stay, also next to a series holding the genre word
    for x in ('A Fantasy Novel', 'A LitRPG Adventure', 'A Novel of Suspense', 'A Thriller'):
        assert S.clean_series_label_subtitle(x, [{'name': 'Fantasy Island', 'sequence': '2'}], 'English') == x
    assert not S.tagline_words639('Cozy', ['Cozy Corner'])
    assert not S.tagline_words639('Inspector Morse', ['Morse Code Kids Club Detectives'])  # neither name holds the other
    assert S.tagline_words639('Inspector Morse', ['Inspector Morse'])
    assert S.clean_series_label_subtitle('A Texas Reckoners Novel', [{'name': 'Reckoners', 'sequence': '4'}], 'English') == 'A Texas Reckoners Novel'  # F558
    assert not S.tagline_words639("Destiny's Crucible Universe", ["Destiny's Crucible"])


def test_jack_ryan_label_other_reading_order():
    fs = [{'name': 'A Jack Ryan Novel (chronological order)', 'sequence': '22'}]
    aud = [{'name': 'A Jack Ryan Novel (chronological order)', 'part': '22'}, {'name': 'A Jack Ryan Novel (publication order)', 'part': '21'}]
    assert A.new_book_subtitle('A Jack Ryan Novel, Book 21', fs, aud, 'English', 'Chain of Command') == ''
    assert A.own_label617('A Jack Ryan Novel, Book 21', fs, aud)
    assert S.other_number_label570('A Jack Ryan Novel, Book 21', fs)  # the existing-book subtitle loop (F570)
    assert S._same_series_name('A Jack Ryan Novel', 'A Jack Ryan Novel (chronological order)')
    assert not S._same_series_name('A Jack Ryan Novel', 'Jack Ryan Jr.')
    assert not S._same_series_name('Order of the Stick', 'The Stick (reading order)')


def test_poirot_collection_label_tail():
    fs = [{'name': 'A Hercule Poirot Mystery', 'sequence': '3'}]
    sub = 'A Hercule Poirot Collection (Hercule Poirot Mysteries, Book 3)'
    assert S._same_series_name('Hercule Poirot Mysteries', 'A Hercule Poirot Mystery')
    assert S.clean_series_label_subtitle(sub, fs, 'English') == 'A Hercule Poirot Collection'  # F558: a collection tagline stays
    assert A.new_book_subtitle(sub, fs, [{'name': 'A Hercule Poirot Mystery', 'part': '3'}], 'English', 'Poirot Investigates') == 'A Hercule Poirot Collection'
    assert A.new_book_subtitle(sub, fs, [], 'English', 'Poirot Investigates') == 'A Hercule Poirot Collection'


# 6 - genres in English, mood tags no genres
def test_german_and_mood_genres():
    assert S.canonical_genre('Psychologie') == 'Psychological'
    assert S.canonical_genre('Literatur des Absurden') == 'Absurdist'
    assert S.canonical_genre('Großstadtleben') == 'City Life'
    assert S.canonical_genre('Übernatürliches') == 'Supernatural'
    assert S.canonical_genre('Emotionally Gripping') is None and S.canonical_genre('Heartfelt') is None
    assert S.canonical_genre('Psychological') == 'Psychological' and S.canonical_genre('Supernatural') == 'Supernatural'
    assert A.GENRE_MAP_DE['großstadtleben'] == 'City Life' and A.GENRE_MAP_DE['psychologie'] == 'Psychological'
    assert S.rebuild_genres(['Psychologie'], [['Literature & Fiction', 'Literature & Fiction', 'Psychologie']]) == ['Psychological']
    lion = S.rebuild_genres(['Historical Fiction', '20th Century', 'Emotionally Gripping', 'Heartfelt'],
                            [['Literature & Fiction', 'Genre Fiction', 'Friendship'], ['Literature & Fiction', 'Historical Fiction', '20th Century'],
                             ['Literature & Fiction', "Women's Fiction"]])
    assert 'Heartfelt' not in lion and 'Emotionally Gripping' not in lion and 'Historical Fiction' in lion
    assert S.rebuild_genres(lion, [['Literature & Fiction', 'Historical Fiction', '20th Century']]) == \
        S.rebuild_genres(S.rebuild_genres(lion, [['Literature & Fiction', 'Historical Fiction', '20th Century']]),
                         [['Literature & Fiction', 'Historical Fiction', '20th Century']])  # idempotent


# 7 - omnibus range from the folder
def test_folder_range():
    assert A.folder_range639({'relPath': 'T. H. White/Once and Future King/01-05 - The Once and Future King {Neville Jason}'}) == '1-5'
    assert A.folder_range639({'relPath': 'Stephen King/11-22-63 {Craig Wasson}'}) is None
    assert A.folder_range639({'relPath': 'A/B/01 - Title {N}'}) is None
    assert A.folder_range639({'relPath': 'A/B/05-01 - Title {N}'}) is None
    assert 'or folder_range639(item_data) == f"{strip_lead0(rng_.group(1))}-{strip_lead0(rng_.group(2))}"' in SRC


# 8 - franchise owner's name in front of a title by another author
def test_brand_prefix():
    for t, want in (('Tom Clancy Commander-in-Chief', 'Commander-in-Chief'), ('Tom Clancy True Faith and Allegiance', 'True Faith and Allegiance'),
                    ('Tom Clancy: Power and Empire', 'Power and Empire'), ('Tom Clancy Oath of Office', 'Oath of Office'),
                    ('Tom Clancy Chain of Command', 'Chain of Command'), ('Tom Clancy Command and Control', 'Command and Control'),
                    ("Robert Ludlum's The Bourne Legacy", 'The Bourne Legacy')):
        assert A.brand_prefix_cut639(t, ['Marc Cameron']) == want, t
    assert A.brand_prefix_cut639('Tom Clancy Chain of Command', ['Tom Clancy', 'Marc Cameron']) is None  # his own book
    assert A.brand_prefix_cut639('Star Wars: Thrawn', ['Timothy Zahn']) is None  # a franchise title stays
    assert A.brand_prefix_cut639('Dead or Alive', ['Tom Clancy']) is None
    # another author of the book's series in the library
    assert A.brand_prefix_cut639('Lee Child The Sentinel', ['Andrew Child'], {S.name_key('Lee Child')}) == 'The Sentinel'
    assert A.brand_prefix_cut639('Lee Child The Sentinel', ['Andrew Child']) is None
