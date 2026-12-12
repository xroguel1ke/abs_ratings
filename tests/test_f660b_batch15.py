"""F660B (corpus batch 15 part B, reviews review300_g12 / g13 / g14 - 900 fresh imports): series LABELS in forms the F659 normaliser
missed (box-set labels next to a range, swapped name parts, alias brackets, two-number labels, typo / plural / punctuation variants,
nested label brackets, 'Staffel S, Episode N', kind tagline + 'Buch N', a kind sentence before the label, pre-filled subtitles), junk
Audible sequences, no series from a sentence title / a volume title, role credits ('intro', 'foreward', 'dramatization', 'Regie...',
'-Übersetzer', only role credits), fiction-majority books left with a non-fiction genre, memoirs with only the bare memoir root."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/f660b_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402


def ser(name, q):
    return [{'name': name, 'sequence': q}]


def aud(*xs):
    return [{'name': n, 'part': q} for n, q in xs]


def test_label_forms():
    nbs = A.new_book_subtitle
    assert nbs('Steamborn Box Set Series, Book 3', ser('Steamborn Series', '7-9'), aud(('Steamborn Series', '7-9')), 'English', 'Stormborn') == ''
    assert nbs('A Dark Lakes Collection, Book 1', ser('Dark Lakes', '1-3'), aud(('Dark Lakes', '1-3')), 'English', 'Dark Lakes') == ''
    assert nbs('The Corps Justice Series Box Set, Book 1', ser('Corps Justice', '1-3'), aud(('Corps Justice', '1-3')), 'English', 'X') == ''
    assert nbs('Carcharodons: Warhammer 40,000', ser('Warhammer 40,000: Carcharodons', ''),
               aud(('Warhammer 40,000: Carcharodons', ''), ('Warhammer 40,000', '')), 'English', 'Carcharadons: Void Exile') == ''
    assert nbs('Aufgetaut, Band 4 (Unfrozen)', ser('Aufgetaut (Unfrozen)', '4'), aud(('Aufgetaut (Unfrozen)', '4')), 'German', 'X') == ''
    assert nbs('Die Hebamme von Berlin, Band 3 und 4', ser('Die Hebamme von Berlin', '3-4'), aud(('Die Hebamme von Berlin', '3-4')), 'German', 'X') == ''
    assert nbs('Prinzessin Lillifee Gute-Nacht-Geschichten 9 & 10', ser('Prinzessin Lillifee Gute-Nacht-Geschichten', '9 & 10'),
               aud(('Prinzessin Lillifee Gute-Nacht-Geschichten', '9 & 10')), 'German', 'X') == ''
    assert nbs('Laura und die Portugal-Mord 7', ser('Laura und die Portugal-Morde', '7'), aud(('Laura und die Portugal-Morde', '7')), 'German', 'X') == ''
    assert nbs('PERRY RHODAN NEO: Hörbuch-Paket 8', ser('PERRY RHODAN NEO. Hörbuch-Pakete', '8'), aud(('PERRY RHODAN NEO. Hörbuch-Pakete', '8')), 'German', 'Arkon, Teil 1') == ''
    assert nbs('(D) Hate 2', ser('D(H)ate', '2'), aud(('D(H)ate', '2')), 'German', '(D)Hate the Boss') == ''
    assert nbs('H2O, Staffel 3, Episode 26', ser('H2O - Plötzlich Meerjungfrau!', '26'), aud(('H2O - Plötzlich Meerjungfrau!', '26')), 'German', 'Komet im Anflug') == ''
    assert nbs('Ein Ackerman-Thriller. Die HÜTER-Reihe 1', ser('Die HÜTER-Reihe', '1'), aud(('Die HÜTER-Reihe', '1')), 'German', 'Im Labyrinth der Rache') == ''
    assert nbs('Ein Fantasy-LitRPG-Roman, Buch 6', ser('Arcane Kingdom Online', '6'), aud(('Arcane Kingdom Online', '6')), 'German', 'X') == ''
    assert A.label660('Dark Romance (Pain(t) It Black, Book 2)', ser('Pain(t) it Black', '2')) == 'Dark Romance'
    # stays: another number, a real title + number that is no name of the series (#115), a sub-series label of another series (F373)
    assert nbs('Laura und die Portugal-Mord 8', ser('Laura und die Portugal-Morde', '7'), aud(('Laura und die Portugal-Morde', '7')), 'German', 'X') != ''
    assert A.label660('Todgeweiht 4', ser('Freiherr Walewski - Der Letzte seines Stamms', '4')) is None
    assert A.label660('Steamborn Box Set Series, Book 3', ser('Steamborn Series', '3')) is None  # no range: the older rules decide
    assert A.label660('Ein Fantasy-LitRPG-Roman, Buch 7', ser('Arcane Kingdom Online', '6')) is None
    assert nbs('Shadow of Terra, Book 2', ser('The Duchy of Terra', '8'), aud(('The Duchy of Terra', '8'), ('Shadow of Terra', '2')), 'English', 'X') == 'Shadow of Terra, Book 2'
    assert not A.name_eq660('Mord', 'Morde')  # one word: no ending tolerance
    assert not A.name_eq660('The Last Stand', 'The Last Standard')


def test_sequences_and_noseries():
    assert A.junk_seq660('z') and A.junk_seq660('default g5roup name') and A.junk_seq660('20 Hörspiele') and A.junk_seq660('Minifälle')
    for q in ('1', '2.5', '1-3', '9 & 10', 'Staffel I', 'II', 'Box Band 2', '6, Volume 3', '12.1-3', ''):
        assert not A.junk_seq660(q), q
    assert A.vol_title660('From Elba to Ligny and Quatre Bras Volume I', 'Waterloo: The Campaign of 1815')
    assert not A.vol_title660('The Neville Collection Volume II', 'Waterloo: The Campaign of 1815')
    assert not A.vol_title660('From Elba to Ligny and Quatre Bras Volume I', 'Waterloo')
    assert A.new_book_subtitle('From Elba to Ligny and Quatre Bras Volume I', [], [], 'English', 'Waterloo: The Campaign of 1815') \
        == 'From Elba to Ligny and Quatre Bras Volume I'


def test_role_credits():
    for a in ('Jerry Robbins - dramatization', 'Thomas Wolfertz — Other Regieassistenz', 'Greg LeMond - foreward', 'Irving Wardle - intro',
              'Pia Jüngert -Übersetzer', 'Ada Limon - editor introduction', 'Sebastian Lockwood - adaptation'):
        assert S.is_role_credit(a), a
    assert S.role_base('Pia Jüngert -Übersetzer') == 'Pia Jüngert'
    assert S.role_base('Irving Wardle - intro') == 'Irving Wardle'
    for a in ('Jean-Paul Sartre', 'Mary Smith-Introvert', 'Anne -Marie Dupont', 'Otherland Press', 'Regina Spektor'):
        assert not S.is_role_credit(a), a


def test_genres():
    lad = [['Literature & Fiction', 'Genre Fiction', 'Coming of Age'], ['Literature & Fiction', 'Genre Fiction', 'Family Life'],
           ['Relationships, Parenting & Personal Development', 'Parenting & Families', 'Siblings']]
    out = S.fic_rescue660(lad)
    assert ['Literature & Fiction', 'Literary Fiction'] in out and lad[2] not in out
    assert 'Literary Fiction' in S.rebuild_genres(['Audiobook'], out)
    # a fiction genre left / a non-fiction majority: unchanged
    lad2 = [['Science Fiction & Fantasy', 'Fantasy', 'Epic'], ['History', 'Europe']]
    assert S.fic_rescue660(lad2) == lad2
    lad3 = [['Literature & Fiction', 'Genre Fiction', 'Family Life'], ['History', 'Europe'], ['History', 'Americas']]
    assert S.fic_rescue660(lad3) == lad3
    # Ulysses: one children's shelf next to 4+ adult 'Literature & Fiction' ladders; a children's classic shelf / another root stays
    uly = [["Children's Audiobooks", 'Action & Adventure'], ['Literature & Fiction', 'Action & Adventure', 'Classics'], ['Literature & Fiction', 'Classics'],
           ['Literature & Fiction', 'Anthologies & Short Stories', 'Anthologies'], ['Literature & Fiction', 'Genre Fiction', 'Literary Fiction']]
    assert S.kids_adult660(uly, 'Ulysses | Penguin Classics') == uly[1:]
    assert S.kids_adult660(uly, 'Ulysses for Kids') == uly
    assert S.kids_adult660([["Children's Audiobooks", 'Literature & Fiction', 'Classics']] + uly[1:], 'Robinson Crusoe') != uly[1:]
    assert S.kids_adult660(uly + [['Mystery, Thriller & Suspense', 'Mystery', 'Historical']], 'X') == uly + [['Mystery, Thriller & Suspense', 'Mystery', 'Historical']]


def test_title_is_series_name():
    # F660B (#115): the title IS the series name - '<words> N' sharing no word with it is the volume's title, a volume word + N still goes
    s = ser('Freiherr Walewski - Der Letzte seines Stamms', '4')
    assert A.sub_new647('Todgeweiht 4', s, [], None, 'Freiherr Walewski - Der Letzte seines Stamms') == 'Todgeweiht 4'
    assert A.sub_new647('Todgeweiht 4', s, [], None, 'Todgeweiht') == ''  # another title: the F647 Audible.de label as before
    assert A.sub_new647('Lektion 4', s, [], None, 'Freiherr Walewski - Der Letzte seines Stamms') == ''


def test_genre_topic_only():
    # 'The Reading List': only theme leaves and the topic 'World Literature > United States' - the nothing-left fallback gave 'United States'
    lad = [['Literature & Fiction', 'Genre Fiction', 'Family Life'], ['Literature & Fiction', 'Genre Fiction', 'Friendship'],
           ['Literature & Fiction', 'World Literature', 'United States', 'Asian American & Pacific Islander']]
    assert [g for g in S.rebuild_genres(['Audiobook'], S.fic_rescue660(lad)) if g != 'Audiobook'] == ['Literary Fiction']
    # one fiction ladder next to a bare non-fiction root (KDP religious texts) / a memoir ladder: unchanged
    one = [['Literature & Fiction', 'World Literature', 'United States']]
    assert S.fic_rescue660(one) == one
    mem = [['Biographies & Memoirs', 'Sports'], ['Literature & Fiction', 'Genre Fiction', 'Coming of Age'], ['Literature & Fiction', 'Genre Fiction', 'Sports']]
    assert S.fic_rescue660(mem) == mem
