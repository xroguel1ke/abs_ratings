"""F649 (corpus batch 4, manual review of 300 fresh imports review300_f1, run f2): series / pack labels as subtitle on books without an
Audible series (+ series fill), own-series title prefixes / brackets, title shop tails, imprint / staff author credits, the Essays shelf as
non-fiction, English age lines, a doubled series name, and Hardcover's full genre vote list kept in the cache (data only)."""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/f649_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402


def ser(name, q):
    return [{'name': name, 'sequence': q}]


def test_noseries_labels():
    nl = S.noseries_label644
    assert nl('Untouched Vol 4 of 6') == ('', 'Untouched', '4')
    assert nl('Book 12 of the Nicholas Cruwys Naval Series') == ('', 'Nicholas Cruwys Naval Series', '12')
    assert nl('A Beauregard the Monster Hunter Collection') == ('', None, None)
    assert nl('Global Basics 101 – Deine Serie für modernes Wissen') == ('', None, None)
    assert nl('Craft a Clear Message, Manage Emotions and Focus on a Solution (HBR 20-Minute Manager Series)') == \
        ('Craft a Clear Message, Manage Emotions and Focus on a Solution', None, None)
    assert nl('How to Make $10,000+ Per Month Writing for Other People Online (The Art & Business of Writing, Book 2)') == \
        ('How to Make $10,000+ Per Month Writing for Other People Online', 'The Art & Business of Writing', '2')
    assert nl('The Neville Collection, Book 2') == ('', 'The Neville Collection', '2')  # F644 as before
    assert nl('A Twisty Cozy Mystery (A Stacie Maroni Mystery, Book 12)') == ('A Twisty Cozy Mystery', 'A Stacie Maroni Mystery', '12')  # F644's fill
    assert nl("Volume 6 (Best Women's Erotica Series)") == ('', "Best Women's Erotica Series", '6')
    assert nl('Ein Leitfaden für Männer (Mann. Frau. Spannung. – Eine ehrliche Serie über Männlichkeit, Wut und Nähe)') == ('Ein Leitfaden für Männer', None, None)
    # no label signal / no name: stays
    for s in ('Easy Ways to Remember Names (Mental Performance)', 'Windsong Ridge Brides', 'A Christmas Collection', 'Book 2 of 3',
              'Part 1 of the Trilogy', 'A History of the World Series', 'How the NFL Really Works (And Doesn\'t)', 'A Life of Reinvention (Pulitzer Prize Winner)'):
        assert nl(s) is None, s


def test_new_book_subtitle_without_series():
    nbs = lambda s: A.new_book_subtitle(s, [], [], 'English', 'T')
    assert nbs('Untouched Vol 4 of 6') == ''
    assert nbs('Craft a Clear Message (HBR 20-Minute Manager Series)') == 'Craft a Clear Message'
    assert nbs('Soccer Books For Kids 8-12') == ''
    assert nbs('A Proven System to Build Trust, Drive Sales, and Become the Market Leader') == \
        'A Proven System to Build Trust, Drive Sales, and Become the Market Leader'


def test_own_series_labels():
    # the full own name inside a tagline with the own number (', Book 1' was cut and the label kept)
    assert A.new_book_subtitle('A DC Smith Investigation Series, Book 1', ser('DC Smith', '1'), [{'name': 'DC Smith', 'part': '1'}],
                               'English', 'An Accidental Death') == ''
    assert S.tagline_label567('A LitRPG Adventure, Book 1', ser('Defiance of the Fall', '1')) == 'A LitRPG Adventure'  # genre tagline kept
    # a real subtitle + the own label in brackets keeps the subtitle
    assert A.new_book_subtitle('A Practical Guide to Making Friends with Your Emotions and Raising Your EQ (Positive Psychology Coaching Series, Book 8)',
                               ser('Positive Psychology Coaching Series', '8'), [], 'English', 'Emotional Intelligence') == \
        'A Practical Guide to Making Friends with Your Emotions and Raising Your EQ'
    p = S.own_part_label649
    assert p('Die Krosann-Saga - Lehrjahre 1', ser('Die Krosann-Saga', '1'))
    assert not p('Die Krosann-Saga - Lehrjahre 2', ser('Die Krosann-Saga', '1'))  # another number
    assert not p('Star Trek - Vanguard 1', ser('Vanguard', '1'))  # the name before ' - ' is no own series
    assert p('Kloster, Mord und Dolce Vita - Sammelband 2', ser('Kloster, Mord und Dolce Vita - Schwester Isabella ermittelt', '4-6'))
    assert not p('Kloster, Mord und Dolce Vita - Sammelband 2', ser('Kloster, Mord und Dolce Vita - Schwester Isabella ermittelt', '4'))
    assert A.sub_new647('Die Krosann-Saga - Lehrjahre 1', ser('Die Krosann-Saga', '1')) == ''


def test_title_series_forms():
    tst = A.title_series_tail
    assert tst('Das fünfte Zeichen (Ein Harry-Hole-Krimi 5)', ser('Harry Hole', '5')) == 'Das fünfte Zeichen'
    assert tst('3 Weihnachtsgeschichten (Bibi Blocksberg erzählt 5)', ser('Bibi Blocksberg erzählt - Kurzhörspiel', '5.1-3')) == '3 Weihnachtsgeschichten'
    assert tst('Das fünfte Zeichen (Ein Harry-Hole-Krimi 6)', ser('Harry Hole', '5')) is None  # another number
    np = A.own_num_prefix649
    assert np('The Agency 2: The Body at the Tower', ser('The Agency', '2')) == 'The Body at the Tower'
    sw = ser('Jedi Quest (abridged)', '1') + ser('Star Wars: Legends', None)
    assert np('Star Wars: Jedi Quest #1: The Way of the Apprentice', sw) == 'The Way of the Apprentice'
    assert np('Star Wars: Jedi Quest #1: The Way of the Apprentice', ser('Jedi Quest (abridged)', '1')) is None  # no series names the franchise
    assert np("Rebel's Quest: Laim-Saga 4: Space Opera and Galactic Empire Epos", ser('Laim Series', '4')) is None
    assert np('Kadaver 7: Zombie-Thriller', ser('Kadaver', '7')) is None
    assert np('Butterfly 6: Phase 1 (Caterpillar)', ser('Butterfly', '6')) is None
    assert np('Ishura, Vol. 5: Grotesque Seeds Lay Dormant', ser('Ishura', '5')) is None  # the light-novel form stays
    assert np('The Agency 3: The Body at the Tower', ser('The Agency', '2')) is None  # another number
    assert np('Dune 2: A Novel', ser('Dune', '2')) is None  # a tagline is no volume name
    assert np('Azarinth Healer 2: Book Two', ser('Azarinth Healer', '2')) is None
    assert np('Apollo 13: Lost Moon', ser('Moon', '13')) is None  # not the own series


def test_series_prefix_siblings(monkeypatch):
    monkeypatch.setitem(A.SERIES_BOOKS, ('L', 'hell divers'), [{'key': 'L_1', 'title': 'Hell Divers 2: Ghosts'}, {'key': 'L_2', 'title': 'x'}])
    assert A.series_prefix_siblings649('L', 'L_2', ser('Hell Divers', '3'))
    monkeypatch.setitem(A.SERIES_BOOKS, ('L', 'the agency'), [{'key': 'L_3', 'title': 'A Spy in the House'}])
    assert not A.series_prefix_siblings649('L', 'L_4', ser('The Agency', '2'))


def test_title_shop_tails_and_brackets():
    cut = lambda t, lang='English': A.title_edition_cut639(t, lang)
    assert cut('NORDSEEKRIMI – Aenne Feddersen und das Haus am Deich', 'German') == 'Aenne Feddersen und das Haus am Deich'
    assert cut('The Chosen Interactive Bible Studies Bundle: Seasons 1–5 | The Chosen Bible Study Series') == \
        'The Chosen Interactive Bible Studies Bundle: Seasons 1–5'
    assert cut('Les Misérables: Translated by Julie Rose') == 'Les Misérables'
    for t in ('NORDSEE', 'Der Krimi', 'Translated', 'Lost in Translation', 'KRIMI-Abend am See', 'The Translator: A Novel'):
        assert cut(t, 'German') == t, t
    assert A.title_tagline647('The Warden of my Prison: A Regency Romantic Comedy of Pride and Prejudice') == \
        ('The Warden of my Prison', 'A Regency Romantic Comedy of Pride and Prejudice', None)
    tb = A.title_series_bracket649
    assert tb('Hypnosis 8 Hour Sleep Cycle with Chakra Opening and Cleansing Booster (The Sleep Learning System)') == \
        ('Hypnosis 8 Hour Sleep Cycle with Chakra Opening and Cleansing Booster', None, None)
    assert tb('Full of Grace and Truth: The Biblical Roots of Christmas (The Biblical Roots Library)')[0] == 'Full of Grace and Truth: The Biblical Roots of Christmas'
    assert tb("No Good Deed (Old Man's Adventure Book 2)") == ('No Good Deed', "Old Man's Adventure", '2')
    for t in ('Good Dog (A Novel)', 'X (The Complete Series)', 'The Underground Railroad (Oprah\'s Book Club)', 'Walden (AmazonClassics Edition)'):
        assert tb(t) is None, t


def test_age_lines():
    assert S.sub_ad644('Soccer Books For Kids 8-12') and S.sub_ad644('For Ages 8-12') and S.sub_ad644('Bedtime Stories for Kids 3-5')
    assert not S.sub_ad644('Fun Facts for Kids 8-12')  # a topic without a shelf word stays
    assert S.shop_cut642('The Golden Girl - Soccer Books For Kids 8-12') == 'The Golden Girl'


def test_nonperson_credits():
    for n in ('SparkTrail Press', 'The Team at IMPACT', 'In a Nutshell Press', 'Lucasfilm Press', 'The Editors of Outside Magazine', 'Freeman Publications'):
        assert S.nonperson_credit(n, 'Independently Published'), n
    for n in ('Guy Wann', 'Marcus Sheridan', 'Teamwork Smith'):
        assert not S.nonperson_credit(n, 'Independently Published'), n
    assert A.real_author_filter(['SparkTrail Press', 'Guy Wann']) == ['Guy Wann']
    assert A.real_author_filter(['The Editors of Outside Magazine']) == ['The Editors of Outside Magazine']  # nobody else: stays


def test_doubled_series_name():
    d = S.doubled_name649
    assert d('Alice Waters and the Trip to Delicious Alice Waters and the Trip to Delicious') == 'Alice Waters and the Trip to Delicious'
    assert d('Gezeitensternsaga - Gezeitensternsaga') == 'Gezeitensternsaga'
    for n in ('Walla Walla', 'New York New York', 'Discworld', 'Star Wars - Star Wars', 'Bibi und Tina'):
        assert d(n) is None, n


def test_doubled_series_in_cleanup(monkeypatch):
    item = {'relPath': 'Jacqueline Briggs Martin/X/04 - Sandor Katz and the Tiny Wild', 'addedAt': 0}
    monkeypatch.setattr(A, 'NEW_RULES_LIBRARY', True)
    dbl = 'Alice Waters and the Trip to Delicious Alice Waters and the Trip to Delicious'
    out, notes = A.series_cleanup('L', item, ser(dbl, '4'), [{'name': dbl, 'sequence': '4'}, {'name': 'Food Heroes', 'sequence': '4'}],
                                  ['Jacqueline Briggs Martin'], frozenset(), True, 'English')
    assert [x['name'] for x in out] == ['Food Heroes'] and notes
    out, _ = A.series_cleanup('L', item, ser(dbl, '4'), [{'name': dbl, 'sequence': '4'}], ['Jacqueline Briggs Martin'], frozenset(), True, 'English')
    assert [x['name'] for x in out] == ['Alice Waters and the Trip to Delicious']


def test_essays_shelf_is_non_fiction():
    lads = [['Biographies & Memoirs', 'Art & Literature', 'Authors'], ['Literature & Fiction', 'Essays']]
    assert not S.fiction_ladder646(['Literature & Fiction', 'Essays'])
    assert not S.fiction_ladder646(['Literature & Fiction', 'Memoirs, Diaries & Correspondence'])
    assert S.fiction_ladder646(['Literature & Fiction', 'Genre Fiction', 'Coming of Age'])
    g = S.rebuild_genres(['Audiobook'], lads, 6, set(), None)
    assert 'Biographies & Memoirs' in g and 'Essays' in g


def test_hardcover_genre_votes_kept_in_cache(monkeypatch):
    votes = [('Fantasy', 40), ('Romance', 7), ('Young Adult', 3)] + [(f'G{i}', i) for i in range(20)]
    monkeypatch.setitem(A.HC_CACHE, 'k', {'id': 5, 'slug': 's', 'gv': {'Fantasy': 40}})
    e = A.hc_cache_entry('k', {'id': 5, 'slug': 's', 'genre_votes': votes})
    assert e['gv'] == {'Fantasy': 40}  # the genre step's stored votes are untouched
    assert e['gva'][:3] == [['Fantasy', 40], ['Romance', 7], ['Young Adult', 3]] and len(e['gva']) == 15
    assert len(json.dumps(e['gva'])) < 600  # names + counts only
    # an answer without votes (cache / rating-only) keeps the list of the same book, another book drops it
    monkeypatch.setitem(A.HC_CACHE, 'k', e)
    assert A.hc_cache_entry('k', {'id': 5, 'slug': 's'})['gva'] == e['gva']
    assert 'gva' not in A.hc_cache_entry('k', {'id': 6, 'slug': 't'})
    assert A.hc_cache_entry('k', {'id': 5, 'slug': 's', 'genre_votes': []})['gva'] == []
    # no genre decision reads it except F666b (confirms an import genre Audible does not give) and F688 (a genre the readers vote is no
    # cross-listing mark - it only KEEPS genres): the series task's votes come from 'gv' only
    src = open(A.__file__, encoding='utf-8').read()
    uses = [l for l in src.splitlines() if 'gva' in l and 'def ' not in l and not l.strip().startswith('#')]
    assert all('hc_confirmed_genres666b' in l or "e['gva']" in l or 'gva_' in l or "old.get('gva')" in l or "old['gva']" in l
               or 'gva688_' in l or "'genre_votes984': {" in l or "for v in (h.get('gva'), h.get('gv'))" in l or 'life2319(' in l or 'site_totals3281(' in l or 'F3281: ' in l for l in uses), uses  # F3281: the door that leaves the site's totals out; F2319: a second witness for what Audible names itself; F984, F1167 (votes1167): a veto only - readers who name the genre keep it


def test_prefix_cut_fiction_only():
    """F649b (regress reg_syn_76): 'Miteinander reden 1: Störungen und Klärungen' is non-fiction - the prefix cut needs fiction ladders only."""
    import abs_series as S
    src = open(A.__file__, encoding='utf-8').read()
    i = src.index('np649 := own_num_prefix649(')
    assert 'fiction_ladder646(l_) for l_ in lad649_' in src[i:i + 900]
    assert not S.fiction_ladder646(['Relationships, Parenting & Personal Development', 'Personal Development'])
    assert S.fiction_ladder646(['Science Fiction & Fantasy', 'Science Fiction'])
