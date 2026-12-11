"""F648 (corpus test 2026-12-11, batch 3 genres: reviews review300_h2 / review300_t4, category H + genre nits N): a bare non-fiction
main root confirmed by the book, literary criticism is non-fiction, the audience roots' non-fiction shelves, Children's History /
Biographies as main genre, 'Biographies' = Biographies & Memoirs, Westerns from the titles (Audible.de has no Western shelf)."""
import abs_ratings as A
import abs_series as S


def _prod(ladders=(), title='T', subtitle=None):
    p = {'asin': 'B000000001', 'title': title, 'authors': [{'name': 'Jane Doe'}], 'publisher_name': 'Pub',
         'category_ladders': [{'ladder': [{'name': n} for n in lad]} for lad in ladders]}
    if subtitle: p['subtitle'] = subtitle
    return p


def _lads(*ls):
    return [s.split(' > ') for s in ls]


def _rg(lads):
    return [g for g in S.rebuild_genres(['Audiobook'], lads, 6, set()) if g != 'Audiobook']


# 1 - h2 #295 'A Brief History of Leather': bare 'History' next to 'Computers & Technology > History & Culture > History'
def test_bare_history_root_confirmed_by_another_ladder():
    r = A.audible_result(_prod([['Business & Careers'], ['Computers & Technology', 'History & Culture', 'History'], ['History']],
                               "A Brief History of Leather"), 'B000000001', 'www.audible.com')
    assert ['History'] in r['meta_raw']['ladders']
    assert _rg(r['meta_raw']['ladders']) == ['History']


def test_bare_history_root_alone_is_a_cross_listing():
    # 'Talking to Strangers': a bare History root and no other History node - stays out (as before)
    r = A.audible_result(_prod([['Health & Wellness', 'Psychology & Mental Health', 'Psychology', 'Social Psychology & Interactions'],
                                ['Politics & Social Sciences', 'Sociology'], ['History']]), 'B000000001', 'www.audible.com')
    assert ['History'] not in r['meta_raw']['ladders']
    assert 'History' not in _rg(r['meta_raw']['ladders'])


def test_bare_biographies_root_needs_memoir_evidence():
    lads = [['Health & Wellness', 'Addiction & Recovery', 'Alcoholism'], ['Biographies & Memoirs']]
    r = A.audible_result(_prod(lads, 'Sober Stick Figure', 'A Memoir'), 'B000000001', 'www.audible.com')
    assert _rg(r['meta_raw']['ladders'])[0] == 'Biographies & Memoirs'
    r = A.audible_result(_prod(lads, 'Stop Drinking Now', 'A Practical Guide'), 'B000000001', 'www.audible.com')
    assert 'Biographies & Memoirs' not in _rg(r['meta_raw']['ladders'])


def test_bare_nf_root_never_on_fiction():
    r = A.audible_result(_prod([['Literature & Fiction', 'Historical Fiction'], ['History'], ['Romance', 'Historical']],
                               'A Novel', 'A Memoir of Love'), 'B000000001', 'www.audible.com')
    assert ['History'] not in r['meta_raw']['ladders']


def test_bare_nf_main_helper():
    assert S.bare_nf_main648('History', _lads('Science & Engineering > Science > History & Philosophy > History'))
    assert S.bare_nf_main648('History', _lads('Biographies & Memoirs > Historical'))
    assert not S.bare_nf_main648('History', _lads('Arts & Entertainment > Art'))
    assert S.bare_nf_main648('Biographies & Memoirs', [], 'Muscheln am Strand | Erinnerungen an ein zerstörtes Land')
    assert S.bare_nf_main648('Biographies & Memoirs', _lads('Religion & Spirituality > Christianity > Biographies'))
    assert not S.bare_nf_main648('Biographies & Memoirs', [], 'The Science of Scaling')
    assert not S.bare_nf_main648('Romance', [], 'A Memoir')


# 4 - literary criticism is non-fiction: the other non-fiction leaves are no 'topics' any more
def test_literary_criticism_is_no_fiction_ladder():
    assert not S.fiction_ladder646(['Literature & Fiction', 'Literary History & Criticism'])
    assert S.fiction_ladder646(['Literature & Fiction', 'Genre Fiction', 'Literary Fiction'])
    g = _rg(_lads('Literature & Fiction > Literary History & Criticism', 'Politics & Social Sciences > Philosophy > Aesthetics'))
    assert g == ['Aesthetics']  # was 'Politics & Social Sciences; Philosophy'
    # a novel keeps its fiction (the criticism shelf next to a fiction ladder changes nothing)
    g = _rg(_lads('Literature & Fiction > Classics', 'Literature & Fiction > Genre Fiction > Literary Fiction',
                  'Literature & Fiction > Literary History & Criticism', 'History > Europe'))
    assert 'Literary Fiction' in g and 'History' not in g


# 4 - audience roots: their non-fiction shelves, Children's History / Biographies as main genre
def test_audience_nonfiction_shelves():
    assert not S.fiction_ladder646(["Children's Audiobooks", 'Science & Technology', 'Mystery & Wonders'])
    assert not S.fiction_ladder646(["Children's Audiobooks", 'Biographies', 'Historical'])
    assert S.fiction_ladder646(["Children's Audiobooks", 'Literature & Fiction', 'Humorous'])
    assert S.fiction_ladder646(['Teen & Young Adult', 'Mystery, Thriller & Suspense', 'Thrillers & Suspense'])


def test_childrens_history_is_main_genre():
    # h2 #119 'A Children's History of India in 100 Objects'
    g = _rg(_lads("Children's Audiobooks > Geography & Cultures > Explore the World", "Children's Audiobooks > History > Asia",
                  "Children's Audiobooks > History > Exploration & Discovery", "Children's Audiobooks > Science & Technology > Mystery & Wonders"))
    assert g[0] == 'History' and "Children's Audiobooks" in g and 'Asia' in g
    # a children's novel with a history shelf: no History main genre
    g = _rg(_lads("Children's Audiobooks > Literature & Fiction > Historical", "Children's Audiobooks > History > Europe"))
    assert 'History' not in g


def test_biographies_is_biographies_and_memoirs():
    assert S.canonical_genre('Biographies') == 'Biographies & Memoirs'
    # h2 #99: 'Religion & Spirituality > Islam > Biographies'
    assert _rg(_lads('Religion & Spirituality > Islam > Biographies', 'Religion & Spirituality > Islam')) == ['Biographies & Memoirs', 'Islam']
    g = _rg(_lads("Children's Audiobooks > Biographies > Historical", "Children's Audiobooks > History > Medieval"))
    assert g[:2] == ['Biographies & Memoirs', 'History']
    # 'Comedy & Humor > Biographies & Memoirs' keeps Humorous (single-step rule as before)
    assert _rg(_lads('Comedy & Humor > Biographies & Memoirs')) == ['Humorous', 'Biographies & Memoirs']


def test_region_synonym():
    g = _rg(_lads('History > Australia, New Zealand & Oceania', 'Travel & Tourism > Australia & Oceania', 'Travel & Tourism > Guided Tours'))
    assert g.count('Australia, New Zealand & Oceania') == 1 and 'Australia & Oceania' not in g


# 3 - Westerns from the titles (Audible.de has no Western shelf for novels)
UNGER = _lads('Literature & Fiction > Action & Adventure > Mystery, Thriller & Suspense > Thriller', 'Literature & Fiction > Classics',
              'Literature & Fiction > Historical Fiction')


def test_westerns_from_titles():
    assert 'Westerns' in S.genre_hints(['Texas-Marshal', 'G. F. Unger Western 3', 'G. F. Unger Western'], ladders=UNGER)
    assert 'Westerns' in S.genre_hints(['Winter Wonders', 'A Classic Western Adventure'], ladders=_lads('Teen & Young Adult > Literature & Fiction > Difficult Situations'))
    assert 'Westerns' in S.genre_hints(['Der Ritt', 'Ein Western-Klassiker'], ladders=UNGER)
    g = S.rebuild_genres(S.genre_hints(['Texas-Marshal', 'G. F. Unger Western 3'], ladders=UNGER) + ['Audiobook'], UNGER, 6, set())
    assert 'Westerns' in g


def test_no_westerns_from_other_western_words():
    for t in (['All Quiet on the Western Front'], ['The Guns at Last Light', 'The War in Western Europe, 1944-1945'], ['Voices', 'Annals of the Western Shore'],
              ['Great Books', 'My Adventures with Homer ... of the Western World'], ['Love\'s Christmas Blessing', 'Sweet Western New York Romances, Book 2.5'],
              ['The Adventure of the Western Star'], ['Northwestern Nights']):
        assert 'Westerns' not in S.genre_hints(t, ladders=UNGER), t
    # a non-fiction book about western films: no fiction ladder
    assert 'Westerns' not in S.genre_hints(['The Making of Tombstone', 'Behind the Scenes of the Classic Modern Western'],
                                           ladders=_lads('Arts & Entertainment > Entertainment & Performing Arts > Film & TV > History & Criticism'))
    # the series task's / Hardcover's calls have no titles: nothing
    assert 'Westerns' not in S.genre_hints(ladders=UNGER)
