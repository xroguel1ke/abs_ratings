"""F3358 - F3362: the recording's own year against Audible's date, whole dramas whose album says 'part 1 of 6', words that lost the space between them, the name of a drama's row, closing tags. No network."""
import json, os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A
import audio_year as AY
import graphic_audio as GA

ALIEN = 'This recording is copyrighted 2002 by Recorded Books. This has been a Recorded Books production.'


@pytest.fixture
def year(monkeypatch, tmp_path):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path))

    def f(credits, shop='2012', book='1994', heard=57667, path='/a/b'):
        AY._HEARD2317.clear(); (tmp_path / 'spoken_narrators.json').write_text(json.dumps({'x': {'path': path, 'duration': heard, 'intro': '', 'credits': credits}}))
        rec = {'asin': 'B011SVAZ5Y', 'release': f'{shop}-07-17', 'runtime_sec': 57667, 'narrators_raw': ['David Case']}
        return AY.proof(A, {'id': 'x', 'path': '/a/b', 'media': {'duration': 57667, 'metadata': {'title': 'T', 'asin': 'B011SVAZ5Y', 'narrators': ['David Case']}}}, rec, book)[:2]
    return f


def test_the_recordings_year_is_two_years_older(year):
    assert year(ALIEN) == ('2002', 'spoken') and year(ALIEN, path='/a/c') == ('2002', 'spoken')  # a renamed folder is the same recording
    assert year(ALIEN, shop='2004') == ('2002', 'spoken') and year(ALIEN, shop='2003') == ('2003', 'audible')


@pytest.mark.parametrize('text, kw', [('', {}), (ALIEN, {'shop': '2001', 'book': '1994'}), (ALIEN, {'book': '2005'}), (ALIEN, {'heard': 57600}), ('Text copyright 2002 by Caleb Carr.', {}), ('Translation copyright 2002 by A. Smith.', {}),
                                      (ALIEN + ' Production copyright 2006 by Simon and Schuster Audio.', {})])
def test_when_audibles_year_stays(year, text, kw): assert year(text, **kw) == (kw.get('shop', '2012'), 'audible')


def test_a_whole_drama_whose_album_names_a_part():
    e = {1: {'runtime_length_min': 400}, 2: {'runtime_length_min': 380}}; ps = {1: {'min': 420}, 2: {'min': 360}}
    assert GA.whole3359({'min': 780}, 1, 2, ps, [e]) and not GA.whole3359({'min': 400}, 1, 2, ps, [e]) and not GA.whole3359({'min': 380}, 2, 2, ps, [e])
    assert GA.whole3359({'min': 780}, 1, 2, ps, []) and not GA.whole3359({'min': 415}, 1, 2, ps, []) and not GA.whole3359({'min': 780}, 1, 2, {1: {'min': 420}}, [])
    assert not GA.whole3359({'min': 780}, None, 2, ps, [e]) and not GA.whole3359({'min': 600}, 1, 2, ps, [e])


COUNT = {**dict.fromkeys('the of to from his that and an has but are about can in or'.split(), 900), **dict.fromkeys('attention long world come alone called have home not complete bring one land up top most hand before walk within complex force this play thousand'.split(), 90),
         'thread': 9, 'vast': 60, 'continents': 21, 'ship': 80, 'fish': 30, 'colonize': 6, 'fend': 21, 'dreams': 100}


@pytest.mark.parametrize('old, new', [('Lawrence turns hisattention to it', 'Lawrence turns his attention to it'), ('But how longcan a man', 'But how long can a man'), ('save the worldfrom an end', 'save the world from an end'), ('spores calledThread fell', 'spores called Thread fell'),
                                      ('is all we haveThe attack', 'is all we have The attack'), ('from withinComplex, and', 'from within Complex, and'), ("No Way HomeNot for John", "No Way Home Not for John"), ('But theone person', 'But the one person')])
def test_two_words_that_stand_as_one(old, new):
    assert A.glued3360(f'<p>{old}</p>', [], COUNT) == f'<p>{new}</p>' and A.glued3360(f'<p>{new}</p>', [], COUNT) == f'<p>{new}</p>'


@pytest.mark.parametrize('t', ['an upland meadow', 'the topmost room', 'beforehand', 'gone walkabout', 'TheForce.net', 'at TheForce', 'to offend him', 'playin his schemes', 'did not comealone', 'the "shipfish."', 'a thousand', '<a href="x/worldfrom">y</a>'])
def test_what_stays(t): assert A.glued3360(t, [], COUNT) == t


def test_a_word_of_another_work_and_no_count():
    assert A.glued3360('the worldfrom an end', [], {**COUNT, 'worldfrom': 2}) == 'the worldfrom an end' and A.glued3360('the worldfrom an end', [], {}) == 'the worldfrom an end'


def test_another_text_of_the_book_decides():
    assert A.glued3360('in the worldwhere they', ['In the world where they are.'], COUNT) == 'in the world where they'
    assert A.glued3360('in a wetsuit appeared', ['in a wet suit appeared'], COUNT) == 'in a wetsuit appeared'
    for a, b in (('black handprints are', 'black hand prints are'), ('and heartbreakers he', 'and heart breakers he'), ('jumping feetfirst into', 'jumping feet first into'), ('a securityagent and', 'a security agent and'), ('BLACK HANDPRINTS ARE', 'black hand prints are')):  # two spellings: an ordinary word is never parted because another publisher does
        assert A.glued3360(a, [b], COUNT) == a


@pytest.mark.parametrize('w', 'every-day any-one in-to on-to may-be some-one some-times al-ready a-while no-body for-ever how-ever with-out what-ever there-fore where-upon with-hold on-looker not-able'.split())
def test_a_word_with_a_small_word_in_it_is_a_word(w):
    g = w.replace('-', ''); assert A.glued3360(f'he came {g} again', [f'he came {w.replace("-", " ")} again'], COUNT) == f'he came {g} again' and A.glued3360(f'he came {g.title()} again', [f'he came {w.replace("-", " ")} again'], COUNT) == f'he came {g.title()} again' and A.glued3360('it was altogether new', ['it was all together new'], COUNT) == 'it was altogether new'


@pytest.mark.parametrize('w', ['Rain Wing', 'Deep Mind', 'Star Craft', 'Mc Caffrey', 'Le Guin', 'Lit RPG', 'All Mother', 'The Force', 'Sky Wing'])
def test_a_name_with_a_capital_in_it(w):
    g = w.replace(' ', ''); assert A.glued3360(f'he saw {g} again', [f'he saw {w} again'], COUNT) == f'he saw {g} again'  # another text alone proves nothing
    assert A.glued3360('an upland meadow', ['He went up land by land'], COUNT) == 'an upland meadow'


def test_a_text_that_lost_all_its_breaks():
    t = 'the dreamsof men preparing tocomplete it, spores calledThread. They did not comealone, settled the vastcontinents to colonizethe land, a legendary"shipfish." An upland.'
    assert A.glued3360(t, [], COUNT) == 'the dreams of men preparing to complete it, spores called Thread. They did not come alone, settled the vast continents to colonize the land, a legendary "shipfish." An upland.'


def test_words_are_counted_by_work():
    c = A.glue_words3360([('Dune', 'English', 'a sand worm'), ('Dune', 'en', 'a sand worm'), ('Emma', '', 'the sand'), ('Momo', 'German', 'sand')]); assert c['sand'] == 2 and c['worm'] == 1


def test_the_source_does_not_come_back():
    assert A.respaced3360('<p>the world from an</p>', 'the worldfrom an') and not A.respaced3360('the worldfrom an', 'the world from an') and not A.respaced3360('the world from an end', 'the worldfrom an') and not A.respaced3360('', 'x')


def hit(series, no='1', aud=(('Cemetery Girl', '1'),)): return {'kind': 'ga', 'label': {'series': series, 'no': no}, 'aud': [{'series': [{'title': t, 'sequence': q} for t, q in aud]}]}


def test_the_word_for_the_kind_of_row():
    f = lambda *a, **k: GA.row3361(hit(*a, **k))['label']['series']
    assert f('Cemetery Girl Trilogy') == 'Cemetery Girl' and f('Cemetery Girl Trilogy', no='2') == 'Cemetery Girl Trilogy' and f('Red Rising Saga', aud=(('Red Rising', '1'),)) == 'Red Rising Saga'
    assert f('Cemetery Girl Trilogy', aud=(('Cemetery Girl', '1'), ('Cemetery Girl Trilogy', '1'))) == 'Cemetery Girl Trilogy' and GA.row3361({'kind': 'none', 'why': ''}) == {'kind': 'none', 'why': ''}


def test_the_author_in_front_of_the_title_as_the_file_came():
    st = {'books': {}}; GA.note2810(st, [('a', 'Brandon Sanderson - Warbreaker (Graphic Audio)', ['Brandon Sanderson'], [('Warbreaker', '1')])]); assert GA._ROWS2812[GA.key('Warbreaker')][0][0] == GA.key('Warbreaker')
    GA.note2810(st, [('a', 'Warbreaker', ['Brandon Sanderson'], [('Warbreaker', '1')])]); assert GA._ROWS2812[GA.key('Warbreaker')][0][0] == GA.key('Warbreaker')


def test_closing_tags_in_another_order():
    f = A.normalize_desc; assert f('<strong><em>A</strong></em> b') == f('<strong><em>A</em></strong> b') and f('<b>A</b> <i>b</i>') != f('<b>A <i>b</i></b>')


# ---- F3365
@pytest.mark.parametrize('title, want', [('An Audible Original Drama', 'Arabian Nights: Volume 1'), ('Arabian Nights: Volume 1', 'Arabian Nights: Volume 1'), ('The Lamp', 'The Lamp')])
def test_a_title_that_is_only_the_form_heals(title, want):
    import abs_series as S
    b = {'title': title, 'series': [('Arabian Nights', '1')], 'authors': ['Marty Ross'], 'folder': '01 - Arabian Nights {Full Cast}', 'path': 'Marty Ross/Arabian Nights/01 - Arabian Nights {Full Cast}', 'album': 'Arabian Nights: Volume 1'}
    t, sub, _ = GA.drama_of(A, S, b, {'title': 'Arabian Nights: Volume 1', 'subtitle': 'An Audible Original Drama', 'series': [{'title': 'Arabian Nights', 'sequence': '1'}]}); assert t == want and (sub == 'An Audible Original Drama' or t == 'The Lamp')


def test_a_subtitle_that_tells_the_story_is_no_form():
    import abs_series as S
    b = {'title': 'Ghosts in the Machine', 'series': [('The Downloaded', '2')], 'authors': ['Robert J. Sawyer'], 'folder': '02 - Ghosts in the Machine', 'path': 'x/02 - Ghosts in the Machine', 'album': ''}
    assert GA.drama_of(A, S, b, {'title': 'The Downloaded 2', 'subtitle': 'Ghosts in the Machine', 'series': [{'title': 'The Downloaded', 'sequence': '2'}]})[0] == 'Ghosts in the Machine'


def test_one_name_beside_full_cast_is_filled_up_at_once():
    import inspect; assert "name(n) not in ('fullcast', 'afullcast')]) < 2" in inspect.getsource(GA.want)  # 'Dragon Planet': 'Emily Woo Zeller, Full Cast' became one name on the first day and Audible's three on the second


def test_a_capital_in_the_middle():
    o = ['the acquaintance of Sir Hereward and']; assert A.glued3360('acquaintance of SirHereward and Mister. Sir Hereward sails', o, COUNT) == 'acquaintance of Sir Hereward and Mister. Sir Hereward sails' and A.glued3360('acquaintance of SirHereward and Mister', o, COUNT) == 'acquaintance of SirHereward and Mister'
    assert A.glued3360('A War Without CasualtiesThe Republic', ['A War Without Casualties The Republic'], COUNT) == 'A War Without Casualties The Republic' and A.glued3360('the Evil LibrariansSo now you', ['the Evil Librarians So now you'], COUNT) == 'the Evil Librarians So now you'


def test_named_readers_are_never_cut():
    assert len(GA.cast([f'A{n} B' for n in range(15)], None)) == 15 and len(GA.cast([f'A{n} B' for n in range(15)])) == 12


def test_a_capital_between_two_ordinary_words_proves_nothing():
    c = {**COUNT, **dict.fromkeys('trilogy rain wing deep mind ships'.split(), 60)}
    for w in ('RainWing', 'DeepMind', 'StarCraft', 'McCaffrey', 'LeGuin', 'LitRPG', 'GraphicAudio'): assert A.glued3360(f'turns hisattention to, saves the worldfrom an, how longcan a {w} here', [], c).endswith(f' {w} here')


def test_the_line_of_the_audio_player_goes():
    p = '<p>' + 'A long story of two bitter opponents. ' * 4 + '</p>'; assert 'sample' not in GA.text(A, p + '<p>Listen to the sample:</p><p>Your browser does not support HTML5. You can download the audio sample.</p>') and 'Listen to the sample of his voice' in GA.text(A, p + '<p>Listen to the sample of his voice, he said.</p>')


def test_full_cast_beside_few_and_many_readers():
    f, F = GA.crew3361, 'Full Cast'
    assert f([F, 'Geoffrey McGivern', 'Simon Jones']) == ['Geoffrey McGivern', 'Simon Jones', F] and f(['Natasha Lyonne', F]) == ['Natasha Lyonne', F] and f(['A B', 'C D', 'E F', 'G H', F]) == ['A B', 'C D', 'E F', 'G H', F]
    five = [f'{x} Reader' for x in 'ABCDE']; assert f([*five[:2], F, *five[2:]]) == five and len(f([F, *(f'R{i} X' for i in range(15))])) == 15 and f([F]) == [F] and f(['A B', 'C D']) == ['A B', 'C D']
    assert f(['Emily Woo Zeller', 'Steve Rimpici', 'Margaret Ying Drake', 'full cast']) == ['Emily Woo Zeller', 'Steve Rimpici', 'Margaret Ying Drake', F] and f(['Natasha Lyonne'], True) == ['Natasha Lyonne', F] and f(f([F, 'A B'])) == ['A B', F]


def test_a_coined_word_is_not_parted():
    c = {**dict.fromkeys('the of to from his that and an his attention world how long can spell blades vast lands'.split(), 90), 'spellblades': 1}; t = 'turns hisattention to it, saves the worldfrom an end, how longcan a man, '
    assert 'vast lands' in A.glued3360(t + 'the vastlands here', [], c) and 'spellblades here' in A.glued3360(t + 'the spellblades here', [], c, 'Reign of the Seven Spellblades, Vol. 5') and A.glued3360(t + 'the spellblades and spellblades here', [], c).count('spellblades') == 2
    n = A.glue_words3360([(f'Reign of the Seven Spellblades, Vol. {v}', 'English', 'the spellblades') for v in (1, 2, 3)] + [('Reign of the Seven Spellblades, Vol. 1', 'English', 'the spellblades')]); assert n['spellblades'] == 3


def test_words_and_names_that_only_look_glued():  # review of 334
    c = {**COUNT, **dict.fromkeys('iron self right wonder follow linked in capital one player nothing one at all'.split(), 400)}
    for w in ('andiron', 'hisself', 'rightabout', 'gadabout', 'followin', 'wonderin', 'LinkedIn', 'CapitalOne', 'PlayerOne'): assert A.glued3360(f'he saw {w} again', [], c) == f'he saw {w} again'
    assert A.glued3360('turns hisattention to all or nothingin this battle', [], c) == 'turns his attention to all or nothing in this battle'
    for w, p in (('Allfather', 'All Father'), ('Aftercare', 'After Care')): assert A.glued3360(f'he saw {w} again', [f'he saw {p} again'], c) == f'he saw {w} again'
    assert A.glued3360('the afterparty here', ['the after party here'], c, 'The Afterparty') == 'the afterparty here' and A.glued3360('the oneshot here and the oneshot there', ['the one shot here'], c).count('oneshot') == 2
