"""F2850 - F2856 (42 real new books of 2026-12-27, read by the coordinator): a franchise is no title, a genre and a year of the file are no proof, the same book behind the name of its world."""
import pytest
import abs_ratings as A, ebook_meta as E, final_check as F, first_proofs as FP, graphic_audio as G, year_source as Y
from test_f1970_graphic_audio import GA, html_, item, prod, w  # noqa: F401
from test_f2660_final_check import ask, src

BRAND = dict(brand=lambda n: bool(A.franchise_head677(n) or F.brand2850(n)) and F.words(n) != F.words('sherlock holmes'))


# ---- F2850
@pytest.mark.parametrize('t', ['Batman: The Stone King', 'Batman: Dead White', "Batman: No Man's Land", 'Spider-Man: The Darkest Hours', 'Superman: The Never-Ending Battle', 'Star Wars: A New Dawn'])
def test_f2850_a_franchise_is_not_cut_free(t):
    h, s = t.split(': ')
    for out in ([src('hardcover', t, sub=s)], [src('hardcover', t, sub=s), src('audible', h, sub=s)]): assert ask(t=t, out=out, **BRAND)[0] == {}


def test_f2850_a_short_name_needs_a_source_with_the_head_alone():
    assert ask(t='Quillon: The Stone King', out=[src('hardcover', 'Quillon: The Stone King', sub='The Stone King')])[0] == {}   # a hero no list knows
    assert ask(t='Joe Quill: The Good Life', genres=['Biographies & Memoirs'], out=[src('hardcover', 'Joe Quill: The Good Life', sub='The Good Life')])[0] == {'title': 'Joe Quill', 'subtitle': 'The Good Life'}   # non-fiction
    assert ask(t='Batman: The Stone King', genres=['History'], brand=F.brand2850, out=[src('hardcover', 'Batman: The Stone King', sub='The Stone King')])[0] == {}
    want = {'title': 'Quillon', 'subtitle': 'The Stone King'}
    assert ask(t='Quillon: The Stone King', out=[src('hardcover', 'Quillon: The Stone King', sub='The Stone King'), src('audible', 'Quillon', sub='The Stone King')])[0] == want
    for s in ('A Novel of Revenge', 'How Artists Work', "Shackleton's Incredible Voyage to the South"): assert ask(t=f'Quillon: {s}', out=[src('hardcover', f'Quillon: {s}', sub=s)])[0] == {'title': 'Quillon', 'subtitle': s}


def test_f2850_what_the_check_did_is_put_back():
    whole = src('hardcover', 'Batman: The Stone King', sub='The Stone King')
    assert ask(t='Batman', sub='The Stone King', out=[whole], **BRAND)[0] == {'title': 'Batman: The Stone King', 'subtitle': ''}
    assert ask(t='Batman: The Stone King', out=[whole], **BRAND)[0] == {}   # and stays
    assert ask(t='Batman', sub='The Stone King', **BRAND)[0] == {}   # no source writes it
    assert ask(t='Fallout', sub='A Story', out=[src('hardcover', 'Fallout: A Story')], **BRAND)[0] == {}   # a book's own title


# ---- F2851
def test_f2851_the_title_behind_its_world():
    f = FP.behind2851; h = 'Guardians of the Galaxy: Rocket Raccoon &amp; Groot Steal the Galaxy!'
    assert f(['Rocket Raccoon and Groot Steal the Galaxy!'], h) and not f(['Rocket Raccoon'], 'Guardians of the Galaxy: Rocket Raccoon') and not f(['Rocket Raccoon and Groot Save the Galaxy'], h) and not f(['Steal the Galaxy Now Please'], 'Steal the Galaxy Now Please')
    t = 'That Time I Became a Slime'; assert not f([t], f'The Slime Diaries: {t}', [t]) and not f([t], f'The Slime Diaries: {t}') and f(['The Eye of Old Divinity'], 'Knights: The Eye of Old Divinity', ['Knights'])
    eb = {'title': 'Rocket Raccoon and Groot Steal the Galaxy!', 'subtitle': '', 'series': [], 'language': 'English', 'authors': [{'name': 'Dan Abnett'}]}; hc = {'id': 1, 'title': h.replace('&amp;', '&'), 'authors': ['Dan Abnett'], 'series': []}
    assert E.fit762(eb, hc, ['Dan Abnett'])[0] and not E.fit762(eb, {**hc, 'authors': ['Bo Other']}, ['Dan Abnett'])[0]


def test_f2851_the_search():
    b = {'id': 1, 'title': 'Guardians of the Galaxy: Rocket Raccoon & Groot Steal the Galaxy!', 'contributions': [{'author': {'name': 'Dan Abnett'}}]}
    f = lambda t, a: A.hc_acceptable([t], a, b, 0.85, pure=True)[0]
    assert f('Rocket Raccoon and Groot Steal the Galaxy!', ['Dan Abnett']) and not f('Rocket Raccoon and Groot Steal the Galaxy!', ['Bo Other']) and not f('Groot Steals the Galaxy', ['Dan Abnett'])


# ---- F2852
def test_f2852_the_author_is_no_series(w):
    w.map = [('n.html', 'Hill Beast In Paradise')]; w.pages['n.html'] = html_('Stand-Alone Title', 'Hill Beast In Paradise', 'Ada Quill', 'Mar 8, 2022', 5, 'Bea Row as Narrator')
    w.prods = [prod('B1', 'Hill Beast In Paradise [Dramatized Adaptation]', 300, ('Ada Quill',), narrators=('Bea Row',))]
    w.its['a'] = item('a', 'Hill Beast In Paradise', 300, ('Ada Quill',), path='Ada Quill/Hill Beast In Paradise [Dramatized Adaptation]', series=[('Ada Quill Adaptation', '')], meta={'asin': 'B1'}); w.run()
    assert w.m('a')['series'] == [] and w.m('a')['title'] == 'Hill Beast in Paradise'
    w.wrote.clear(); w.run(); assert not w.wrote


def test_f2852_other_rows_stay():
    f = lambda s, **h: G.house_rows2733({'authors': ['Ada Quill'], 'series': [(s, '')]}, {'pages': [], 'aud': [], **h})
    assert f('Ada Quill Adaptation') == [] and f("Ada Quill's Dramatized Adaptations") == [] and f('Ada Quill') is None and f('The Adaptation') is None
    assert f('Ada Quill Adaptation', aud=[{'series': [{'title': 'Ada Quill Adaptation'}]}]) is None


# ---- F2853
@pytest.mark.parametrize('old,gva,gone', [
    (['Juvenile Fiction', 'Fantasy & Magic'], [['Fantasy', 1], ['Young Adult', 2], ['Juvenile Fiction', 1]], True), (['Juvenile Fiction', 'Fantasy & Magic'], [['Young Adult', 1]], False),
    (['Juvenile Fiction', 'Fantasy & Magic'], [['Young Adult', 3], ['Middle Grade', 1]], False),      # somebody says it is for children
    (['Juvenile Fiction', 'Fantasy & Magic'], [['Fantasy', 1]], False), (['Juvenile Fiction'], [], False),   # nobody says anything
    (["Children's Books", 'Juvenile Fiction'], [['Young Adult', 1]], False)])                                 # the file itself has the word
def test_f2853_juvenile_is_no_childrens_book(monkeypatch, old, gva, gone):
    cur = ["Children's Books", 'Fantasy']; monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'HC_CACHE', {'l_i': {'gva': gva}})
    monkeypatch.setattr(A, 'journal_last', lambda k, f: {'source': 'ebook_fields733', 'old': old, 'new': cur}); assert E.juvenile2853('l_i', cur, 'l') is gone
    monkeypatch.setattr(A, 'journal_last', lambda k, f: {'source': 'ebook_twin725', 'old': old, 'new': cur}); assert not E.juvenile2853('l_i', cur, 'l')
    monkeypatch.setattr(A, 'journal_last', lambda k, f: {'source': 'ebook_fields733', 'old': old, 'new': ["Children's Books"]}); assert not E.juvenile2853('l_i', ["Children's Books"], 'l')


# ---- F2854
def test_f2854_the_year_of_the_file():
    f = Y.reprint2854; e = lambda y, wd=(): {'wd': list(wd), 'ol': {'y': y}}
    assert f('2011', 1983, [1983, 1983], e(1984)) == 1984 and f('2011', 2001, [2001], e(2002)) == 2002
    assert f('1984', 1983, [1983], e(1984)) is None and f('2011', 1983, [1983], e(1983)) is None and f('2011', 1983, [1983], e(1990)) is None and f('2011', 1983, [1950, 1983], e(1984)) is None
    assert f('2011', 1983, [1983], e(1984, [{'y': 1985}])) is None and f('2011', 1983, [1983], {'ol': {'y': 1984}}) is None and f('', 1983, [1983], e(1984)) is None   # Wikidata knows it / was not asked / no year


# ---- F2855
def test_f2855_an_anthology_with_our_title():
    f = lambda t, h: A.hc_other_work([t], {'title': h})
    assert f('Wicked Ways', 'Wicked Ways: An Iron Kingdoms Chronicles Anthology') == '' and f('Wicked', 'Wicked Ways: An Anthology') and f('Wicked Ways', 'Wicked Ways Anthology') and f('Mercy', 'Mercy: Ex, Vol. 1')


# ---- F2856
def test_f2856_a_compound_word():
    f = lambda t, h, **x: ask(t=t, out=[src('hardcover', h)], **x)[0]
    assert f('The Raven Haired Rogue', 'The Raven-Haired Rogue: A Novella') == {'title': 'The Raven-Haired Rogue'}
    assert f('Commander in Chief', 'Commander-in-Chief') == {} and f('Wolf Speaker', 'Wolf-Speaker') == {} and f('Das Jesus Video', 'Das Jesus-Video', lang='german') == {} and f('The Red Bed Room', 'The Red-Bed Room') == {}


# ---- F2857
def test_f2857_the_text_of_the_play(monkeypatch):
    monkeypatch.setattr(E, 'A', A); body = 'Tom Reldan has gotten complacent. He has a new title, a new house and a new life of ease in the city, and he has all but forgotten what the ring once wanted of him until an old enemy walks into his ballroom with a knife.'
    end = '<p>Adapted from the novel and produced with a full cast of actors, immersive sound effects and cinematic music!</p><p>Performed by Bea Row.</p>'
    P = lambda t=body, pub='GraphicAudio', part=False: {'title': 'Hill Row', 'publisher_name': pub, 'publisher_summary': f'<p>{t}</p>{end}', 'part2857': part}; f = lambda *p: A._plain_text(E.play_text2857(list(p), 'English')).strip()
    assert f(P()) == body and f() == '' and f(P(pub='BBC')) == '' and f(P('The first dramatized audiobook of the series! ' + body)) == ''
    assert f(P(part=True), P(part=True)) == body and f(P(part=True)) == '' and f(P(part=True), P(body.replace('Tom', 'Kim').replace('ring', 'crown'), part=True)) == ''   # two halves

    q = P(); q['publisher_summary'] = f'<p>{body}</p><p>Bea Row, Cy Low, and Dan Fen.</p>'; q['narrators'] = [{'name': n} for n in ('Bea Row', 'Cy Low', 'Dan Fen')]; assert f(q) == body   # the bare cast


def test_f2857_parts_are_known(monkeypatch):
    monkeypatch.setattr(E, 'A', A); p = lambda t: {'title': t, 'authors': [{'name': 'Ada Quill'}], 'language': 'english', 'publisher_name': 'GraphicAudio'}
    r = E.plays2231([p('Hill Row (1 of 2) [Dramatized Adaptation]'), p('Hill Row [Dramatized Adaptation]')], 'Hill Row', 'Ada Quill', 'english'); assert [x['part2857'] for x in r] == [True, False]


# ---- F2858
def test_f2858_a_number_of_another_counting(monkeypatch):
    monkeypatch.setattr(E, 'A', A); facts = {'l_a': {'sp': ['Row Saga', '4']}, 'l_b': {'sp': ['Row Saga', '2']}}; last = {}
    monkeypatch.setattr(A, 'hc_facts', lambda k: facts.get(k, {})); monkeypatch.setattr(A, 'journal_last', lambda k, f: last.get(k)); em = {'title': 'Tide', 'language': 'English'}; am = {'series': [{'name': 'Row Saga', 'sequence': '2'}]}
    row = lambda t='sand', la='english': E._EBROWS2858.update({E.series_key732('Row Saga'): {'2': {'b': ('l_b', t, la)}}}); f = lambda: E.other_count2858('l_a', em, am); row()
    try:
        assert f() == [{'name': 'Row Saga', 'sequence': None}]
        row('tide'); assert f() is None                                      # the same work twice
        row(la='german'); assert f() is None                                 # another language is another row
        row(); facts['l_b'] = {}; assert f() is None                         # nothing proves the other one
        last['l_b'] = {'source': 'series_proofs1610'}; assert f()
        facts['l_a'] = {'sp': ['Row Saga', '2']}; assert f() is None         # Hardcover agrees with the twin
        facts['l_a'] = {}; assert f() is None
    finally: E._EBROWS2858.clear()


# ---- F2859 / F2860
def test_f2859_one_person_in_one_row():
    m = A.match_author; assert m(['Lars M.'], 'Lars Machm\u00fcller') and m(['Lars Machm\u00fcller'], 'Lars M.') and m(['Lars M'], 'Lars Machmuller')
    assert not m(['Lars M.'], 'Lars Quill') and not m(['Lars M.'], 'Lara Machmuller')
    assert not m(['Al B.'], 'Al Brown') and not m(['Lars M.'], 'Bea Machmuller')
    r = lambda i, au, ser='Chains', eb=False: ('AU', i, [au], [ser] if ser else [], 'Lars M', eb, i); P = E.author_plan856; full = 'Lars Machm\u00fcller'
    assert P([r('1', full), r('2', 'Lars M.'), r('3', 'Lars M.')]) == {('AU', '2'): [full], ('AU', '3'): [full]}
    assert P([r('1', 'Lars M.'), r('2', 'Lars M.')], lambda l, i: [full] if i == '1' else ['Lars M.']) == {('AU', '1'): [full], ('AU', '2'): [full]}   # only Audible says it
    assert P([r('1', full, 'Decks'), r('2', 'Lars M.')]) == {}                             # another row proves nothing
    assert P([r('1', full), r('2', 'Lars M.'), r('3', 'Lars Meyer')]) == {}                # two people
    assert P([r('1', 'Lars M.', ''), r('2', full, '')]) == {}


def test_f2860_a_sound_format_is_no_title():
    b = lambda t: G.bare(t)[0]; assert b('Impact Winter (Binaural)') == b('Impact Winter [Binaural Audio]') == 'Impact Winter' and b('Binaural Dreams') == 'Binaural Dreams' and b('The Binaural (Part One)').startswith('The Binaural')


def test_f2876_of_the(w):
    w.map = [('n.html', 'Fury Of The Hill')]; w.pages['n.html'] = html_('Stand-Alone Title', 'Fury Of The Hill', 'Ada Quill', 'Mar 8, 2022', 5, 'Bea Row as Narrator')
    w.prods = [prod('B1', 'Fury Of The Hill [Dramatized Adaptation]', 300, ('Ada Quill',), narrators=('Bea Row',))]
    w.its['a'] = item('a', 'Fury Of The Hill', 300, ('Ada Quill',), path='Ada Quill/Fury Of The Hill [Dramatized Adaptation]', series=[('GraphicAudio Stand-Alone Title', '')], meta={'asin': 'B1'}); w.run()
    assert w.m('a')['series'] == [] and w.m('a')['title'] == 'Fury of the Hill'
    w.wrote.clear(); w.run(); assert not w.wrote
