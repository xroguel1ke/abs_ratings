"""F3336: a range is not cut to its first number. F3337: pictures and scripts of a shop's page. F3338: volume 1 is called in both libraries as Audible writes it. F3339: a new e-book in a row of one mind."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A, ebook_meta as E, final_check as F, graphic_audio as G
from test_f2660_final_check import ask, src
E.A = G.A = A
FPM, P1 = 'Four Past Midnight', {'t': 'Four Past Midnight', 'no': '01', 'ser': 'Four Past Midnight'}
hc = lambda q, short=False, by='hardcover', t=FPM: {**src(by, t, [(t, q)]), 'short': short}


# ---- F3336
def test_a_range_stays():
    a = lambda **k: ask(FPM, [(FPM, '1-4')], folder=P1, raw={'series': [(FPM, '1')]}, **k)[0]
    assert a(out=[hc('1', True)]) == {}                                              # the short entry and the folder: no witness against a range
    assert a(out=[hc('1')], places=lambda n, t: {'1-4'}) == {}                        # the audiobook here has it
    assert a(out=[hc('1')]) == {'series': [(FPM, '1')]}                               # Hardcover's full record and the folder, and nobody for the range: as before (F2675)
    assert a(out=[hc('1', by='audible')], places=lambda n, t: {'1'}) == {'series': [(FPM, '1')]}
    # the other end is no question of how a set is counted: one volume of the row, as before
    af = 'Artemis Fowl and the Arctic Incident'; assert ask(af, [('Artemis Fowl', '1-2')], [{**src('hardcover', af, [('Artemis Fowl', '2')]), 'short': True}], folder={'t': af, 'no': '02', 'ser': 'Artemis Fowl'}, raw={'series': [('Artemis Fowl', '')]})[0] == {'series': [('Artemis Fowl', '2')]}


def test_the_range_comes_back():
    b = lambda q='1', pl=('1-4',), **k: ask(FPM, [(FPM, q)], folder=P1, places=lambda n, t: set(pl), **k)[0]
    assert b(out=[hc('1', True)]) == {'series': [(FPM, '1-4')]}
    assert b('1-4', out=[hc('1', True)]) == {}                                        # and stays
    assert b(out=[hc('1', by='audible')]) == {} and b(out=[hc('1')]) == {}            # one who would write a range counts it as one volume
    assert b(pl=('2-4',)) == {} and b(pl=('1',)) == {} and b(pl=('1-4', '1-3')) == {}
    assert b('2') == {}


def test_what_was_written_is_not_called_refused(monkeypatch):
    it = {'id': 'i', 'path': '/x/K/Row/02 - Vol', 'media': {'metadata': {'title': 'Vol', 'seriesName': 'Row #1-2', 'authorName': 'K K', 'language': 'English'}}}
    full = {'media': {'metadata': {'title': 'Vol', 'authors': [{'name': 'K K'}], 'series': [{'name': 'Row', 'sequence': '1-2'}]}, 'tags': []}}; got, kept = [], []
    def write(i, k, t, up, em, s, **kw): got.append(up); F.past(A, {'key': k, 'field': 'series', 'old': [{'name': 'Row', 'sequence': '1-2'}], 'new': up['series'], 'source': s}); return True
    monkeypatch.setattr(A, 'abs_update', write); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'journal_last', lambda *a: {}); monkeypatch.setattr(A, 'rw_json', lambda p, *a, **k: kept.append(a[0]) if a else {}); monkeypatch.setattr(E, 'full', lambda i: full)
    monkeypatch.setattr(F, 'look', lambda b, c=(): ([('F2675', 'series', [('Row', '1-2')], [('Row', '2')], 'why')], [])); monkeypatch.setattr(F, 'FIRST', {}); monkeypatch.setattr(F, 'NO', {}); monkeypatch.setattr(__import__('main_fields'), 'held_', lambda *a: False)
    st = {}; F.run(A, E, [('l', it)], False, st); assert got == [{'series': [{'name': 'Row', 'sequence': '2'}]}] and st == {'final_check': 1} and 'refused' not in str(kept)


# ---- F3337
@pytest.mark.parametrize('bad', ['<img src="/pub/media/wysiwyg/ABR-Winner-Badge.png" height="200px" alt="Award" ><br />\r\n', '<img src="/media/a.png" />', '<script>var a = "x < y";</script>', '<style type="text/css">p {color: red}</style>', '<iframe src="https://x.y"></iframe>',
                                 '<audio controls><source src="a.mp3">Your browser</audio>', '<!-- a note -->', '<IMG SRC="a.png">'])
def test_shop_parts_go(bad):
    t = 'War has <b>spread</b> throughout the world and the virus consumes every continent, and attackers must now defend their borders as greed consumes the strong.'
    assert G.text(A, bad + t) == f'<p>{t}</p>' and G.text(A, t + bad) == f'<p>{t}</p>'
    d = A.build_description(bad + f'<p>{t}</p>', {}, {}); assert d == A.build_description(f'<p>{t}</p>', {}, {}) or d.replace('<br>', '').strip() == A.build_description(f'<p>{t}</p>', {}, {}).replace('<br>', '').strip()


def test_text_stays():
    for t in ('A <i>style</i> of <a href="https://x.y">his own</a>, 3 < 4', 'imagine <b>this</b>', '', '<p>Buttons & forms</p><ul><li>one</li></ul>'): assert A.shop_html3337(t) == t
    assert A.shop_html3337(None) == ''


# ---- F3338
TH = 'Throne Hunters'
def one(t, voice, labels=('Throne Hunters 2', 'Throne Hunters 3'), n=TH, raw='', out=(), **k):
    return ask(t, [(n, k.pop('q', '1'))], out, raw={'title': raw or t}, voice=lambda x: voice, labelled=lambda x: len(labels), labels=lambda x: list(labels), **k)[0]


def test_volume_one_as_audible_has_it():
    h = [src('hardcover', 'Throne Hunters #1', [(TH, '1')])]
    assert one(TH, '', raw='Throne Hunters 1', out=h) == {'title': 'Throne Hunters 1'}       # no audiobook: F2719 as before
    assert one(TH, TH, raw='Throne Hunters 1', out=h) == {} and one('Throne Hunters 1', TH, out=h) == {'title': TH}
    v = 'The Heroic Villain'; lab = ('The Heroic Villain 2', 'The Heroic Villain 3'); h = [src('hardcover', v, [(v, '1')])]
    assert one(v, v + ' 1', lab, v, out=h) == {'title': v + ' 1'} and one(v + ' 1', v + ' 1', lab, v, out=h) == {}
    assert one('Riftside 01', 'Riftside 1', ('Riftside 2', 'Riftside 3'), 'Riftside') == {'title': 'Riftside 1'}
    assert one('Throne Hunters 1', 'Throne Hunters 1', ()) == {'title': TH}                    # no other volume carries a number: F2719
    assert one('Throne Hunters 2', TH, q='2') == {} and one(TH, 'Throne Hunters: Book One') == {}  # only volume 1; a label of another form than the row's


# ---- F3339
def row(n=6, g=('Fantasy', 'Epic Fantasy'), au='Christie Golden', odd=None):
    it = lambda i, q, gs, a: {'id': f'i{i}', 'media': {'metadata': {'title': f'Tale {"abcdefghijk"[i]}', 'seriesName': f'World of Warcraft #{q}', 'authorName': a, 'genres': list(gs)}}}
    return it(9, 9, (), 'Christie Golden'), [('l', it(i, i + 1, odd if odd and not i else g, au if i > 1 else 'Another One')) for i in range(n)]


def test_a_new_volume_in_a_row_of_one_mind(monkeypatch):
    monkeypatch.setattr(E, 'lib_series_names732', lambda l: {}); mine = ['Fantasy', 'Adventure', 'Science Fiction']
    f = lambda r, gs=mine, votes=(), drops=(): E.row_genres3339(E.rows3339(r[1]), r[0], 'l', gs, votes, drops)
    assert f(row()) == ['Fantasy', 'Epic Fantasy'] and f(row(), votes=[['Adventure', 1], ['Science Fiction', 1]]) == ['Fantasy', 'Epic Fantasy']
    assert f(row(), ['Fantasy', 'Epic Fantasy']) == [] and f(row(), ['Epic Fantasy', 'Fantasy']) == []           # quiet afterwards
    for r in (row(2), row(4), row(odd=['Fantasy', 'Horror']), row(au='Someone Else')): assert f(r) == []          # too few, not of one mind, another author's row
    assert f(row(), votes=[['Adventure', 2]]) == [] and f(row(), drops=['epicfantasy']) == []                    # its own readers; what you took off
    assert f(row(), ['Fantasy', 'Short Stories']) == [] and f(row(), ['Fantasy', 'Young Adult']) == []           # another kind of book
    assert f(row(g=("Mystery",)), ["Crime Fiction", "Mystery"]) == []                                             # the row knows less: nothing is taken off
    assert f(row(), ['Science Fiction']) == [] and f(row(g=('Science Fiction', 'Fantasy')), ['Fantasy']) == [] and f(row(), []) == []


# ---- F3343
def test_the_book_and_its_audiobook_have_one_title():
    ut, long_ = 'Unfinished Tales', 'Unfinished Tales of Númenor and Middle-Earth'; h = [src('hardcover', long_)]; f = {'t': ut, 'ser': ut}
    a = lambda t, **k: ask(t, (), h, folder=f, raw={'title': long_, 'series': [(ut, '1')]}, **k)[0].get('title')
    assert a(ut) == long_                                                                     # alone, as before
    assert a(ut, pair=ut) is None and a(ut, pair='Another') == long_
    assert a(long_, pair=ut, taken_off=lambda t: t == ut) == ut and a(long_, pair=ut) is None  # ours comes back, a source's title is left alone
    assert one('The Heroic Villain', '', (), 'The Heroic Villain', pair='The Heroic Villain 1', taken_off=lambda t: True) == {'title': 'The Heroic Villain 1'}


def test_the_pair_is_found_by_folder_author_and_language(monkeypatch):
    it = lambda i, t, root, au='J. R. R. Tolkien', lang='English', asin=None: {'id': i, 'path': f'/data/{root}/J. R. R. Tolkien/Unfinished Tales/Unfinished Tales', 'media': {'metadata': {'title': t, 'authorName': au, 'language': lang, 'asin': asin}}}
    monkeypatch.setattr(A, 'LIBRARY_IDS', ['a']); monkeypatch.setattr(A, 'SOURCE_STATE', {'a_1': {'aud': {'title_raw': 'Unfinished Tales', 'asin': 'B0X'}}}); monkeypatch.setattr(A, 'RESULTS', {'a_1': {'status': 'ok'}}); monkeypatch.setattr(A, 'HC_CACHE', {}); monkeypatch.setattr(F, 'FIRST', {}); monkeypatch.setattr(F, 'NO', {('e_2', 'title'): {'unfinished tales'}}); monkeypatch.setattr(E, 'lib_series_names732', lambda l: {})
    def pair(au='J. R. R. Tolkien', e=it('2', 'Unfinished Tales of Númenor', 'ebooks'), t='Unfinished Tales', asin='B0X', lang='English'):
        bs = [('a', it('1', t, 'audiobooks', au, lang, asin)), ('e', e)]; at, who = F.shelf(A, E, bs); b = F.book(A, E, __import__('abs_series'), 'e_2', e, at, who); return b.pair, b.taken_off('Unfinished Tales')
    assert pair() == ('Unfinished Tales', True)
    assert pair('Someone Else')[0] == pair(t='Tales')[0] == pair(asin='B0Y')[0] == pair(lang='German')[0] == ''


# ---- F3341
def test_the_number_on_the_own_page_stays(monkeypatch):
    import recording_isbns as RI
    P, N = '9781625672926', '9781625672933'; it = {'id': 'i', 'path': '/x', 'media': {'metadata': {'title': 'Blood of Dragons', 'authorName': 'Robin Hobb'}}}
    ed = lambda n: {'isbn_13': n, 'title': 'Blood of Dragons', 'reading_format_id': 4, 'publisher': {'name': 'JABberwocky'}, 'language': {'language': 'English'}, 'users_count': 9}
    f = {'media': {'tags': [], 'metadata': {'title': 'Blood of Dragons', 'authors': [{'name': 'Robin Hobb'}], 'series': [], 'isbn': P, 'publisher': 'JABberwocky', 'language': 'English', 'description': 'x'}}}
    for n, v in (('HC_CACHE', {'l_i': {'id': 5}}), ('_JOURNAL_LAST', {'_': True}), ('MANUAL_FIELDS', {}), ('HARDCOVER_ENABLED', True)): monkeypatch.setattr(A, n, v)
    monkeypatch.setattr(E, 'isbn_pub755', lambda *a, **k: ({'isbn': N}, [f'ISBN {P} -> {N}'])); why, page = [''], [P]; monkeypatch.setattr(RI, 'why', lambda *a: why[0]); monkeypatch.setattr(RI, 'page_number', lambda *a: page[0])
    go = lambda: E.isbn_pub_step755('l', it, True, {}, 0, kept={'item': f, 'eds': {'editions': [ed(N)], 'own': []}}).get('isbn')
    assert go() is None
    page[0] = ''; assert go() == N                                                             # the file prints none, or another one
    page[0] = P; why[0] = 'strong: a recording'; assert go() == N                              # what refuses the number still counts


def test_two_rules_in_turn_over_several_versions(monkeypatch):
    import swings as SW, time
    SW.reset(); T = time.time(); w = lambda i, s, v, f='isbn', k='l_b': SW.note(A, k, f, s, 'x', v, T - 86400 + i * 3600, f'r{i}', True)
    for i in range(3): w(i, ('one', 'two')[i % 2], 'AB'[i % 2])
    assert SW.over_versions(T) == [] and not SW.HIST
    w(3, 'two', 'B'); assert [x[:2] for x in SW.over_versions(T)] == [('l_b', 'isbn')] and not SW.HIST and SW.over_versions(T + 5 * 86400) == []
    w(4, 'manual', 'C'); assert SW.over_versions(T) == []                                       # yours begins a new history
    for i, (s, v) in enumerate((('one', 'A'), ('two', 'B'), ('one', 'A'), ('two', 'C'))): w(i, s, v, 'title')
    assert SW.over_versions(T) == []; SW.reset()


# ---- F3340, F3342
from test_f1280_spoken_check import lab, lib  # noqa: F401,E402
RAT = ('King Rat by James Clavell. This recording of the full-length reading of King Rat was produced in 1999 by Books on Tape Incorporated, which holds the copyright there, too. This book is read by David Case. There was a war.', 'This is the end of King Rat by James Clavell, read by David Case.')


def rat(lab, mins=955, file_mins=961, intro=RAT, reader='David Case', **m):
    import spoken_narrators as SN
    k = lab.book('kr', 'King Rat', 'James Clavell', ['Simon Vance'], asin='B011SVAZ5Y', mins=mins, file_mins=file_mins, **{'publisher': 'Blackstone Audio, Inc.', 'isbn': '9781481523325', **m})
    A.SOURCE_STATE[k]['aud']['meta_raw'] = {'publisher': 'Blackstone Audio, Inc.'}
    for i, t in enumerate(('Tai-Pan', 'Whirlwind')): lab.book(f'o{i}', t, 'James Clavell', [reader], asin=f'B00000000{i}')
    lab.book('tape', 'Inkheart', 'Cornelia Funke', ['Lynn Redgrave'], publisher='Books on Tape')  # proves the house as an audiobook publisher
    lab.say('kr', *intro, [reader], model='small'); return k


def test_the_own_credit_beats_a_length_that_merely_fits(lab, monkeypatch):
    import spoken_check as SC, spoken_narrators as SN
    monkeypatch.setattr(SN, 'edition2787', lambda *a: {}); k = rat(lab); got = lab.run()
    assert got[('kr', 'narrators')] == ['David Case'] and got[('kr', 'asin')] == '' and got[('kr', 'publisher')] == 'Books on Tape' and got[('kr', 'isbn')] == ''
    assert SN.SET[k]['x'] == ['B011SVAZ5Y'] and SN.SET[k]['o'] == ['Simon Vance']
    m = lab.md('kr'); assert SN.guard(A, k, {'asin': 'B011SVAZ5Y', 'narrators': ['Simon Vance']}, m, 'King Rat', 'audible_meta') == {}  # it does not come back
    assert lab.run() == {}


@pytest.mark.parametrize('d,other', [(119, False), (120, False), (121, True), (48, False), (59, False)])
def test_the_edge_of_two_minutes(lab, monkeypatch, d, other):
    import spoken_narrators as SN
    monkeypatch.setattr(SN, 'edition2787', lambda *a: {}); rat(lab, mins=900, file_mins=900 + d / 60); assert (('kr', 'narrators') in lab.run()) == other


def test_what_else_is_needed(lab, monkeypatch):
    import spoken_check as SC, spoken_narrators as SN
    ed = [{}]; monkeypatch.setattr(SN, 'edition2787', lambda *a: ed[0]); plain = ('King Rat by James Clavell, read by David Case. There was a war.', RAT[1])
    rat(lab, intro=plain); assert lab.run()[('kr', 'narrators')] == ['David Case'] and lab.md('kr')['asin'] == ''  # F3385: no maker, no better edition: his own words are enough


@pytest.mark.parametrize('chapters, alias, stays', [(True, False, True), (False, True, True), (False, False, False)])  # each a fresh book: one that is judged already is skipped
def test_what_holds_the_asin(lab, monkeypatch, chapters, alias, stays):
    import spoken_check as SC, spoken_narrators as SN
    monkeypatch.setattr(SN, 'edition2787', lambda *a: {}); monkeypatch.setattr(SC, 'chapters3340', lambda A_, k: chapters)  # Audible's chapters stand in the pauses of the file
    monkeypatch.setattr(SC, 'aliases3340', lambda *a: {frozenset((A.name_key('David Case'), A.name_key('Simon Vance')))} if alias else set())
    rat(lab); assert (lab.run() == {}) is stays and lab.verdict('kr') is not None and lab.md('kr')['asin'] == ('B011SVAZ5Y' if stays else '')


@pytest.mark.parametrize('maker, wrote', [(False, False), (True, True)])
def test_one_hearing_beside_a_similar_length(lab, monkeypatch, maker, wrote):  # F3385: up to 3 % apart the length says little
    import spoken_narrators as SN
    monkeypatch.setattr(SN, 'edition2787', lambda *a: {}); one_ = (RAT[0] if maker else 'King Rat by James Clavell, read by David Case. There was a war.', 'And that was all.')
    rat(lab, intro=one_); assert bool(lab.run()) is wrote and (len(lab.reviews()) == 1) is not wrote


def test_the_better_edition_of_the_heard_reader(lab, monkeypatch):
    import spoken_narrators as SN
    monkeypatch.setattr(SN, 'edition2787', lambda *a: {'n': 'David Case', 'w': 'B0BETTER01', 'm': 961}); plain = ('King Rat by James Clavell, read by David Case. There was a war.', RAT[1])
    k = rat(lab, intro=plain); got = lab.run(); assert got[('kr', 'asin')] == 'B0BETTER01' and got[('kr', 'narrators')] == ['David Case'] and SN.SET[k]['x'] == ['B011SVAZ5Y']


def test_a_worse_edition_of_the_heard_reader(lab, monkeypatch):  # F3385: it is not taken, but the ASIN of another reader goes
    import spoken_narrators as SN
    monkeypatch.setattr(SN, 'edition2787', lambda *a: {'n': 'David Case', 'w': 'B0WORSE001', 'm': 975}); rat(lab, intro=('King Rat by James Clavell, read by David Case. There was a war.', RAT[1])); got = lab.run(); assert got[('kr', 'narrators')] == ['David Case'] and got[('kr', 'asin')] == '' and 'B0WORSE001' not in str(got) and [v['x'] for v in SN.SET.values() if v.get('x')] == [['B011SVAZ5Y']]


def test_two_names_of_one_reader_are_learned_from_an_equal_recording(lab, monkeypatch):
    import spoken_check as SC, spoken_narrators as SN
    lab.book('mh', 'Guardian', 'Larry Correia', ['Brynne Blake'], asin='B07V6FPQ46', mins=777, file_mins=777.8); lab.say('mh', 'Audible Studios presents Guardian, written by Larry Correia, performed by Bailey Carr. Chapter 1.', '', ['Bailey Carr'])
    seen = []; o = SC.aliases3340; monkeypatch.setattr(SC, 'aliases3340', lambda *a: (seen.append(r := o(*a)), r)[1]); lab.run()
    assert seen == [{frozenset((A.name_key('Bailey Carr'), A.name_key('Brynne Blake')))}] and lab.md('mh')['narratorName'] == 'Brynne Blake'


def test_our_own_repair_is_no_value_of_yours(lab, monkeypatch):
    import spoken_check as SC, spoken_narrators as SN
    monkeypatch.setattr(SN, 'edition2787', lambda *a: {}); k = rat(lab); a = 'B011SVAZ5Y'; e = {'key': k, 'field': 'asin', 'new': a, 'source': 'manual', 'run': '20261125-203336', 'ts': '2026-11-25T19:34:30+00:00'}
    A.OVERRIDES[k] = {'asin': a, 'identity': True}; A._JOURNAL_LAST[(k, 'asin')] = e; assert lab.run() == {}          # any other run: yours
    del A.OVERRIDES[k]; SC.STATE_FILE and lab.run(); assert lab.md('kr')['asin'] == a
    A.OVERRIDES[k] = {'asin': a, 'identity': True, 'goodreads': '7'}; A._JOURNAL_LAST[(k, 'asin')] = A._JOURNAL_LAST[(k, 'asin_repair3342')] = {**e, 'run': SC.REPAIR3342}
    assert SC.override3342(A, k, A.OVERRIDES[k]) == A.OVERRIDES[k]                                                     # not refuted: it stays in force
    monkeypatch.setattr(SC, 'load', lambda A_: {'seen': {}, 'stop': {}, 'later': {}}); assert lab.run()[('kr', 'asin')] == ''
    assert SC.override3342(A, k, A.OVERRIDES[k]) == {'goodreads': '7'} and SC.override3342(A, k, {'asin': 'B0OTHER001'}) == {'asin': 'B0OTHER001'}
    for later in ({**e, 'run': '20261230-120000'}, {**e, 'source': 'applied:book-1', 'run': 'x'}):                # you enter the same ASIN after our removal: yours, in force
        A._JOURNAL_LAST[(k, 'asin')] = later; lab.md('kr')['asin'] = a; assert SC.repair3342(A, k) == '' and SC.override3342(A, k, A.OVERRIDES[k]) == A.OVERRIDES[k]
        assert lab.run() == {} and lab.md('kr')['asin'] == a
    A._JOURNAL_LAST[(k, 'asin')] = {'source': SC.SOURCE, 'new': ''}; assert SC.repair3342(A, k) == a; A._UNDONE_VAL[(k, 'asin')] = {'x'}; assert SC.repair3342(A, k) == ''


def test_only_the_lines_of_that_run_are_read_as_ours(monkeypatch, tmp_path):
    import json, spoken_check as SC
    p = tmp_path / 'changes.jsonl'; l = lambda i, run, src='manual': json.dumps({'ts': '2026-11-25T19:34:30+00:00', 'run': run, 'item': i, 'key': 'l_' + i, 'title': 'T', 'field': 'asin', 'old': '', 'new': 'B018W612C8', 'source': src})
    p.write_text('\n'.join([l('a', '20261125-203335'), l('b', '20261125-205701'), l('c', '20261125-203335', 'asin_search')]) + '\n', encoding='utf-8')
    monkeypatch.setattr(A, 'CHANGES_FILE', str(p)); monkeypatch.setattr(A, '_JOURNAL_LAST', {}); assert [SC.repair3342(A, 'l_' + i) for i in 'abc'] == ['B018W612C8', '', '']
    p.write_text('\n'.join([l('a', '20261125-203335'), l('b', '20261125-203335'), l('b', '20261230-100000'), l('c', '20261125-203335'), l('c', '20261229-080000', 'spoken_narrator1280')]) + '\n', encoding='utf-8')
    monkeypatch.setattr(A, '_JOURNAL_LAST', {}); assert [SC.repair3342(A, 'l_' + i) for i in 'abc'] == ['B018W612C8', '', 'B018W612C8']


@pytest.mark.parametrize('k', [{'release': '2004-01-01'}, {'release': None}])
def test_white_wolf_without_its_year(lab, monkeypatch, k):  # four minutes apart, 'Clipper Audio presents', Audible's edition is Orion's: enough without the year (until 330: unsure)
    from test_f1280_spoken_check import KAY, wolf
    lab.answer.update(KAY); wolf(lab, **k); assert lab.run() == {('ww', 'narrators'): ['Christopher Kay'], ('ww', 'asin'): '', ('ww', 'publisher'): 'W. F. Howes Ltd'} and lab.run() == {}  # 'Clipper Audio' is on the closed list (F3347)


def test_the_chapters_of_audible_in_the_pauses(monkeypatch):
    import spoken_check as SC
    j = {('k', 'asin'): {'ts': '2026-11-20'}, ('k', 'chapters'): {'ts': '2026-11-28', 'source': 'audible_chapters_audio'}}; monkeypatch.setattr(A, 'journal_last', lambda k, f: j.get((k, f)))
    assert SC.chapters3340(A, 'k'); j['k', 'chapters']['source'] = 'chapter_check'; assert not SC.chapters3340(A, 'k')     # the file's own marks, too
    j['k', 'chapters']['source'] = 'audible_chapters_audio'; j['k', 'asin']['ts'] = '2026-11-29'; assert not SC.chapters3340(A, 'k')  # of the ASIN before


# ---- Audible's own answers of 2026-12-29 (title, narrators, authors, minutes, house)
AUD = [('B017WQALGM', 'Staked', 'Luke Daniels', 'Kevin Hearne', 674, 'Random House Audio'), ('B018W62T70', 'Staked', 'Christopher Ragland', 'Kevin Hearne', 670, 'Little, Brown Audio'),
       ('B005P0B5AO', 'The Terror', 'John Lee', 'Somebody Else', 330, 'Highbridge Audio'), ('B06VT9KJJG', 'The Terror', 'Tom Sellwood', 'Dan Simmons', 1708, 'Little, Brown Audio'), ('B002V1A2Z4', 'The Terror', 'Simon Vance', 'Dan Simmons', 529, 'Hachette Audio')]


@pytest.fixture
def shop(lab, monkeypatch):
    def get(url, params=None, **k):
        rows = [a for a in AUD if a[1] == params['title'] and params['narrator'].lower() in a[2].lower()]          # the shop does not hold itself to the author
        return type('R', (), {'status_code': 200, 'json': lambda s: {'products': [{'asin': a, 'title': t, 'narrators': [{'name': n}], 'authors': [{'name': w}], 'runtime_length_min': m, 'publisher_name': h} for a, t, n, w, m, h in rows]}})()
    monkeypatch.setattr(A.requests, 'get', get); monkeypatch.setattr(A, 'throttle', lambda *a: None); return lab


def test_staked(shop):
    k = shop.book('st', 'Staked', 'Kevin Hearne', ['Christopher Ragland'], asin='B018W612C8', mins=670, file_mins=675.1, publisher='Random House Audio', isbn='9780804147927')
    for i, t in enumerate(('Hounded', 'Hexed')): shop.book(f'h{i}', t, 'Kevin Hearne', ['Luke Daniels'], asin=f'B00000001{i}')
    shop.book('prh', 'Some Book', 'Some Writer', ['Some Reader'], publisher='Penguin Random House Audio')
    shop.say('st', 'This is Audible. Penguin Random House Audio Presents Staked by Kevin Hearne Read for you by Luke Daniels. Chapter 1', "This is Luke Daniels. We hope you've enjoyed this unabridged production of Staked by Kevin Hearne.", ['Luke Daniels'])
    got = shop.run(); assert got[('st', 'asin')] == 'B017WQALGM' and got[('st', 'narrators')] == ['Luke Daniels'] and not {('st', 'isbn'), ('st', 'publisher')} & set(got) and shop.run() == {}


@pytest.mark.parametrize('trap', [{}, {'author': 'Dan Simmons'}, {'mins': 1700}])
def test_the_terror_and_another_book_of_that_name(shop, monkeypatch, trap):  # 330 min by John Lee: another author's; title, author AND length must fit
    monkeypatch.setitem(globals(), 'AUD', [(a, t, n, trap.get('author', w), trap.get('mins', m), h) if a == 'B005P0B5AO' else (a, t, n, w, m, h) for a, t, n, w, m, h in AUD])
    shop.book('te', 'The Terror', 'Dan Simmons', ['Tom Sellwood'], asin='B06VT9KJJG', mins=1708, file_mins=1699, publisher='Little, Brown & Company')
    for i, t in enumerate(('Fall', 'Rise')): shop.book(f'j{i}', t, 'Dan Simmons', ['John Lee'], asin=f'B00000002{i}')
    shop.book('tape', 'Inkheart', 'Cornelia Funke', ['Lynn Redgrave'], publisher='Books on Tape')
    shop.say('te', 'Books on tape presents The Terror by Dan Simmons, read by John Lee. This elusive quality it is.', "This is John Lee. We hope you've enjoyed this production of The Terror by Dan Simmons. Production Copyright 2007, books on tape.", ['John Lee'])
    got = shop.run(); assert got[('te', 'asin')] == '' and got[('te', 'narrators')] == ['John Lee'] and got[('te', 'publisher')] == 'Books on Tape' and shop.run() == {}


def test_the_year_the_recording_names(monkeypatch, tmp_path):
    import audio_year as AY, json
    it = {'id': 'x', 'media': {'duration': 1000, 'metadata': {}}}; monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path))
    def y(t, b=''): AY._HEARD2317.clear(); (tmp_path / 'spoken_narrators.json').write_text(json.dumps({'x': {'duration': 1000, 'intro': t, 'credits': ''}})); return AY.spoken2317(A, it, b)
    assert y(RAT[0], '1962') == '1999' and y(RAT[0], '2001') == '' and y('Text Copyright 2007 by Dan Simmons. Production Copyright 2007, books on tape.') == '2007'
    assert y('King Rat was produced in 1999 by a theatre in York.') == ''                          # not the recording


def test_only_the_zero_goes_beside_a_subtitle():
    f = lambda t, **k: one(t, 'Riftside 1', ('Riftside 2', 'Riftside 3'), 'Riftside', **k).get('title'); assert f('Riftside 01', sub='A LitRPG Fantasy Adventure') == 'Riftside 1' and f('Riftside 1', sub='A LitRPG Fantasy Adventure') is None


def test_only_a_proven_audiobook_publisher_is_a_maker(monkeypatch):
    import spoken_check as SC
    b = lambda i, p, w='A Writer', n='A Reader': ('l', {'id': i}, {'publisher': p, 'authorName': w, 'narratorName': n}); monkeypatch.setattr(A, 'SOURCE_STATE', {'l_z': {'aud': {'meta_raw': {'publisher': {'name': 'Clipper Audio'}}}}})
    monkeypatch.setattr(SC, 'MAKERS3340', SC.makers3340(A, [b('1', 'Books on Tape'), b('2', 'Blackstone Audio, Inc.'), b('3', 'Jonathan Brooks', 'Jonathan Brooks, Somebody Else'), b('4', 'W. F. Howes Ltd'), b('5', 'Del Rey'), b('6', None), b('7', 'Bantam Books'), b('z', '')]))
    assert SC.MAKERS3340 == {('books', 'on', 'tape'), ('blackstone', 'audio'), ('w', 'f', 'howes'), ('del', 'rey'), ('bantam', 'books'), ('clipper', 'audio')}
    m = lambda t, h='Orion': SC.other_maker3340(A, {'intro': t, 'credits': ''}, ['Dan Simmons'], [h])
    for t in ('Produced by Jen Patton Sanchez.', 'Produced by Del Ray.', 'Published by Del Ray.', 'Published by Del Rey.', 'Originally published by Bantam Books. Read by John Lee.', 'Published by Arrangement with Other Press.', 'Recorded by Arrangement with Ace.', 'Produced by Jonathan Brooks.',
              'Produced and directed by Bob Walter.', 'Recorded by Books on Tape Fans.', 'The Old Crew presents The Terror.'): assert m(t) == '', t
    for t in ('The book was produced in 1999 by Books on Tape Incorporated.', 'Recorded by W.F. Howes.', 'This is Audible. Clipper Audio presents The Terror.', 'Produced in 2010 by Blackstone Audio Inc. Narrated by John Lee.', 'Published and produced by Books on Tape, Jen Patton producer.'): assert m(t), t
    assert m('Books on Tape presents The Terror. Published by Orion Books.') == ''                  # the known house is named, too


def test_a_story_is_no_maker(monkeypatch):
    import spoken_check as SC
    monkeypatch.setattr(SC, 'MAKERS3340', {('books', 'on', 'tape'), ('little', 'brown', 'audio')})
    m = lambda t: SC.other_maker3340(A, {'intro': t, 'credits': ''}, ['Dan Simmons'], ['Little, Brown & Company']); assert m('Books on tape presents The Terror by Dan Simmons, read by John Lee.') == 'Books on tape'
    assert m('Little Brown Audio presents The Terror.') == '' and m('The Terror by Dan Simmons, read by John Lee. ' + 'It was cold and dark in the ship. ' * 4 + 'The old man presents the captain with a bear.') == ''


def test_no_answer_is_no_none(lab, monkeypatch):
    import spoken_narrators as SN
    ed = [None]; monkeypatch.setattr(SN, 'edition2787', lambda *a: ed[0]); rat(lab); assert lab.run() == {} and lab.verdict('kr') is None; ed[0] = {}; monkeypatch.setitem(SN.ASKS, 0, 0) if isinstance(SN.ASKS, dict) else SN.ASKS.__setitem__(0, 0); assert lab.run()[('kr', 'asin')] == ''
