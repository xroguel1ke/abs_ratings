"""F3598 / F3599 / F3601 / F3610 / F3611 (pkg359c2): one series under two names, the folder's number under an older name of the row."""
import types
import pytest
import abs_ratings as A, abs_series as S, decide358 as D, ebook_meta as E, row_names as R

K = S.series_key
B = lambda t, path, *ser: {'t': t, 'path': path, 'ser': list(ser)}
ROOTS = [B('the priory of the orange tree', 'S/The Roots of Chaos/01 - Priory', ('The Roots of Chaos', '1')), B('fallen', 'S/The Roots of Chaos/02 - Fallen', ('The Roots of Chaos', '2'))]


def two(me, others, name, listed=None): return R.two_names3598(me, others, name, K, lambda: listed)


def test_the_files_name_for_the_row_gives_way():
    me = B('burning', 'S/The Roots of Chaos/03 - Among the Burning Flowers', ('The Priory of the Orange Tree', '3.0'))
    assert two(me, ROOTS, 'The Roots of Chaos', ['The Roots of Chaos']) == [('The Roots of Chaos', '3')]
    assert two(B('c', 'R/Imperium/02 - Conspirata', ('Cicero', '2')), [B('imperium', 'R/Imperium/01 - Imperium', ('Imperium', '1'))], 'Imperium', ['Cicero']) == [('Imperium', '2')]
    assert two(B('spell or high water', 'M/Magic 2.0/02 - Spell or High Water', ('Off to Be the Wizard', '2')), [B('off to be the wizard', 'M/Magic 2.0/01 - Off', ('Magic 2.0', '1'))], 'Magic 2.0', ['Magic 2.0']) == [('Magic 2.0', '2')]
    assert not two(me, ROOTS, 'The Roots of Chaos') and not two(me, ROOTS, 'The Roots of Chaos', []) and not two(me, ROOTS, 'The Roots of Chaos', ['The Roots of Chaos', 'Another']) and not two(me, ROOTS[1:], 'The Roots of Chaos', ['The Roots of Chaos'])  # no answer, two rows, no volume of that name
    assert two(me, [*ROOTS, B('burning', 'S/x/Among', ('The Priory of the Orange Tree', '3'))], 'The Roots of Chaos', ['The Roots of Chaos'])  # its other edition says nothing


@pytest.mark.parametrize('me, more, listed', [
    (B('q', 'T/Kyralia Universe/06 - Queen', ('The Traitor Spy Trilogy', '3')), [], []),                                              # two countings
    (B('a', 'C/Multiverse Space/03 - Amplitude', ('Dimension Space', '3')), [B('i', 'C/x/Infinitude', ('Dimension Space', '6'))], []),  # a row of its own
    (B('w', 'M/Ile-Rien/01 - Wizard', ('Fall of Ile-Rien', '1')), [], ['Ile-Rien', 'Fall of Ile-Rien']),                               # Hardcover has both
    (B('w', 'M/Row/01 - Wizard', ('Other', '1')), [B('z', 'M/Row/x', ('Row', '1'))], []),                                             # the number is taken
    (B('w', 'M/Row/01 - Wizard', ('Other', '1'), ('Third', '1')), [], []), (B('w', 'M/Row/Wizard', ('Other', '1')), [], []), (B('w', 'M/Row/01 - Wizard', ('Other', None)), [], [])])
def test_two_rows_stay_two_rows(me, more, listed): assert two(me, more, {'q': 'Kyralia Universe', 'a': 'Multiverse Space'}.get(me['t'], 'Ile-Rien' if listed else 'Row'), listed) is None


RYAN = 'A Jack Ryan Novel (chronological order)'; ROW = [B(f'b{i}', f'C/{RYAN}/{i:02d} - B{i}', ('Jack Ryan', str(i))) for i in (1, 2, 4, 5)]
place = lambda me, others, al={RYAN: 'Jack Ryan'}: R.place3599(me, others, 'Jack Ryan', K, al)


def test_the_folder_under_an_older_name_gives_the_place():
    me = B('red', f'C/{RYAN}/03 - Red October', ('Jack Ryan', '1')); assert place(me, ROW) == '3'
    assert place(me, ROW, {}) == '' and place(me, ROW[:2]) == '' and place(me, [*ROW, B('x', 'C/y/x', ('Jack Ryan', '3'))]) == ''   # another row, too few, taken
    assert place(me, [*ROW, B('x', f'C/{RYAN}/09 - X', ('Jack Ryan', '10'))]) == '' and place(B('red', f'C/{RYAN}/Red', ('Jack Ryan', '1')), ROW) == ''   # counts otherwise, no number


@pytest.fixture
def on(monkeypatch):
    for n in ('TWO_NAMES', 'FOLDER_PLACE'): monkeypatch.setenv('DECIDE_' + n, 'on')




def lib(sent, **kw):
    def up(iid, key, title, u, old, source, **k): sent.append((title, u['series'], source)); k.get('written', {}).update(u); return True
    return {'abs_update': up, 'dry_run': False, 'mod': types.SimpleNamespace(hc_facts=lambda k: {'id': '5'}, HARDCOVER_ENABLED=True, HC_STATE={}), **kw}


def rec(i, title, path, *ser): return {'id': i, 'lib': 'L', 'title': title, 'path': path, 'tags': set(), 'authors': ['Ann Smith'], 'language': 'English', 'series': [{'name': n, 'sequence': q} for n, q in ser]}


@pytest.mark.parametrize('mode, want', [('on', [{'name': 'Row', 'sequence': '3'}]), ('report', [{'name': 'Old Tale', 'sequence': '3'}, {'name': 'Row', 'sequence': None}]), ('off', [{'name': 'Old Tale', 'sequence': '3'}, {'name': 'Row', 'sequence': None}])])
def test_the_folder_rule_uses_it(monkeypatch, mode, want):
    monkeypatch.setenv('DECIDE_TWO_NAMES', mode); listed(monkeypatch, ['Row']); sent = []; books = [rec('1', 'Old Tale', 'S/Row/01 - One', ('Row', '1')), rec('2', 'Two', 'S/Row/02 - Two', ('Row', '2')), rec('3', 'Three', 'S/Row/03 - Three', ('Old Tale', '3'))]
    assert S.fill_folder_series(lib(sent), books) == 1 and sent == [('Three', want, 'folder_series')]


def listed(monkeypatch, rows):
    """Hardcover's kept answer for every book of the test: None = there is none."""
    monkeypatch.setattr(E, 'answer_get855', lambda k: None if rows is None else {'b': ['T', [[n, '1'] for n in rows]]}); monkeypatch.setattr(A, 'hc_facts', lambda k: {'id': '5'}); monkeypatch.setattr(E, '_hc_live855', lambda q, v: None)


def test_a_new_book_asks_once(monkeypatch):
    """At an import the whole list of rows is not there yet when the folder is looked at: asked then, and kept. Off, over the budget or without an answer: nothing changes."""
    kept, asked = {}, []; monkeypatch.setattr(E, 'answer_get855', kept.get); monkeypatch.setattr(E, 'answer_put855', lambda k, d, spread=None: kept.update({k: d})); monkeypatch.setattr(A, 'hc_facts', lambda k: {'id': '5'}); monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True)
    live = lambda q, v: asked.append(v['i']) or {'books': [{'id': 5, 'title': 'T', 'book_series': [{'position': 3, 'series': {'name': 'Row'}}]}]}; monkeypatch.setattr(E, '_hc_live855', live); monkeypatch.setattr(A, 'HC_STATE', {'disabled': True})
    books = [rec('1', 'Old Tale', 'S/Row/01 - One', ('Row', '1')), rec('2', 'Two', 'S/Row/02 - Two', ('Row', '2')), rec('3', 'Three', 'S/Row/03 - Three', ('Old Tale', '3')), rec('4', 'Four', 'S/Row/04 - Four', ('Another', '4'))]; go = lambda i: S.two_names3598({**lib([]), 'mod': A}, books, books[i], 'Row')
    assert go(2) is None and not asked; monkeypatch.setattr(A, 'HC_STATE', {}); assert go(3) is None and not asked   # a book that does not fit anyway asks nothing
    assert go(2) == [{'name': 'Row', 'sequence': '3'}] == go(2)[:1] and asked == [[5]]


SUBS = {'first law': ('First Law World', 'The First Law Trilogy', ['The Blade Itself', 'Before They Are Hanged', 'Last Argument of Kings'], ['Best Served Cold', 'The Heroes']),
        'rincewind': ('Discworld', 'Discworld: Rincewind', ['The Colour of Magic', 'The Light Fantastic'], ['Equal Rites', 'Mort']),
        'mistborn': ('The Mistborn Saga', 'Mistborn, Era 1: Original Trilogy', ['The Final Empire', 'The Well of Ascension', 'The Hero of Ages'], ['The Alloy of Law', 'Mistborn: Secret History']),
        'black magician': ('Kyralia Universe', 'The Black Magician Trilogy', ["The Magicians' Guild", 'The Novice', 'The High Lord'], ["The Magician's Apprentice", 'The Ambassador\'s Mission']),
        'folk of the air': ('Elfhame', 'The Folk of the Air', ['The Cruel Prince', 'The Wicked King'], ['The Stolen Heir', 'The Prisoner\'s Throne'])}


@pytest.mark.parametrize('hc', ['no answer', 'both', 'umbrella', 'sub-series', 'another'])
@pytest.mark.parametrize('where', ['A', 'E'])
@pytest.mark.parametrize('who', list(SUBS))
def test_a_sub_series_comes_volume_by_volume(monkeypatch, who, where, hc):
    """Review of 359c3: the other books of the umbrella are here, the first volume comes with the name of its sub-series alone, and no other title has it yet. Audiobook and e-book, whatever Hardcover says."""
    world, sub, vols, rest = SUBS[who]; monkeypatch.delenv('DECIDE_TWO_NAMES', raising=False); monkeypatch.delenv('DECIDE_ONE_ROW', raising=False); monkeypatch.setattr(A, 'LIBRARY_IDS', ['A']); monkeypatch.setattr(E, 'A', A, raising=False)
    listed(monkeypatch, {'no answer': None, 'both': [world, sub], 'umbrella': [world], 'sub-series': [sub], 'another': ['Something Else']}[hc]); R_ = lambda i, t, p, *s: {**rec(i, t, p, *s), 'lib': where}
    books = [R_(f'r{i}', t, f'S/{world}/{i + 4:02d} - {t}', (world, str(i + 4))) for i, t in enumerate(rest)]; sent = []
    for i, t in enumerate(vols):
        books.append(R_(f'v{i}', t, f'S/{world}/{i + 1:02d} - {t}', (sub, str(i + 1)))); S.fill_folder_series({**lib(sent), 'mod': A}, books); assert sub in [x['name'] for x in books[-1]['series']], (t, sent)
    import final_check as F, abs_series as Q
    monkeypatch.setattr(E, 'lib_series_names732', lambda l: {world, sub}); shown = []
    for i, t in enumerate(vols):   # and on the finished book
        shown.append((where, {'id': f'v{i}', 'path': f'/d/S/{world}/{i + 1:02d} - {t}', 'media': {'metadata': {'title': t, 'authorName': 'Ann Smith', 'seriesName': f'{world} #{i + 1}, {sub} #{i + 1}', 'language': 'English'}, 'tags': []}}))
        others = [(where, {'id': f'r{j}', 'path': f'/d/S/{world}/{j + 4:02d} - {x}', 'media': {'metadata': {'title': x, 'authorName': 'Ann Smith', 'seriesName': f'{world} #{j + 4}', 'language': 'English'}, 'tags': []}}) for j, x in enumerate(rest)]
        at, who_ = F.shelf(A, E, [*others, *shown]); assert F.one_row3611(F.book(A, E, Q, f'{where}_v{i}', shown[-1][1], at, who_)) is None


def test_an_empty_number_in_a_folder_with_the_older_name(on):
    sent = []; books = [rec(str(i), f'B{i}', f'C/{RYAN}/{i:02d} - B{i}', ('Jack Ryan', str(i))) for i in (1, 2, 4, 5)] + [rec('3', 'Red', f'C/{RYAN}/03 - Red', ('Jack Ryan', None))]
    assert S.fill_folder_numbers(lib(sent), books) == 0; assert S.fill_folder_numbers(lib(sent, aliases={'L': {RYAN: 'Jack Ryan'}}), books) == 1 and sent == [('Red', [{'name': 'Jack Ryan', 'sequence': '3'}], 'folder_number')]


def test_what_is_on_from_the_start(monkeypatch):
    assert D.mode('one_row') == 'report' and not R.told('one_row', 'T', 'a', 'b', 'c')  # F3611
    for n in ('TWO_NAMES', 'FOLDER_PLACE', 'SECOND_AUTHOR', 'GENRE_SERIES'): monkeypatch.delenv('DECIDE_' + n, raising=False)
    assert [D.mode(n) for n in ('two_names', 'folder_place', 'second_author', 'genre_series')] == ['on', 'report', 'report', 'report'] and R.told('two_names', 'T', 'a', 'b', 'c') and not R.told('folder_place', 'T', 'a', 'b', 'c')
    assert ' row_names.py ' in open(A.__file__.replace('abs_ratings.py', 'Dockerfile')).read()


def test_the_hole_under_the_second_author(monkeypatch):
    bk = [('e_1', 'ReDawn', ['Janci Patterson', 'Brandon Sanderson'], [], 'english'), ('e_2', 'Two', ['Janci Patterson'], [], 'english'), ('e_3', 'Three', ['Brandon Sanderson', 'Janci Patterson'], [], 'english')]
    f = lambda only=None, g={('skywardflight', 'sanderson')}: R.first3601(bk, g, E.series_key732, E.surname, only)
    assert f() == bk   # only told
    monkeypatch.setenv('DECIDE_SECOND_AUTHOR', 'on'); assert f() == [(*bk[0][:2], ['Brandon Sanderson', 'Janci Patterson'], *bk[0][3:]), *bk[1:]] and bk[0][2][0] == 'Janci Patterson'
    assert f({'e_2'}) == bk and f(g={('x', 'patterson'), ('y', 'sanderson')}) == bk


# ---- F3610: a subtitle that is only kinds of books and 'Series'
@pytest.mark.parametrize('sub, says_nothing', [
    ('A Science fiction fantasy LitRPG Series', True), ('A LitRPG/GameLit Series', True), ('A LitRPG Fantasy Series', True), ('A Military Portal Fantasy LitRPG Series', True), ('A Cozy Fantasy Book Series', True), ('a sci-fi series', True),
    ('A Divine Dungeon Series', False), ('A LitRPG Adventure', False), ('A LitRPG Saga', False), ('A Dark Series', False), ('The Landmark BBC Radio 4 Series', False), ('A Ten Realms LitRPG Series', False), ('A Fantasy Series Companion', False),
    ('A Series', False), ('LitRPG Series', False), ('', False), (None, False)])
def test_which_subtitle_says_nothing(sub, says_nothing): assert R.genre_series3610(sub) is says_nothing


AD = 'A LitRPG/GameLit Series'


@pytest.mark.parametrize('how', ['on', 'report', 'off'])
def test_it_goes_and_does_not_come_back(monkeypatch, how):
    import final_check as F
    monkeypatch.setenv('DECIDE_GENRE_SERIES', how); D.N.clear(); ask = lambda u, source='ebook_twin725', way='book': D.decide(None, 'L_b', 'Awakening', u, {'subtitle': ''}, source, way)
    assert ask({'subtitle': AD, 'title': 'T'}) == ({'title': 'T'} if how == 'on' else {'subtitle': AD, 'title': 'T'}) and ask({'subtitle': AD}) == ({} if how == 'on' else {'subtitle': AD})
    assert ask({'subtitle': AD}, 'manual') == {'subtitle': AD} and ask({'subtitle': 'A LitRPG Adventure'}) == {'subtitle': 'A LitRPG Adventure'} and ask({'authors': [{'name': 'X'}]}) == {'authors': [{'name': 'X'}]}   # yours, a real one, none at all
    b = F.Book(key='l_i', lang='English', t='Awakening', sub=AD, au=['Michael Chatfield'], ser=[('World of Magic', '1')], out=[], folder={}, raw={'title': 'Awakening', 'subtitle': AD, 'authors': ['Michael Chatfield'], 'series': []})
    got = [x for x in F.look(b, ())[0] if x[0] == 'F3610']; assert [(x[1], x[3]) for x in got] == ([('subtitle', '')] if how == 'on' else [])


# ---- F3611: one row under two names, seen on the finished book
COLE, GORDON = 'Cole Family Trilogy', 'The Cole Trilogy (Gordon)'
def fin(ser, out=(), others=(COLE,), by='Noah Gordon', **k):
    import final_check as F
    has = {F.key(n) for n in others}
    b = F.Book(key='l_i', lang='English', t='Shaman', sub='', au=['Noah Gordon'], ser=ser, out=[{'by': 'hc', 't': 'Shaman', 'sub': '', 'au': ['Noah Gordon'], 'ser': list(out)}], others=lambda n: F.key(n) in has, writes=lambda n, a: F.key(n) in has and a == by, known=lambda n: COLE if F.key(n) == F.key(COLE) else '', **k)
    r = F.one_row3611(b); return r and r[1]


@pytest.mark.parametrize('ser, k, want', [
    ([(COLE, '2'), (GORDON, '2')], {}, [(COLE, '2')]), ([(GORDON, '2.0'), (COLE, '2')], {}, [(COLE, '2')]),   # the e-book after its audiobook
    ([(GORDON, '2')], dict(out=[('cole family trilogy', '2')]), [(COLE, '2')]),   # the audiobook: Hardcover names the row here
    ([(GORDON, '2')], dict(out=[('cole family trilogy', '3')]), None), ([(GORDON, '2')], {}, None), ([(GORDON, '2')], dict(out=[('cole family trilogy', '2')], by='Somebody'), None),
    ([(COLE, '2'), (GORDON, '2')], dict(others=(COLE, GORDON)), None), ([(COLE, '2'), (GORDON, '2')], dict(others=()), None),   # other volumes in both, in none
    ([(COLE, '2'), (GORDON, '1')], {}, None), ([(COLE, ''), (GORDON, '')], {}, None), ([(COLE, '2'), ('Word and Void', '2')], {}, None), ([(COLE, '2'), (GORDON, '2')], dict(line=lambda n: n == GORDON), None)])
def test_the_name_no_other_volume_has_goes(monkeypatch, ser, k, want):
    monkeypatch.delenv('DECIDE_ONE_ROW', raising=False); assert fin(ser, **k) is None; monkeypatch.setenv('DECIDE_ONE_ROW', 'on'); assert fin(ser, **k) == want and fin(ser, **k, heard=lambda n: True) is None


def test_the_shelf_knows_the_other_titles(monkeypatch):
    import final_check as F, ebook_meta as E, abs_series as Q
    monkeypatch.setenv('DECIDE_ONE_ROW', 'on'); monkeypatch.setattr(E, 'A', A, raising=False); monkeypatch.setattr(A, 'LIBRARY_IDS', ['A']); monkeypatch.setattr(E, 'lib_series_names732', lambda l: {COLE, GORDON}); monkeypatch.setattr(A, 'hc_facts', lambda k: {})
    it = lambda i, t, s: {'id': i, 'path': f"/data/media/books/{'ebooks' if i == '3' else 'audiobooks'}/Noah Gordon/{t}", 'media': {'metadata': {'title': t, 'authorName': 'Noah Gordon', 'seriesName': s, 'language': 'English'}, 'tags': []}}
    books = [('A', it('1', 'The Physician', f'{COLE} #1')), ('A', it('2', 'Shaman', f'{GORDON} #2')), ('E', it('3', 'Shaman', f'{COLE} #2, {GORDON} #2'))]; at, who = F.shelf(A, E, books)
    b = F.book(A, E, Q, 'E_3', books[2][1], at, who); assert b.others(COLE) and not b.others(GORDON) and b.heard(GORDON) and F.one_row3611(b) is None   # its audiobook has the name: it decides
    books[1][1]['media']['metadata']['seriesName'] = f'{COLE} #2'; at, who = F.shelf(A, E, books); assert F.one_row3611(F.book(A, E, Q, 'E_3', books[2][1], at, who))[1] == [(COLE, '2')]


def test_an_ebook_keeps_the_name_its_audiobook_has(monkeypatch):
    listed(monkeypatch, ['Row']); monkeypatch.setattr(A, 'LIBRARY_IDS', ['A']); monkeypatch.setattr(E, 'A', A, raising=False); monkeypatch.setattr(E, 'lib_series_names732', lambda l: set()); p = '/data/media/books/{}/S/Row/03 - Three'
    books = [rec('1', 'Old Tale', 'S/Row/01 - One', ('Row', '1')), rec('3', 'Three', 'S/Row/03 - Three', ('Old Tale', '3'))]; go = lambda: S.two_names3598({**lib([]), 'mod': A}, books, books[1], 'Row')
    monkeypatch.setattr(E, '_PATH766', {'3': p.format('ebooks')}); monkeypatch.setattr(E, '_AUDIO_BY750', {}); assert go() == [{'name': 'Row', 'sequence': '3'}]
    monkeypatch.setattr(E, '_AUDIO_BY750', {('__folder__', E.folder_key739(p.format('ebooks'))): ('A', {'id': 'a', 'media': {'metadata': {'seriesName': 'Old Tale #3'}}})}); assert go() is None
