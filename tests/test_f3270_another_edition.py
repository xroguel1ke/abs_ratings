"""F3270 - F3274: the number of another edition, the house the file proves, a refuted shelf that comes back, a row's main genre, genres its own readers name. Made-up books."""
import json, os, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('CONFIG_DIR', '/tmp/f3270')
import pytest
import abs_ratings as A, abs_series as S, ebook_meta as E, main_fields as MF, recording_isbns as RI

TOR, ORBIT, DEL = '978142990', '978074810', '978034550'


def good(p):
    """a valid ISBN-13 with this start"""
    p = p[:12].ljust(12, '0'); return p + str(-sum(int(c) * (1 + 2 * (n % 2)) for n, c in enumerate(p)) % 10)


def book(i, title, pub='', isbn='', author='Ada Quill', series='', genres=(), **k):
    return {'id': i, 'path': f'/x/{i}', 'media': {'tags': k.pop('tags', []), 'metadata': {'title': title, 'authorName': author, 'authors': [{'name': author}], 'publisher': pub, 'seriesName': series, 'isbn': isbn, 'language': 'English', 'genres': list(genres), **k}}}


@pytest.fixture
def lib(monkeypatch, tmp_path):
    books, wrote, num, src = [], [], {}, {}
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'EBOOK_LIBRARY_IDS', ['e']); monkeypatch.setattr(A, 'LIBRARY_IDS', []); monkeypatch.setattr(A, 'MANUAL_FIELDS', {}); monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(A, 'CHANGES_FILE', str(tmp_path / 'c.jsonl')); monkeypatch.setattr(A, 'HC_CACHE', {}); monkeypatch.setattr(A, 'undone_before', lambda *a: False); monkeypatch.setattr(A, '_UNDONE_VAL', {}); monkeypatch.setattr(A, 'yours981', lambda *a: False)
    monkeypatch.setattr(A, 'journal_last', lambda k, f: {'source': src[f]} if src.get(f) else None); monkeypatch.setattr(E, 'lib_series_names732', lambda l: set()); monkeypatch.setattr(E, 'full', lambda i: json.loads(json.dumps(next(b for b in books if b['id'] == i))))
    monkeypatch.setattr(RI, 'numbers', lambda *a: num); monkeypatch.setattr(RI, '_OWN', {'path': None, 'd': {}}); monkeypatch.setattr(RI, '_PAGES', {'own': {}, 'read': {}, 'kinds': {}, 'np': {}}); monkeypatch.setattr(RI, 'ask_owners', lambda *a: None); monkeypatch.setattr(RI, 'owner_known', lambda *a: True)
    monkeypatch.setattr(A, 'abs_update', lambda iid, k, t, up, m, s, **kw: wrote.append((iid, s, up)) or True)
    houses = [(TOR, 'Tor Books'), (ORBIT, 'Orbit'), (DEL, 'Del Rey')]
    def run(me, ni, np=(), v='right'):
        rest = [book(f'{h}{n}', f'{h} {n}', h, good(p + f'{n}00'), author=f'Other {h} {n}') for p, h in houses for n in range(3)]
        books[:] = [*rest, me]; wrote.clear(); c = {'e_' + me['id']: {'v': v, 'nv': 1, 'ni': [list(x) for x in ni], 'np': [list(x) for x in np]}}; json.dump({'books': c}, open(tmp_path / 'ebook_content.json', 'w'))
        eb = [('e', b) for b in books]; RI.pages(A, E, eb, c); RI.own_numbers(A, E, eb, False, {}); MF.page_house3271(A, E, eb, False, {}); return [(s, *u.values()) for _, s, u in wrote]
    run.num, run.src = num, src; return run


T, T2, O, D = good('978142990999'), good('978142990888'), good('978074810999'), good('978034550999')


def test_what_the_page_calls_the_ebooks_number_wins(lib):
    me = lambda: book('x', 'Glass Harbour', 'Tor Books', T2); lib.src['isbn'] = 'ebook_isbn_pub755'; lib.num[T2] = [('7', {'title': 'Glass Harbour', 'reading_format_id': 4, 'publisher': {'name': 'Tor Books'}})]
    assert lib(me(), [(T, 'e')]) == [('page_isbn2646', T)] and lib(me(), [(T, '')]) == [] and lib(me(), [(T, 'e'), (T2, 'p')]) == [] and lib(me(), [(T, 'r')]) == []
    lib.src['isbn'] = 'manual:you'; assert lib(me(), [(T, 'e')]) == []; lib.src.clear(); assert lib(me(), [(T, 'e')]) == [] and lib(me(), [(T, 'e'), (T2, 'r')]) == [('page_isbn2646', T)]  # unknown origin stays, the record's goes


def test_a_number_without_a_word_needs_the_house(lib):
    lib.src['isbn'] = 'ebook_isbn_pub755'; lib.num[O] = [('7', {'title': 'Glass Harbour', 'reading_format_id': 4, 'publisher': {'name': 'Orbit'}})]
    assert lib(book('x', 'Glass Harbour', 'Tor Books', O), [(T, '')]) == [('page_isbn2646', T)] and lib(book('x', 'Glass Harbour', 'Orbit', O), [(T, '')]) == []


def test_a_number_left_of_an_earlier_file(lib):
    lib.num[O] = [('7', {'title': 'Glass Harbour', 'reading_format_id': 4, 'publisher': {'name': 'Orbit'}})]
    assert lib(book('x', 'Glass Harbour', 'Orbit', O), [(T, '')], [('p', 'Tor Books')]) == [('page_isbn2646', T), ('page_house3271', 'Tor Books')]


def test_a_fitting_pair_never_becomes_a_print_number(lib):
    lib.num[O] = [('7', {'title': 'Glass Harbour', 'reading_format_id': 4, 'publisher': {'name': 'Orbit'}})]; me = lambda: book('x', 'Glass Harbour', 'Orbit', O); p2 = good('978142990777')
    assert lib(book('x', 'Glass Harbour', 'Pebble House', O), [(T, '')], [('p', 'Tor Books')]) == []  # a publisher of no known group
    assert ('page_isbn2646', T) not in lib(me(), [(T, ''), (p2, 'p')], [('p', 'Tor Books')]) and lib(me(), [(T, '')], [('p', 'Tor Nightfire')]) == []  # nobody would put the publisher right


def test_an_unknown_number_of_the_right_house_stays(lib):
    lib.src['isbn'] = 'ebook_isbn_pub755'; x = good('978999990001'); assert lib(book('x', 'Glass Harbour', 'Pebble House', x), [(T, '')]) == [] and lib(book('x', 'Glass Harbour', 'Pebble House', x), [(T, 'e')]) == [('page_isbn2646', T)]


def test_a_printers_key_is_no_number(lib):
    assert all(map(RI.key3270, ('1098765432', '1213141516', '1516171819', '1617181920', '2223242526', '0506070809', '2019181716', '1234567890', '0987654321'))) and not any(map(RI.key3270, ('0439784549', '0312349157', T, '', None)))
    lib.src['isbn'] = 'ebook_isbn_pub755'; lib.num[O] = [('7', {'title': 'Glass Harbour', 'reading_format_id': 4, 'publisher': {'name': 'Orbit'}})]; assert lib(book('x', 'Glass Harbour', 'Tor Books', O), [(T, ''), ('1098765432', '')]) == [('page_isbn2646', T)]


def test_of_two_ebook_numbers_the_one_that_is_nothing_else(lib):
    m = lambda ni: (lib(b := book('x', 'Glass Harbour', 'Tor Books', ''), ni), RI.page_number(A, E, b['media']['metadata']))[1]
    assert m([(T, 'e'), (T2, 'e'), (T2, '')]) == T and m([(T, 'e'), (T2, 'e'), (T2, 'p')]) == T and m([(T, 'e'), (T, 'r'), (T2, 'e')]) == T and m([(T, 'e'), (T2, 'e')]) == ''
    T3 = good('978142990555'); assert m([(T, 'e'), (T2, 'e'), (T2, ''), (T3, 'e'), (T3, '')]) == '' and m([(T, 'e'), (T, 'r'), (T2, 'e'), (T2, ''), (T3, 'e'), (T3, '')]) == T


def test_the_house_the_file_proves(lib):
    me = lambda p='Orbit', **k: book('x', 'Glass Harbour', p, T, **k); go = lambda np, me_=None, ni=((T, 'e'),), v='right': lib(me_ or me(), ni, np, v)
    assert go([('p', 'Tor Books')]) == [('page_house3271', 'Tor Books')] and go([('p', 'Tor Books'), ('f', 'Orbit')]) == [] and go([('p', 'Del Rey')]) == [] and go([('p', 'Tor Books')], ni=((T, 'r'),)) == [] and go([('p', 'Tor Books')], v='unclear') == []
    assert go([('p', 'Tor Books')], me('Tor Books')) == [] and go([('p', 'Tor Books')], me(tags=['lock_publisher'])) == [] and go([('p', 'Pebble House')]) == []


def test_nine_volumes_with_a_wrong_record_do_not_hide_the_block(lib):
    bad = [('e', book(f'b{n}', f'Wheel {n}', 'Orbit', good(f'97814299077{n}0'))) for n in range(5)]; ok = [('e', book(f'o{n}', f'Sea {n}', 'Tor Books', good(f'97814299077{n}5'))) for n in range(3)]
    RI._PAGES['np'].update({RI.book2532(E, b['media']['metadata']): ['Tor Books'] for _, b in bad}); assert MF.block_family1164(good('978142990779'), 'x', RI.blocks3270(A, E, MF, [*bad, *ok])) == 'Macmillan'
    RI._PAGES['np'].clear(); assert MF.block_family1164(good('978142990779'), 'x', RI.blocks3270(A, E, MF, [*bad, *ok])) == ''


V = lambda **k: [[x.replace('_', ' '), n] for x, n in k.items()]
SF, FAN, CL = ['Science Fiction & Fantasy', 'Science Fiction', 'Adventure'], ['Science Fiction & Fantasy', 'Fantasy', 'Epic'], ['Literature & Fiction', 'Classics']


def test_the_refuted_fantasy_comes_back_only_by_a_voice_for_it():
    b = S.shelf_back3272; m = {S.NO_SHELF3259}
    assert b(['Science Fiction'], V(Science_Fiction=3, Fantasy=2), [SF, FAN], m) and not b(['Science Fiction'], V(Science_Fiction=3, Fantasy=1), [SF, FAN], m) and not b(['Science Fiction'], V(Science_Fiction=6, Fantasy=2), [SF, FAN], m) and not b(['Science Fiction'], [], [SF, FAN], m)
    many = V(Classics=8, Young_Adult=6, Juvenile_Fiction=3, Friendship=2, Gardens=2, Orphans=2, Family=2, Nature=1)
    assert not b(['Classics'], many, [FAN, CL], m) and not b(['Classics'], many[:3], [FAN, CL], m) and not b(['Classics'], [], [FAN, CL], m) and b(['Classics'], [*many, ['Magic', 1]], [FAN, CL], m)  # fewer votes are no voice
    assert b(['Historical Fiction'], V(Historical_Fiction=2), [CL, FAN], m | {S.NO_LADDER3272}) and not b(['Historical Fiction'], V(Historical_Fiction=2), [CL], m | {S.NO_LADDER3272})


def test_off_and_back_in_the_series_step(monkeypatch):
    monkeypatch.setattr(A, 'MANUAL_FIELDS', {}); monkeypatch.setattr(A, 'yours981', lambda *a: False); many = V(Classics=8, Young_Adult=6, Juvenile_Fiction=3, Friendship=2, Gardens=2, Orphans=2, Family=2, Nature=1); drops = {}
    rec = {'lib': 'l', 'id': 'x', 'title': 'Glass Garden', 'subtitle': '', 'description': '', 'authors': ['Ada Quill'], 'narrators': [], 'series': [], 'genres': ['Classics', 'Fantasy'], 'tags': set(), 'year': '1911', 'lang': 'English', 'item': {'id': 'x'}}
    def run(votes): S.series_genre_fill({'abs_update': lambda *a, **k: True, 'dry_run': False, 'genre_max': 6, 'audible_genres': {}, 'genre_ladders': {'l_x': [CL, FAN]}, 'genre_drops': {}, 'genre_series_drops': drops, 'genre_votes1167': {'l_x': votes}, 'genre_votes984': {}, 'mod': A, 'decisions': {}, 'classics_years646': {}}, [rec]); return list(rec['genres'])
    assert run(many) == ['Classics'] and S.NO_SHELF3259 in drops[S.HCFIX_PREFIX + 'l_x'] and run(many) == ['Classics'] and run([]) == ['Classics'] and S.NO_SHELF3259 in drops[S.HCFIX_PREFIX + 'l_x']
    assert 'Fantasy' in run([*many, ['Magic', 2]]) and S.NO_SHELF3259 not in (drops.get(S.HCFIX_PREFIX + 'l_x') or ()) and 'Fantasy' in run([*many, ['Magic', 2]])


def test_a_reader_calls_it_a_play_now(monkeypatch):
    it = book('e', 'The Glass Ape'); asked = []; now = int(time.time() * 1000); monkeypatch.setattr(E, 'A', A)
    for k, x in (('genre_blocked756', lambda *a: False), ('MANUAL_FIELDS', {}), ('DRY_RUN', False), ('yours981', lambda *a: False), ('journal_last', lambda *a: {}), ('HC_CACHE', {}), ('abs_update', lambda *a, **k: True)): monkeypatch.setattr(A, k, x)
    monkeypatch.setattr(E, 'full', lambda i: json.loads(json.dumps(it))); monkeypatch.setattr(E, 'audible_genres825', lambda *a: asked.append(1) or (['Drama'] if E.says_play3272(a[7]) else [], True)); st = {'e': {'t': 1, 'sv': E.SERIES_VERSION732, 'ag': now, 'agv': E.PLAYS2231, 'pl': 1}}
    go = lambda: E.genre_audible825([('L', it)], st, set(), False, {}); monkeypatch.setattr(A, 'library_fiction756', lambda l: True); monkeypatch.setattr(E, 'due2430', lambda *a: False); monkeypatch.setattr(E, 'due2444', lambda *a: False)
    go(); assert not asked; A.HC_CACHE['L_e'] = {'gva': [['Drama', 1]]}; go(); assert asked == [1] and it['media']['metadata']['genres'] == ['Drama'] and st['e']['pl'] == 2; it['media']['metadata']['genres'] = []; go(); assert asked == [1]


def test_volume_one_and_the_readers_say_science_fiction():
    g = ['Fantasy', 'Science Fiction', 'Epic Fantasy', 'Thriller']; v = V(Dystopian=1, Science_Fiction=1); one = [('1', {'sciencefiction'})]; f = E.sf_first3273
    assert f(g, v, one) == ['Science Fiction', 'Thriller'] and f(g, v, [('2', {'sciencefiction'})]) is None and f(g, v, [('1', {'sciencefiction', 'fantasy'})]) is None and f(g, [*v, ['Fantasy', 1]], one) is None and f(g, [*v, ['Magic', 1]], one) is None and f(g, [], one) is None and f(['Science Fiction'], v, one) is None


def test_genres_its_own_readers_name():
    v = V(Fantasy=3, Romance=2, Young_Adult=1, Adventure=4, Science_Fiction=5, Horror=3); near = [('1', {'romance', 'fantasy', 'youngadult', 'adventure', 'sciencefiction'}), ('4', {'youngadult'}), ('5', {'fantasy'})]; f = E.told_genres3274
    assert f(['Fantasy'], v, near) == ['Romance', 'Young Adult'] and f(['Fantasy', 'Thriller', 'Mystery'], v, near) == [] and f([], v, near) == [] and f(['Fantasy'], v, [('', g) for _, g in near]) == []
    assert f(['Fantasy'], v, [*near, *(('6', {'fantasy'}) for _ in range(3))]) == ['Romance']
    c = [('1', {'classics'}), ('2', {'classics'})]; assert f(['Fantasy'], V(Classics=1), c, '2023', '2023') == [] == f(['Fantasy'], V(Classics=2), c, '2023') and f(['Fantasy'], V(Classics=1), c, '2011', '1927') == ['Classics'] == f(['Fantasy'], V(Classics=1), c, '1896')


def test_a_number_off_the_page_is_the_files_own(monkeypatch):
    j = {('k', 'isbn'): {'source': 'page_isbn2646', 'new': T, 'ts': '2026-12-28T01:00:00+00:00'}, ('k', 'publisher'): {'source': MF.SRC_WRONG, 'old': 'Orbit', 'new': 'Tor Books', 'ts': '2026-12-28T02:00:00+00:00'}}
    monkeypatch.setattr(A, 'journal_last', lambda k, f: j.get((k, f))); monkeypatch.setattr(A, 'RUN_ISBN1646', {}); assert MF.file_isbn1164(A, 'k') and MF.house_back1646(A, 'k', 'Tor Books', T) == ''
    j['k', 'isbn']['source'] = 'ebook_hc725'; assert not MF.file_isbn1164(A, 'k') and MF.house_back1646(A, 'k', 'Tor Books', T) == 'Orbit'


@pytest.mark.parametrize('kind, want', [('p', 'Roc'), ('e', 'Roc'), ('f', 'Ace'), ('o', 'Ace'), ('c', 'Ace'), ('a', 'Ace')])
def test_the_imprint_of_this_edition_only(lib, monkeypatch, kind, want):
    """Hardcover says 'Ace' for this very number, the page names Roc: only as the house of this edition, not of the first one."""
    n = good('978110112345'); me = book('x', 'Glass Harbour', 'Orbit', n); lib.num[n] = [(7, {'title': 'Glass Harbour', 'isbn_13': n, 'reading_format_id': 4, 'publisher': {'name': 'Ace'}})]
    more = [('e', book(f'r{i}', f'Roc {i}', 'Roc', good(f'97811011234{i}'), author=f'Cy {i}')) for i in range(4)]; eb = [*more, ('e', me)]; A.HC_CACHE['e_x'] = {'id': 7}; wrote = []
    monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, *a, **kw: wrote.append(up) or True); monkeypatch.setattr(E, 'full', lambda i: json.loads(json.dumps(next(b for _, b in eb if b['id'] == i)))); monkeypatch.setattr(E, 'kept_editions1011', lambda: [(7, {**lib.num[n][0][1], 'language': {'language': 'English'}})])
    c = {'e_x': {'v': 'right', 'nv': 1, 'ni': [[n, 'e']], 'np': [[kind, 'Roc']]}}; json.dump({'books': c}, open(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), 'w')); monkeypatch.setattr(A, 'HARDCOVER_ENABLED', False); monkeypatch.setattr(MF, 'page_house3271', lambda *a: None)
    MF.publishers(A, E, eb, [], False, {}); assert wrote[:1] == [{'publisher': want}]
