"""F2990 (a further author only the shop names), F2992 (the original\'s publisher on the page of a translation), F2993 (two minutes a run at Open Library)."""
import os, sys
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import abs_ratings as A, ebook_meta as E, first_credits as FC, year_imprint as YI
from test_f2480_author_ways import S, M, net, env, ol  # noqa: F401

W, D, T, L = 'Mina Kado', 'Jon Drew-Stone', 'Emma Trans', 'Yuri Line'
P_ = lambda a, b: E.person_key871(a) == E.person_key871(b)


def test_f2990_who_worked_on_the_book():
    f = lambda names=(W, D), lead=W, hc=(W,), file=(L, T, W), helpers=(T,), g=('Fantasy',), at=(): FC.unlisted2990(list(names), lead, list(hc), list(file), list(helpers), list(g), lambda n: n in at, P_)
    assert f() == [D] and f(names=(D, W)) == [D]
    assert not f(file=(W,)) and not f(file=(W, D, T)) and not f(file=()) and not f(file=(T, L)) and not f(helpers=())   # a file with the author alone says nothing about a second one
    assert not f(hc=()) and not f(hc=(W, D)) and not f(at=(D,)) and not f(g=('Picture Books',)) and not f(names=(W, D, 'A B', 'C D')) and not f(names=(W, T), file=(W, T)) and not f(names=(W, 'Drew'))


@pytest.mark.parametrize('two, hc, file', [('Wendy W. Second', (), (f'Wendy W. Second [{W}]',)), ('Bob Second', (), (f'Bob Second, {T}',)), ('Bob Second', (f'{W}/Bob Second',), ()), ('Elio M. Garcia Jr', (), ('Elio García',)), ('Mitz Vah', (), ('Fuse and Mitz Vah',))])
def test_f2990_joined_names_keep_him(two, hc, file):
    f = lambda x: FC.unlisted2990([W, x], W, [W, *hc], [T, W, *file], [T], [], lambda n: False, P_); assert not f(two) and f(D) == [D]


@pytest.fixture
def pair(monkeypatch):
    """An audiobook and an e-book of one folder; run() -> [authors of both]"""
    x = type('X', (), {})(); it = lambda i, r: {'id': i, 'path': f'/m/{r}/{W}/Row/02 - The New Spell', 'relPath': f'{W}/Row/02 - The New Spell', 'size': 5, 'mtimeMs': 6, 'media': {'metadata': {'title': 'The New Spell', 'authorName': f'{W}, {D}', 'genres': ["Children's Books"]}}}
    x.a, x.e, x.src = ('a', it('1', 'audiobooks')), ('e', it('2', 'ebooks')), []
    x.state = {'a_1': {'aud': {'authors_raw': [W, D, f'{T} - Translator']}}}; x.opf = {'2': {'s': [5, 6], 'a': [L, T, W]}}
    for n, v in (('HC_CACHE', {'a_1': {'id': '7'}, 'e_2': {'id': '7'}}), ('CO_AUTHORS889', {}), ('SOURCE_STATE', x.state)): monkeypatch.setattr(A, n, v)
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(E, 'hc_books871', lambda ids: None); monkeypatch.setattr(E, 'kept_roles1351', lambda h: ([W], None)); monkeypatch.setattr(E, 'artist2340', lambda *a: 1 / 0); monkeypatch.setitem(E._OPF871, 'd', x.opf); monkeypatch.setattr(E, 'folder_key739', lambda p: p.split('/', 3)[3])
    def put(it, k, up, src, what): x.src.append(src); it['media']['metadata']['authorName'] = ', '.join(a['name'] for a in up['authors']); return True
    x.run = lambda: (E.art_pass2340([x.e], [x.a], put), [i[1]['media']['metadata']['authorName'] for i in (x.a, x.e)])[1]; return x


def test_f2990_both_editions_nobody_is_asked(pair): assert pair.run() == [W, W] and pair.src == ['no_author2132'] * 2


@pytest.mark.parametrize('case', ['file changed', 'not read', 'no helper', 'title page', 'text', 'own book'])
def test_f2990_he_stays(pair, case, monkeypatch):
    if case == 'file changed': pair.opf['2']['s'] = [5, 7]
    if case == 'not read': pair.opf.clear()
    if case == 'no helper': pair.state['a_1']['aud']['authors_raw'] = [W, D]
    if case == 'title page': A.CO_AUTHORS889.update({k: {'a': [D]} for k in ('a_1', 'e_2')})
    if case == 'text':
        for _, i in (pair.a, pair.e): i['media']['metadata']['description'] = 'Mina Kado and Jon Drew-Stone tell of a witch.'
    if case == 'own book': pair.a[1]['media']['metadata']['title'] = 'Another Title'
    assert pair.run() == [f'{W}, {D}'] * 2 and not pair.src


def test_f2992_the_originals_publisher():
    yr = {'p': [2018], 't': [2020]}; go = lambda y, cur=2020, hc=(2019,), ey=(2019,) * 4, wd=(): YI.settle(y, [cur], wd, (), hc, ey)
    assert YI.answer(yr) is None and go(yr)[0] == 2018 and go(yr, 2019)[0] == 2018
    assert not go(yr, wd=(2019,)) and not go(yr, 2018, (2018,), (2018,) * 4) and not go({'p': [2018]}) and not go({'p': [2020], 't': [2020]}) and not go({'p': [2016, 2018], 't': [2020]}) and not go({**yr, 'c': [2020]}) and not go({**yr, 'x': 1})
    assert not go({**yr, 'r': [2017]}) and go({**yr, 'r': [2018]})[0] == 2018 and not go({'p': [2010], 't': [2012]})   # a translation older than every source: another volume's page


# ------------------------------------------------------------------------------------------------- F2993
class Clock:
    def __init__(self): self.t = 1000.0
    def monotonic(self): return self.t
    def __getattr__(self, n): import time; return getattr(time, n)


def people(n): return [{'names': [f'Jane Doe{chr(97 + i)}'], 'books': [{'id': f'i{i}', 'key': f'k{i}', 'title': f'The Red Fox {chr(65 + i)}', 'series': ''}]} for i in range(n)]


@pytest.fixture
def slow(monkeypatch, net):
    c = Clock(); monkeypatch.setattr(S, 'time', c); monkeypatch.setitem(S.__dict__, 'OL_SPENT', [0.0]); c.seen = []; M.A, M.E = A, E
    def ask(p, cache): c.t += 13; c.seen.append(p['names'][0]); cache.setdefault('olp', {})[S._key2481(p)] = {'t': int(c.time()), 'r': []}; return True
    monkeypatch.setattr(S, 'by_ol2482', ask); return c


def test_f2993_two_minutes_then_the_next_run_goes_on(slow, caplog):
    caplog.set_level(20); cache = {}; ps = people(25); assert not S.load(ps, cache); assert len(slow.seen) == 10 and [p.get('later') for p in ps] == [None] * 10 + [2] * 15 and '10 people asked in 130 s, 15 wait' in caplog.text
    assert not S.load(people(2), {}) and len(slow.seen) == 10   # the libraries with a step of their own share the two minutes
    S.OL_SPENT[0] = 0.0; S.load(people(25), cache); assert len(slow.seen) == 20; S.OL_SPENT[0] = 0.0; assert S.load(people(25), cache) and len(set(slow.seen)) == 25 == len(slow.seen)   # nobody twice, nobody lost


def test_f2993_no_answer_waits_a_day(slow, monkeypatch):
    monkeypatch.setattr(S, 'by_ol2482', lambda p, c: False); ps = people(3); assert not S.load(ps, {}) and [p['later'] for p in ps] == [1] * 3
    a = {'id': 'a', 'name': 'Jane Doe', 'numBooks': 1}; s = {'t': 1000, 'v': M.RULES, 'name': 'Jane Doe', 'n': 1, 'books': 1}
    assert M.due(a, {**s, 'again': 2}, 1600) and not M.due(a, {**s, 'again': 1}, 1600) and M.due(a, {**s, 'again': 1}, 1000 + 90000)


def test_f2993_the_clock_begins_anew_in_every_run(net, monkeypatch):
    monkeypatch.setattr(S, 'OL_SPENT', [500.0]); ol(net); net.run(); assert 'openlibrary.org' in net.hosts() and S.OL_SPENT[0] < 100


def test_f2993_one_missing_answer_holds_nobody_up(slow, monkeypatch):
    ask, bad = S.by_ol2482, {'Jane Doea'}; monkeypatch.setattr(S, 'by_ol2482', lambda p, c: p['names'][0] not in bad and ask(p, c))
    ps = people(4); assert not S.load(ps, {}) and [p.get('later') for p in ps] == [1, None, None, None] and len(slow.seen) == 3
    bad.add('Jane Doec'); S.OL_SPENT[0] = 0.0; ps = people(4); assert not S.load(ps, {}) and [p.get('later') for p in ps] == [1, None, 1, 1]
