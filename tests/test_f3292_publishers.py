"""F3292 - F3296: publishers of the e-books. The page decides; the row of volumes only where the page names nobody; Hardcover's edition lists once."""
import json, os, sys
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_ratings as A, ebook_meta as E, main_fields as MF


def eb(i, pub, isbn='', series='Lantern League', author='Ada Quill', title=''): return {'id': i, 'path': f'/x/{i}', 'media': {'tags': [], 'metadata': {'title': title or i, 'authorName': author, 'publisher': pub, 'seriesName': f'{series} #1' if series else '', 'isbn': isbn, 'language': 'English'}}}


@pytest.fixture
def go(monkeypatch, tmp_path):
    def run(rule, bs, pages, eds=(), jr=None, hc=None, owners=None):
        """bs: books, pages: id -> entry of ebook_content.json, eds: [(Hardcover book, edition)], jr: id -> the journal's last publisher -> [(id, new publisher, source)]"""
        monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); json.dump({'books': {f'e_{i}': {'v': 'right', 'nv': 1, **p} for i, p in pages.items()}}, open(tmp_path / 'ebook_content.json', 'w')); num = {}
        for h, x in eds:
            if x.get('isbn_13'): num.setdefault(x['isbn_13'], []).append((h, x))
        monkeypatch.setattr(E.RI, 'numbers', lambda *a: num); monkeypatch.setattr(E.RI, 'owners', lambda *a: owners or {}); monkeypatch.setattr(E.RI, 'blocks3270', lambda *a: {}); monkeypatch.setattr(E, 'kept_editions1011', lambda: list(eds)); monkeypatch.setattr(A, 'HC_CACHE', {f'e_{i}': {'id': h} for i, h in (hc or {}).items()})
        monkeypatch.setattr(A, 'yours981', lambda *a: False); monkeypatch.setattr(MF, 'held_', lambda *a, **k: False); monkeypatch.setattr(A, 'undone_before', lambda *a: False); monkeypatch.setattr(A, '_UNDONE_VAL', {}); monkeypatch.setattr(E, 'lib_series_names732', lambda l: set())
        monkeypatch.setattr(A, 'journal_last', lambda k, f: (jr or {}).get(k[2:]) if f == 'publisher' else None); monkeypatch.setattr(E, 'full', lambda i: next(b for b in bs if b['id'] == i)); monkeypatch.setattr(A, 'DRY_RUN', False); w = []
        monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, m, s: w.append((i, up['publisher'], s)) or True); getattr(MF, rule)(A, E, [('e', b) for b in bs], False, {}); return w
    return run


row = lambda p, n, **q: [eb(f'v{x}', p, **q) for x in range(n)]
ed = lambda p, n='', f=4: {'publisher': {'name': p}, 'isbn_13': n, 'reading_format_id': f, 'language': {'language': 'English'}}


# ---- F3292
def test_four_volumes_of_one_house(go):
    f = lambda was, n, page=None, **q: go('row_house3292', [eb('x', was, q.pop('isbn', '')), *row(q.pop('house', 'Del Rey'), n)], {'x': page or {}}, **q); got = [('x', 'Del Rey', 'row_house3292')]
    assert f('', 4) == got and f('Random House Publishing Group', 4) == got
    assert not f('', 3) and not f('Macmillan Publishing Group', 4) and not f('Bantam Books', 4)                          # three are too few; another group; a house stands there
    assert not f('', 4, {'np': [['u', 'Tor Books']]}) and not f('', 4, {'np': [['a', 'Quill Lane Editions']]})            # the page names somebody
    assert not f('', 4, isbn='9798123456781') and not f('', 4, {'np': [['p', 'Ada Quill']]}) and not f('', 4, house='Ada Quill Books')   # published by herself
    assert not f('', 4, isbn='9780306406157', eds=[(7, ed('Tor Books', '9780306406157'))])                               # the number is another house's
    assert not f('', 4, {'v': 'unclear'}) and f('', 4, {'np': [['p', 'arrangement with Quill']]}) == got


def test_the_american_tor_and_voyager(go):
    f = lambda was: go('row_house3292', [eb('x', was), *row('Tor', 4)], {'x': {'np': [['p', 'Tom Doherty Associates']]}}); assert f('Tom Doherty Associates') == f('Tor Publishing Group') == [('x', 'Tor Books', 'row_house3292')] and not f('Tor Books')
    import abs_series as S; assert S.house980('Voyager') == 'Harper Voyager' and S.house980('Tor') == 'Tor'


def test_a_row_with_two_houses_or_a_self_published_volume_proves_nothing(go):
    f = lambda *more: go('row_house3292', [eb('x', ''), *row('Del Rey', 4), *more], {'x': {}})
    assert f() and not f(eb('o', 'Tor Books')) and not f(eb('o', 'CreateSpace Independent Publishing')) and not f(eb('o', 'HarperCollins')) and f(eb('o', 'Random House Publishing Group'))


def test_hardcovers_ebook_edition_and_the_row(go):
    f = lambda n, *e: go('row_house3292', [eb('x', ''), *row('Del Rey', n)], {'x': {}}, eds=[(7, x) for x in e], hc={'x': 7})
    assert f(1, ed('Del Rey')) == [('x', 'Del Rey', 'row_house3292')] and not f(0, ed('Del Rey')) and not f(1, ed('Del Rey', f=1)) and not f(1, ed('Del Rey'), ed('Tor Books')) and not f(1, ed('Orbit')) and not f(4, ed('Del Rey'), ed('Independently Published', f=1))
    assert not go('row_house3292', [eb('x', ''), *row('Del Rey', 1), eb('o', 'CreateSpace Independent Publishing')], {'x': {}}, eds=[(7, ed('Del Rey'))], hc={'x': 7})   # a self-published volume in the row stops this proof, too


def test_the_page_decides_last(go):
    """A value of this rule gives way to what the page says later; the rules together come to rest."""
    f = lambda page: go('row_house3292', [eb('x', 'Del Rey'), *row('Del Rey', 4), eb('t', 'Orbit', series='')], {'x': page}, jr={'x': {'source': 'row_house3292', 'old': '', 'new': 'Del Rey'}})
    assert f({'np': [['p', 'Orbit']]}) == [('x', 'Orbit', 'row_house3292')] and not f({}) and not f({'np': [['p', 'Del Rey']]})
    bs = [eb('x', 'Random House Publishing Group'), *row('Bantam Books', 5), *[eb(f'd{n}', 'Del Rey', series='') for n in range(3)]]; page = {'x': {'np': [['u', 'Del Rey']]}}; done = []
    for _ in range(3): done += [go(r, bs, page) for r in ('page_proof3294', 'imprint3070', 'row_house3292')]
    assert [x for d in done for x in d] == [('x', 'Del Rey', 'imprint3070')]


# ---- F3293
def test_a_sister_house_in_the_row_does_not_stop_a_plain_page(go):
    f = lambda kind: go('imprint3070', [eb('x', 'Random House Publishing Group'), *row('Del Rey', 4), eb('o', 'Ballantine Books')], {'x': {'np': [[kind, 'Del Rey']]}})
    assert f('u') == f('p') == [('x', 'Del Rey', 'imprint3070')] and not f('f')
    assert not go('imprint3070', [eb('x', 'Random House Publishing Group'), *row('Del Rey', 4)], {'x': {'np': [['k', 'Bantam Books'], ['l', 'Del Rey']]}})   # two editions of one group on the page
    assert not go('imprint3070', [eb('x', 'Penguin Publishing Group'), *row('Berkley', 4)], {'x': {'np': [['p', 'Berkley']]}})


# ---- F3294
N = '9780306406157'
def test_page_and_number_against_the_publisher(go):
    f = lambda was, np, eds, kind='e', isbn=N, n=0: go('page_proof3294', [eb('x', was, isbn), *row('Hot Lantern Books', n, series='')], {'x': {'np': np, 'ni': [[N, kind]]}}, eds=eds); three = lambda p, q='Tor Books': [(h, ed(q, N if h == 7 else '')) for h in (7,)] + [(h, ed(p, f'978030640{h}')) for h in (100, 101, 102)]
    k = three('Broadway Books', 'Random House'); assert f('Quercus', [['u', 'Broadway Books']], k) == [('x', 'Broadway Books', 'page_proof3294')]
    assert not f('Quercus', [['u', 'Broadway Books'], ['f', 'Quercus']], k, '') and not f('Quercus', [['o', 'Broadway Books']], k) and not f('Crown', [['u', 'Broadway Books']], k)       # the page names the present one; the original; one group
    t = three('Hot Lantern Books'); assert f('Orbit', [['l', 'Hot Lantern Books']], t, n=3) == [('x', 'Hot Lantern Books', 'page_proof3294')]        # a house of no known group, the number is not Orbit's
    assert not f('Tor Books', [['l', 'Hot Lantern Books']], t, n=3) and not f('Orbit', [['a', 'Hot Lantern Books']], t, n=3) and not f('Orbit', [['p', 'Ada Quill']], t)                  # the number is the publisher's; only a line; the author


def test_two_houses_on_the_page_the_number_decides(go):
    f = lambda np, q='HarperCollins Publishers', kind='e': go('page_proof3294', [eb('x', 'Houghton Mifflin', N), *row('HarperCollins', 3, series='')], {'x': {'np': np, 'ni': [[N, kind]]}}, eds=[(7, ed(q, N))])
    both = [['p', 'HarperCollins'], ['f', 'Houghton Mifflin']]; assert f(both) == [('x', 'HarperCollins', 'page_proof3294')] and not f(both, 'Mariner Books') and not f(both, kind='') and not f([['p', 'HarperCollins'], ['p', 'Houghton Mifflin']]) and not f([['f', 'HarperCollins']], 'Mariner Books')


def test_adastra_is_not_astra(): assert MF.family1164('Head of Zeus -- an AdAstra Book') == 'Bloomsbury' and MF.family1164('Astra Publishing House') == 'Penguin Random House'


# ---- F3295
def test_edition_lists_once_and_not_above_the_days_count(go, monkeypatch):
    bs = [eb(f'b{n}', '') for n in range(12)] + [eb('g', 'Random House Publishing Group'), eb('h', 'Tor Books'), eb('s', '', '9798123456781'), eb('p', '')]; go('row_house3292', bs, {'p': {'np': [['u', 'Tor Books']]}}, hc={b['id']: 50 + n for n, b in enumerate(bs)})
    calls = []; used = [0]; monkeypatch.setattr(E, '_EDS766', {}); monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True); monkeypatch.setitem(A.HC_STATE, 'disabled', None); monkeypatch.setattr(A, 'hc_backlog_used', lambda: False); monkeypatch.setattr(A, 'hc_usage_today', lambda: used[0])
    def ask(ks, books=False): calls.append(ks); used[0] += 1; E._EDS766.update({A.HC_CACHE[k]['id']: {} for k in ks})
    monkeypatch.setattr(E, 'prefetch819', ask); lists = lambda dry=False: MF.ebook_lists3295(A, E, [('e', b) for b in bs], dry)
    used[0] = MF.LISTS3295; assert lists() == 0; used[0] = MF.LISTS3295 - 1; assert lists() == 10; used[0] = 0
    assert lists(True) == 0 and lists() == 3 and [len(c) for c in calls] == [10, 3] and 'e_g' in calls[1] and not {'e_h', 'e_s', 'e_p'} & {k for c in calls for k in c} and lists() == 0
    monkeypatch.setattr(E, 'prefetch819', lambda *a, **k: None); os.remove(os.path.join(A.SCRIPT_DIR, 'publisher_lists3295.json')); E._EDS766.clear(); assert lists() == 0 and not os.path.exists(os.path.join(A.SCRIPT_DIR, 'publisher_lists3295.json'))
