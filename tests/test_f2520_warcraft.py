"""F2520 - F2522: 'Day of the Dragon' stood in 'World of Warcraft' without a number AND in 'WarCraft' #1; 'WarCraft' beside 'World of Warcraft'."""
import os, sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import abs_ratings as A, abs_series as Q, ebook_meta as E, franchise_place as F  # noqa: E402
from test_f2380_franchise_place import R_, STOCK, W, place  # noqa: E402

D = lambda ser, hc=('warcraft', 1.0), **x: {**R_('dragon', hc=hc, **x), 'ser': ser}


@pytest.mark.parametrize('ser', [[(W, ''), ('WarCraft', '1')], [('WarCraft', '1'), (W, '')]])
def test_day_of_the_dragon(ser):
    assert place([*STOCK, D(ser)])['dragon'] == [('WarCraft', '1')] and 'dragon' not in place([*STOCK, D([('WarCraft', '1')])])
    sub = [(W, ''), (f'{W}: Traveler', '1')]; assert place([*STOCK, D(sub, (f'{W}: Traveler', 1.0))])['dragon'] == [(f'{W}: Traveler', '1')]


@pytest.mark.parametrize('row', [
    D([(W, ''), ('WarCraft', '1')], None), D([(W, ''), ('WarCraft', '1')], ('warcraft', 2.0)), D([(W, ''), ('WarCraft', '1')], (W, 1.0)),  # Hardcover does not have it there
    D([(W, ''), ('WarCraft', '1')], free=False), D([(W, ''), ('WarCraft', '')]), D([(W, '7'), ('WarCraft', '1')]), D([(W, ''), ('Dawn of the Aspects', '1')], ('dawn of the aspects', 1.0)),
    D([(W, ''), ('WarCraft', '1'), ('Azeroth', '')]), {**D([(W, ''), ('WarCraft', '1')]), 'au': [(W, '1')]}, D([('Star Wars', ''), ('Star Wars: Thrawn', '1')], ('star wars: thrawn', 1.0))])
def test_what_stays(row): assert 'dragon' not in place([*STOCK, row])


def test_a_parent_nobody_counts_stays(): assert place([R_('a', n='The Witcher World'), R_('b', '2', n='The Witcher World'), D([('The Witcher World', ''), ('The Witcher', '1')], ('the witcher', 1.0))]) == {}


GR = lambda *r: {n.lower(): [(n, set(a.split()))] * c for n, a, c in r}
def test_the_capitals_of_the_franchise():
    big = [(W, 'golden knaak', 30), ('Warcraft: The Official Movie', 'golden', 2)]
    assert F.spelled2521(GR(('WarCraft', 'golden grubb knaak', 6), *big)) == {'warcraft': 'Warcraft'} and F.spelled2521(GR(('Warcraft', 'golden', 6), *big)) == {}
    for r in ([('WarCraft', 'golden', 6), big[0]], [('WarCraft', 'other', 6), *big], [('WarCraft', 'golden', 40), *big], [('WarCraft', 'golden', 6), *big, ('WarCraft Archive', 'golden', 1)], [('LitRPG', 'x', 1), ('Litrpg Tales', 'x', 5)], [('Warcraft', 'golden', 1), ('World of WarCraft', 'golden', 9), ('WarCraft Archive', 'golden', 9)]):
        assert F.spelled2521(GR(*r)) == {}, r


def _it(i, ser, a='Christie Golden', **x): return {'id': i, 'media': {'metadata': {'title': f'T{i}', 'authorName': a, 'seriesName': ser, 'language': 'English'}, 'tags': [], **x}}


@pytest.fixture
def shelf(monkeypatch, tmp_path):
    objs, calls = {'s1': ('AU', 'WarCraft'), 's2': ('EB', 'WarCraft'), 's3': ('AU', W), 's4': ('AU', f'{W}: Traveler')}, []
    class S:
        def get(self, url, **k): lid = url.rsplit('/', 1)[1]; return type('R', (), {'json': lambda s_: {'filterdata': {'series': [{'id': i, 'name': n} for i, (l, n) in objs.items() if l == lid]}}})()
        def patch(self, url, json=None, **k): i = url.rsplit('/', 1)[1]; calls.append((i, json['name'])); objs[i] = (objs[i][0], json['name']); return type('R', (), {'status_code': 200, 'json': lambda s_: dict(json)})()
    for n, v in dict(abs_session=S(), DRY_RUN=False, SCRIPT_DIR=str(tmp_path), SERIES_ALIASES_FILE=str(tmp_path / 'series_aliases.json'), SERIES_INDEX_FILE=str(tmp_path / 'series_index.json'), LAST_WRITTEN_FILE=str(tmp_path / 'last_written.json'), SERIES_ALIASES={}, RESULTS={}, LIB_SERIES_CASE={'AU': {'warcraft': {'WarCraft'}}, 'EB': {'warcraft': {'WarCraft'}}}, journal_change=lambda *a, **k: None, save_series_aliases=lambda *a, **k: None).items(): monkeypatch.setattr(A, n, v, raising=False)
    monkeypatch.setattr(E, 'A', A, raising=False); monkeypatch.setattr(A, 'abs_update', lambda *a, **k: pytest.fail('no book is written: the object gets the name')); return objs, calls


def test_the_series_object_is_renamed_once(shelf):
    objs, calls = shelf; st = lambda n: [('AU', _it('1', f'{n} #1')), ('EB', _it('2', f'{n} #2')), *(('AU', _it(f'w{i}', f'{W} #{i}')) for i in range(3, 9)), ('AU', _it('t', f'{W}: Traveler #1'))]
    assert E.series_spelling788(st('WarCraft'), {}, dry=True) == 2 and not calls
    assert E.series_spelling788(st('WarCraft'), {}) == 2 and calls == [('s1', 'Warcraft'), ('s2', 'Warcraft')] and E.series_spelling788(st('Warcraft'), {}) == 0 and len(calls) == 2
    assert A.held_series901('AU', [{'name': 'WarCraft', 'sequence': '4'}], 'English') == [{'name': 'Warcraft', 'sequence': '4'}]  # Audible's spelling of the next volume


ST = lambda n, m=None: [('AU', _it('1', f'{n} #1')), ('EB', _it('2', f'{m or n} #2')), *(('AU', _it(f'w{i}', f'{W} #{i}')) for i in range(3, 9)), ('AU', _it('t', f'{W}: Traveler #1'))]
def test_a_rename_that_fails_half_way(shelf, monkeypatch):
    objs, calls = shelf; real = A.abs_session.patch; A.abs_session.patch = lambda url, **k: type('R', (), {'status_code': 500, 'json': lambda s_: {}})() if url.endswith('s2') else real(url, **k)
    assert E.series_spelling788(ST('WarCraft'), {}) == 1 and objs['s1'][1] == 'Warcraft' and objs['s2'][1] == 'WarCraft' and A.LIB_SERIES_CASE['EB']['warcraft'] == {'WarCraft'} and 'EB' not in A.SERIES_ALIASES
    A.abs_session.patch = real; assert E.series_spelling788(ST('Warcraft', 'WarCraft'), {}) == 1 and objs['s2'][1] == 'Warcraft' and len(calls) == 2  # the next run does the rest


def test_the_name_is_there_already(shelf, monkeypatch):
    """Two objects of one library: the books go over to the one with the right name."""
    objs, calls = shelf; objs['s9'] = ('AU', 'Warcraft'); up = []; b = {'media': {'metadata': {'title': 'T1', 'series': [{'name': 'WarCraft~', 'sequence': '1'}]}}}
    monkeypatch.setattr(E, 'full', lambda i: {'media': {'metadata': {'title': 'T1', 'series': [{'name': objs['s1'][1], 'sequence': '1'}]}}}); monkeypatch.setattr(A, 'abs_update', lambda i, k, t, u, *a, written=None: up.append((i, u)) or written.update(u) or True)
    assert E.series_spelling788(ST('WarCraft'), {}) == 2 and up == [('1', {'series': [{'name': 'Warcraft', 'sequence': '1'}]})] and calls == [('s1', 'WarCraft' + E.TEMP788), ('s2', 'Warcraft')]
    objs.pop('s1'); calls.clear(); two = ST('Warcraft'); two.insert(0, ('AU', _it('0', 'WarCraft #4'))); assert E.series_spelling788(two, {}, dry=True) == 0   # one book each: the franchise decides, no tie


def test_a_name_you_set_or_took_back_stays(shelf, monkeypatch):
    monkeypatch.setitem(A.MANUAL_FIELDS, 'EB_2', {'series': {'value': 'WarCraft #2'}}); assert E.series_spelling788(ST('WarCraft'), {}) == 0 and not shelf[1]
    A.MANUAL_FIELDS.pop('EB_2'); import abs_series as Q_; dec = {Q_.merge_id('series', 'AU', 'WarCraft', 'Warcraft'): {'action': 'undone'}}; monkeypatch.setattr(A, 'rw_json', lambda p, *a, **k: dec if str(p).endswith('merge_decisions.json') else {})
    assert E.series_spelling788(ST('WarCraft'), {}) == 0 and not shelf[1]


def test_your_lock_keeps_the_spelling(shelf):
    a, b = _it('1', 'WarCraft #1'), [('AU', _it(f'w{i}', f'{W} #{i}')) for i in range(3, 9)]; a['media']['tags'] = ['lock_series']; assert E.series_spelling788([('AU', a), *b, ('AU', _it('t', f'{W}: Traveler #1'))], {}) == 0 and not shelf[1]


def test_a_new_import(monkeypatch):
    lib = 'l2522'; monkeypatch.setitem(A.HC_CACHE, f'{lib}_d', {'id': 1, 'sp': ['warcraft', 1.0]}); monkeypatch.setitem(A.HC_CACHE, f'{lib}_x', {'id': 2, 'sp': ['other', 1.0]})
    for q in range(2, 8): monkeypatch.setitem(A.SEQ_WORKS, (lib, W.lower(), str(q), 'English'), {f't{q}'})
    title = {}
    both = [{'name': W, 'sequence': None}, {'name': 'WarCraft', 'sequence': '1'}]; go = lambda i, cur: [(x['name'], x['sequence']) for x in A.series_cleanup(lib, {'id': i, 'relPath': 'X/Y', 'addedAt': 0, 'media': {'metadata': dict(title)}}, cur, both, ['Richard A. Knaak'], set(), True, 'English')[0]]
    assert go('d', both) == [(W, None), ('WarCraft', '1')]                                      # numbers here that Hardcover does not have there: no count
    for q in range(2, 8): monkeypatch.setitem(A.HC_CACHE, f'{lib}_v{q}', {'id': q, 'sp': [W, float(q)]})
    assert go('d', both) == [('WarCraft', '1')] == go('d', both[1:]) and go('x', both) == [(W, None), ('WarCraft', '1')]
    A.HC_CACHE[f'{lib}_d']['t'] = 'A Quite Different Book'; title['title'] = 'Day of the Dragon'; assert go('d', both) == [(W, None), ('WarCraft', '1')]   # the record of another book
