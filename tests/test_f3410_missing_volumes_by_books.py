"""F3410-F3414 (user 2026-12-30: every missing book is really searched for): the list of a series is found through its books, the author of a missing volume decides, one volume of a 'Collection' is no box set, a released volume beats an announced one, and the list numbers like the library. The books are made up."""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pytest
import abs_ratings as A, missing_series as MS

V = lambda n, t, a, author='Ada Vale', **k: {'asin': a, 'num': str(n), 'title': t, 'release': '2015-01-01', 'language': 'English', 'sort': str(n), 'author': author, **k}
B = lambda n, t, a=None, author='Ada Vale', name='Wyrm': {'name': name, 'lang': 'English', 'num': str(n), 'title': t, 'asin': a, 'author': A._first_author(author), 'author_name': author.split(',')[0], 'authors': author}


class Answer:
    status_code = 200
    def __init__(self, d): self.d = d
    def json(self): return self.d


@pytest.fixture
def task(monkeypatch, tmp_path):
    """books, {list name: {list: members}}, {book asin: Audible's series of the book}, titles held elsewhere -> missing [(number, title)], checked, calls"""
    for k, v in dict(SERIES_ALIASES={}, SERIES_MEMBERS_FILE=str(tmp_path / 'm.json'), REPORT_DIR=str(tmp_path), SCRIPT_DIR=str(tmp_path), LISTING_FAILED=set(), EBOOK_LIBRARY_IDS=[], BOOK_LANGUAGES=[], NEW_VOLUMES=[], ASIN_OWNERS={}, prefetch_series_relationships=lambda *a: None, throttle=lambda *a: None).items(): monkeypatch.setattr(A, k, v)
    def run(books, named, of_book=None, held=None, down=False):
        lists = {s: m for x in named.values() for s, m in x.items()}; calls = {'books': 0, 'lists': []}
        monkeypatch.setattr(A, 'SERIES_BOOKS', {('AU', books[0]['name'].lower()): books}); monkeypatch.setattr(A, 'SERIES_ASINS', {n: set(x) for n, x in named.items()})
        monkeypatch.setattr(A, 'TITLE_OWNERS', {('AU', A.normalize_title_text(t)): {('k', A._first_author(a))} for t, a in (held or {}).items()})
        def members(h, s, c): calls['lists'].append((h, s)); return lists[s]
        def get(u, params=None, **k):
            assert params['response_groups'] == 'series,product_desc'; calls['books'] += 1
            if down: raise A.requests.ConnectionError('down')
            return Answer({'products': [{'asin': a, 'title': 'x', 'series': [{'asin': s, 'title': n, 'sequence': q} for s, n, q in (of_book or {}).get(a, [])]} for a in params['asins'].split(',') if a in (of_book or {})]})
        monkeypatch.setattr(A, 'series_members_full', members); monkeypatch.setattr(A.requests, 'get', get); A.missing_in_series_task()
        r = json.loads((tmp_path / 'missing_in_series.json').read_text())
        return [(m['num'], m['title']) for x in r['series'] for m in x['missing']], r['checked'], calls
    return run


OURS = [B(1, 'Egg', 'A1'), B(2, 'Claw', 'A2'), B(4, 'Wing', 'A4')]
FULL = [V(1, 'Egg', 'A1'), V(2, 'Claw', 'A2'), V(3, 'Tail', 'A3'), V(4, 'Wing', 'A4')]
AT = lambda s, n, nums: {f'A{i}': [[s, n, str(q)]] for i, q in nums.items()}


def test_a_series_with_another_name_at_audible(task):
    named = {'Wyrm Novels [publication order]': {'S1': FULL}}
    assert task(OURS, named)[:2] == ([], [])                                                       # Audible names no series of the books
    miss, checked, calls = task(OURS, named, AT('S1', 'Wyrm Novels [publication order]', {1: 1, 2: 2, 4: 4}))
    assert (miss, checked) == ([], []) and calls['books'] == 0                                     # the empty answer is kept for a week


def test_found_through_the_books(task):
    miss, checked, calls = task(OURS, {'Wyrm Novels [publication order]': {'S1': FULL}}, AT('S1', 'Wyrm Novels [publication order]', {1: 1, 2: 2, 4: 4}))
    assert miss == [('3', 'Tail')] and checked == ['Wyrm'] and calls['books'] == 1
    miss, checked, calls = task(OURS, {'Wyrm Novels [publication order]': {'S1': FULL}})
    assert miss == [('3', 'Tail')] and calls['books'] == 0                                         # second run: no question again


def test_no_answer_is_not_kept(task):
    named, at = {'Wyrm Novels': {'S1': FULL}}, AT('S1', 'Wyrm Novels', {1: 1, 2: 2, 4: 4})
    assert task(OURS, {'The Wyrm Books of Ada': {'S1': FULL}}, at, down=True)[0] == []
    assert task(OURS, {'The Wyrm Books of Ada': {'S1': FULL}}, at)[0] == [('3', 'Tail')]


@pytest.mark.parametrize('name, nums, good', [('Wyrm Saga', {1: 1, 2: 2, 4: 4}, True), ('Vale Universe', {1: 1, 2: 2, 4: 4}, False),   # no common word
                                               ('Wyrm World', {1: 7, 2: 8, 4: 10}, False), ('Wyrm World', {1: 1}, True)])                # numbered otherwise
def test_which_list_is_ours(name, nums, good):
    assert MS.lists_of_books3410('Wyrm', OURS, AT('S1', name, nums)) == (['S1'] if good else [])


def test_a_list_of_a_few_of_the_books(): 
    known = {**AT('S1', 'Wyrm Saga', {1: 1}), 'A2': [['S2', 'Wyrm Two', '2']], 'A4': [['S2', 'Wyrm Two', '4']]}
    assert MS.lists_of_books3410('Wyrm', OURS, known) == ['S2']


def test_the_author_of_the_missing_volume_decides(task):
    many = [B(1, 'Egg', 'A1'), B(2, 'Claw', 'A2', 'Bo Card')]; lst = [V(1, 'Egg', 'A1'), V(2, 'Claw', 'A2', 'Bo Card'), V(3, 'Tail', 'A3', 'Cy Low')]
    for who, miss in (('Dee Fox', [('3', 'Tail')]), ('Cy Low', []), ('C Low', [('3', 'Tail')]), ('Cyy Low', [])):
        assert task(many, {'Wyrm': {'S1': lst}}, held={'Tail': who})[0] == miss, who
    assert task(many, {'Wyrm': {'S1': lst[:2] + [V(3, 'Tail', 'A3', '')]}}, held={'Tail': 'Dee Fox'})[0] == []   # author unknown: the old rule
    assert task(OURS, {'Wyrm': {'S1': FULL[:2] + [V(3, 'Tail', 'A3', 'A. V. Pen')] + FULL[3:]}}, held={'Tail': 'Ada Vale'})[0] == []   # a pen name of the series' author


@pytest.mark.parametrize('title, num, out', [('Blue (The Vale Collection Book 5)', '5', 'Blue'), ('Blue (Light Novel) (The Vale Collection Book 5)', '5', 'Blue (Light Novel)'), ('Blue: Wyrm Trilogy, Book 2', '2', 'Blue'),
                                              ('Blue (The Vale Collection Book 5)', '4', None), ('The Vale Collection', '5', None), ('Wyrm Trilogy, Books 1-3', '1', None), ('Blue (The Vale Collection)', '5', None)])
def test_one_volume_of_a_collection(title, num, out):
    assert MS.one_volume3411(title, num) == (out or title)
    assert bool(MS.compare([], [V(num, title, 'X')], language='English')) == bool(out)


def test_released_beats_announced(task):
    two = [B(1, 'Egg', 'A1'), B(2, 'Claw', 'A2')]; soon = V(3, 'Plan', 'P3', release='2200-01-01'); old = [*FULL[:2], soon]; new = [V(1, 'Egg', 'N1'), V(3, 'Tail', 'N3'), V(4, 'Wing', 'N4')]
    assert task(two, {'Wyrm': {'S1': old, 'S2': new}})[0] == [('3', 'Tail'), ('4', 'Wing')]
    assert task(two, {'Wyrm': {'S1': old, 'S2': [V(2, 'Egg', 'N1'), V(3, 'Tail', 'N3')]}})[0] == [('3', 'Plan')]              # the other list counts otherwise
    assert task(two, {'Wyrm': {'S1': old, 'S2': [V(1, 'Egg', 'N1', 'Bo Card'), V(3, 'Tail', 'N3', 'Bo Card')]}})[0] == [('3', 'Plan')]   # and another author's
    assert task(two, {'Wyrm': {'S1': [*FULL[:2], {**soon, 'release': '2099-05-01'}], 'S2': new}})[0] == [('3', 'Plan')]        # announced with a date: that is news of its own


def test_the_reading_order_of_the_library(task):
    one = [B(1, 'Egg', 'A1')]; chrono = [V(1, 'Dawn', 'A3'), V(2, 'Claw', 'A2'), V(3, 'Egg', 'A1')]; out = [V(1, 'Egg', 'A1'), V(2, 'Claw', 'A2'), V(3, 'Dawn', 'A3')]
    for lists in ({'S1': chrono, 'S2': out}, {'S1': out, 'S2': chrono}): assert task(one, {'Wyrm': lists})[0] == [('2', 'Claw'), ('3', 'Dawn')]
    assert task(one, {'Wyrm': {'S1': chrono}})[0] == [('2', 'Claw')]                             # the only list: as before


def test_dead_lists_are_not_asked_in_every_run(task):
    one = [B(1, 'Egg', 'A1')]; lists = {'S1': [V(3, 'Egg', 'A1'), V(2, 'Claw', 'A2')], 'S2': None}
    first, second = task(one, {'Wyrm': lists}), task(one, {'Wyrm': lists})
    assert first[0] == second[0] == [('2', 'Claw')]
    assert any(s == 'S2' for _, s in first[2]['lists']) and not any(s == 'S2' for _, s in second[2]['lists'])


def test_f3415_gaps_in_the_own_numbers():
    import missing_series as MS
    b = lambda *q: [{'num': str(x), 'title': f'Volume {x}'} for x in q]
    assert MS.own_gaps3415(b(1, 2, 3, 5, 6, 7), []) == [4]
    assert MS.own_gaps3415(b(2, 3), []) == [1]
    assert MS.own_gaps3415(b('1-3', 5), []) == [4]
    assert MS.own_gaps3415(b(1, 2, '3.1', '3.2', 4), []) == []   # a volume in two parts
    assert MS.own_gaps3415(b(1, 3), [{'num': '2', 'title': 'Two'}]) == []   # Audible's list names it: compare() has judged it
    assert MS.own_gaps3415(b(3), [{'num': None, 'title': 'One'}, {'num': None, 'title': 'Two'}], {'one', 'two'}.__contains__) == []
    assert MS.own_gaps3415(b(3), [{'num': None, 'title': 'One'}], {'one'}.__contains__) == [1, 2]
    assert MS.own_gaps3415(b('', 'x'), []) == []


def test_f3422_the_row_of_the_e_books():
    same = lambda own, a: any(x in own for x in a.split(', ')); b = [{'num': '1', 'title': 'One', 'authors': 'Anne A'}]; R = MS.ebook_row3422
    assert R([(1, 'One', 'Anne A', 'English'), (2, 'Two', 'Anne A', 'English'), (3, 'Drei', 'Anne A', 'German')], b, 'English', same) == {1: ('One', ''), 2: ('Two', '')}
    assert R([(1, 'One', 'Anne A', ''), (2, 'Two', 'Bob B', '')], b, 'English', same) == {1: ('One', ''), 2: ('Two', 'Bob B')}   # a sequel by somebody else
    assert R([(1, 'One', 'Anne A', ''), (2, 'Two', 'Bob B', '')], b, 'English', same, foreign=True) == {1: ('One', '')}
    assert R([(1, 'One', 'Anne A', ''), (1, 'Uno', 'Bob B', ''), (2, 'Due', 'Bob B', '')], b, 'English', same) == {1: ('One', '')}   # two series of one name
    assert R([(2, 'Two', 'Bob B', '')], b, 'English', same) == {}


def test_a_kept_entry_without_what_has_come_in(task, tmp_path):
    one = [B(1, 'Egg', 'A1')]; full = {'S1': [V(1, 'Egg', 'A1'), V(2, 'Claw', 'A2'), V(3, 'Tail', 'A3')]}
    assert task(one, {'Wyrm': full})[0] == [('2', 'Claw'), ('3', 'Tail')]
    assert task(one, {'Wyrm': {'S1': None}})[0] == [('2', 'Claw'), ('3', 'Tail')]                     # no answer: the last entry stays
    assert task(one, {'Wyrm': {'S1': None}}, held={'Claw': 'Ada Vale'})[0] == [('3', 'Tail')]
