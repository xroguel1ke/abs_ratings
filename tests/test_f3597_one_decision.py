"""F3597 (pkg358b): one decision before every write of title, subtitle, authors and series; your own values are never judged, a rename is decided once for all its books."""
import copy, json, logging, types
import pytest
import abs_ratings as A, decide358 as D, one_write as O, ebook_meta as E, abs_series as S

LIB = '11111111-aaaa'; K = LIB + '_b1'

@pytest.fixture(autouse=True)
def rules_as_shipped():
    """The tests here clear RULES: the other files get them back."""
    was = list(D.RULES); yield; D.RULES[:] = was


NAMES = lambda *n: [{'name': x} for x in n]
ROW = lambda *n: [{'name': x, 'sequence': q} for x, q in n]


class Abs:
    """As the empty Audiobookshelf 3.0.1 answered on 2027-01-01: linked names keep place and spelling, 'updated' is missing when nothing changed."""
    def __init__(self): self.sent = []; self.whole = True; self.m = {'title': 'Old', 'subtitle': None, 'authors': NAMES('Ann', 'Bob'), 'series': ROW(('Olympus of', '1'), ('Beta', '2')), 'publisher': None}
    def request(self, s, method, url, *a, **k):
        d = {}
        if method.upper() == 'PATCH' and url.endswith('/media'):
            self.sent.append(k['json']); was = copy.deepcopy(self.m)
            for f, v in k['json']['metadata'].items():
                if f in ('authors', 'series'):
                    cur = [x['name'] for x in self.m[f]]; new = {x['name'].lower(): x for x in v}; low = [c.lower() for c in cur]
                    self.m[f] = [dict(new[c.lower()], name=c) for c in cur if c.lower() in new] + [x for x in v if x['name'].lower() not in low]
                else: self.m[f] = v or None
            d = {**({'updated': True} if self.m != was else {}), **({'libraryItem': {'media': {'metadata': copy.deepcopy(self.m)}}} if self.whole else {})}
        elif method.upper() == 'PATCH': self.sent.append(k['json']); d = {'name': k['json']['name']}
        elif url.endswith('/authors'): d = {'authors': [{'id': 'a1', 'name': 'ANN'}]}
        b = json.dumps(d).encode(); return types.SimpleNamespace(status_code=200, ok=True, content=b, text=b.decode(), json=lambda **q: json.loads(b), headers={})


@pytest.fixture
def w(monkeypatch, tmp_path, caplog):
    w = Abs(); O.reset(); D.N.clear(); caplog.set_level(logging.INFO); monkeypatch.setattr(A.requests.Session, 'request', lambda s, m, u, *a, **k: w.request(s, m, u, *a, **k)); monkeypatch.setattr(E, 'A', A, raising=False)
    for n, v in dict(SCRIPT_DIR=str(tmp_path), CHANGES_FILE=str(tmp_path / 'changes.jsonl'), PLANNED_FILE=str(tmp_path / 'planned.jsonl'), DRY_RUN=False, ABS_URL='http://abs', LIBRARY_IDS=[LIB], EBOOK_LIBRARY_IDS=[], LAST_WRITTEN={},
                     brake922=lambda *a, **k: False).items(): monkeypatch.setattr(A, n, v)
    w.lines = lambda: [(e['field'], e['new']) for e in map(json.loads, open(tmp_path / 'changes.jsonl', encoding='utf-8'))] if (tmp_path / 'changes.jsonl').exists() else []
    w.put = lambda old=None, source='review', **up: A.abs_update('b1', K, 'T', up, old or copy.deepcopy(w.m), source); w.said = lambda: caplog.text
    yield w
    O.reset(); D.N.clear(); D.RULES.clear()


def test_every_write_is_journaled_as_before(w):
    """Also one that Audiobookshelf answers without 'updated' (sent twice after a broken connection, only capitals): `user_series901` and an undo work from these lines."""
    assert w.put(title='New', series=ROW(('Olympus Of', '1'), ('Beta', '2'))) and [f for f, _ in w.lines()] == ['title', 'series'] and 'series' in A.LAST_WRITTEN[K]; assert w.put(old={**w.m, 'title': 'Old'}, title='New') and len(w.lines()) == 3


def test_the_first_author_linked_alone_is_a_write(w):
    assert w.put(authors=NAMES('Bob', 'Ann')) and [x['name'] for x in w.m['authors']] == ['Bob', 'Ann'] and len(w.lines()) == 1


def rule(w, monkeypatch, how, fn): monkeypatch.setenv('DECIDE_PROBE', how); D.RULES.append(('probe', fn))


def test_a_rule_reports_refuses_or_replaces_and_yours_is_never_asked(w, monkeypatch):
    no = lambda A_, p: ('no proof', {f: v for f, v in p['updates'].items() if f != 'title'}) if 'title' in p['updates'] else None
    rule(w, monkeypatch, 'report', no); assert w.put(source='step', title='New') and w.m['title'] == 'New' and 'Would not be taken' in w.said()
    monkeypatch.setenv('DECIDE_PROBE', 'on'); d = {}; n = len(w.lines()); assert A.abs_update('b1', K, 'T', {'title': 'X1'}, dict(w.m), 'step', written=d) is False and d == {'_undone': True} and w.put(source='step', title='X1') is False and w.m['title'] == 'New' and len(w.lines()) == n
    for s_ in ('reapply:applied:b', 'user_alias870', 'user_decision', 'ebook_moved803', 'abs_undo'): assert w.put(source=s_, title='Mine ' + s_) and w.m['title'] == 'Mine ' + s_
    assert w.put(source='review', title='Mine') and w.m['title'] == 'Mine'
    D.RULES[:] = [('probe', lambda A_, p: ('better', {**p['updates'], 'title': 'Better'}))]; assert w.put(source='step', title='X2') and w.m['title'] == 'Better' and w.lines()[-1] == ('title', 'Better')
    D.RULES[:] = [('probe', lambda A_, p: 1 / 0)]; assert w.put(source='step', title='X3') and w.m['title'] == 'X3' and D.N['faults'] == 1


def test_order_and_the_rename_of_an_author_are_asked_too(w, monkeypatch):
    seen = []; rule(w, monkeypatch, 'on', lambda A_, p: seen.append((p['way'], p['books'])) or ('no', {})); n = len(w.sent)
    assert A.abs_author_order('b1', K, 'T', ['Ann', 'Bob'], ['Bob', 'Ann'], 'step') is False
    ctx = {'dry_run': False, 'session': A.abs_session, 'abs_url': 'http://abs', 'library_ids': [LIB]}; rec = [{'lib': LIB, 'id': 'b1', 'authors': ['ANN'], 'tags': set()}]; fix = {'ANN': 'Ann', 'X': 'Y'}
    assert S.merge_case_variant_authors(ctx, fix, rec) == set() and fix == {'X': 'Y'} and len(w.sent) == n and seen == [('order', []), ('author', [K])]   # no fix book by book either: it would flip back
    D.RULES.clear(); monkeypatch.setitem(A.MANUAL_FIELDS, K, {'authors': {'value': 'Bob, ANN'}}); assert S.merge_case_variant_authors(ctx, {'ANN': 'Ann'}, rec) == set() and len(w.sent) == n
    monkeypatch.setitem(A.MANUAL_FIELDS, K, {'authors': {'value': 'Ann'}}); assert S.merge_case_variant_authors(ctx, {'ANN': 'Ann'}, rec) == {'ANN'} and A.abs_author_order('b1', K, 'T', ['Ann', 'Bob'], ['Bob', 'Ann'], 'step')


@pytest.fixture
def shelf(monkeypatch, tmp_path):
    """One library: 'WarCraft' with two books, 'Warcraft' (the right one) with four."""
    d = types.SimpleNamespace(objs={'s1': 'WarCraft', 's9': 'Warcraft'}, books={str(i): [('WarCraft' if i < 3 else 'Warcraft', str(i))] for i in range(1, 7)}, calls=[], hold=set(), asked=[])
    def patch(url, json=None, **k):
        i = url.rsplit('/', 1)[1]; was, d.objs[i] = d.objs[i], json['name']; d.calls.append(json['name'])
        for b, r in d.books.items(): d.books[b] = [(json['name'] if n == was else n, q) for n, q in r]
        return types.SimpleNamespace(status_code=200, json=lambda: dict(json))
    def write(i, k, t, u, old, src, written=None, **x):
        if i in d.hold: return True   # settled by a guard: no error, and nothing written
        d.books[i] = [(s['name'], s['sequence']) for s in u['series']]; written.update(u); return True
    it = lambda i: ('L', {'id': i, 'media': {'tags': [], 'metadata': {'title': f'T{i}', 'authorName': 'Ann', 'language': 'English', 'seriesName': ', '.join(f'{n} #{q}' for n, q in d.books[i])}}})
    for n, v in dict(SCRIPT_DIR=str(tmp_path), DRY_RUN=False, SERIES_ALIASES={}, RESULTS={}, LIB_SERIES_CASE={}, ABS_URL='http://abs', abs_update=write, journal_change=lambda *a, **k: d.calls.append(('J', a[4], a[5])), MANUAL_FIELDS={},
                     abs_session=types.SimpleNamespace(patch=patch, get=lambda u, **k: types.SimpleNamespace(json=lambda: {'filterdata': {'series': [{'id': i, 'name': n} for i, n in d.objs.items()]}}))).items(): monkeypatch.setattr(A, n, v)
    monkeypatch.setattr(E, 'A', A, raising=False); monkeypatch.setattr(E, 'full', lambda i: {'media': {'metadata': {'title': f'T{i}', 'series': [{'name': n, 'sequence': q} for n, q in d.books[i]]}}})
    d.run = lambda **k: E.series_spelling788([it(i) for i in d.books], {}, **k); d.names = lambda: {n for r in d.books.values() for n, _ in r}
    yield d
    D.RULES.clear(); D.N.clear()


TMP = 'WarCraft' + E.TEMP788
def test_a_merge_is_decided_once_and_before_the_first_rename(shelf, monkeypatch):
    monkeypatch.setenv('DECIDE_PROBE', 'on'); D.RULES.append(('probe', lambda A_, p: shelf.asked.append((p['way'], p['books'], [x['name'] for x in p['old']['series']])) or ('no', {})))
    assert shelf.run() == 0 and not shelf.calls and shelf.asked == [('series', ['L_1', 'L_2'], ['WarCraft'])]
    D.RULES.clear(); assert shelf.run() == 1 and shelf.calls == [TMP] and shelf.names() == {'Warcraft'}


def test_a_book_that_does_not_go_over_leaves_no_name_for_the_moment(shelf, monkeypatch):
    shelf.hold = {'1'}; assert shelf.run() == 0 and shelf.calls == [TMP, 'WarCraft'] and shelf.books['1'] == [('WarCraft', '1')] and shelf.books['2'] == [('Warcraft', '2')]
    shelf.hold = set(); monkeypatch.setattr(A, 'abs_update', lambda *a, **k: 1 / 0)
    with pytest.raises(ZeroDivisionError): shelf.run()
    assert shelf.objs['s1'] == 'WarCraft'


@pytest.mark.parametrize('right', [True, False])
def test_a_name_left_by_a_stopped_run(shelf, right):
    shelf.objs['s1'] = TMP; shelf.books.update({i: [(TMP, i)] for i in '12'})
    if not right: del shelf.objs['s9']; shelf.books = {i: shelf.books[i] for i in '12'}   # the only one: nothing to compare it with
    shelf.run(dry=True); assert not shelf.calls
    shelf.run(); assert shelf.names() == ({'Warcraft'} if right else {'WarCraft'}) and not any(isinstance(c, tuple) and E.TEMP788 in str(c) for c in shelf.calls)


def test_a_name_from_your_hand_is_not_renamed(shelf, monkeypatch):
    monkeypatch.setattr(A, 'MANUAL_FIELDS', {'L_2': {'series': {'value': 'WarCraft #2, Other #1'}}}); assert shelf.run() == 0 and not shelf.calls
    monkeypatch.setattr(A, 'MANUAL_FIELDS', {'L_2': {'series': {'value': 'Warcraft #2'}}}); assert shelf.run() == 1


def test_the_books_of_a_decided_rename_are_not_judged_again(w, monkeypatch):
    rule(w, monkeypatch, 'on', lambda A_, p: ('no', {})); assert w.put(source='series_spelling788', series=ROW(('Gamma', '1'))) and w.m['series'] == ROW(('Gamma', '1'))


def test_the_sum_is_told_once_and_every_module_is_shipped(w):
    w.put(title='New'); D.close(); D.close(); assert w.said().count('One decision: 1 proposals') == 1; s = open(A.__file__, encoding='utf-8').read(); assert s.count('DC.close()') == 2 and ' decide358.py ' in open(A.__file__.replace('abs_ratings.py', 'Dockerfile')).read()


@pytest.mark.parametrize('src, mine', [('series_page', True), ('applied:series-20270101-000000-000001', True), ('applied:book-20270101-000000-000001', True), ('book_page', True), ('applied:review-20270101-000000-000001', True), ('manual', True),
                                       ('applied:20270101-000000', False), ('series_merge', False), ('applied:series_merge', False), ('book_year', False), ('series_proofs1610', False)])
def test_what_counts_as_your_own_series(monkeypatch, src, mine):
    """Review of 359b2: a click on the series page ('applied:series-<number>') was nobody's wish in user_series901, left_alone915 and RE_YOURS981; the bare number of a run is a test run of the tool."""
    import ebook_meta as E
    monkeypatch.setattr(E, 'A', A, raising=False); monkeypatch.setattr(A, 'journal_last', lambda k, f: {'source': src, 'old': ROW(('Olympus of', '1')), 'new': ROW(('Olympus Of', '1'))})
    assert A.user_series901(K) == ({'Olympus Of'} if mine else set()) and E.left_alone915(K) is mine and bool(A.RE_YOURS981.match(src)) is mine


def test_a_merge_goes_on_with_what_is_there(monkeypatch):
    """apply_merges: the step that empties another spelling first was refused; the record keeps the series the book has."""
    import abs_series as S
    r = [{'lib': 'L', 'id': str(i), 'title': f't{i}', 'authors': ['Ann'], 'tags': set(), 'media_tags': [], 'series': [{'name': 'Instrument Of Omens', 'sequence': str(i)}], 'path': '', 'genres': [], 'language': 'English'} for i in (1, 2)]
    m, _ = S.find_merges(r, {}, {'Instrument of Omens'}); assert len(m) == 1
    S.apply_merges({'abs_update': lambda *a, **k: False, 'written': True, 'dry_run': False}, m); assert [x['series'][0]['name'] for x in r] == ['Instrument Of Omens'] * 2
