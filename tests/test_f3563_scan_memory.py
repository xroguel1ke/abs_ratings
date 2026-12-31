"""F3563 - F3566 (2026-12-31): what a scan of Audiobookshelf takes back - old series names and emptied fields - and how it comes back."""
import copy, json, os, sys, time
import pytest
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A, ebook_meta as E, scan_memory as S

T = 1798725600; iso = lambda s: time.strftime('%Y-%m-%dT%H:%M:%S+00:00', time.gmtime(T + s))
KEPT = {'title': 'All Systems Red', 'subtitle': '', 'authorName': 'Martha Wells', 'seriesName': 'The Murderbot Diaries #1', 'narratorName': 'Kevin R. Free', 'genres': ['Science Fiction'], 'publisher': 'Recorded Books', 'asin': 'B01', 'publishedYear': '2017'}
RENAME = {'key': '', 'item': 'series:s1', 'field': 'series_name', 'old': 'Murderbot Diaries', 'new': 'The Murderbot Diaries', 'source': 'series_spelling788', 'lib': 'L', 'run': 'r0', 'ts': iso(-90000)}


class R:
    status_code = 200
    def __init__(self, d): self.d = d
    def json(self): return copy.deepcopy(self.d)


@pytest.fixture
def shelf(monkeypatch, tmp_path):
    """run(changed fields) -> what was written back."""
    W = {'journal': [RENAME], 'undone': [], 'scan': 60, 'up': 60, 'size': 5, 'tags': [], 'got': [], 'st': {}, 'last': {}}
    monkeypatch.setattr(E, 'A', A, raising=False); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'CHANGES_FILE', str(tmp_path / 'changes.jsonl')); monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(A, 'SERIES_ALIASES', {}); monkeypatch.setattr(E, 'lib_series_names732', lambda l: {'the murderbot diaries', 'murderbot diaries'}); monkeypatch.setattr(A, 'journal_last', lambda k, f: None); monkeypatch.setattr(A, '_JOURNAL_LAST', W['last'])
    monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, old, src, **x: W['got'].append(up) or W.get('took', True)); monkeypatch.setattr(A, '_undone_ids', lambda: set(W['undone']))
    monkeypatch.setattr(E, 'full', lambda i: {'updatedAt': (T + W['up']) * 1000, 'lastScan': (T + W['scan']) * 1000, 'media': {'metadata': {}}})
    monkeypatch.setattr(A, 'abs_session', type('X', (), {'get': staticmethod(lambda u, **k: R({'results': [{'id': 'i', 'size': W['size'], 'media': {'metadata': W['now'], 'tags': W['tags']}}]}))}))
    def run(**now):
        W['now'] = {**KEPT, **now}; W['got'].clear(); W['st'] = {}
        json.dump({'L_i': {'t': iso(0), 's': 5, 'm': KEPT}}, open(tmp_path / S.KEPT3564, 'w')); (tmp_path / 'changes.jsonl').write_text(''.join(json.dumps(e) + '\n' for e in W['journal']))
        S.restore3564(A, E, ['L'], W['st']); W['snap'] = json.load(open(tmp_path / S.KEPT3564)); return copy.deepcopy(W['got'])
    W['run'] = run; return W


def line(f, old, new, at=-80000, src='x', **k): return {'key': 'L_i', 'item': 'i', 'field': f, 'old': old, 'new': new, 'source': src, 'run': 'r1', 'ts': iso(at), **k}
OLD = {'seriesName': 'Murderbot Diaries #1'}; BACK = [{'series': [{'name': 'The Murderbot Diaries', 'sequence': '1'}]}]


def test_the_name_from_before_our_rename_goes_again(shelf):
    assert shelf['run'](**OLD) == BACK and shelf['st'] == {'scan_restored': 1} and shelf['snap']['L_i']['m']['seriesName'] == 'The Murderbot Diaries #1'
    shelf['size'] = 9; assert shelf['run'](**OLD) == BACK  # a new file in the folder: the name is still ours
    shelf['journal'] = []; A.SERIES_ALIASES['L'] = {'Murderbot Diaries': 'The Murderbot Diaries'}; assert shelf['run'](**OLD) == BACK


@pytest.mark.parametrize('now', [{'seriesName': 'Murderbot Diaries #2'}, {'seriesName': 'Something Else #1'}, {'seriesName': ''}, {'subtitle': 'My Own Subtitle'}, {'publishedYear': '2018'}])
def test_what_is_not_proven_stays_and_is_kept_from_now_on(shelf, now):
    f, v = next(iter(now.items())); assert shelf['run'](**now) == [] and shelf['snap']['L_i']['m'].get(f, v) == v


def test_a_field_we_emptied_stays_empty(shelf):
    tag = 'The Murderbot Diaries, Book 1'; assert shelf['run'](subtitle=tag) == []
    shelf['journal'].append(line('subtitle', tag, '')); assert shelf['run'](subtitle=tag) == [{'subtitle': ''}] and shelf['run'](subtitle='Another Text') == []


def test_any_other_full_value_stays(shelf):
    """F3571: ABS writes its metadata.json with every write of ours, a scan does not bring back an older full value: that is a person's."""
    shelf['journal'].append(line('publisher', 'Recorded Books, Inc.', 'Recorded Books')); assert shelf['run'](publisher='Recorded Books, Inc.') == []
    shelf['size'] = 9; assert shelf['run'](publisher='Recorded Books, Inc.') == []


def test_your_change_stays(shelf):
    shelf['up'] = 3600; assert shelf['run'](**OLD) == []  # after the scan
    shelf['up'] = 60; shelf['scan'] = -60; assert shelf['run'](**OLD) == []  # no scan since the kept state


def test_an_undone_rename_and_an_undone_value(shelf):
    shelf['undone'] = [f"r0|series:s1|series_name|{RENAME['ts']}"]; assert shelf['run'](**OLD) == []
    e = line('subtitle', 'A Novel', ''); shelf['journal'].append(e); shelf['undone'] = [f"r1|i|subtitle|{e['ts']}"]; assert shelf['run'](subtitle='A Novel') == []


def test_our_later_write_counts_more_than_the_kept_state(shelf):
    e = line('publisher', 'Recorded Books', 'Tor', 30); shelf['last']['L_i', 'publisher'] = e; shelf['journal'] += [line('publisher', 'RB', 'Recorded Books'), e]; assert shelf['run'](publisher='Recorded Books') == [] and shelf['run'](publisher='Tor') == []  # a full value: not ours to decide
    e = line('subtitle', 'A Novel', '', 40); shelf['last']['L_i', 'subtitle'] = e; shelf['journal'].append(e); assert shelf['run'](subtitle='A Novel') == [{'subtitle': ''}]
    shelf['tags'] = ['lock_subtitle']; assert shelf['run'](subtitle='A Novel') == []


def test_a_rename_since_the_kept_state_is_no_loss(shelf):
    shelf['journal'].append({**RENAME, 'old': 'The Murderbot Diaries', 'new': 'Murderbot', 'ts': iso(20)}); assert shelf['run'](seriesName='Murderbot #1') == []


def test_the_first_run_only_takes_note(shelf, tmp_path):
    shelf['run'](**OLD); os.remove(tmp_path / S.KEPT3564); shelf['got'].clear(); st = {}
    assert S.restore3564(A, E, ['L'], st) == 0 and not shelf['got'] and not st and json.load(open(tmp_path / S.KEPT3564))['L_i']['m']['seriesName'] == OLD['seriesName']


def test_a_refused_write_is_tried_three_times(shelf, monkeypatch):
    shelf['took'] = False; monkeypatch.setattr(A, 'RUN_ID', 'r9'); assert shelf['run'](**OLD) == BACK and shelf['snap']['L_i']['m'] == KEPT and shelf['snap']['L_i']['no'] == ['r9']


@pytest.mark.parametrize('m, sent', [({'publishedDate': None, 'subtitle': 'x'}, {'publishedDate': ''}), ({'publishedDate': '2017', 'subtitle': ''}, {'subtitle': None}), ({'publishedDate': '2017', 'subtitle': 'x'}, None)])
def test_f3563_the_metadata_json_is_written_again_without_a_change(m, sent):
    """Like ABS: '' is a change against null and is stored as null, the file is written; the same value is none."""
    got = []; W = type('X', (), {'get': staticmethod(lambda u, **k: R({'updatedAt': 7, 'media': {'metadata': m}})), 'patch': staticmethod(lambda u, json, **k: got.append(json['metadata']) or R({'updated': True}))})
    r = S.write_anew3563(W, 'http://abs', 'i'); assert got == ([sent] if sent else []) and (r[0] == 7 if sent else r is None)


def test_f3564_it_stands_before_every_step_that_reads_an_audiobook():
    s = open(A.__file__.replace('.pyc', '.py')).read(); a = s.index('        try: scan_memory3564()'); assert a < s.index('    if EBOOK_ONLY:  # F744') and a < s.index('    if ONLY_ITEMS and any(o_ := other_items3010())')
    assert ' scan_memory.py ' in open(os.path.join(os.path.dirname(A.__file__), 'Dockerfile')).read()


def test_f3565_only_a_book_that_needs_its_folder_waits(shelf):
    shelf['journal'] = []; names = S.Names3564(A); names.note(RENAME, set()); first = {'names3564': names}; it = {'id': 'e', 'libraryId': 'L', 'path': '/x'}
    rec = {'t': E.OPEN3546, 'opf': {}}; assert E.from_file3546(it, {}, OLD, ['seriesName'], first, rec, KEPT) == {'seriesName'} and 'later' not in rec
    assert E.from_file3546(it, {}, {'publisher': 'X'}, ['publisher'], first, rec, KEPT) == set() and rec['later']


# ---- review of 353a: your locks, our own writing of the metadata.json, a rename that did not happen
@pytest.mark.parametrize("tag", ["lock_subtitle", "lock_title", "lock_metadata", "lock_all"])
def test_a_locked_field_is_yours(shelf, tag):
    shelf["journal"].append(line("subtitle", "A Novel", "")); assert shelf["run"](subtitle="A Novel") == [{"subtitle": ""}]  # without the lock it goes again
    shelf["tags"] = [tag]; assert shelf["run"](subtitle="A Novel") == [] and shelf["snap"]["L_i"]["m"]["subtitle"] == "A Novel"


def test_a_locked_series_is_yours(shelf):
    for t in ('lock_series', 'lock_all', 'lock_metadata'): shelf['tags'] = [t]; assert shelf['run'](**OLD) == []


def test_a_lock_after_a_write_of_ours(shelf):
    e = line('narrators', ['Kevin R. Free'], ['Someone Else'], 30); shelf['last']['L_i', 'narrators'] = e; shelf['journal'] += [line('narrators', ['K. Free'], ['Kevin R. Free']), e]; shelf['tags'] = ['lock_narrators']; assert shelf['run']() == []


def test_f3571_our_own_writing_after_the_scan_is_no_change_of_yours(shelf, monkeypatch, tmp_path):
    """The scan at +60 s, the same run writes the metadata.json again at +600 s: no line in the journal, the next run is another process."""
    monkeypatch.setattr(A, 'OUR_WRITTEN', set())
    ms = lambda s: (T + s) * 1000; shelf['journal'].append(line('subtitle', 'A Novel', '')); shelf['up'] = 600; assert shelf['run'](subtitle='A Novel') == []  # nothing noted: somebody wrote
    monkeypatch.setattr(S, 'write_anew3563', lambda s, u, i: (ms(60), ms(601))); monkeypatch.setattr(A, '_stamps1626', lambda d: None); monkeypatch.setattr(S.time, 'time', lambda: T + 700); assert S.anew3563(A, [('L', 'i')]) == 1
    assert shelf['run'](subtitle='A Novel') == [{'subtitle': ''}]
    monkeypatch.setattr(S, 'write_anew3563', lambda s, u, i: (ms(600), ms(651))); S.anew3563(A, [('L', 'i')]); shelf['up'] = 650; assert shelf['run'](subtitle='A Novel') == [{'subtitle': ''}]  # twice in a row
    shelf['up'] = 900; assert shelf['run'](subtitle='A Novel') == []  # you wrote after us
    monkeypatch.setattr(S, 'write_anew3563', lambda s, u, i: (ms(900), ms(951))); S.anew3563(A, [('L', 'i')]); shelf['up'] = 950; assert shelf['run'](subtitle='A Novel') == []  # you wrote before us, after the scan


def test_f3571_a_rename_that_failed_writes_no_file(monkeypatch):
    import collections
    got = []; monkeypatch.setattr(E, 'A', A, raising=False); monkeypatch.setattr(S, 'anew3563', lambda a, keys: got.append(list(keys))); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'SERIES_ALIASES', {}); monkeypatch.setattr(E, 'heal_aliases901', lambda *a: None)
    monkeypatch.setattr(E, 'lib_series_names732', lambda l: set()); monkeypatch.setattr(A, 'rw_json', lambda *a, **k: {}); ok = [False]; monkeypatch.setattr(E, '_rename788', lambda *a: ok[0])
    monkeypatch.setattr(A, 'abs_session', type('X', (), {'get': staticmethod(lambda u, **k: R({'filterdata': {'series': [{'id': 's1', 'name': 'WarCraft'}]}}))}))
    b = lambda i, n: ('L', {'id': i, 'media': {'tags': [], 'metadata': {'title': f'Book {i}', 'authorName': 'Ann Author', 'language': 'English', 'seriesName': n}}}); stock = [b(str(i), f'WarCraft #{i}') for i in range(1, 5)]
    monkeypatch.setitem(sys.modules, 'franchise_place', type(sys)('franchise_place')); sys.modules['franchise_place'].spelled2521 = lambda s: {'warcraft': 'Warcraft'}; sys.modules['franchise_place'].articles2800 = lambda *a: {}
    E.series_spelling788(stock, collections.Counter()); assert got == []
    ok[0] = True; E.series_spelling788(stock, collections.Counter()); assert got == [[('L', str(i)) for i in range(1, 5)]]
