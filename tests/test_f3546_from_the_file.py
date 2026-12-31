"""F3546 - F3549 (review of F3540): only what the file brought back is written over; the last hand counts; no endless waiting and trying."""
import json, os, sys, time, zipfile
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A, cover_text as CT, ebook_meta as E, series_places as P
from test_f803_moved import GOOD, _it, _setup
E.A = A
REAL, NOW = E.folder_record3546, int(time.time() * 1000)
FILE = {**GOOD, 'title': 'Small Gods: A Discworld Novel', 'publisher': 'Corgi', 'description': '<p>From the file</p>'}
iso = lambda ms: time.strftime('%Y-%m-%dT%H:%M:%S+00:00', time.gmtime(ms / 1000))


@pytest.fixture
def move(monkeypatch, tmp_path):
    def go(now, up=30, last=None, journal=(), opf=None, folder=None, meta=None, **k):
        got = _setup(monkeypatch, tmp_path); monkeypatch.setattr(E, 'full', lambda i: {'updatedAt': NOW + up, 'lastScan': NOW, 'media': {'metadata': {}}}); monkeypatch.setattr(A, 'journal_last', lambda key, f: (last or {}).get(f))
        monkeypatch.setattr(E, 'folder_record3546', REAL); monkeypatch.setattr(E, 'ROOTS3546', (str(tmp_path / 'data'), str(tmp_path / 'cache'))); p = '/b/New/Small Gods'
        if meta or folder: d = tmp_path / 'data' / 'New'; d.mkdir(parents=True, exist_ok=True); p = str(d)
        if meta: (d / 'metadata.json').write_text(json.dumps(meta))
        if folder:
            with zipfile.ZipFile(d / 'a.epub', 'w') as z: z.writestr('x/content.opf', folder)
        monkeypatch.setattr(A, 'CHANGES_FILE', str(tmp_path / 'changes.jsonl')); (tmp_path / 'changes.jsonl').write_text(''.join(json.dumps({'ts': '2026-12-01T00:00:00+00:00', 'key': 'L_i1', 'item': 'i1', 'run': 'r', 'source': 'x', **e}) + '\n' for e in journal))
        if opf: (tmp_path / E.OPF_FILE871).write_text(json.dumps({'i1': opf}))
        if (tmp_path / E.SNAP803).exists(): (tmp_path / E.SNAP803).unlink()  # a second look in one test begins anew
        E.snapshot803('L', [_it(GOOD, 1)], {}, False, {}); st = {}; E.snapshot803('L', [{**_it(now, 2, p=p), **k}], {}, False, st); return got, st
    return go


def test_your_change_before_the_move_stays_and_the_rest_comes_back(move):
    first = [{'field': 'title', 'old': FILE['title'], 'new': 'Small Gods'}, {'field': 'publisher', 'old': 'Corgi', 'new': 'Gollancz'}]
    got, st = move({**FILE, 'publisher': 'My Press', 'description': 'My text'}, journal=first)
    assert got == [({'title': 'Small Gods'}, 'ebook_moved803')] and st['moved_open'] == 1
    got, st = move({**FILE, 'description': GOOD['description']}, journal=first); assert got == [({'title': 'Small Gods', 'publisher': 'Gollancz'}, 'ebook_moved803')] and 'moved_open' not in st


def test_only_your_change(move): got, st = move({**GOOD, 'title': 'My Title'}); assert not got and st == {'moved_open': 1}


def test_an_empty_field_is_filled(move): assert move({**GOOD, 'publisher': '', 'genres': []})[0] == [({'genres': ['Fantasy'], 'publisher': 'Gollancz'}, 'ebook_moved803')]


def test_what_we_noted_of_the_file(move):
    got, _ = move({**GOOD, 'title': 'Small Gods: A Discworld Novel', 'authorName': 'Pratchett, Terry'}, opf={'t': 'Small Gods: A Discworld Novel', 'a': ['Pratchett, Terry']})
    assert got == [({'title': 'Small Gods', 'authors': [{'name': 'Terry Pratchett'}]}, 'ebook_moved803')]


def test_the_folders_metadata_json(move):
    m = {'title': 'Small Gods: A Discworld Novel', 'authors': ['Pratchett, T.', 'X Y'], 'series': ['Discworld Novels #13'], 'genres': ['fiction'], 'publisher': 'Corgi', 'publishedYear': '2007', 'description': '<p>From the file</p>', 'language': 'eng'}
    got, _ = move({**GOOD, **{k: v for k, v in m.items() if k not in ('authors', 'series')}, 'authorName': 'Pratchett, T., X Y', 'seriesName': 'Discworld Novels #13'}, meta=m)
    assert set(got[0][0]) == {'title', 'authors', 'series', 'genres', 'publisher', 'publishedYear', 'description', 'language'}


def test_the_record_in_the_epub(move):
    x = '<package><dc:title>Small Gods (Discworld)</dc:title><dc:creator>Pratchett, Terry</dc:creator><dc:publisher>Corgi</dc:publisher><dc:date>2007-01-02</dc:date><dc:subject>Fantasy, Humor</dc:subject></package>'
    got, st = move({**GOOD, 'title': 'Small Gods (Discworld)', 'publisher': 'Corgi', 'publishedYear': '2007', 'genres': ['Humor', 'Fantasy'], 'language': 'Mine'}, folder=x)
    assert set(got[0][0]) == {'title', 'publisher', 'publishedYear', 'genres'} and st['moved_open'] == 1


def test_f3554_a_lock_brings_your_kept_value_back(move):
    j = [{'field': 'title', 'old': 'Small Gods: A Discworld Novel', 'new': 'Small Gods'}]; n = {**GOOD, 'title': 'Small Gods: A Discworld Novel'}; lock = {'tags': ['lock_title']}
    assert move(n, journal=j, media={**lock, 'metadata': dict(n)})[0] == [({'title': 'Small Gods'}, 'ebook_moved803')]  # the file's value over yours
    mine = {**GOOD, 'title': 'My newer Title'}; assert not move(mine, journal=j, media={**lock, 'metadata': dict(mine)})[0]  # a newer one of yours stays
    late = [{**j[0], 'ts': iso(NOW + 60000)}]; assert not move(n, journal=late, media={**lock, 'metadata': dict(n)})[0]  # locked after our write


@pytest.mark.parametrize('title, due', [('My Title', True), ('Small Gods: A Discworld Novel', False)])
def test_f3555_a_book_with_an_open_field_stays_due(monkeypatch, tmp_path, title, due):
    got = _setup(monkeypatch, tmp_path); monkeypatch.setattr(E, 'folder_record3546', lambda it, f_: [{'title': 'Small Gods: A Discworld Novel'}]); state = {'i1': {'t': 5}}
    E.snapshot803('L', [_it(GOOD, 1)], state, False, {}); state = {'i1': {'t': 5}}; st = {}; now = {**GOOD, 'title': title}
    E.snapshot803('L', [_it(now, 2)], state, False, st); assert (state['i1']['t'] == 5) is due and bool(got) is not due and st.get('moved_open', 0) == due
    st = {}; n = len(got); E.snapshot803('L', [_it({**GOOD, 'title': title} if due else GOOD, 2)], state, False, st); assert not st and len(got) == n  # looked at once, no loop


def test_f3555_isbn_and_year_are_compared_in_one_form(move):
    got, st = move({**GOOD, 'isbn': '9780552152976', 'publishedYear': '2001'}, meta={'title': 'x', 'isbn': 'urn:isbn:978-0-552-15297-6', 'publishedYear': '2001-03-01'})
    assert got and set(got[0][0]) == {'isbn', 'publishedYear'} and 'moved_open' not in st
    assert not move({**GOOD, 'publishedYear': '2002'}, meta={'publishedYear': '2001-03-01'})[0]


def test_f3555_title_and_subtitle_split_by_audiobookshelf(monkeypatch, move):
    now = {**GOOD, 'title': 'Little Gods', 'subtitle': 'A Novel'}; got, _ = move(now, meta={'title': 'Little Gods: A Novel'}); assert set(got[0][0]) == {'title', 'subtitle'}
    assert not move({**now, 'subtitle': 'My words'}, meta={'title': 'Little Gods: A Novel'})[0]
    monkeypatch.setattr(E, 'folder_record3546', lambda i, f: [{'title': 'Little Gods: A Novel'}]); ok = lambda kept: E.from_file3546({'id': 'i'}, {}, now, {'title', 'subtitle'}, {}, {'opf': {}}, {'title': kept})
    assert ok('Gods') == {'title', 'subtitle'} and not ok('Little Gods: A Novel')  # the kept title is the file's whole one: the split is yours


def test_f3555_title_from_the_folders_name(monkeypatch, tmp_path):
    monkeypatch.setattr(E, 'ROOTS3546', (str(tmp_path), str(tmp_path / 'c'))); d = tmp_path / '02 - Safari {A B}'; d.mkdir(); it = {'id': 'i', 'path': str(d)}
    ok = lambda t, rec=[]: (monkeypatch.setattr(E, 'folder_record3546', lambda i, f: rec), E.from_file3546(it, {}, {'title': t}, {'title'}, {}, {'opf': {}}, {'title': 'Kept'}))[1]
    assert ok('02 - Safari') and ok('Safari') and not ok('My Safari') and not ok('Safari', [{'title': 'Another'}])
    assert E.folder_titles3555('1984') == {'1984'} and '2001' not in E.folder_titles3555('2001 - A Space Odyssey') and 'Kill' in E.folder_titles3555('Vol. 3 - Kill [B00ABCDEFG]')


def test_f3556_what_you_took_back_is_not_written_again(move, tmp_path):
    now, w = {**GOOD, 'title': 'Small Gods: A Discworld Novel', 'publisher': ''}, {'field': 'title', 'old': 'Small Gods: A Discworld Novel', 'new': 'Small Gods'}
    (tmp_path / 'undone.jsonl').write_text(json.dumps({'id': 'r|i1|title|2026-12-01T00:00:00+00:00'})); A._UNDONE_VAL.clear()
    try:
        got, st = move(now, journal=[w]); assert got == [({'publisher': 'Gollancz'}, 'ebook_moved803')] and 'moved_open' not in st
        assert 'title' in move(now, journal=[w, {**w, 'ts': '2026-12-02T00:00:00+00:00', 'source': 'applied:review'}])[0][0][0]  # taken again by you later: valid
    finally: A._UNDONE_VAL.clear()


@pytest.mark.parametrize('up, ours, back', [(120000, 120500, True), (120000, 119000, True), (3600000, 5000, False), (60000, -86400000, False), (30, -86400000, True)])
def test_f3547_the_last_hand(move, up, ours, back):
    j = [{'field': 'title', 'old': 'Small Gods: A Discworld Novel', 'new': 'Small Gods'}]
    assert bool(move({**GOOD, 'title': 'Small Gods: A Discworld Novel'}, up=up, last={'cover': {'ts': iso(NOW + ours)}}, journal=j)[0]) is back


def test_f3548_refused_three_times_is_given_up(monkeypatch, tmp_path, caplog):
    _setup(monkeypatch, tmp_path); tried = []; monkeypatch.setattr(A, 'abs_update', lambda *a: tried.append(1) and False); E.snapshot803('L', [_it(GOOD, 1)], {}, False, {}); st = {}
    for n in range(6):
        monkeypatch.setattr(A, 'RUN_ID', f'r{n // 2}')  # twice in one run is one time
        E.snapshot803('L', [_it({**GOOD, 'title': 'File Title'}, 2)], {}, False, st, part=True)
    assert len(tried) == 5 and st == {'moved_refused': 1} and 'given up' in caplog.text


def test_f3548_one_scan_is_waited_for_once(monkeypatch):
    c, tasks = [0.0], [{'id': 's1', 'action': 'library-scan', 'isFinished': False}]; monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, '_SCAN_GATE', {'t': 0.0})
    monkeypatch.setattr(A.time, 'monotonic', lambda: c[0]); monkeypatch.setattr(A.time, 'sleep', lambda s: c.__setitem__(0, c[0] + s))
    monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': staticmethod(lambda u, **k: type('R', (), {'json': lambda s: {'tasks': tasks}})())}))
    assert A.wait_for_abs_scan('x') and 900 <= c[0] <= 911; t = c[0]; assert A.wait_for_abs_scan('y') and c[0] == t
    tasks[0] = {'id': 's2', 'action': 'library-scan', 'isFinished': False}; assert A.wait_for_abs_scan('z', 120) and c[0] >= t + 120
    tasks.clear(); assert not A.wait_for_abs_scan('z')


@pytest.mark.parametrize('t, want', [('Shadow of Terra: Three Books in One', True), ('Shadow of Terra: 3-in-1', True), ('Shadow of Terra: Die Romane', True), ('Terra: Three Novels', True), ('2 in 1', True), ('One in a Million', False), ('The Romans', False), ('Book 3 in the Series', False), ('Shadows of the Fall', False)])
def test_f3543_more_words_of_a_set(t, want): assert P.maybe_set3543([{'t': t, 'sub': '', 'a': None}]) is want


def test_f3545_a_reader_that_does_not_start_is_tried_once(monkeypatch, tmp_path):
    n = []; monkeypatch.setattr(CT, '_start', lambda: n.append(1) or 'TimeoutError: '); monkeypatch.setattr(CT, '_READER', {'proc': None, 'inside': False, 'off': None, 'bad': 0}); monkeypatch.setattr(CT, 'store', lambda: {'i': {}, 'x': {}}); monkeypatch.setattr(CT, 'save', lambda *a: None)
    import importlib.util as U; monkeypatch.setattr(U, 'find_spec', lambda *a, **k: True); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A.recorder, 'RECORD_DIR', ''); monkeypatch.setattr(A.recorder, 'REPLAY_DIR', '')
    monkeypatch.setattr(E, 'shown_cover857', lambda m: True); monkeypatch.setattr(E, '_abs_cover763', lambda i: b'x')
    assert CT.letters3545(A, E, [('L', {'id': f'i{x}', 'media': {}}) for x in range(5)]) == 0 and len(n) == 1 and not CT._READER['off'] and not CT._READER.get('fails')
    CT.able(); assert len(n) == 3  # later in the run: its own tries
