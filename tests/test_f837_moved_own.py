"""F837: a kept state older than the tool's own writes never wins; the same book under a longer file title is no swap."""
import os, sys, copy, json
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A, ebook_meta as E
E.A = A
M = {'title': 'Born a Crime', 'subtitle': '', 'authorName': 'Trevor Noah', 'seriesName': '', 'genres': ['Humorous'], 'description': 'x', 'language': 'eng', 'isbn': '', 'asin': '', 'publisher': '', 'publishedYear': '2017'}


def _it(m, c): return {'id': 'i1', 'path': '/b/x', 'size': 9, 'ctimeMs': c, 'updatedAt': 9, 'media': {'metadata': copy.deepcopy(m)}}


def _setup(mp, tmp_path, rows=()):
    got = []; mp.setattr(A, 'SCRIPT_DIR', str(tmp_path)); mp.setattr(A, 'CHANGES_FILE', str(tmp_path / 'changes.jsonl')); mp.setattr(A, 'DRY_RUN', False)
    mp.setattr(A, '_undone_ids', lambda: set()); mp.setattr(E, 'lib_series_names732', lambda l: None); mp.setattr(E, 'full', lambda i: {'media': {'metadata': copy.deepcopy(M), 'tags': []}}); mp.setattr(E, 'folder_record3546', lambda it, f_: [it['media']['metadata']])
    mp.setattr(A, 'abs_update', lambda i, k, t, up, old, src, **kw: got.append((up, src)) or True)
    with open(tmp_path / 'changes.jsonl', 'w') as f:
        for r in rows: f.write(json.dumps({'run': 'r', 'item': 'i1', 'key': 'L_i1', 'dry_run': False, **r}) + '\n')
    return got


def test_moved_during_a_run(monkeypatch, tmp_path):
    late = '2099-01-01T00:00:00+00:00'
    got = _setup(monkeypatch, tmp_path, [
        {'ts': '2020-01-01T00:00:00+00:00', 'field': 'publisher', 'old': '', 'new': 'Before The State', 'source': 'x'},
        {'ts': late, 'field': 'genres', 'old': ['Humorous'], 'new': ['Biographies & Memoirs'], 'source': 'x'},
        {'ts': late, 'field': 'authors', 'old': [], 'new': [{'name': 'Trevor Noah'}, {'name': 'Second, Name'}], 'source': 'x'},
        {'ts': late, 'field': 'series', 'old': [], 'new': [{'name': 'S', 'sequence': '1'}], 'source': 'x'},
        {'ts': late, 'field': 'isbn', 'old': '', 'new': '9780000000000', 'source': 'x', 'dry_run': True}])
    E.snapshot803('L', [_it({**M, 'language': 'English'}, 1)], {}, False, {})
    E.snapshot803('L', [_it({**M, 'genres': ['Biographies & Memoirs'], 'language': 'English'}, 2)], {}, False, {}, restore=False)   # moved while the run worked
    assert not got
    E.snapshot803('L', [_it({**M, 'genres': ['Biographies & Memoirs']}, 2)], {}, False, {})
    assert got == [({'language': 'English', 'authors': [{'name': 'Trevor Noah'}, {'name': 'Second, Name'}], 'series': [{'name': 'S', 'sequence': '1'}]}, 'ebook_moved803')]


def test_same_values_write_nothing(monkeypatch, tmp_path):
    late = '2099-01-01T00:00:00+00:00'
    got = _setup(monkeypatch, tmp_path, [{'ts': late, 'field': 'authors', 'old': [], 'new': [{'name': 'Trevor Noah'}, {'name': 'Maxlex'}], 'source': 'x'},
                                         {'ts': late, 'field': 'series', 'old': [], 'new': [{'name': 'Big S', 'sequence': '1'}, {'name': 'T'}], 'source': 'x'}])
    E.snapshot803('L', [_it(M, 1)], {}, False, {})
    E.snapshot803('L', [_it({**M, 'authorName': 'Trevor Noah, Maxlex', 'seriesName': 'Big S #1, T'}, 2)], {}, False, {}); assert not got


def test_state_without_time(monkeypatch, tmp_path):
    got = _setup(monkeypatch, tmp_path, [{'ts': '2026-12-22T10:00:00+00:00', 'field': 'genres', 'old': ['Humorous'], 'new': ['Sagas'], 'source': 'x'},
                                         {'ts': '2026-12-22T10:00:00+00:00', 'field': 'publisher', 'old': '', 'new': 'Old Tool Value', 'source': 'x'}])
    E.snapshot803('L', [_it({**M, 'language': 'English', 'publisher': 'Mine'}, 1)], {}, False, {})
    f = tmp_path / E.SNAP803; d = json.loads(f.read_text()); d['L_i1'].pop('t'); f.write_text(json.dumps(d))
    E.snapshot803('L', [_it({**M, 'genres': ['Sagas'], 'publisher': 'File'}, 2)], {}, False, {})
    assert got == [({'language': 'English', 'publisher': 'Mine'}, 'ebook_moved803')]


def test_undo_wins(monkeypatch, tmp_path):
    _setup(monkeypatch, tmp_path, [{'ts': '2099-01-01T00:00:00+00:00', 'field': 'genres', 'old': [], 'new': ['A'], 'source': 'x'}, {'ts': '2099-01-01T00:00:01+00:00', 'field': 'genres', 'old': ['A'], 'new': [], 'source': 'undo'}])
    assert E.tool_values837({'L_i1': ''}) == {} and E.tool_values837({}) == {}


def test_same_title():
    f = E.same_title837
    for a, b in (('The Ascension', 'Mark of the Crijik 5: The Ascension: A LitRPG Adventure'), ('The Final Empire', 'Mistborn: The Final Empire'), ('The Warlock', '12 Miles Below V: The Warlock: (A Progression Fantasy Epic)'),
                 ('So You’ve Been Publicly Shamed', "So You've Been Publicly Shamed"), ('Star Wars: Thrawn', 'Thrawn')): assert f(a, b), (a, b)
    for a, b in (('Mistborn', 'Mistborn: The Final Empire'), ('Mistborn: The Well of Ascension', 'Mistborn: The Final Empire'), ('Season of Storms', 'The Hobbit'), ('', 'X'), ('Μάτια 2 - Ο κυνηγός', 'Der Augensammler'),
                 ('The Assassin and the Empire: A Throne of Glass Novella', 'Throne of Glass'), ('Volume 3', 'Threadbare Volume 3'),
                 ('The Hunger Games', 'Sunrise on the Reaping (A Hunger Games Novel) (The Hunger Games)'), ('A Darker Shade of Magic', 'Gathering of Shadows (A Darker Shade of Magic)'), ('Volume 3', 'Threadbare: Volume 3'), ('Mountain Man', 'Mountain Man (Book 5): Make Me King')): assert not f(a, b), (a, b)
    assert not f('Dune', 'Chapterhouse: Dune', ['Dune']) and f('The Final Empire', 'Mistborn: The Final Empire', ['Mistborn'])


def test_hidden_swap_needs_the_same_author(monkeypatch):
    done = []; monkeypatch.setattr(E, 'hidden738', lambda it: True); monkeypatch.setattr(E, 'folder_ref733', lambda it: ('RinoZ', 'Book of the Dead 1')); monkeypatch.setattr(E, 'read_opf731', lambda i: '')
    monkeypatch.setattr(E, 'repair_from_opf731', lambda l, it, d: done.append(1) or True)
    monkeypatch.setattr(E, 'parse_opf731', lambda x: {'title': 'Book of the Dead 1: Awakening: A LitRPG Adventure', 'authors': ['RinoZ'], 'series': []})
    assert not E.hidden_swap738('L', _it({**M, 'title': 'Awakening', 'authorName': 'Rinoz'}, 1), False, {}) and not done
    assert E.hidden_swap738('L', _it({**M, 'title': 'Awakening', 'authorName': 'Brandon Sanderson'}, 1), False, {}) and done


def test_file_junk_emptied_is_no_decision(monkeypatch, tmp_path):
    late = '2099-01-01T00:00:00+00:00'
    got = _setup(monkeypatch, tmp_path, [{'ts': late, 'field': 'publishedYear', 'old': '0101', 'new': '', 'source': 'ebook_fields733'}, {'ts': late, 'field': 'isbn', 'old': '978', 'new': '', 'source': 'x'}])
    E.snapshot803('L', [_it({**M, 'isbn': '978'}, 1)], {}, False, {})
    E.snapshot803('L', [_it({**M, 'publishedYear': ''}, 2)], {}, False, {})
    assert got == [({'publishedYear': '2017'}, 'ebook_moved803')]      # the good year comes back, the ISBN the tool removed does not


def test_locked_field_is_not_written(monkeypatch, tmp_path):
    late = '2099-01-01T00:00:00+00:00'
    got = _setup(monkeypatch, tmp_path, [{'ts': late, 'field': f, 'old': '', 'new': v, 'source': 'x'} for f, v in (('publishedYear', '1999'), ('genres', ['Sagas']), ('language', 'English'))])
    E.snapshot803('L', [_it(M, 1)], {}, False, {}); it = _it({**M, 'publishedYear': '2001', 'genres': ['Mine']}, 2); it['media']['tags'] = ['lock_year', 'lock_genres']
    E.snapshot803('L', [it], {}, False, {}); assert got == [({'language': 'English'}, 'ebook_moved803')]


GR = 'Goodreads (5):<br>🏆 ⭐⭐⭐⭐ 4.0 / 5 - Rating'
def _block(*heads): return '─── Ratings & Infos ───<br>' + '<br>'.join(heads) + '<br>───────────────<br>Text'


def test_plan_once(monkeypatch, tmp_path):
    got = _setup(monkeypatch, tmp_path); w = lambda f, o, n, s='x': {'item': 'i1', 'field': f, 'old': o, 'new': n, 'source': s}
    L = [w('genres', [], ['Sagas']), w('genres', ['Sagas'], ['Humorous'], 'ebook_moved803'), w('series', [], [{'name': 'Dune (chronological order)', 'sequence': '1'}]),
         w('series', [{'name': 'Dune (chronological order)', 'sequence': '1'}], [{'name': 'Dune', 'sequence': '1'}], 'ebook_moved803'),
         w('authors', [], [{'name': 'A B'}, {'name': 'C D'}]), w('authors', [{'name': 'A B'}, {'name': 'C D'}], [{'name': 'Trevor Noah'}], 'ebook_moved803'), w('publishedYear', '', '2016'), w('publishedYear', '2016', '2017', 'ebook_moved803'), w('publishedYear', '2017', '2015')]
    now = {**M, 'seriesName': 'Dune #1', 'publishedYear': '2015'}
    assert E.plan837(L, {'i1': now}) == {'i1': {'genres': ['Sagas'], 'authors': [{'name': 'A B'}, {'name': 'C D'}]}}                       # the label stays off, a later write counts
    assert E.plan837(L, {'i1': {**now, 'genres': ['Other'], 'authorName': 'Else'}}) == {}
    g = [w('genres', [], ['Fantasy', 'LitRPG']), w('genres', ['Fantasy', 'LitRPG'], [], 'ebook_moved803'), w('genres', [], ['Fantasy'], 'ebook_genres825')]
    assert E.plan837(g, {'i1': {**M, 'genres': ['Fantasy']}}) == {'i1': {'genres': ['Fantasy', 'LitRPG']}}
    d = [w('title', 'The Ascension', 'Mark 5: The Ascension', E.OPF_SOURCE731), w('description', _block(GR), 'Text', E.OPF_SOURCE731)]
    assert E.plan837(d, {'i1': M}) == {'i1': {'gr': GR}} and E.plan837(d, {'i1': {**M, 'description': _block(GR)}}) == {}
    assert E.plan837(d + [w('description', _block(GR), 'Text', 'goodreads779')], {'i1': M}) == {}
    x = d + [w('isbn', '978', '', E.OPF_SOURCE731)]; no = {**M, 'description': ''}
    assert E.plan837(x, {'i1': no}) == {'i1': {'isbn': '978', 'gr': GR}} and E.plan837(x, {'i1': {**no, 'isbn': '979'}}) == {'i1': {'gr': GR}}
    e_ = [d[0], w('description', _block(GR), '', E.OPF_SOURCE731)]; assert E.plan837(e_, {'i1': no})['i1']['description'] == _block(GR)       # the text itself was lost
    assert E.plan837([dict(d[0], new='The Hobbit'), x[2]], {'i1': no}) == {} and E.plan837([dict(d[0], new='The Hobbit'), d[1]], {'i1': M}) == {}                 # really another book: its rating stays off


def test_repair_once(monkeypatch, tmp_path):
    ts = '2026-12-22T12:00:00+00:00'
    got = _setup(monkeypatch, tmp_path, [{'ts': ts, 'field': 'genres', 'old': [], 'new': ['Sagas'], 'source': 'x'}, {'ts': ts, 'field': 'genres', 'old': ['Sagas'], 'new': ['Humorous'], 'source': 'ebook_moved803'}])
    st = {}; E.repair837([('L', _it(M, 1))], False, st); E.repair837([('L', _it(M, 1))], False, {})
    assert got == [({'genres': ['Sagas']}, 'ebook_fix837')] and st == {'fixed837': 1}


def test_plan_years_subtitles_descriptions():
    w = lambda f, o, n, s='x': {'item': 'i1', 'field': f, 'old': o, 'new': n, 'source': s}
    y = [w('publishedYear', '', '2004'), w('publishedYear', '0101', ''), w('publishedYear', '', '2004', 'ebook_moved803')]
    assert E.plan837(y, {'i1': {**M, 'publishedYear': '2004'}}) == {}                       # only file junk was emptied: the verified year stays
    assert E.plan837([w('publishedYear', '2004', '')] + y[2:], {'i1': {**M, 'publishedYear': '2004'}}) == {'i1': {'publishedYear': ''}}
    assert E.plan837([w('subtitle', None, 'Kept', 'ebook_moved803')], {'i1': {**M, 'subtitle': 'Kept'}}) == {}  # never written by the tool before
    good, bad = _block(GR), _block(GR).replace('Text', '(P) Penguin Audio')
    d = [w('description', '', good), w('description', good, bad, 'ebook_moved803')]
    assert E.plan837(d, {'i1': {**M, 'description': bad}}) == {'i1': {'description': good}}
    assert E.plan837(d + [w('description', bad, bad.replace('4.0', '4.1'))], {'i1': {**M, 'description': bad.replace('4.0', '4.1')}}) == {'i1': {'description': good}}
    assert E.plan837(d + [w('description', bad, 'New')], {'i1': {**M, 'description': 'New'}}) == {}


def test_repair_failed_write_locks_and_undo(monkeypatch, tmp_path):
    ts = '2026-12-22T12:00:00+00:00'; rows = [{'ts': ts, 'field': f, 'old': o, 'new': n, 'source': s} for f, a, b in (('genres', ['Sagas'], ['Humorous']), ('publishedYear', '1999', '2017')) for o, n, s in ((None, a, 'x'), (a, b, 'ebook_moved803'))]
    got = _setup(monkeypatch, tmp_path, rows); fine = A.abs_update; mark = tmp_path / E.FIX837
    monkeypatch.setattr(E, 'full', lambda i: {'media': {'metadata': copy.deepcopy(M), 'tags': ['lock_year']}})
    monkeypatch.setattr(A, 'abs_update', lambda *a, **k: False); st = {}; E.repair837([('L', _it(M, 1))], False, st); assert not mark.exists() and not st.get('fixed837')
    monkeypatch.setattr(A, 'abs_update', fine); E.repair837([('L', _it(M, 1))], False, {}); assert got == [({'genres': ['Sagas']}, 'ebook_fix837')] and mark.exists()
    mark.unlink(); got.clear(); monkeypatch.setattr(A, '_undone_ids', lambda: {f'r|i1|genres|{ts}'}); E.repair837([('L', _it(M, 1))], False, {}); assert not got
