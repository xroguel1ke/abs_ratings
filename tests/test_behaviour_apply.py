"""Review round 16 (test quality): behaviour tests for abs_apply.main() (apply a dry run's planned_changes_<run>.jsonl to ABS).
Offline, no ABS, no network: a fake abs_session answers the library listing, the item reads and records every write.
Conventions as tests/test_behaviour_r15.py (A = abs_ratings, P = abs_apply)."""
import json, os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/audit_r16_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()  # F361: the image sets CONFIG_DIR=/config
import abs_ratings as A, abs_apply as P

LIB = 'lib1'


class _Resp:
    def __init__(self, code=200, data=None, content=b''): self.status_code, self._d, self.content, self.text = code, data, content, ''
    def json(self):
        if self._d is None: raise ValueError('no JSON')
        return self._d


def _item(iid, meta=None, tags=(), cover=None, chapters=None):
    return {'id': iid, 'media': {'metadata': dict(meta or {}), 'tags': list(tags), 'coverPath': cover, 'chapters': chapters or []}}


def _apply_env(monkeypatch, tmp_path, plan, items, status=None, run='R16', extra_listing=()):
    """items: {iid: item dict}; status: {iid: HTTP code of the item read}. Returns the list of writes [(method, path, payload)]."""
    rep = tmp_path / 'reports'; rep.mkdir()
    with open(rep / f'planned_changes_{run}.jsonl', 'w', encoding='utf-8') as f:
        for e in plan: f.write(json.dumps(dict(e, run=run, dry_run=True)) + '\n')
    for name, fn in (('CHANGES_FILE', 'changes.jsonl'), ('LAST_WRITTEN_FILE', 'last_written.json'), ('COVER_STATE_FILE', 'cover_state.json')):
        monkeypatch.setattr(A, name, str(tmp_path / fn))
    monkeypatch.setattr(A, 'REPORT_DIR', str(rep))
    monkeypatch.setattr(A, 'ABS_URL', 'http://abs.local')
    monkeypatch.setattr(A, 'ABS_BACKUP', False)
    monkeypatch.setattr(A, 'RUN_ID', 'APPLYRUN')
    monkeypatch.setattr(A, 'DRY_RUN', A.DRY_RUN)  # main() sets it - restored afterwards
    for name, empty in (('LAST_WRITTEN', {}), ('COVER_STATE', {}), ('COVERS_SET', set()), ('OUR_WRITTEN', set())):
        monkeypatch.setattr(A, name, empty)
    monkeypatch.setattr(A, 'setup_logging', lambda: None)
    monkeypatch.setattr(A.time, 'sleep', lambda s: None)
    status = status or {}
    writes = []

    class Sess:
        headers = {}
        def get(self, url, **k):
            path = url.replace('http://abs.local', '')
            if path == f'/api/libraries/{LIB}/items':
                return _Resp(200, {'results': [it for it in items.values()] + list(extra_listing)})
            parts = path.split('/')  # ['', 'api', 'items', iid(, 'cover')]
            iid = parts[3]
            if len(parts) == 5 and parts[4] == 'cover': return _Resp(200, None, b'\xff\xd8\xffJPEGBYTES')
            if status.get(iid, 200) != 200: return _Resp(status[iid], {})
            return _Resp(200, items[iid])
        def patch(self, url, json=None, **k): writes.append(('PATCH', url.replace('http://abs.local', ''), json)); return _Resp(200, {})
        def post(self, url, json=None, files=None, **k):
            iid = url.split('/')[-2]
            writes.append(('POST', url.replace('http://abs.local', ''), json if json is not None else 'FILE'))
            return _Resp(200, {'success': True, 'cover': f'/metadata/items/{iid}/cover.jpg'})
        def delete(self, *a, **k): raise AssertionError('no DELETE expected')
    monkeypatch.setattr(A, 'abs_session', Sess())
    return writes


def _run(monkeypatch, run='R16', apply=True):
    monkeypatch.setattr(sys, 'argv', ['abs_apply.py', '--run', run] + (['--apply'] if apply else []))
    return P.main()


def _journal(tmp_path):
    p = tmp_path / 'changes.jsonl'
    return [json.loads(l) for l in open(p, encoding='utf-8')] if p.exists() else []


def _e(iid, field, old, new, title='Book', **kw):
    return dict({'item': iid, 'key': f'{LIB}_{iid}', 'title': title, 'field': field, 'old': old, 'new': new, 'source': 'scan'}, **kw)


# ---------------------------------------------------------------- 1. conflict: value changed since the dry run / ASIN owned by another book
def test_apply_skips_values_changed_since_the_dry_run_and_foreign_asins(monkeypatch, tmp_path):
    """The dry run saw title 'Old'; meanwhile somebody set 'Edited By Hand' -> the planned 'New' is NOT written (conflict, rc 2).
    The ASIN the dry run planned belongs to another book by now -> not written either. Nothing is PATCHed, nothing journaled."""
    items = {'i1': _item('i1', {'title': 'Edited By Hand', 'asin': None})}
    other = _item('i9', {'asin': 'B0TAKEN'})
    plan = [_e('i1', 'title', 'Old', 'New'), _e('i1', 'asin', None, 'B0TAKEN')]
    writes = _apply_env(monkeypatch, tmp_path, plan, items, extra_listing=[other])
    assert _run(monkeypatch) == 2
    assert writes == [] and _journal(tmp_path) == []
    assert not (tmp_path / 'reports' / 'planned_changes_R16.failed.json').exists()


# ---------------------------------------------------------------- 2. a lock set after the dry run skips only that field
def test_apply_respects_a_lock_tag_set_since_the_dry_run(monkeypatch, tmp_path):
    """F161: lock_subtitle (not only lock_title) protects the subtitle; the unlocked title of the same book is still written."""
    items = {'i1': _item('i1', {'title': 'Old', 'subtitle': 'Old Sub'}, tags=['lock_subtitle'])}
    plan = [_e('i1', 'subtitle', 'Old Sub', None), _e('i1', 'title', 'Old', 'New')]
    writes = _apply_env(monkeypatch, tmp_path, plan, items)
    assert _run(monkeypatch) == 2  # F241: something skipped = warning
    assert writes == [('PATCH', '/api/items/i1/media', {'metadata': {'title': 'New'}})]
    assert [(j['field'], j['new']) for j in _journal(tmp_path)] == [('title', 'New')]


# ---------------------------------------------------------------- 3. 404 = missing (rc 2) vs 502 = failed (rc 1, .failed.json)
def test_apply_404_is_missing_but_502_is_failed_and_reopened(monkeypatch, tmp_path):
    """F334/F340: only 404 means 'book deleted'. ABS busy (502) is a failure: rc 1 and the key is in .failed.json (the web UI reopens
    exactly those review entries) - the 404 book is not."""
    items = {'i1': _item('i1', {'title': 'A'}), 'i2': _item('i2', {'title': 'B'})}
    plan = [_e('i1', 'title', 'A', 'A2', title='Gone'), _e('i2', 'title', 'B', 'B2', title='Busy')]
    writes = _apply_env(monkeypatch, tmp_path, plan, items, status={'i1': 404, 'i2': 502})
    assert _run(monkeypatch) == 1
    assert writes == []
    assert json.load(open(tmp_path / 'reports' / 'planned_changes_R16.failed.json')) == [f'{LIB}_i2']


def test_apply_only_404_gives_warning_and_no_failed_file(monkeypatch, tmp_path):
    items = {'i1': _item('i1', {'title': 'A'})}
    writes = _apply_env(monkeypatch, tmp_path, [_e('i1', 'title', 'A', 'A2')], items, status={'i1': 404})
    assert _run(monkeypatch) == 2
    assert writes == [] and not (tmp_path / 'reports' / 'planned_changes_R16.failed.json').exists()


# ---------------------------------------------------------------- 4. cover_move: moved already / changed since = conflict
def test_apply_cover_move_only_when_the_folder_cover_is_unchanged(monkeypatch, tmp_path):
    """F334/F340: a planned cover_move (folder cover -> /metadata) is a conflict when coverPath is under /metadata by now or points to
    another file; only the unchanged folder cover is copied (multipart upload, journaled as cover_move)."""
    items = {'i1': _item('i1', {'title': 'A'}, cover='/metadata/items/i1/cover.jpg'),
             'i2': _item('i2', {'title': 'B'}, cover='/data/books/B/other.jpg'),
             'i3': _item('i3', {'title': 'C'}, cover='/data/books/C/cover.jpg')}
    plan = [_e(i, 'cover', f'/data/books/{t}/cover.jpg', f'/metadata/items/{i}/', title=t, cover_move=True, source='cover_to_metadata')
            for i, t in (('i1', 'A'), ('i2', 'B'), ('i3', 'C'))]
    writes = _apply_env(monkeypatch, tmp_path, plan, items)
    assert _run(monkeypatch) == 2  # two conflicts, no failure
    assert writes == [('POST', '/api/items/i3/cover', 'FILE')]
    j = _journal(tmp_path)
    assert [(x['item'], x['old'], x['new'], x.get('cover_move')) for x in j] == [('i3', '/data/books/C/cover.jpg', '/metadata/items/i3/cover.jpg', True)]


# ---------------------------------------------------------------- 5. successful writes: journal 'applied:<run>', cover_state, last_written
def test_apply_writes_journal_applied_and_updates_cover_state(monkeypatch, tmp_path):
    """A planned metadata change is journaled with source 'applied:<dry run>' (undo / history), last_written.json is saved; a URL cover
    updates cover_state (F351: <asin>@orig, the 1215 px fallback <asin>@small:<date>) merged onto the file (another book's entry kept)."""
    items = {'i1': _item('i1', {'title': 'Old', 'asin': 'B0ONE'}),
             'i2': _item('i2', {'title': 'X', 'asin': 'B0TWO'})}
    plan = [_e('i1', 'title', 'Old', 'New'), _e('i1', 'cover', None, 'https://m.media-amazon.com/images/I/a._SL2400_.jpg'),
            _e('i2', 'cover', None, 'https://m.media-amazon.com/images/I/b._SL1215_.jpg', title='X')]
    writes = _apply_env(monkeypatch, tmp_path, plan, items)
    with open(A.COVER_STATE_FILE, 'w') as f: json.dump({'other': 'B0OTHER@orig'}, f)  # written by another process
    assert _run(monkeypatch) == 0
    assert ('PATCH', '/api/items/i1/media', {'metadata': {'title': 'New'}}) in writes
    assert ('POST', '/api/items/i1/cover', {'url': 'https://m.media-amazon.com/images/I/a._SL2400_.jpg'}) in writes
    j = {(x['item'], x['field']): x for x in _journal(tmp_path)}
    assert j[('i1', 'title')]['source'] == 'applied:R16' and j[('i1', 'title')]['old'] == 'Old' and j[('i1', 'title')]['new'] == 'New'
    assert j[('i1', 'cover')]['source'] == 'applied:R16'
    cs = json.load(open(A.COVER_STATE_FILE))
    assert cs['i1'] == 'B0ONE@orig' and cs['i2'].startswith('B0TWO@small:') and cs['other'] == 'B0OTHER@orig'
    assert json.load(open(A.LAST_WRITTEN_FILE))[f'{LIB}_i1']['title']['ours'] == 'new'


# ---------------------------------------------------------------- 6. author ORDER change: abs_author_order (two PATCHes)
def test_apply_author_order_change_uses_two_patches(monkeypatch, tmp_path):
    """F218: one PATCH with the same names in another order keeps ABS's link order (nothing changes, but it was journaled). The order is
    written via abs_author_order: main author alone first, then the full list - journaled as ONE authors change."""
    items = {'i1': _item('i1', {'authors': [{'id': 'a1', 'name': 'Alice'}, {'id': 'a2', 'name': 'Bob'}]})}
    plan = [_e('i1', 'authors', [{'name': 'Alice'}, {'name': 'Bob'}], [{'name': 'Bob'}, {'name': 'Alice'}])]
    writes = _apply_env(monkeypatch, tmp_path, plan, items)
    assert _run(monkeypatch) == 0
    assert writes == [('PATCH', '/api/items/i1/media', {'metadata': {'authors': [{'name': 'Bob'}]}}),
                      ('PATCH', '/api/items/i1/media', {'metadata': {'authors': [{'name': 'Bob'}, {'name': 'Alice'}]}})]
    j = _journal(tmp_path)
    assert len(j) == 1 and j[0]['field'] == 'authors' and j[0]['source'] == 'applied:R16' and [x['name'] for x in j[0]['new']] == ['Bob', 'Alice']
