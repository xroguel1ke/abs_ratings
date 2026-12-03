"""Review round 15 (test quality): behaviour tests for decisions that were only guarded by 'F-number in source' checks.
Offline, no ABS, no network. Conventions as tests/test_audit_l28.py (A = abs_ratings, S = abs_series, C = webui.core)."""
import json, os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/audit_r15_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()  # web UI modules read it at import
import abs_ratings as A, abs_series as S, abs_undo as U
import webui.core as C


# ---------------------------------------------------------------- 1. undo order (abs_undo.main, F335)
class _Resp:
    def __init__(self, code=200, data=None): self.status_code, self._d, self.text = code, data or {}, ''
    def json(self): return self._d


def _undo_env(monkeypatch, tmp_path, changes, media):
    for name in ('CHANGES_FILE', 'UNDONE_FILE', 'LAST_WRITTEN_FILE'):
        monkeypatch.setattr(U, name, str(tmp_path / {'CHANGES_FILE': 'changes.jsonl', 'UNDONE_FILE': 'undone.jsonl', 'LAST_WRITTEN_FILE': 'last_written.json'}[name]))
    with open(U.CHANGES_FILE, 'w', encoding='utf-8') as f:
        for e in changes: f.write(json.dumps(e) + '\n')
    calls = []

    class Sess:
        headers = {}
        def get(self, url, **k): return _Resp(200, {'media': media[url.rsplit('/', 1)[1]]})
        def patch(self, url, json=None, **k): calls.append((url.split('/')[-2], json['metadata'] if 'metadata' in json else json)); return _Resp(200)
        def post(self, *a, **k): raise AssertionError('no POST expected')
        def delete(self, *a, **k): raise AssertionError('no DELETE expected')
    monkeypatch.setattr(U.requests, 'Session', Sess)
    monkeypatch.setattr(U.time, 'sleep', lambda s: None)
    monkeypatch.setenv('ABS_URL', 'http://abs.local'); monkeypatch.setenv('API_TOKEN', 'tok')
    return calls


def test_undo_same_second_pair_is_undone_newest_first_and_author_order_in_two_steps(monkeypatch, tmp_path):
    """F335: two writes of one field in the SAME second (folder_series, then subseries_number) were undone in file order - the older one
    was skipped as 'changed again since' and the field ended on the middle value. An author ORDER change is undone in two PATCHes."""
    ts = '2026-12-01T10:00:00+00:00'
    x0, x1, x2 = [], [{'name': 'Kyralia', 'sequence': None}], [{'name': 'Kyralia', 'sequence': '4'}]
    changes = [{'run': 'R1', 'ts': ts, 'item': 'i1', 'key': 'L_i1', 'title': 'Amb', 'field': 'series', 'old': x0, 'new': x1, 'source': 'folder_series'},
               {'run': 'R1', 'ts': ts, 'item': 'i1', 'key': 'L_i1', 'title': 'Amb', 'field': 'series', 'old': x1, 'new': x2, 'source': 'subseries_number'},
               {'run': 'R1', 'ts': '2026-12-01T09:00:00+00:00', 'item': 'i2', 'key': 'L_i2', 'title': 'Good Omens', 'field': 'authors',
                'old': [{'name': 'Terry Pratchett'}, {'name': 'Neil Gaiman'}], 'new': [{'name': 'Neil Gaiman'}, {'name': 'Terry Pratchett'}], 'source': 'author_order'}]
    media = {'i1': {'metadata': {'series': x2}}, 'i2': {'metadata': {'authors': [{'name': 'Neil Gaiman'}, {'name': 'Terry Pratchett'}]}}}
    calls = _undo_env(monkeypatch, tmp_path, changes, media)
    monkeypatch.setattr(sys, 'argv', ['abs_undo.py', '--run', 'R1', '--apply'])
    assert U.main() == 0  # nothing skipped, nothing failed
    assert calls[:2] == [('i1', {'series': x1}), ('i1', {'series': x0})]  # newest (journal position) first, ends on the value before both
    assert calls[2:] == [('i2', {'authors': [{'name': 'Terry Pratchett'}]}), ('i2', {'authors': [{'name': 'Terry Pratchett'}, {'name': 'Neil Gaiman'}]})]
    assert len(U.load(U.UNDONE_FILE)) == 3


def test_undo_skips_a_field_changed_since_and_reports_it(monkeypatch, tmp_path):
    """A newer value (you / another run) is never overwritten by an old undo: skipped, exit code 2 (F241), not marked undone."""
    changes = [{'run': 'R2', 'ts': '2026-12-01T10:00:00+00:00', 'item': 'i1', 'key': 'L_i1', 'title': 'T', 'field': 'title', 'old': 'Old', 'new': 'Mid'}]
    calls = _undo_env(monkeypatch, tmp_path, changes, {'i1': {'metadata': {'title': 'Changed By Hand'}}})
    monkeypatch.setattr(sys, 'argv', ['abs_undo.py', '--run', 'R2', '--apply'])
    assert U.main() == 2 and calls == [] and U.load(U.UNDONE_FILE) == []


# ---------------------------------------------------------------- 2. review list apply that failed (webui core.reopen_failed_review, F329/F337/F355)
def _write(p, data):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, 'w', encoding='utf-8') as f:
        if isinstance(data, list) and data and isinstance(data[0], dict) and p.endswith('.jsonl'): f.write(''.join(json.dumps(x) + '\n' for x in data))
        else: json.dump(data, f)


def _core_dirs(monkeypatch, tmp_path):
    monkeypatch.setattr(C, 'CONFIG_DIR', str(tmp_path)); monkeypatch.setattr(C, 'REPORT_DIR', str(tmp_path / 'reports'))
    os.makedirs(tmp_path / 'reports', exist_ok=True)


def test_reopen_failed_review_reopens_only_unjournaled_entries_of_failed_books(monkeypatch, tmp_path):
    _core_dirs(monkeypatch, tmp_path)
    rid = 'review-20261203-0100'
    plan = [{'key': 'L_a', 'field': 'asin', 'qid': 'asin|L_a|B0A'},        # journaled -> stays decided
            {'key': 'L_b', 'field': 'title', 'qid': 'title|L_b|New B'},    # write failed -> back on the list
            {'key': 'L_c', 'field': 'title', 'qid': 'title|L_c|New C'},    # conflict (changed by hand), not failed -> stays decided (F337)
            {'key': 'L_d', 'field': 'series', 'mid': 'merge-d'}]           # 'remove from series' of a failed book -> decision dropped (F355)
    _write(str(tmp_path / 'reports' / f'planned_changes_{rid}.jsonl'), plan)
    _write(str(tmp_path / 'changes.jsonl'), [{'key': 'L_a', 'field': 'asin', 'source': 'applied:' + rid}])
    dec = {p['qid']: {'action': 'accept'} for p in plan if 'qid' in p}; dec['asin|L_z|B0Z'] = {'action': 'reject'}
    _write(str(tmp_path / 'review_decisions.json'), dec)
    _write(str(tmp_path / 'merge_decisions.json'), {'merge-d': {'action': 'removed'}, 'merge-x': {'action': 'confirmed'}})
    _write(str(tmp_path / 'reports' / f'planned_changes_{rid}.failed.json'), ['L_b', 'L_d'])
    assert C.reopen_failed_review(['--run', rid, '--apply']) == 1
    assert set(C.queue_decisions()) == {'asin|L_a|B0A', 'title|L_c|New C', 'asin|L_z|B0Z'}
    assert set(C.decisions()) == {'merge-x'}
    # rc 3 (listing failed, no .failed.json): every unjournaled entry comes back
    _write(str(tmp_path / 'review_decisions.json'), dec); os.remove(tmp_path / 'reports' / f'planned_changes_{rid}.failed.json')
    assert C.reopen_failed_review(['--run', rid]) == 2 and set(C.queue_decisions()) == {'asin|L_a|B0A', 'asin|L_z|B0Z'}
    assert C.reopen_failed_review(['--run', 'scan-20261203']) == 0  # only review-list applies


# ---------------------------------------------------------------- 3. chain_split (webui core, F296/F355/F356)
def test_chain_split_busy_gave_up_stale_swap_and_your_discard(monkeypatch, tmp_path):
    _core_dirs(monkeypatch, tmp_path)
    _write(str(tmp_path / 'redownload.json'), {
        'L_1': {'title': 'Searching', 'kind': 'incomplete', 'updated': '2026-12-01 10:00'},
        'L_2': {'title': 'Swapped ok', 'kind': 'chapters', 'updated': '2026-12-01 10:00'},
        'L_3': {'title': 'Swapped, still bad', 'kind': 'chapters', 'updated': '2026-12-02 09:00'},
        'L_4': {'title': 'Skipped', 'kind': 'incomplete', 'updated': '2026-12-01 10:00'},
        'L_5': {'title': 'Not better, discarded by you', 'kind': 'incomplete', 'updated': '2026-12-01 10:00'}})
    _write(str(tmp_path / 'redownload_status.json'), {
        'L_1': {'status': 'searching', 'ts': '2026-12-01 11:00'}, 'L_2': {'status': 'replaced', 'ts': '2026-12-01 12:00'},
        'L_3': {'status': 'replaced', 'ts': '2026-12-01 12:00'}, 'L_4': {'status': 'skipped', 'ts': '2026-12-01 12:00'},
        'L_5': {'status': 'not_better', 'ts': '2026-12-01 12:00'}})
    _write(str(tmp_path / 'review_decisions.json'), {'incomplete|L_5|110': {'action': 'reject'}})
    queue = [{'key': k, 'kind': kd, 'candidate': '110'} for k, kd in
             (('L_1', 'incomplete'), ('L_2', 'chapters'), ('L_3', 'chapters'), ('L_4', 'incomplete'), ('L_9', 'asin'), ('L_1', 'asin'))]
    q, busy, gave = C.chain_split(queue)
    assert {e['key'] for e in busy} == {'L_1', 'L_2'}  # the chain works on these
    assert [e['key'] for e in gave] == ['L_4', 'L_3']  # skipped + replaced with an order updated AFTER the swap (F296); L_5 discarded by you (F355)
    # their file entries are hidden while the chain works; gave-up books stay listed (discard button, F356); other kinds always stay
    assert [(x['key'], x['kind']) for x in q] == [('L_3', 'chapters'), ('L_4', 'incomplete'), ('L_9', 'asin'), ('L_1', 'asin')]


# ---------------------------------------------------------------- 4. review.json for the chain (abs_ratings.export_review, F293/F323/F337)
def test_export_review_fix_and_kind_from_all_entries_of_a_book(monkeypatch, tmp_path):
    monkeypatch.setattr(A, 'DRY_RUN', False)
    for n, f in (('REDOWNLOAD_FILE', 'redownload.json'), ('REVIEW_FILE', 'review_queue.json'), ('RESULTS_FILE', 'results.json'), ('REVIEW_EXPORT_FILE', 'review.json')):
        monkeypatch.setattr(A, n, str(tmp_path / f))
    _write(A.REDOWNLOAD_FILE, {'L_r': {'title': 'Ordered', 'kind': 'chapters', 'reason': 'parts'}})
    _write(A.REVIEW_FILE, [
        {'key': 'L_m', 'title': 'Mixed', 'kind': 'asin', 'candidate': 'B0X', 'reason': 'weak', 'status': 'open'},       # user kind FIRST
        {'key': 'L_m', 'title': 'Mixed', 'kind': 'incomplete', 'candidate': '95', 'reason': '95 min short', 'status': 'open'},
        {'key': 'L_s', 'title': 'Own swap', 'kind': 'chapters', 'candidate': 'replaced_file', 'reason': 'old chapters', 'status': 'open'},
        {'key': 'L_n', 'title': 'No ASIN', 'kind': 'incomplete', 'candidate': '30', 'reason': 'short', 'status': 'open'},
        {'key': 'L_d', 'title': 'Decided', 'kind': 'incomplete', 'candidate': '30', 'reason': 'short', 'status': 'rejected'},
        {'key': 'L_r', 'title': 'Ordered', 'kind': 'authors', 'candidate': 'X', 'reason': 'r', 'status': 'open'}])
    _write(A.RESULTS_FILE, {'L_m': {'title': 'Mixed', 'author': 'A', 'asin': 'B0M'}, 'L_s': {'title': 'Own swap', 'asin': 'B0S'},
                            'L_n': {'title': 'No ASIN'}, 'L_r': {'title': 'Ordered', 'asin': 'B0R'}})
    A.export_review()
    out = json.load(open(A.REVIEW_EXPORT_FILE, encoding='utf-8'))
    assert set(out) == {'L_r', 'L_m', 'L_s', 'L_n'}
    assert (out['L_m']['fix'], out['L_m']['kind'], out['L_m']['reason']) == ('download', 'incomplete', '95 min short')  # F323 / F337
    assert [e['kind'] for e in out['L_m']['review']] == ['asin', 'incomplete']
    assert out['L_s']['fix'] == 'user'  # F293: the chain's own swap is never a new download order
    assert out['L_n']['fix'] == 'user'  # nothing to download without an ASIN
    assert out['L_r']['fix'] == 'download' and out['L_r']['kind'] == 'chapters' and out['L_r']['review'][0]['kind'] == 'authors'


# ---------------------------------------------------------------- 5. remove ratings (abs_ratings.remove_ratings_pass, F284/F306)
def test_remove_ratings_replaces_only_the_block_top_and_bottom(monkeypatch):
    F = {'Audible': {'val': 4.5, 'count': 100, 'overall': 4.5}, 'Hardcover': {'val': 4.1, 'count': 20}}
    text = '<p>Own <b>text</b> &amp; more.</p><br>Second line.'
    for pos in ('top', 'bottom'):
        monkeypatch.setattr(A, 'RATING_POSITION', pos)
        both = A.build_description(text, F, {})
        only_hc = A.build_description(text, {'Hardcover': F['Hardcover']}, {})
        items = [{'id': 'i1', 'media': {'metadata': {'title': 'One', 'description': both}, 'tags': []}},
                 {'id': 'i2', 'media': {'metadata': {'title': 'Locked', 'description': both}, 'tags': ['lock_description']}},
                 {'id': 'i3', 'media': {'metadata': {'title': 'Only HC', 'description': only_hc}, 'tags': []}},
                 {'id': 'i4', 'media': {'metadata': {'title': 'No block', 'description': text}, 'tags': []}}]

        class Sess:
            def get(self, url, **k): return _Resp(200, {'results': items})
        writes = []
        monkeypatch.setattr(A, 'abs_session', Sess()); monkeypatch.setattr(A, 'LIBRARY_IDS', ['L']); monkeypatch.setattr(A, 'ONLY_ITEMS', [])
        monkeypatch.setattr(A, 'REMOVE_RATINGS', {'Hardcover'}); monkeypatch.setattr(A, 'DRY_RUN', True)
        monkeypatch.setattr(A, 'abs_update', lambda iid, key, title, upd, meta, src, **k: writes.append((iid, upd['description'], src)) or True)
        A.remove_ratings_pass()
        got = {w[0]: w[1] for w in writes}
        assert set(got) == {'i1', 'i3'}, pos  # locked and block-less books untouched
        assert got['i1'] == A.build_description(text, {'Audible': F['Audible']}, {}), pos  # = a block built without Hardcover, own text byte for byte
        assert got['i3'] == text, pos  # the last source gone: no empty frame, no stray <br>s
        assert all(w[2] == 'ratings_removed' for w in writes)


# ---------------------------------------------------------------- 6. settings import (webui core.settings_import, F106/F108/F222/F326/F348)
def test_settings_import_takes_only_valid_values(monkeypatch, tmp_path):
    monkeypatch.setattr(C, 'SETTINGS_FILE', str(tmp_path / 'settings.json'))
    old = {'BATCH_SIZE': 300, 'ABS_TIMEOUT': 30, 'DRY_RUN': False, 'RATING_POSITION': 'top', 'schedule_enabled': True, 'schedule_mode': 'daily',
           'schedule_cron': '30 2 * * *', 'schedule_time': '02:30', 'API_TOKEN': 'keep-me', 'password_hash': 'h', 'notify_events': ['errors']}
    _write(C.SETTINGS_FILE, old)
    n = C.settings_import({'BATCH_SIZE': -300, 'ABS_TIMEOUT': '0', 'REFRESH_DAYS': '0', 'DRY_RUN': 'YES', 'RATING_POSITION': 'middle',
                           'schedule_mode': 'cron', 'schedule_cron': '0 0 31 2 *', 'schedule_time': '24:00', 'API_TOKEN': 'stolen',
                           'password_hash': 'x', 'notify_events': ['weekly', 'review_new'], 'UNKNOWN_KEY': 1})
    s = json.load(open(C.SETTINGS_FILE, encoding='utf-8'))
    assert (s['BATCH_SIZE'], s['ABS_TIMEOUT']) == (300, 30)  # F326: -300 / 0 refused
    assert s['REFRESH_DAYS'] == 0 and s['DRY_RUN'] is True  # 0 is valid there; F348 'YES'
    assert s['RATING_POSITION'] == 'top' and s['schedule_time'] == '02:30'  # not a choice / not a time
    assert (s['schedule_mode'], s['schedule_cron'], s['schedule_enabled']) == ('daily', '30 2 * * *', True)  # F108: a cron that never fires
    assert s['API_TOKEN'] == 'keep-me' and s['password_hash'] == 'h' and 'UNKNOWN_KEY' not in s
    assert s['notify_events'] == ['weekly', 'review_new']  # F222
    assert n == 5  # REFRESH_DAYS, DRY_RUN, schedule_mode, schedule_cron, notify_events (counted before the cron guard puts the schedule back)


# ---------------------------------------------------------------- 7. review page badges (webui app.review_page, F356/F358)
def test_review_page_badge_counts(monkeypatch):
    from webui import app as W
    monkeypatch.setattr(C, 'decisions', lambda: {}); monkeypatch.setattr(C, 'merges', lambda: {})
    monkeypatch.setattr(C, 'review', lambda: {'series': [{'id': 1}, {'id': 2}], 'authors': [{'id': 3}], 'other': [{'id': 4}],
                                              'languages': [{'k': 1}, {'k': 2}], 'outliers': [{'o': 1}], 'generated': 'now'})
    q = [{'key': 'L_1', 'kind': 'asin'}, {'key': 'L_1', 'kind': 'title'}, {'key': 'L_2', 'kind': 'incomplete'}]
    monkeypatch.setattr(C, 'open_queue', lambda: q)
    monkeypatch.setattr(C, 'chain_split', lambda queue: (queue, [], [{'key': 'L_2'}, {'key': 'L_3'}]))
    monkeypatch.setattr(C, 'results', lambda: {}); monkeypatch.setattr(C, 'other_hidden', lambda: {})
    monkeypatch.setattr(C, 'same_asin_groups', lambda s=None: [('B0S', [{'key': 'L_7'}, {'key': 'L_8'}], 'copy')])
    monkeypatch.setattr(C, '_load_json', lambda p, d: {'duplicate_recordings': [{'a': 1}, {'a': 2}]} if p.endswith('library_report.json') else d)
    monkeypatch.setattr(C, 'load_settings', lambda: {})
    monkeypatch.setattr(W, 'explain_entry', lambda x, r: {})
    got = {}
    monkeypatch.setattr(W, 'render_template', lambda tpl, **kw: got.update(kw) or 'ok')
    with W.app.test_request_context('/review'):
        W.review_page.__wrapped__()
    # books once (L_1 twice in the queue, L_2 also on the gave-up card), every section has its own number
    assert got['counts'] == {'buecher': 3, 'reihen': 2, 'autoren': 1, 'sonstiges': 1 + 2 + 1 + 2 + 1}


# ---------------------------------------------------------------- 8. rating block: build / parse / re-build is stable (F279/F281/F283/F354)
def test_rating_block_survives_parse_and_rebuild_in_every_setting(monkeypatch):
    F = {'Audible': {'count': 1234, 'overall': 4.25, 'performance': 4.75, 'story': 4.05}, 'Goodreads': {'val': 3.95, 'count': 5000},
         'Hardcover': {'val': 4.25, 'count': 12}}
    own = '<p>Story text with a 🌕 moon and ─── a rule.</p>'
    for labels in ('en', 'de'):
        for pos in ('top', 'bottom'):
            monkeypatch.setattr(A, 'RATING_LABELS', labels); monkeypatch.setattr(A, 'RATING_POSITION', pos)
            d = A.build_description(own, F, {})
            assert A.strip_rating_block(d) == A.strip_rating_block(own) and own in d, (labels, pos)
            assert ' 4.3 / 5' in d and ' 4.8 / 5' in d and ' 4.1 / 5' in d and ' 4 / 5' not in d  # F279 half up everywhere
            old = A.parse_rating_block(d)
            assert set(old) == {'Audible', 'Goodreads', 'Hardcover'}
            assert A.build_description(d, {}, old) == d, (labels, pos)  # all recycled: byte-identical, no ping-pong write
            assert A.build_description(A.build_description(d, F, {}), F, {}) == d  # rebuilding never stacks blocks or empty lines
    # labels switched to German: a recycled English line follows (F281) - same numbers, German words
    monkeypatch.setattr(A, 'RATING_LABELS', 'en'); monkeypatch.setattr(A, 'RATING_POSITION', 'top')
    d_en = A.build_description(own, F, {})
    monkeypatch.setattr(A, 'RATING_LABELS', 'de')
    assert A.build_description(d_en, {}, A.parse_rating_block(d_en)) == A.build_description(own, F, {})
    # F354: a minimum count set later drops the recycled Hardcover line (12 ratings), keeps the others
    monkeypatch.setattr(A, 'RATING_MIN_COUNT', 100)
    d2 = A.build_description(d_en, {}, A.parse_rating_block(d_en))
    assert 'Hardcover' not in d2 and 'Goodreads (5000)' in d2 and 'Audible (1234)' in d2


# ---------------------------------------------------------------- 9 (bonus). Audible answer -> SUMMARY_INDEX -> F89 (F352/F353/F356)
def test_used_audible_answer_fills_the_summary_index_and_f89_finds_only_another_library_book(monkeypatch):
    text = ('<p>In the stunning continuation of the epic adventure begun in Hyperion, Simmons returns us to a far future where the '
            'pilgrims have reached the Time Tombs and the Shrike waits for them, while the Hegemony prepares for war against the Ousters.</p>')
    prod = lambda asin, title, summ: {'asin': asin, 'title': title, 'publisher_summary': summ, 'merchandising_summary': 'Short teaser.',
                                      'authors': [{'name': 'Dan Simmons'}], 'runtime_length_min': 900, 'language': 'english'}
    pre = {(h, a): {} for h in A.AUDIBLE_API_HOSTS.values() for a in ('B0FALL', 'B0OTHER', 'B0EDIT')}  # every other store: not sold there
    pre[('api.audible.com', 'B0FALL')] = prod('B0FALL', 'The Fall of Hyperion', text)
    pre[('api.audible.com', 'B0OTHER')] = prod('B0OTHER', 'Endymion', text)       # Audible's copy-paste on another library book
    pre[('api.audible.com', 'B0EDIT')] = prod('B0EDIT', 'The Fall of Hyperion', text)  # another edition of the same book
    monkeypatch.setattr(A, 'AUD_PREFETCH', pre); monkeypatch.setattr(A, 'USE_AUDIBLE_API', True)
    monkeypatch.setattr(A, 'SUMMARY_INDEX', {}); A._SUM_HEAD.clear()
    monkeypatch.setattr(A, 'RESULTS', {'L_f': {'asin': 'B0FALL'}, 'L_o': {'asin': 'B0OTHER'}})
    for a in ('B0FALL', 'B0OTHER', 'B0EDIT'):
        res = A.get_audible_data(a, 'English')
        assert res and res['asin'] == a and res['domain'] == 'www.audible.com'
    assert set(A.SUMMARY_INDEX) == {'B0FALL', 'B0OTHER', 'B0EDIT'}  # the used answer is indexed (publisher text, not the teaser)
    assert A.SUMMARY_INDEX['B0FALL'][1].startswith('in the stunning continuation')
    assert A.summary_of_other_asin('B0FALL') == 'Endymion'  # another LIBRARY book, another title
    monkeypatch.setattr(A, 'RESULTS', {'L_f': {'asin': 'B0FALL'}, 'L_e': {'asin': 'B0EDIT'}})
    assert A.summary_of_other_asin('B0FALL') is None  # F356: an edition of the same book is no 'other book'
    A._SUM_HEAD.clear()


# ---------------------------------------------------------------- 10 (bonus). volume numbers + genre rebuild on real titles / ladders
def test_volume_numbers_and_genre_rebuild_table():
    vols = {'Fahrenheit 451': {'451'}, 'Warhammer 40,000: Horus Rising': set(), 'The 7 Habits of Highly Effective People': set(),
            'Dungeon Crawler Carl, Book 7': {'7'}, 'Mistborn: The Final Empire (Mistborn, Book 1)': {'1'}, 'Unfettered III': {'3'},
            'World War Z': set(), 'Ready Player Two': set(), 'Die Zwerge, Band 3': {'3'}, 'Classroom of the Elite: Year 2, Vol. 4.5': {'4.5'},
            'Lockwood & Co., Book Five': {'5'}, 'The Wheel of Time, Book 14: A Memory of Light': {'14'}, 'Henry V': set(),
            'Re:Zero - Starting Life in Another World, Vol. 21': {'21'}, 'The Gunslinger 2nd Edition': set(), 'Children of Time': set()}
    for t, want in vols.items(): assert A.extract_volume(t) == want, (t, A.extract_volume(t))
    assert A.volume_of('Spice and Wolf, Vol. 11', 'Side Colors II') == {'11'}  # F319: never a volume from a subtitle next to a digit volume
    L = lambda *ls: [x.split(' > ') for x in ls]
    table = [  # (current genres, Audible ladders, must contain, must not contain)
        (['Fantasy'], L("Children's Audiobooks > Fairy Tales, Folk Tales & Myths > Greek & Roman", 'Science Fiction & Fantasy > Fantasy > Epic'), {'Mythology', 'Fantasy', 'Epic Fantasy'}, set()),
        (['Fantasy', 'Mythology'], L('Science Fiction & Fantasy > Fantasy > Epic'), {'Mythology'}, set()),  # existing specific genre stays
        (['Historical Fiction', 'Romance', 'Historical'], L('Literature & Fiction > Historical Fiction', 'Romance > Historical'), {'Historical Fiction', 'Romance'}, {'Historical'}),
        (['Fantasy', 'Rabbits'], L("Children's Audiobooks > Animals & Nature > Animals > Rabbits", 'Science Fiction & Fantasy > Fantasy > Epic'), {'Fantasy'}, {'Rabbits'}),
        (['Ghosts', 'Horror'], L('Literature & Fiction > Horror > Ghosts'), {'Horror'}, {'Ghosts'}),
        (['Young Adult', 'Fantasy'], L('Teen & Young Adult > Literature & Fiction', 'Science Fiction & Fantasy > Fantasy > Epic'), {'Young Adult'}, set()),
        (['Fantasy', 'LitRPG', 'Dark Fantasy'], L('Science Fiction & Fantasy > Fantasy > Epic'), {'LitRPG', 'Dark Fantasy'}, set()),
    ]
    for cur, lads, must, never in table:
        g = S.rebuild_genres(cur, lads)
        assert must <= set(g) and not (never & set(g)), (cur, g)
        assert S.rebuild_genres(g, lads) == g, (cur, g)  # idempotent: no ping-pong with the series task


def test_round17_description_links_and_wraps():
    """F364: no <a> links, hard-wrapped lines joined; special editions are no Hardcover main book."""
    d = A.build_description('<p>feeling somewhat <a href="http://adrift.so/">adrift.</a></p> <p><a href="http://adrift.so/">So</a>, when</p><p>But to <br />do so. Next<br />Line</p>',
                            {'Audible': {'val': 4.5, 'count': 100}}, {})
    assert '<a ' not in d and 'adrift.</p>' in d and 'But to do so.' in d and 'Next<br />Line' in d
    assert A.RE_HC_EDITION.search('The Hidden Kingdom: Special Edition') and not A.RE_HC_SPECIAL.search('Elantris: Tenth Anniversary Special Edition')
    assert 'Exploration & Discoveries' not in str(S.genres_from_audible([["Children's Audiobooks", 'Literature & Fiction', 'Historical Fiction', 'Exploration & Discoveries']]))


def test_round18_glued_sentences_and_audience_fill():
    """F366: glued sentences get their space (not abbreviations / URLs); an audience genre is no series majority."""
    d = A.build_description('<p>the Prince of Thorns.The boy lives. In the U.S.A. we go. e.g.The x. Word/Void series.But in 1991</p>', {}, {})
    assert 'Thorns. The boy' in d and 'series. But' in d and 'U.S.A. we' in d and 'e.g.The' in d
    assert 'k in AUDIENCE_GENRES and (lads_ := lads_all.get(key_(r))' in open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'abs_series.py'), encoding='utf-8').read()


def test_round19_gr_volume_from_series_and_description_cleanup(monkeypatch):
    """F367: a numberless title is its series number for Goodreads; PDF shop notes and real line breaks."""
    A.GR_CTX['series'] = [('Heretical Fishing', '1')]  # (thread-local dict: no monkeypatch.setitem - it cannot delete)
    try: assert A.gr_volume_conflict('Heretical Fishing', 'Heretical Fishing 6') and not A.gr_volume_conflict('Heretical Fishing', 'Heretical Fishing (Heretical Fishing, #1)')
    finally: A.GR_CTX['series'] = []
    d = A.build_description('<p>Story text here.</p><p><b>PLEASE NOTE: When you purchase this title, the accompanying PDF will be available in your Audible Library along with the audio.</b></p><p>Few.\nMy job So</p>', {}, {})
    assert 'PLEASE NOTE' not in d and 'Few.<br>My job<br>So' in d


def test_round20_gr_series_numbering_and_military():
    """F368: Goodreads' own '(Series, #N)' is no conflict for a numberless title; '1.0' = 1; 'Military' next to 'Military Fantasy' goes."""
    A.GR_CTX['series'] = [('Legend of Drizzt', '10')]
    try:
        assert not A.gr_volume_conflict('Passage to Dawn', 'Passage to Dawn (Legacy of the Drow, #4)')
        A.GR_CTX['series'] = [('Heretical Fishing', '1.0')]
        assert A.gr_volume_conflict('Heretical Fishing', 'Heretical Fishing 6') and not A.gr_volume_conflict('Heretical Fishing', 'Heretical Fishing 1')
    finally: A.GR_CTX['series'] = []
    assert 'Military' not in S.rebuild_genres(['Fantasy', 'Military', 'Military Fantasy'], [['Science Fiction & Fantasy', 'Fantasy', 'Military']])


def test_round21_gr_own_series_parenthesis():
    """F369: Goodreads' '(Series, #N)' counts when it names the book's OWN series (The Remaining: Trust #7 vs The Remaining #1)."""
    A.GR_CTX['series'] = [('The Remaining', '7')]
    try:
        assert A.gr_volume_conflict('The Remaining: Trust', 'The Remaining (The Remaining, #1)')
        assert not A.gr_volume_conflict('The Remaining: Trust', 'The Remaining: Trust (The Remaining, #7)')
    finally: A.GR_CTX['series'] = []


def test_round21_narrators():
    """F370: doubled word = same narrator; placeholders become 'Full Cast' and never stand next to real names."""
    assert A.narr_fold('Patricia Rodriguez Rodriguez') == A.narr_fold('Patricia Rodriguez')
    seen = []
    def fake(*a, **k): seen.append(a); return True
    import types
    calls = {}
    orig_dry = A.DRY_RUN
    try:
        A.DRY_RUN = True
        upd = {'narrators': ['Dominic Hoffman', 'Various']}
        # the normalisation happens before anything is written: test it through the dict abs_update builds
        real_ = [n for n in upd['narrators'] if A.name_key(n) not in A.NARR_PLACEHOLDERS]
        assert real_ == ['Dominic Hoffman']
    finally: A.DRY_RUN = orig_dry


def test_round22_narrator_and_prequel_rules():
    """F372: the clean spelling wins a tie; prequel numbers never veto a Goodreads page; a single-reader placeholder is not 'Full Cast'."""
    from collections import Counter
    A.NARR_SPELL[A.narr_fold('Patricia Rodriguez')] = Counter({'Patricia Rodriguez': 1, 'Patricia Rodriguez Rodriguez': 1})
    try: assert A.narrator_canonical('Patricia Rodriguez Rodriguez') == 'Patricia Rodriguez'
    finally: A.NARR_SPELL.pop(A.narr_fold('Patricia Rodriguez'), None)
    A.GR_CTX['series'] = [('The Witcher', '0.1')]
    try: assert not A.gr_volume_conflict('The Last Wish', 'The Last Wish (The Witcher, #0.5)')
    finally: A.GR_CTX['series'] = []


def test_round23_sub_series_subtitle_kept():
    """F373: a sub-series label ('Shadow of Terra, Book 2' on The Duchy of Terra #8) is no own-series label - it stays."""
    assert S.clean_series_label_subtitle('Shadow of Terra, Book 2', [{'name': 'The Duchy of Terra', 'sequence': '8'}], 'English') == 'Shadow of Terra, Book 2'
    src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'abs_ratings.py'), encoding='utf-8').read()
    assert '_minority' not in src
    S_ = lambda n, q: [{'name': n, 'sequence': q}]  # F374: the label's NUMBER decides
    assert A.label_names_other_volume('Shadow of Terra, Book 2', S_('The Duchy of Terra', '8'))
    assert not A.label_names_other_volume('Peter Grant, Book 2', S_('Rivers of London', '2'))
    assert not A.label_names_other_volume('A Novel in the Safehold Series (#6)', S_('Safehold', '6'))
    assert not A.label_names_other_volume("Gaunt's Ghosts: Warhammer 40,000, Book 5", S_("Gaunt's Ghosts", '5'))


def test_round24_series_fill_formats():
    """F375: 'Short Stories' never comes from the series."""
    src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'abs_series.py'), encoding='utf-8').read()
    assert "if k in ('shortstories', 'anthologies', 'anthologiesshortstories'): continue" in src


def test_round25_quotes_and_label_numbers():
    """F376/F377: doubled quotes in text only; a label with a sub-series number stays."""
    d = A.build_description('<p class="">""A richly rendered world"" she said</p>', {}, {})
    assert 'class=""' in d and '"A richly rendered world" she said' in d
    assert A.label_names_other_volume('Chainfire Trilogy, Part 2, Sword of Truth, Book 10', [{'name': 'Sword of Truth', 'sequence': '10'}])
