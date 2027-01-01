"""EMBED_NEW_BOOKS (user decision 2026-12-06): the checked metadata of NEW books (< 24 h in ABS = still on the cache) is embedded into
their audio files at the end of a quick-mode run (ABS embed-metadata + rescan); a book that has to wait gets another quick run.
All ABS traffic is faked (no network). Run: python -m pytest tests/test_embed_new.py"""
import json, os, sys, tempfile, time
cfg = tempfile.mkdtemp()
os.environ['CONFIG_DIR'] = cfg
os.environ['DATA_DIR'] = cfg
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')
sys.path.insert(0, ROOT)
import embed_new as EN
import abs_ratings as A
from webui import core

KEY, IID = 'lib_i1', 'i1'
NOW_MS = lambda h=1: int((time.time() - h * 3600) * 1000)  # addedAt h hours ago


def item(asin='B000000001', hours=1, subtitle='', size=1000):
    return {'id': IID, 'addedAt': NOW_MS(hours), 'media': {'size': size, 'duration': 3600.0, 'metadata': {'title': 'Book', 'subtitle': subtitle, 'asin': asin},
                                                           'audioFiles': [{'metaTags': {'tagSubtitle': 'Tag Sub'}}]}}


class R:
    def __init__(self, code=200, js=None): self.status_code, self._js, self.text = code, js, ''
    def json(self): return self._js


class FakeABS:
    """ABS with an item, a task list and the embed / scan endpoints."""
    def __init__(self, it, tasks=None, embed_code=200, task_failed=False, scan_code=200, scan_raise=False, task_hangs=False):
        self.it, self.posts, self.tasks, self.embed_code, self.task_failed = it, [], tasks, embed_code, task_failed
        self.scan_code, self.scan_raise, self.task_hangs = scan_code, scan_raise, task_hangs
        self.embedded = False
    def get(self, url, **k):
        if url.endswith('/api/tasks'):
            if self.tasks is not None: return R(js=self.tasks)
            t = [{'action': 'embed-metadata', 'data': {'libraryItemId': IID}, 'isFinished': not self.task_hangs, 'isFailed': self.task_failed,
                  'error': 'ffmpeg failed' if self.task_failed else None}] if self.embedded else []
            return R(js={'tasks': t, 'queuedTaskData': {}})
        if url.endswith('/api/sessions/open'): return R(js={'sessions': [], 'shareSessions': []})  # F1851: nobody listens
        if '/api/users' in url: return R(js={'users': [{'id': 'u1'}], 'mediaProgress': []})
        if f'/api/items/{IID}' in url:
            if self.embedded and not self.task_failed:  # the rewritten file (F528: a failed task leaves the files unchanged)
                self.it['media']['size'] = 1100
                for f_ in self.it['media'].get('audioFiles') or []: f_.setdefault('metadata', {})['mtimeMs'] = 2
            return R(js=self.it)
        raise AssertionError(url)
    def post(self, url, **k):
        self.posts.append((url, k.get('params')))
        if 'embed-metadata' in url: self.embedded = self.embed_code == 200; return R(self.embed_code)
        if self.scan_raise: raise ConnectionError('scan timed out')
        return R(self.scan_code, {'result': 'UPDATED'})


def setup(monkeypatch, it=None, on=True, dry=False, quick=True, queue=None, **kw):
    for f in ('embedded.json', 'review_queue.json', 'cache/embed_tries.json', 'cache/chapter_files.json'):
        try: os.remove(os.path.join(cfg, f))
        except OSError: pass
    abs_ = FakeABS(it or item(), **kw)
    journal, writes = [], []
    monkeypatch.setattr(A, 'SCRIPT_DIR', cfg)
    monkeypatch.setattr(A, 'REVIEW_FILE', os.path.join(cfg, 'review_queue.json'))
    json.dump(queue or [], open(os.path.join(cfg, 'review_queue.json'), 'w'))
    monkeypatch.setattr(A, 'EMBED_NEW_BOOKS', on)
    monkeypatch.setattr(A, 'QUICK_RUN', quick)
    monkeypatch.setattr(A, 'DRY_RUN', dry)
    monkeypatch.setattr(A, 'ONLY_ITEMS', [KEY])
    monkeypatch.setattr(A, 'EMBED_JOBS', {})
    monkeypatch.setattr(A, 'OUR_WRITTEN', set())
    monkeypatch.setitem(A.RESULTS, KEY, {'run': A.RUN_ID, 'status': 'ok'})
    monkeypatch.setattr(A.abs_session, 'get', abs_.get)
    monkeypatch.setattr(A.abs_session, 'post', abs_.post)
    monkeypatch.setattr(A, 'journal_change', lambda *a, **k: journal.append(a))
    def abs_update(iid, key, title, upd, old, source, **k):
        writes.append((upd, source)); abs_.it['media']['metadata'].update(upd); return True
    monkeypatch.setattr(A, 'abs_update', abs_update)
    if not any((a.get('metadata') or {}).get('path') for a in abs_.it['media'].get('audioFiles') or []): monkeypatch.setattr(EN, 'place_why_not3612', lambda *a, **k: None)  # F3612: this fake has no files on a disk
    monkeypatch.setattr(EN, 'TASK_POLL_SEC', 0)
    monkeypatch.setattr(EN, 'LOCK_FILE', os.path.join(cfg, 'lock'))  # folder exists, no lock file
    return abs_, journal, writes


def embeds(abs_): return [u for u, _ in abs_.posts if 'embed-metadata' in u]
def scans(abs_): return [u for u, _ in abs_.posts if u.endswith('/scan')]


# ------------------------------------------------------------------ script: end of a quick run
def test_eligible_book_is_embedded_and_scanned_once(monkeypatch):
    abs_, journal, _ = setup(monkeypatch)
    os.makedirs(os.path.join(cfg, 'cache'), exist_ok=True)
    json.dump({KEY: '1000|3600'}, open(os.path.join(cfg, 'cache', 'chapter_files.json'), 'w'))  # the print before the embed
    A.embed_new_books()
    assert embeds(abs_) == [f'{A.ABS_URL}/api/tools/item/{IID}/embed-metadata'] and len(scans(abs_)) == 1
    assert abs_.posts[0][1] == {'forceEmbedChapters': '1', 'backup': '0'}  # F634: no backup copy on the main cache
    assert KEY in json.load(open(os.path.join(cfg, 'embedded.json')))
    (iid, key, title, field, old, new, source), = journal
    assert (field, source, new['asin'], new['backup']) == ('file_tags', 'embed', 'B000000001', False)
    assert json.load(open(os.path.join(cfg, 'cache', 'chapter_files.json')))[KEY] == '1100|3600'  # no chapter run for the embedded file
    assert KEY in A.OUR_WRITTEN
    A.embed_new_books()  # second time: already embedded
    assert len(embeds(abs_)) == 1 and len(scans(abs_)) == 1


def test_no_asin_waits(monkeypatch):
    abs_, journal, _ = setup(monkeypatch, it=item(asin=''))
    A.embed_new_books()
    assert not abs_.posts and not journal
    assert EN.why_not(KEY, item(asin=''), {}, {}, []) == ('no ASIN in ABS yet', False)  # not final: tried again


def test_open_review_entry_waits(monkeypatch):
    q = [{'key': KEY, 'kind': 'series', 'status': 'open'}]
    abs_, journal, _ = setup(monkeypatch, queue=q)
    A.embed_new_books()
    assert not abs_.posts and not journal
    assert EN.why_not(KEY, item(), {}, {}, q)[1] is False
    # closed entries and open Hardcover entries do not block; every other open kind does (review 2026-12-06: forceEmbedChapters=1)
    assert EN.why_not(KEY, item(), {}, {}, [{'key': KEY, 'kind': 'series', 'status': 'accepted'}, {'key': KEY, 'kind': 'hardcover', 'status': 'open'},
                                            {'key': 'other', 'kind': 'chapters', 'status': 'open'}]) is None
    for kind in ('chapters', 'incomplete', 'too_long', 'tmpfile', 'duplicate_file', 'nested', 'moved', 'description', 'something_new'):
        assert EN.why_not(KEY, item(), {}, {}, [{'key': KEY, 'kind': kind, 'status': 'open'}]) == (f'open review entry ({kind})', False), kind
    abs_, journal, _ = setup(monkeypatch, queue=[{'key': KEY, 'kind': 'chapters', 'candidate': 'replaced_file', 'status': 'open'}])
    A.embed_new_books()
    assert not abs_.posts


def test_already_embedded_skips(monkeypatch):
    abs_, journal, _ = setup(monkeypatch)
    EN.mark_embedded(cfg, KEY)
    A.embed_new_books()
    assert not abs_.posts and not journal


def test_older_than_24h_skips(monkeypatch):
    abs_, journal, _ = setup(monkeypatch, it=item(hours=25))
    A.embed_new_books()
    assert not abs_.posts and not journal
    assert EN.why_not(KEY, item(hours=25), {}, {}, [])[1] is True  # final: never again


def test_switch_off_or_not_quick_does_nothing(monkeypatch):
    abs_, journal, _ = setup(monkeypatch, on=False)
    A.embed_new_books()
    assert not abs_.posts and not journal
    abs_, journal, _ = setup(monkeypatch, quick=False)  # a manual / scheduled run never embeds
    A.embed_new_books()
    assert not abs_.posts and not journal


def test_dry_run_does_nothing(monkeypatch):
    abs_, journal, _ = setup(monkeypatch, dry=True)
    A.embed_new_books()
    assert not abs_.posts and not journal
    assert A.embed_clears_subtitle(KEY, item(), 'B000000001') is False


def test_busy_abs_or_lock_waits(monkeypatch):
    abs_, journal, _ = setup(monkeypatch, tasks={'tasks': [{'action': 'scan', 'isFinished': False}]})
    A.embed_new_books()
    assert not abs_.posts
    abs_, journal, _ = setup(monkeypatch)
    open(os.path.join(cfg, 'lock'), 'w').close()
    try: A.embed_new_books()
    finally: os.remove(os.path.join(cfg, 'lock'))
    assert not abs_.posts
    assert EN.lock_state('/nonexistent_dir_p45/lock') == 'invisible'  # not mounted: the check is skipped


def test_errors_retry_at_most_three_times(monkeypatch):
    abs_, journal, _ = setup(monkeypatch, task_failed=True)
    for _ in range(4): A.embed_new_books()
    assert len(embeds(abs_)) == 3 and not scans(abs_) and not journal  # failed task: no rescan, given up after 3
    t = json.load(open(os.path.join(cfg, 'cache', 'embed_tries.json')))[KEY]
    assert t['n'] == 3 and 'ffmpeg failed' in t['error']
    abs_, journal, _ = setup(monkeypatch, embed_code=500)
    A.embed_new_books()
    assert len(embeds(abs_)) == 1 and not scans(abs_)


def test_book_with_error_result_not_embedded(monkeypatch):
    abs_, journal, _ = setup(monkeypatch)
    A.RESULTS[KEY] = {'run': A.RUN_ID, 'status': 'error'}
    A.embed_new_books()
    assert not abs_.posts


# ------------------------------------------------------------------ the file_tag_subtitle guard
def test_guard_clears_subtitle_then_embeds_when_on(monkeypatch):
    abs_, journal, writes = setup(monkeypatch, it=item(subtitle='Wrong Sub'))
    assert A.embed_clears_subtitle(KEY, abs_.it, 'B000000001') is True  # the guard lets the clear through
    assert A.EMBED_JOBS[KEY] == {'clear_subtitle': True}
    # an ABS scan restored the subtitle from the tag before the run's end: cleared again (journaled write), then embedded
    A.embed_new_books()
    assert writes == [({'subtitle': ''}, 'embed_subtitle')] and abs_.it['media']['metadata']['subtitle'] == ''
    assert len(embeds(abs_)) == 1 and journal[-1][3] == 'file_tags' and journal[-1][5]['subtitle_cleared'] is True


def test_guard_keeps_subtitle_when_off_or_not_eligible(monkeypatch):
    setup(monkeypatch, on=False)
    assert A.embed_clears_subtitle(KEY, item(subtitle='S'), 'B000000001') is False
    setup(monkeypatch)
    assert A.embed_clears_subtitle(KEY, item(subtitle='S', hours=30), 'B000000001') is False  # old book: files on the array
    assert A.embed_clears_subtitle(KEY, item(subtitle='S', asin=''), '') is False               # no ASIN: no embed in this run
    assert A.embed_clears_subtitle(KEY, item(subtitle='S', asin=''), 'B000000009') is True      # ASIN written by this run counts
    assert not A.EMBED_JOBS or KEY in A.EMBED_JOBS


def test_guard_source_wiring():
    src = open(os.path.join(ROOT, 'abs_ratings.py'), encoding='utf-8').read()
    g = src[src.index("file_tag_subtitle(item_data) \\\n                            and embed_clears_subtitle(key, item_data, abs_updates.get('asin') or asin):"):]
    assert g.index("elif 'subtitle' in abs_updates and not abs_updates['subtitle'] and meta.get('subtitle') and file_tag_subtitle(item_data):") < 900
    assert "abs_updates.pop('subtitle')" in g[:1600]  # the old guard stays for the other cases
    m = src[src.index('def main():'):]
    assert m.index('abs_series.run(') < m.index('ebook_meta.run_task(sys_.modules[__name__], EBOOK_LIBRARY_IDS, os.path.join(SCRIPT_DIR, \'ebook_state.json\'), EBOOK_PER_RUN') < m.rindex('embed_step1330(')  # F1330


# ------------------------------------------------------------------ web UI: switch + quick mode retries
def test_setting_and_quick_run_env():
    f = next(x for x in core.FIELDS if x[0] == 'EMBED_NEW_BOOKS')
    assert f[2] == 'bool' and f[3] is True and core.DEFAULTS['EMBED_NEW_BOOKS'] is True and 'EMBED_NEW_BOOKS' in core.SCRIPT_KEYS
    assert core.script_env({'EMBED_NEW_BOOKS': False})['EMBED_NEW_BOOKS'] == 'false'
    src = open(os.path.join(ROOT, 'webui', 'core.py'), encoding='utf-8').read()
    assert "if kind == 'full' and trigger == 'quick': extra['QUICK_RUN'] = 'true'" in src


def _poll(monkeypatch, it, s_extra=None, queue=None, tasks=None):
    started = []

    class Run:
        def running(self): return False
        def start(self, kind, **kw): started.append((kind, kw.get('only_items'), kw.get('trigger'))); return 'id', None

    def get(s, path, timeout=10):
        if path == '/api/tasks': return R(js=tasks or {'tasks': [], 'queuedTaskData': {}})
        return R(js={'results': [it]})
    for f in ('embedded.json', 'cache/embed_tries.json'):
        try: os.remove(os.path.join(cfg, f))
        except OSError: pass
    json.dump({KEY: 'x'}, open(os.path.join(cfg, 'rating_history.json'), 'w'))  # checked already
    json.dump(queue or [], open(os.path.join(cfg, 'review_queue.json'), 'w'))
    monkeypatch.setattr(core, 'RUNNER', Run())
    monkeypatch.setattr(core, 'abs_get', get)
    monkeypatch.setattr(EN, 'listening1795', lambda *a, **k: set())  # F1851: nobody listens
    monkeypatch.setattr(core, 'full_items3612', lambda s, ids: {i: it for i in ids}); monkeypatch.setattr(EN, 'place_why_not3612', lambda *a, **k: None)  # F3612: its files may be written now
    monkeypatch.setattr(EN, 'LOCK_FILE', os.path.join(cfg, 'lock'))
    monkeypatch.setitem(core._quick, 'embed', {})
    s = {'QUICK_MODE_MINUTES': 5, 'LIBRARY_IDS': 'lib', 'DRY_RUN': False, 'EMBED_NEW_BOOKS': True, 'MATCH_CHAPTERS': False, **(s_extra or {})}
    core._quick['t'] = 0; core.quick_poll(s)
    return started


def test_quick_mode_starts_embed_run_when_ready(monkeypatch):
    assert _poll(monkeypatch, item()) == [('full', [KEY], 'quick')]


def test_quick_mode_waits_or_skips(monkeypatch):
    assert _poll(monkeypatch, item(asin='')) == []                                              # no ASIN yet
    assert _poll(monkeypatch, item(), queue=[{'key': KEY, 'kind': 'asin', 'status': 'open'}]) == []  # open review entry
    assert _poll(monkeypatch, item(hours=25)) == []                                             # older than 24 h
    assert _poll(monkeypatch, item(), s_extra={'EMBED_NEW_BOOKS': False}) == []                 # switch off
    assert _poll(monkeypatch, item(), s_extra={'DRY_RUN': True}) == []                          # test run
    assert _poll(monkeypatch, item(), tasks={'tasks': [{'isFinished': False}]}) == []           # ABS busy


def test_quick_mode_already_embedded_and_retry_limit(monkeypatch):
    started = _poll(monkeypatch, item())
    assert started
    for _ in range(EN.MAX_TRIES):  # the run did not embed (keeps failing before the embed): at most MAX_TRIES starts per book
        core._quick['t'] = 0; core.quick_poll({'QUICK_MODE_MINUTES': 5, 'LIBRARY_IDS': 'lib', 'DRY_RUN': False, 'EMBED_NEW_BOOKS': True})
    assert core._quick['embed'][KEY] == EN.MAX_TRIES
    EN.mark_embedded(cfg, KEY)
    core._quick['embed'] = {}
    n = len(started)
    core._quick['t'] = 0; core.quick_poll({'QUICK_MODE_MINUTES': 5, 'LIBRARY_IDS': 'lib', 'DRY_RUN': False, 'EMBED_NEW_BOOKS': True})
    assert len(started) == n  # embedded: no run


def test_undo_skips_embed_entries():
    src = open(os.path.join(ROOT, 'abs_undo.py'), encoding='utf-8').read()
    assert "if e['field'] == 'file_tags':" in src


# ------------------------------------------------------------------ review 2026-12-06 (p46)
def test_kept_subtitle_is_never_embedded_in_this_run(monkeypatch):
    abs_, journal, _ = setup(monkeypatch, it=item(subtitle='Wrong Sub'))
    A.EMBED_JOBS[KEY] = {'kept_subtitle': True}  # the guard kept the file-tag subtitle (book was not eligible at that moment)
    A.embed_new_books()
    assert not abs_.posts and not journal and not os.path.exists(os.path.join(cfg, 'embedded.json'))
    src = open(os.path.join(ROOT, 'abs_ratings.py'), encoding='utf-8').read()
    g = src[src.index("logging.info(\"        ℹ️ Subtitle not cleared: the audio file has it as tag, ABS's scan would restore it\")"):][:600]
    assert "EMBED_JOBS.setdefault(key, {})['kept_subtitle'] = True" in g


def _not_failed():
    return not os.path.exists(os.path.join(cfg, 'cache', 'embed_tries.json')) or KEY not in json.load(open(os.path.join(cfg, 'cache', 'embed_tries.json')))


def test_failed_rescan_counts_as_embedded(monkeypatch):
    for kw in ({'scan_code': 500}, {'scan_raise': True}):
        abs_, journal, _ = setup(monkeypatch, **kw)
        A.embed_new_books(); A.embed_new_books()
        assert len(embeds(abs_)) == 1, kw  # never a second embed (it would replace ABS's backup of the original file)
        assert KEY in json.load(open(os.path.join(cfg, 'embedded.json'))) and _not_failed() and journal[-1][3] == 'file_tags'


def test_task_timeout_counts_as_embedded_without_rescan(monkeypatch):
    abs_, journal, _ = setup(monkeypatch, task_hangs=True)
    t = iter(range(0, 10 ** 6, 600))
    assert EN.embed_book(A.abs_session, A.ABS_URL, IID, sleep=lambda s_: None, monotonic=lambda: next(t))[0] is True
    assert not scans(abs_)
    abs_, journal, _ = setup(monkeypatch, task_hangs=True)
    monkeypatch.setattr(EN, 'TASK_WAIT_SEC', 0)
    A.embed_new_books()
    assert len(embeds(abs_)) == 1 and not scans(abs_) and KEY in json.load(open(os.path.join(cfg, 'embedded.json'))) and _not_failed()


def test_embed_book_results():
    abs_ = FakeABS(item()); assert EN.embed_book(abs_, 'http://x', IID, sleep=lambda s_: None) == (True, None)
    abs_ = FakeABS(item(), embed_code=403); assert EN.embed_book(abs_, 'http://x', IID, sleep=lambda s_: None)[0] is False
    abs_ = FakeABS(item(), task_failed=True); r_ = EN.embed_book(abs_, 'http://x', IID, sleep=lambda s_: None)
    assert r_[0] is False and 'ffmpeg failed' in r_[1] and not scans(abs_)


def test_refresh_chapter_fingerprints_helper(tmp_path):
    import chapter_audio as CA
    for it in (item(), {'media': {'size': 5, 'duration': None}}, {}, None):
        assert EN.file_print(it) == CA.file_print(it) == core.file_print(it)
    d = str(tmp_path); os.makedirs(os.path.join(d, 'cache'))
    json.dump({KEY: '1000|3600', 'lib_other': '7|7'}, open(EN.chapter_files_path(d), 'w'))

    class S:
        def get(self, url, **k):
            if url.endswith('/api/items/bad'): raise ConnectionError('x')
            return R(js=item(size=1100))
    out = EN.refresh_chapter_fingerprints(S(), 'http://x', d, [KEY, KEY, 'lib_bad'], dry=True, log=lambda m: None)
    assert out == {'changed': 1, 'same': 0, 'failed': 1} and json.load(open(EN.chapter_files_path(d)))[KEY] == '1000|3600'  # dry: unchanged
    out = EN.refresh_chapter_fingerprints(S(), 'http://x', d, [KEY], log=lambda m: None)
    assert out['changed'] == 1 and json.load(open(EN.chapter_files_path(d))) == {KEY: '1100|3600', 'lib_other': '7|7'}
    assert EN.refresh_chapter_fingerprints(S(), 'http://x', d, [KEY], log=lambda m: None) == {'changed': 0, 'same': 1, 'failed': 0}


def test_f528_failed_task_not_listed_counts_as_failure():
    """F528 (round 66): real ABS drops a failed task from /api/tasks at once - unchanged files = failure"""
    import embed_new as EN_
    class S:
        def __init__(s): s.n = 0
        def get(s, url, **k):
            if url.endswith('/api/tasks'): return R(js={'tasks': [], 'queuedTaskData': {}})
            return R(js={'media': {'audioFiles': [{'metadata': {'path': '/a.m4b', 'mtimeMs': 1, 'size': 5}}]}})
        def post(s, url, **k): return R(200, {})
    t = [0]
    ok, msg = EN_.embed_book(S(), 'http://x', IID, sleep=lambda s_: t.__setitem__(0, t[0] + s_), monotonic=lambda: t[0])
    assert ok is False and 'unchanged' in msg
