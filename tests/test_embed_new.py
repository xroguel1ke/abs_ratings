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
    def __init__(self, it, tasks=None, embed_code=200, task_failed=False):
        self.it, self.posts, self.tasks, self.embed_code, self.task_failed = it, [], tasks, embed_code, task_failed
        self.embedded = False
    def get(self, url, **k):
        if url.endswith('/api/tasks'):
            if self.tasks is not None: return R(js=self.tasks)
            t = [{'action': 'embed-metadata', 'data': {'libraryItemId': IID}, 'isFinished': True, 'isFailed': self.task_failed,
                  'error': 'ffmpeg failed' if self.task_failed else None}] if self.embedded else []
            return R(js={'tasks': t, 'queuedTaskData': {}})
        if f'/api/items/{IID}' in url:
            if self.embedded: self.it['media']['size'] = 1100  # the rewritten file
            return R(js=self.it)
        raise AssertionError(url)
    def post(self, url, **k):
        self.posts.append((url, k.get('params')))
        if 'embed-metadata' in url: self.embedded = self.embed_code == 200; return R(self.embed_code)
        return R(200, {'result': 'UPDATED'})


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
    assert abs_.posts[0][1] == {'forceEmbedChapters': '1', 'backup': '1'}
    assert KEY in json.load(open(os.path.join(cfg, 'embedded.json')))
    (iid, key, title, field, old, new, source), = journal
    assert (field, source, new['asin'], new['backup']) == ('file_tags', 'embed', 'B000000001', True)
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
    # closed / other kinds do not block
    assert EN.why_not(KEY, item(), {}, {}, [{'key': KEY, 'kind': 'series', 'status': 'accepted'}, {'key': KEY, 'kind': 'chapters', 'status': 'open'}]) is None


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
    assert m.index('embed_new_books()') < m.index('refresh_own_fingerprints()') and m.index('abs_series.run(') < m.index('embed_new_books()')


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
