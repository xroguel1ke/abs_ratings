"""F128 (user 2026-12-01): a genre / tag removed on the review list is remembered in user_drops.json and leaves the list.
Run: python -m pytest tests/test_webui_outliers.py"""
import os, sys, tempfile

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, ROOT)
import webui.core as C  # noqa: E402


def test_user_drop_and_decision():
    C._save_json(os.path.join(C.CONFIG_DIR, 'merge_review.json'), {'outliers': [{'id': 'outlier|L|1|youngadult'}, {'id': 'outlier|L|1|tiein'}]})
    C.add_user_drop('L_1', 'genres', 'Young Adult'); C.add_user_drop('L_1', 'genres', 'young adult'); C.add_user_drop('L_1', 'tags', 'Tie-In')
    assert C._load_json(os.path.join(C.CONFIG_DIR, 'user_drops.json'), {}) == {'L_1': {'genres': ['youngadult'], 'tags': ['Tie-In']}}
    C.set_decision('outlier|L|1|youngadult', 'removed')
    assert [x['id'] for x in C.review()['outliers']] == ['outlier|L|1|tiein']


def test_dashboard_tile_counts_outliers():
    """F129: the dashboard tile 'Other' left out F128's outlier list."""
    import inspect, webui.app as W
    assert "len(rv.get('outliers') or [])" in inspect.getsource(W.dashboard)


def test_save_json_uses_its_own_temp_name(tmp_path):
    """F132: one temp file name per process and thread."""
    import inspect
    assert "path + '.tmp'" not in inspect.getsource(C._save_json)
    p = str(tmp_path / 'y.json'); C._save_json(p, {'b': 2})
    assert C._load_json(p, None) == {'b': 2} and [f.name for f in tmp_path.iterdir()] == ['y.json']


def test_broken_settings_are_never_replaced_by_defaults():
    """F133: an unreadable settings.json was replaced by the defaults (missing secret key -> save); background saves did the same."""
    p = C.SETTINGS_FILE
    open(p, 'w').write('{"ABS_URL": "http://abs", "secret_key": "x"')  # cut off
    s = C.load_settings()
    assert s['secret_key'] and open(p).read() == '{"ABS_URL": "http://abs", "secret_key": "x"'
    assert any(f.startswith('settings.json.broken-') for f in os.listdir(C.CONFIG_DIR))
    C.save_settings(dict(s, scan_form={}))  # background save: skipped
    assert open(p).read() == '{"ABS_URL": "http://abs", "secret_key": "x"'
    C.save_settings(dict(s, ABS_URL='http://new'), force=True)  # your own save
    assert C.load_settings()['ABS_URL'] == 'http://new'


def test_unreadable_decision_files_are_not_wiped(tmp_path, monkeypatch):
    """F134: a decision file that could not be read counted as empty - the next decision replaced all earlier ones."""
    import pytest
    p = str(tmp_path / 'd.json')
    open(p, 'w').write('{"a": 1, "b"')  # broken JSON
    assert C._load_json(p, {}) == {} and os.path.exists(p + '.broken-' + __import__('datetime').datetime.now().strftime('%Y%m%d'))
    C._save_json(p, {'c': 3})  # the broken file was copied aside: writing is allowed
    q = str(tmp_path / 'e.json'); open(q, 'w').write('{"x": 1}')
    real_open = open
    def bad_open(f, *a, **k):
        if f == q and (not a or 'r' in a[0]): raise PermissionError('I/O')
        return real_open(f, *a, **k)
    monkeypatch.setattr('builtins.open', bad_open)
    assert C._load_json(q, {}) == {}
    with pytest.raises(RuntimeError): C._save_json(q, {'only': 1})
    monkeypatch.setattr('builtins.open', real_open)
    assert C._load_json(q, {}) == {'x': 1}
    C._save_json(q, {'x': 1, 'y': 2})


def test_planned_change_files_of_web_actions_are_unique():
    """F137: book page / review list / series page actions named their planned-changes file to the second - two clicks in one second
    shared one file (the second overwrote the first before its apply read it)."""
    src = open(os.path.join(ROOT, 'webui', 'app.py'), encoding='utf-8').read()
    assert "strftime('%Y%m%d-%H%M%S')\n" not in src.replace("  # F137", "\n# F137") and src.count("%H%M%S-%f')") >= 7


def test_failing_helper_never_stops_the_schedule(monkeypatch):
    """F138: the next scheduled scan was planned after start_pending / quick_poll / weekly_summary - a helper that kept raising stopped it."""
    import inspect
    src = inspect.getsource(C.scheduler_loop)
    assert src.index('planned = nxt') < src.index('weekly_summary(s)') and "('Weekly summary', lambda: weekly_summary(s))" in src


def test_weekly_summary_retries_at_most_hourly(monkeypatch):
    """F139: a failing weekly send re-read the whole journal every 20 s all Monday."""
    import datetime as dt
    class D(dt.datetime):
        @classmethod
        def now(cls, tz=None): return dt.datetime(2026, 11, 30, 9, 0)  # a Monday
    monkeypatch.setattr(C, 'datetime', D)
    calls = []
    monkeypatch.setattr(C, 'notify', lambda *a, **k: calls.append(1) or False)
    monkeypatch.setattr(C, 'open_queue', lambda: [])
    C._WEEKLY_TRY['t'] = 0.0
    s = {'notify_events': ['weekly'], 'weekly_sent': ''}
    C.weekly_summary(s); C.weekly_summary(s); C.weekly_summary(s)
    assert len(calls) == 1


def test_run_end_never_leaves_the_runner_busy():
    """F143: a failing save at the run end (F134 refuses runs.json it could not read) left RUNNER.current set - no scan could start."""
    import inspect
    src = inspect.getsource(C.RunManager._wait)
    assert "if self.current is run: self.current = None" in src  # F198
    assert "except (OSError, RuntimeError): pass" in inspect.getsource(C.calendar_sync)


def test_page_reads_never_raise_on_a_refused_save():
    """F144: coverage trend and the stale-run cleanup save on every page view - a save F134 refuses must not break the pages."""
    import inspect
    assert "except (OSError, RuntimeError): pass  # F144" in inspect.getsource(C.coverage)
    assert "except (OSError, RuntimeError): pass  # F144" in inspect.getsource(C.RunManager._reconcile)


def test_results_read_once_per_request(monkeypatch):
    """I2: results.json (10+ MB) was read 5 times per dashboard view."""
    from flask import Flask
    n = []
    real = C._load_json
    monkeypatch.setattr(C, '_load_json', lambda p, d: (n.append(p) if p.endswith('results.json') else None) or real(p, d))
    with Flask('t').test_request_context('/'):
        C.results(); C.results(); C.results()
    assert len(n) == 1
    C.results(); C.results()  # outside a request: as before
    assert len(n) == 3


def test_history_is_cached_until_the_journal_changes(monkeypatch):
    """I3: the history page re-read all journal lines on every view."""
    import json as J
    p = os.path.join(C.CONFIG_DIR, 'changes.jsonl')
    open(p, 'w', encoding='utf-8').write(J.dumps({'run': 'r1', 'item': 'i', 'field': 'title', 'ts': '2026-12-01T10:00:00'}) + '\n')
    C._HISTORY_CACHE.update(sig=None, out=None)
    n = []; real = C._history_read
    monkeypatch.setattr(C, '_history_read', lambda: n.append(1) or real())
    a = C.history(); b = C.history()
    assert len(n) == 1 and a == b and a[0]['changes'] == 1
    open(p, 'a', encoding='utf-8').write(J.dumps({'run': 'r2', 'item': 'i', 'field': 'title', 'ts': '2026-12-01T11:00:00'}) + '\n')
    c = C.history()
    assert len(n) == 2 and len(c) == 2


def test_book_page_series_uses_the_scan_rules():
    """F149: the book page showed Audible's raw series name ('The Ten Realms: A Military Portal Fantasy LitRPG Series') - 'Take Audible'
    would write back what the scan removes."""
    import inspect
    assert "'name': _ssf(x.get('title'))" in inspect.getsource(C.book_detail)


def test_undone_ids_survive_a_broken_line():
    """F153: one broken line in undone.jsonl emptied the whole undone set (history showed undone changes as open)."""
    p = os.path.join(C.CONFIG_DIR, 'undone.jsonl')
    open(p, 'w', encoding='utf-8').write('{"id": "a"}\n{"id": "b\n{"id": "c"}\n')
    assert C._undone_ids() == {'a', 'c'}


def test_whatsnew_counts_only_newer_changes():
    """I9: 'since your last visit' parsed the whole journal; the time stamp is read from the text first - same counts."""
    import json as J
    import webui.app as W
    p = os.path.join(C.CONFIG_DIR, 'changes.jsonl')
    with open(p, 'w', encoding='utf-8') as f:
        for ts, field in (('2026-11-01T10:00:00+00:00', 'title'), ('2026-12-01T12:00:00+00:00', 'title'), ('2026-12-01T13:00:00+00:00', 'description')):
            f.write(J.dumps({'run': 'r', 'ts': ts, 'key': 'L_' + ts, 'field': field}) + '\n')
    C.save_settings(dict(C.load_settings(), must_change_password=False), force=True)
    c = W.app.test_client()
    with c.session_transaction() as s: s['auth'] = True
    j = c.get('/api/whatsnew?since=2026-12-01T00:00:00').get_json()
    assert j['changes'] == 1 and j['books'] == 1


def test_list_selection_finds_the_library_of_a_bare_item_id(monkeypatch):
    """F154: a bare item id in the scan list always got the first library."""
    monkeypatch.setattr(C, 'results', lambda: {'L2_11111111-2222-3333-4444-555555555555': {'title': 'X'}})
    keys, _ = C.select_items({'LIBRARY_IDS': 'L1,L2'}, 'list', '11111111-2222-3333-4444-555555555555\n99999999-2222-3333-4444-555555555555')
    assert keys == ['L2_11111111-2222-3333-4444-555555555555', 'L1_99999999-2222-3333-4444-555555555555']


def test_api_status_reads_the_newest_logs_by_time(monkeypatch, tmp_path):
    """F155: the 'newest' run logs were sorted by name ('run_goodreads-...' before 'run_20261201-...')."""
    import time as T_
    monkeypatch.setattr(C, 'LOG_DIR', str(tmp_path))
    old, new = tmp_path / 'run_goodreads-1.log', tmp_path / 'run_20261201-100000.log'
    old.write_text('Hardcover daily limit left: 11 (x)', encoding='utf-8'); new.write_text('Hardcover daily limit left: 4999 (x)', encoding='utf-8')
    os.utime(old, (T_.time() - 3600, T_.time() - 3600))
    assert C.api_status()['hc_left'] == 4999


def test_run_progress_incremental_equals_full_read(tmp_path):
    """I10: the run log is parsed incrementally - the numbers equal a fresh full read."""
    lines = ['2026-12-01 10:00:0%d,1 - INFO - (%d/10) [ETA: 1m] Book %d [ASIN: B0%08d] (Try 1/5)\n' % (i, i, i, i) for i in range(1, 9)]
    lines += ['2026-12-01 10:00:09,1 - INFO -         -> ✅ SUCCESS on www.audible.com\n', '2026-12-01 10:00:09,1 - INFO -   -> Title: x\n']
    p = tmp_path / 'run_x.log'; p.write_text('', encoding='utf-8')
    for l in lines:
        with open(p, 'a', encoding='utf-8') as f: f.write(l)
        C._prog_cache.clear(); C.run_progress(str(p))
    C._prog_cache.clear(); a = C.run_progress(str(p))
    C._prog_cache.clear(); C._prog_state.clear(); b = C.run_progress(str(p))
    a.pop('finish', None); b.pop('finish', None)
    assert a == b and a['n'] == 8 and a['audible_found'] == 1 and a['titles'] == 1


def test_run_start_survives_a_refused_save():
    """F156: a refused runs.json save at the start (F134) kept the run's waiter from starting."""
    import inspect
    src = inspect.getsource(C.RunManager.start)
    assert "try: self._save_run(run)" in src and src.index("try: self._save_run(run)") < src.index("threading.Thread(target=self._wait")


def test_nicety_caches_never_break_book_page_or_quick_mode():
    """F157: the book page's Audible cache and quick mode's fingerprint save could raise RuntimeError (F134) - both are niceties."""
    import inspect
    assert "except (OSError, RuntimeError): pass  # F157" in inspect.getsource(C.book_detail)
    assert "except (OSError, RuntimeError): pass  # (never in the way of the new books" in inspect.getsource(C.quick_poll)


def test_quick_mode_retries_a_failed_cover(monkeypatch, tmp_path):
    """User 2026-12-01: a failed cover download is retried by quick mode (10 min / 1 h / 6 h), once per failed try."""
    import json as J, time as T_
    from datetime import datetime as D, timedelta as TD, timezone as TZ
    monkeypatch.setattr(C, 'CONFIG_DIR', str(tmp_path)); monkeypatch.setattr(C, 'CHAPTER_FILES', str(tmp_path / 'cf.json'))
    old = (D.now(TZ.utc) - TD(minutes=11)).isoformat(timespec='seconds')
    (tmp_path / 'cover_retry.json').write_text(J.dumps({'L_a': {'n': 1, 'ts': old}, 'L_b': {'n': 1, 'ts': old}, 'L_c': {'n': 4, 'ts': old}}))
    (tmp_path / 'rating_history.json').write_text(J.dumps({'L_a': 1, 'L_b': 1, 'L_c': 1}))
    items = [{'id': 'a', 'media': {}}, {'id': 'b', 'media': {'coverPath': '/x.jpg'}}, {'id': 'c', 'media': {}}]
    class R:
        def json(self): return {'results': items}
    monkeypatch.setattr(C, 'abs_get', lambda *a, **k: R())
    monkeypatch.setattr(C.RUNNER, 'running', lambda: False)
    started = []
    monkeypatch.setattr(C.RUNNER, 'start', lambda kind, **k: started.append((kind, k.get('only_items'))) or ('x', None))
    C._quick.update(t=0, cover={})
    C.quick_poll({'QUICK_MODE_MINUTES': 5, 'LIBRARY_IDS': 'L'})
    assert started == [('full', ['L_a'])]        # b has a cover now, c is past its last retry
    C._quick['t'] = 0; started.clear()
    C.quick_poll({'QUICK_MODE_MINUTES': 5, 'LIBRARY_IDS': 'L'})
    assert started == []                          # the same failed try is not retried twice


def test_cover_retry_repeats_a_try_whose_run_ended_early(monkeypatch):
    """F160: a retry run that ended before the cover step blocked that try until a container restart."""
    import time as T_
    from datetime import datetime as D, timedelta as TD, timezone as TZ
    r = {'n': 1, 'ts': (D.now(TZ.utc) - TD(minutes=11)).isoformat(timespec='seconds')}
    C._quick['cover'] = {}
    assert C._cover_retry_due('k', r)
    C._quick['cover']['k'] = (1, T_.time(), 1)
    assert not C._cover_retry_due('k', r)                      # just started
    C._quick['cover']['k'] = (1, T_.time() - 3700, 1)
    assert C._cover_retry_due('k', r)                          # its run ended early: again after the next wait step
    C._quick['cover']['k'] = (1, T_.time() - 99999, 3)
    assert not C._cover_retry_due('k', r)                      # at most 3 starts per try


def test_quick_mode_records_why_it_did_not_start(monkeypatch, tmp_path):
    """I12: quick mode writes its last outcome (busy / listing failed / checked) to cache/quick_state.json."""
    import json as J
    monkeypatch.setattr(C, 'CONFIG_DIR', str(tmp_path)); monkeypatch.setattr(C, 'CHAPTER_FILES', str(tmp_path / 'cf.json'))
    monkeypatch.setattr(C.RUNNER, 'running', lambda: True)
    monkeypatch.setattr(C, 'other_script_pids', lambda own=None: [123])
    C._quick.update(t=0)
    C.quick_poll({'QUICK_MODE_MINUTES': 5, 'LIBRARY_IDS': 'L'})
    st = J.loads((tmp_path / 'cache' / 'quick_state.json').read_text())
    assert st['outcome'] == 'busy' and st['pids'] == [123]


def test_parallel_review_webui_batch():
    """F189-F200 (parallel review 2026-12-02)."""
    import inspect
    app_src = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'webui', 'app.py'), encoding='utf-8').read()
    assert "core.save_override(key, {'asin': '', 'goodreads': '', 'hardcover': '', 'identity': '', 'test': ''})" in app_src  # F189
    assert "cant_ += 1; continue" in app_src and "unread_ += 1; continue" in app_src  # F190 / F191
    assert "raw_.replace('Z', '+00:00')" in app_src and "core.drop_review_entry('languages', key)" in app_src  # F192 / F193
    assert "if kind in ('apply', 'undo'): dry = False" in inspect.getsource(C.RunManager.start)  # F194
    assert "LIBRARY_IDS" in inspect.getsource(C.GoodreadsBackground.wanted)  # F195
    assert "with _PROG_LOCK" in inspect.getsource(C.run_progress)  # F196
    assert "other_script_pids(None)" in inspect.getsource(C.RunManager.stop)  # F197


def test_runner_stop_without_own_process(monkeypatch):
    """F197: Stop with a run started outside the web UI raised AttributeError (self.proc None)."""
    r = C.RunManager()
    monkeypatch.setattr(C, 'other_script_pids', lambda own=None: [])
    assert r.stop() is False
