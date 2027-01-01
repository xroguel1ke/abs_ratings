"""F3612 ('Fairest', 2027-01-01: proven and embedded at 05:20, its file lay on the hard disks): audio files on the hard disks are read and written 02:00 - 04:00 only. Who waits for it is not lost."""
import json, os, time
from datetime import datetime
import pytest
import test_embed_new as T
import test_f1795_embed_again as B
import test_behaviour_r134 as R134
import abs_ratings as A, chapter_audio as CA, embed_new as EN
from test_f1795_embed_again import env, book  # noqa: F401
from webui import core

cfg, KEY, IID = T.cfg, T.KEY, T.IID
REFINE = os.path.join(cfg, 'cache', 'chapter_refine.json')
HOUR = EN.mover_time1795  # (the fixture env replaces it)


@pytest.fixture(autouse=True)
def clean():
    def rm(): [os.remove(f) for f in (EN.waits_file(cfg), EN.waits_copy(cfg), REFINE) if os.path.exists(f)]
    rm(); yield; rm()


def waits(): return EN.load(EN.waits_file(cfg))
def at(day, h, m=0): return datetime(2027, 1, day, h, m)  # 2027-01-04 is a Monday


@pytest.fixture
def clock(env, monkeypatch):
    """env with the real hours: clock[0] is the time place_why_not3612 sees."""
    monkeypatch.setattr(EN, 'mover_time1795', HOUR); now, real = [at(5, 14)], EN.place_why_not3612
    monkeypatch.setattr(EN, 'place_why_not3612', lambda key, item, data_dir, now_=None: real(key, item, data_dir, now[0])); env.start(first=False); return now


@pytest.mark.parametrize('h, free', [(0, True), (1, False), (3, False), (5, False), (6, True), (14, True)])
def test_on_the_cache_disk(env, clock, h, free): clock[0] = at(5, h); env.run(); assert env.n() == free and (KEY in waits()) is not free


@pytest.mark.parametrize('when, free', [(at(5, 14), False), (at(5, 1, 59), False), (at(5, 2), True), (at(5, 3, 59), True), (at(5, 4), False), (at(4, 2, 29), False), (at(4, 2, 30), True), (at(4, 1, 30), False)])
def test_on_the_hard_disks(env, clock, when, free): env.file.unlink(); clock[0] = when; env.run(); assert env.n() == free and (KEY in waits()) is not free


def test_by_day_it_waits_and_comes_at_night_after_days(env, clock, caplog):
    caplog.set_level('INFO'); env.file.unlink()
    for _ in range(5): env.run()
    assert env.n() == 0 and 'its files lie on the hard disks: 02:00 - 04:00' in caplog.text and not EN.load(EN.tries_file(cfg))
    env.abs.it['addedAt'] = T.NOW_MS(24 * 4); env.run(); assert env.n() == 0; clock[0] = at(8, 3); env.run(); assert env.n() == 1 and not waits()


def test_only_a_part_there_or_another_size(env, clock):
    env.file.write_bytes(b'12345678'); env.run(); assert env.n() == 0 and KEY in waits(); clock[0] = at(5, 3); env.run(); assert env.n() == 0
    env.file.write_bytes(b'1234567'); clock[0] = at(5, 7); env.run(); assert env.n() == 1


def test_without_the_pool_it_counts_as_on_the_disks(env, clock, monkeypatch): monkeypatch.setattr(CA, 'CACHE_BOOKS_ROOT', '/none'); env.run(); assert env.n() == 0; clock[0] = at(5, 2, 30); env.run(); assert env.n() == 1


def test_the_window_closes_while_it_waits_for_a_scan(env, clock, monkeypatch):
    env.file.unlink(); clock[0] = at(5, 3, 50); monkeypatch.setattr(A, 'wait_for_abs_scan', lambda *a, **k: clock.__setitem__(0, at(5, 4, 5))); env.run(); assert env.n() == 0 and KEY in waits()


def test_the_chapters_come_first(env, clock):
    env.file.unlink(); clock[0] = at(5, 3); note = lambda why, ts: (os.makedirs(os.path.dirname(REFINE), exist_ok=True), json.dump({KEY: {'why': why, 'ts': ts}}, open(REFINE, 'w')))
    note(EN.NIGHT3612, clock[0].timestamp() - 9 * 3600); env.run(); assert env.n() == 0 and KEY in waits()
    note(EN.NIGHT3612, clock[0].timestamp() - 4 * 86400); env.run(); assert env.n() == 1   # the check never got to it


def test_other_entries_of_that_list_hold_nothing(env, clock): env.file.unlink(); clock[0] = at(5, 3); os.makedirs(os.path.dirname(REFINE), exist_ok=True); json.dump({KEY: {'why': 'length matches Audible', 'ts': clock[0].timestamp()}}, open(REFINE, 'w')); env.run(); assert env.n() == 1


def test_the_web_ui_waits_without_a_count(env, clock, monkeypatch):
    env.file.unlink(); started = []; full = [True]; json.dump({KEY: [1]}, open(os.path.join(cfg, 'rating_history.json'), 'w')); B.write('embedded.json', {})
    class Run:
        def running(self): return False
        def start(self, kind, **kw): started.append(kw.get('only_items')); return 'id', None
    lst = {**env.abs.it, 'media': {k: v for k, v in env.abs.it['media'].items() if k != 'audioFiles'}}  # a listing names no files
    monkeypatch.setattr(core, 'RUNNER', Run()); monkeypatch.setattr(core, 'abs_get', lambda s, p, timeout=10: T.R(js=env.who(p) or ({'tasks': []} if 'tasks' in p else {'results': [lst]})))
    monkeypatch.setattr(core.requests, 'post', lambda url, **k: T.R(200 if full[0] else 500, {'libraryItems': [env.abs.it]})); monkeypatch.setitem(core._quick, 'embed', {KEY: 2})
    def poll(): core._quick['t'] = 0; core.quick_poll({'QUICK_MODE_MINUTES': 5, 'LIBRARY_IDS': 'lib', 'DRY_RUN': False, 'EMBED_NEW_BOOKS': True, 'MATCH_CHAPTERS': False, 'ABS_URL': 'http://x', 'API_TOKEN': 't'}); return started
    try:
        for _ in range(5): assert not poll()
        assert KEY in waits() and not core._quick['embed']; lst['addedAt'] = T.NOW_MS(60); assert not poll(); clock[0] = at(6, 2, 40); full[0] = False; assert not poll(); full[0] = True; assert poll() == [[KEY]]
    finally: os.remove(os.path.join(cfg, 'rating_history.json'))


@pytest.mark.parametrize('kind', ['full', 'chapters'])
@pytest.mark.parametrize('hour, flag', [(1, 'CACHE'), (2, 'NIGHT'), (3, 'NIGHT'), (4, 'CACHE'), (14, 'CACHE')])
def test_quick_runs_have_the_audio_rule(monkeypatch, kind, hour, flag):
    e = R134._runner_env(monkeypatch, hour, kind, trigger='quick', label='Quick mode: 1 new book(s)'); assert [f for f in ('CACHE', 'NIGHT') if e.get(f'CHAPTER_{f}_ONLY') == 'true'] == [flag] and 'QUICK_COVERS' not in e


def test_a_cover_retry_says_so(monkeypatch): assert R134._runner_env(monkeypatch, 14, 'full', trigger='quick', label='Quick mode: cover retry for 1 book(s)')['QUICK_COVERS'] == 'true'


def test_one_window_everywhere():
    assert CA.AUDIO_WINDOW == (2, 4) and [h for h in range(24) if CA.audio_window_open(at(5, h))] == [2, 3] and [h for h in range(24) if HOUR(at(5, h))] == [1, 2, 3, 4, 5]
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    for f in ('webui/core.py', 'abs_ratings.py', 'chapter_check.py', 'folder_covers.py', 'graphic_audio.py'): s = open(os.path.join(root, f), encoding='utf-8').read(); assert '< 6)' not in s and '02:00-06:00' not in s, f
    s = open(os.path.join(root, 'abs_ratings.py'), encoding='utf-8').read(); assert s.count('refine_update712(add={key: EN.NIGHT3612})') == 3


def test_covers_in_the_folders_start_no_job_after_four(monkeypatch):
    started = []; monkeypatch.setattr(core, 'RUNNER', type('R', (), {'running': lambda s: False, 'start': lambda s, *a, **k: started.append(a)})()); monkeypatch.setattr(core, '_load_json', lambda p, d: [] if isinstance(d, list) else {})
    import ebook_content as EC, folder_covers
    monkeypatch.setattr(EC, 'night', lambda now=None: True); monkeypatch.setattr(EC, 'open_work', lambda st: False); monkeypatch.setattr(folder_covers, 'open_work', lambda st: True); monkeypatch.setattr(core, 'next_run_time', lambda s: None)
    f = os.path.join(core.CONFIG_DIR, EC.FILE); had = os.path.exists(f); had or open(f, 'w').write('{}')
    class D(datetime):
        @classmethod
        def now(cls, tz=None): return cls.fromtimestamp(t[0])
    t = [0]; monkeypatch.setattr(core, "datetime", D); monkeypatch.setattr(core.time, "time", lambda: t[0])
    try:
        for h, n in ((4, 0), (3, 1)): core._texts.update(next=0, off="", open=(None, False)); t[0] = datetime(2027, 1, 5, h, 10).timestamp(); core.texts_poll({'EBOOK_LIBRARY_IDS': 'e', 'QUICK_MODE_MINUTES': 0}); assert len(started) == n
    finally:
        core._texts.update(next=0, off='', open=(None, False))
        if not had: os.remove(f)
