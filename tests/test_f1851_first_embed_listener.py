"""F1851: the FIRST embed of a new book waits while somebody listens to it (or ABS does not tell), costs no try and is done later, also after the 24 hours."""
import json, os, time
import pytest
import test_embed_new as T
import test_f1795_embed_again as B
import abs_ratings as A, embed_new as EN
from test_f1795_embed_again import env, book  # noqa: F401
from webui import core

cfg, KEY, IID = T.cfg, T.KEY, T.IID


@pytest.fixture(autouse=True)
def no_waits():
    def rm(): [os.remove(f) for f in (EN.waits_file(cfg), EN.waits_copy(cfg)) if os.path.exists(f)]
    rm(); yield; rm()


def waits(): return EN.load(EN.waits_file(cfg))


def test_an_open_session(env, caplog):
    caplog.set_level('INFO'); env.start(first=False); env.sessions = [{'libraryItemId': IID}]
    for _ in range(5): env.run()
    assert env.n() == 0 and KEY in waits() and not EN.load(EN.tries_file(cfg)) and 'somebody is listening to it' in caplog.text
    env.sessions = [{'libraryItemId': 'other'}]; env.run(); assert env.n() == 1 and not waits() and KEY in EN.load(EN.embedded_file(cfg))


def test_progress_younger_than_six_hours(env):
    env.start(first=False); env.progress = [{'libraryItemId': IID, 'lastUpdate': (time.time() - 5 * 3600) * 1000}]; env.run(); assert env.n() == 0
    env.progress[0]['lastUpdate'] = (time.time() - 7 * 3600) * 1000; env.run(); assert env.n() == 1


@pytest.mark.parametrize('part', ['/api/sessions/open', '/api/users', '/api/users/u2'])
def test_abs_does_not_answer(env, part):
    env.start(first=False); who = env.who; env.who = lambda url: {'error': 'x'} if url.endswith(part) else who(url); env.run(); assert env.n() == 0 and KEY in waits() and not EN.load(EN.tries_file(cfg))
    env.who = who; env.run(); assert env.n() == 1


def test_listened_to_for_days(env, monkeypatch):
    env.start(first=False); env.sessions = [{'libraryItemId': IID}]; env.run(); env.abs.it['addedAt'] = T.NOW_MS(24 * 5); env.run(); assert env.n() == 0
    env.sessions = []; monkeypatch.setattr(EN, 'mover_time1795', lambda now=None: True); env.run(); assert env.n() == 0 and KEY in waits()
    monkeypatch.setattr(EN, 'mover_time1795', lambda now=None: False); monkeypatch.setattr(EN, 'pool_share1795', lambda: (90, 10 ** 12)); env.run(); assert env.n() == 0
    monkeypatch.setattr(EN, 'pool_share1795', lambda: None); env.run(); assert env.n() == 1 and not waits()
    env.run(); assert env.n() == 1


def test_who_never_waited_is_too_old(env): env.start(book(hours=30), first=False); env.run(); assert env.n() == 0 and not waits()


def test_an_open_review_entry_still_blocks_a_late_one():
    it = T.item(hours=99); q = [{'key': KEY, 'kind': 'chapters', 'candidate': 'x', 'status': 'open'}]; w = {KEY: 'x'}; m = EN.mover_time1795; EN.mover_time1795 = lambda now=None: False
    try: assert EN.why_not(KEY, it, {}, {}, q, waits=w)[0].startswith('open review entry') and EN.why_not(KEY, it, {}, {}, [], waits=w) is None and EN.why_not(KEY, it, {}, {KEY: {'n': 3}}, [], waits=w)[1] and EN.why_not(KEY, it, {}, {}, [])[1]
    finally: EN.mover_time1795 = m


def test_the_web_ui_starts_no_run(env, monkeypatch):
    it = book(hours=5); json.dump({KEY: [1]}, open(os.path.join(cfg, 'rating_history.json'), 'w')); B.write('embedded.json', {}); started = []; heard = [{IID}]
    monkeypatch.setattr(core.RUNNER, 'running', lambda: False); monkeypatch.setattr(core.RUNNER, 'start', lambda kind, **k: started.append(k.get('only_items')))
    monkeypatch.setattr(core, 'abs_get', lambda s, p, timeout=10: T.R(js={'tasks': []} if 'tasks' in p else {'results': [it]})); monkeypatch.setattr(EN, 'listening1795', lambda get, now=None: heard[0])
    monkeypatch.setattr(core, 'full_items3612', lambda s, ids: {i: it for i in ids}); monkeypatch.setattr(EN, 'place_why_not3612', lambda *a, **k: None); monkeypatch.setattr(EN, 'lock_state', lambda *a, **k: 'absent'); monkeypatch.setattr(EN, 'mover_time1795', lambda now=None: False); monkeypatch.setattr(EN, 'pool_share1795', lambda: (50, 10 ** 12)); core._quick['embed'][KEY] = 1
    s = {'QUICK_MODE_MINUTES': 5, 'LIBRARY_IDS': 'lib', 'EMBED_NEW_BOOKS': True, 'ABS_URL': 'http://x', 'API_TOKEN': 't'}
    def poll(): core._quick['t'] = 0; core.quick_poll(s)
    try:
        for h in ({IID}, None): heard[0] = h; poll(); assert not started and KEY in waits() and KEY not in core._quick['embed']
        it['addedAt'] = T.NOW_MS(80); poll(); assert not started; heard[0] = set(); poll(); assert started == [[KEY]]
    finally: core._quick['embed'].pop(KEY, None); os.remove(os.path.join(cfg, 'rating_history.json'))


@pytest.mark.parametrize('lost', [lambda f: os.remove(f), lambda f: open(f, 'w').close(), lambda f: open(f, 'w').write('{"x": ')], ids=['missing', 'empty', 'cut off'])
@pytest.mark.parametrize('which', ['waits_file', 'waits_copy'])
def test_a_lost_note_costs_no_embed(env, lost, which):
    env.start(first=False); env.sessions = [{'libraryItemId': IID}]; env.run(); lost(getattr(EN, which)(cfg)); env.abs.it['addedAt'] = T.NOW_MS(24 * 5); env.sessions = []; env.run(); assert env.n() == 1 and not EN.load_waits1851(cfg)
    env.run(); assert env.n() == 1


def test_a_session_left_open_for_days(env):
    env.start(first=False); env.sessions = [{'libraryItemId': IID, 'updatedAt': (time.time() - 30 * 3600) * 1000}]; env.run(); assert env.n() == 0   # ABS will close it after 36 h
    env.sessions[0]['updatedAt'] = (time.time() - 49 * 3600) * 1000; env.run(); assert env.n() == 1


def test_weeks_of_listening(env):
    env.start(first=False); env.progress = [{'libraryItemId': IID}]
    for day in range(21): env.abs.it['addedAt'] = T.NOW_MS(24 * day + 1); env.progress[0]['lastUpdate'] = (time.time() - 3600) * 1000; env.run()
    assert env.n() == 0 and KEY in waits(); env.progress[0]['lastUpdate'] = (time.time() - 7 * 3600) * 1000; env.run(); env.run(); assert env.n() == 1


def test_late_not_soon_after_a_full_pool(env, monkeypatch):
    env.start(first=False); env.sessions = [{'libraryItemId': IID}]; env.run(); env.abs.it['addedAt'] = T.NOW_MS(48); env.sessions = []
    monkeypatch.setattr(EN, 'pool_share1795', lambda: (90, 10 ** 12)); env.run(); monkeypatch.setattr(EN, 'pool_share1795', lambda: (60, 10 ** 12)); env.run(); assert env.n() == 0   # the mover of that full pool may still run
    os.utime(os.path.join(cfg, 'cache/pool_full1795'), (time.time() - 13 * 3600,) * 2); env.run(); assert env.n() == 1


def test_the_hour_is_asked_again_right_before_the_write(env, monkeypatch):
    env.start(first=False); env.sessions = [{'libraryItemId': IID}]; env.run(); env.abs.it['addedAt'] = T.NOW_MS(48); env.sessions = []; hour = [False]
    monkeypatch.setattr(EN, 'mover_time1795', lambda now=None: hour[0]); monkeypatch.setattr(A, 'wait_for_abs_scan', lambda *a, **k: hour.__setitem__(0, True)); env.run(); assert env.n() == 0 and KEY in waits()   # a scan until 01:05


def test_a_full_disk_is_no_stop(monkeypatch):
    monkeypatch.setattr(EN, 'save', lambda *a: (_ for _ in ()).throw(OSError('no space'))); EN.note_wait1851(cfg, KEY)
