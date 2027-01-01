"""F3609: the audiobook chain asks for quiet at night: no new quick run while its file is there."""
import json, os, time
from datetime import datetime as DT
import pytest
import webui.core as C

S = {'QUICK_MODE_MINUTES': 5, 'LIBRARY_IDS': 'L'}


@pytest.fixture
def web(monkeypatch, tmp_path):
    """web(clock, age of the file in s or None) -> was Audiobookshelf asked for new books?"""
    asked = []; monkeypatch.setattr(C, 'CONFIG_DIR', str(tmp_path)); monkeypatch.setattr(C, 'CHAPTER_FILES', str(tmp_path / 'cf.json')); monkeypatch.setattr(C, '_quick', {**C._quick, 't': 0})
    monkeypatch.setattr(C.RUNNER, 'running', lambda: web_.busy); monkeypatch.setattr(C, 'other_script_pids', lambda own=None: [7])
    def get(s, p, **k): asked.append(p); raise ValueError('enough')
    monkeypatch.setattr(C, 'abs_get', get)
    def web_(clock, age=60):
        class D(DT):
            @classmethod
            def now(cls, tz=None): return DT(2027, 1, 1, *map(int, clock.split(':')))
        monkeypatch.setattr(C, 'datetime', D); asked.clear(); C._quick['t'] = 0; f = tmp_path / 'quick_pause'
        if f.exists(): f.unlink()
        if age is not None: f.write_text(''); os.utime(f, (time.time() - age,) * 2)
        C.quick_poll(S); return bool(asked)
    web_.busy = False; web_.state = lambda: json.load(open(tmp_path / 'cache' / 'quick_state.json'))['outcome']; return web_


@pytest.mark.parametrize('clock, age, asks', [('02:45', 60, False), ('03:59', 7100, False), ('02:44', 60, True), ('04:00', 60, True), ('15:00', 60, True), ('03:00', 7300, True), ('03:00', None, True), ('03:00', -4000, True)])
def test_when_it_waits(web, clock, age, asks):
    assert web(clock, age) is asks and web.state() == ('listing failed' if asks else 'paused') and C.quick_pause3609() is not asks


def test_right_after_the_pause_it_looks_again_and_a_running_run_is_left_alone(web, monkeypatch):
    assert not web('03:59') and C._quick['t'] == 0 and web('04:00')
    web.busy = True; assert not web('03:00') and web.state() == 'busy'


def test_a_file_that_cannot_be_read_is_no_pause(web, monkeypatch):
    real = os.path.getmtime; monkeypatch.setattr(C.os.path, 'getmtime', lambda p: (_ for _ in ()).throw(PermissionError()) if str(p).endswith('quick_pause') else real(p)); assert web('03:00')


def test_runs_by_hand_and_by_the_schedule_do_not_ask_for_it():
    import inspect
    src = inspect.getsource(C); assert src.count('quick_pause3609()') == 2 and 'quick_pause3609' in inspect.getsource(C.quick_poll)   # its definition and the quick mode


def test_the_page_says_it():
    from webui.i18n_de import __dict__ as d
    base = os.path.join(os.path.dirname(C.__file__)); text = 'New books: waits for the conversion of the audiobook chain'
    assert text in open(os.path.join(base, 'templates', 'dashboard.html'), encoding='utf-8').read() and 'wartet auf die Umwandlung der Kette' in open(os.path.join(base, 'i18n_de.py'), encoding='utf-8').read() and d
