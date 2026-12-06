"""Round 77: F541 a night run reads audio only while the window lasts; F542 a torn journal line does not swallow the next entry"""
import os, sys, tempfile, json
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A
import chapter_audio as CA


def test_night_only(monkeypatch):
    monkeypatch.setattr(CA, 'CACHE_ONLY', False); monkeypatch.setattr(CA, 'NIGHT_ONLY', True)
    import datetime as dt
    class F(dt.datetime):
        @classmethod
        def now(cls, tz=None): return dt.datetime(2026, 12, 7, 6, 30)
    monkeypatch.setattr(dt, 'datetime', F)
    assert CA.cache_only() is True


def test_torn_line(monkeypatch):
    d = tempfile.mkdtemp(); p = os.path.join(d, 'changes.jsonl')
    open(p, 'w').write('{"run": "x", "torn')
    monkeypatch.setattr(A, 'CHANGES_FILE', p); monkeypatch.setattr(A, 'DRY_RUN', False)
    A.journal_change('i', 'k', 't', 'title', 'a', 'b', 'test')
    lines = open(p).read().split('\n')
    assert json.loads(lines[1])['new'] == 'b'
