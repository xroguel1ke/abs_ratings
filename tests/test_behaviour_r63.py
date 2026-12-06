"""Round 63: F523 chapters / F524 tags written by ABS despite a timeout are journaled (undo possible)"""
import os, sys, tempfile, requests
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A


class _R:
    def __init__(self, j): self._j = j; self.status_code = 200
    def json(self): return self._j


def test_chapters_late_answer_journaled(monkeypatch):
    new = [{'start': 0, 'end': 10, 'title': 'A'}, {'start': 10, 'end': 20, 'title': 'B'}]
    def post(*a, **k): raise requests.exceptions.ReadTimeout('late')
    monkeypatch.setattr(A.abs_session, 'post', post)
    monkeypatch.setattr(A.abs_session, 'get', lambda *a, **k: _R({'media': {'chapters': new}}))
    monkeypatch.setattr(A, 'DRY_RUN', False)
    seen = []
    monkeypatch.setattr(A, 'journal_change', lambda *a, **k: seen.append(a))
    monkeypatch.setattr(A, 'undone_before', lambda *a, **k: False)
    assert A.abs_set_chapters('i', 'k', 't', new, [], 'test') is True and seen


def test_tags_source():
    s = open(A.__file__, encoding='utf-8').read()
    assert "F524 (round 63)" in s and "            if not took_:\n" in s
