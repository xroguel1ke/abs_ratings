"""Round 33: F400 author link order (apply / undo / abs_author_order also for a renamed or added FIRST author); F401 the store-preference
fallback judges the other store's product language like the normal path"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A


def test_link_order():
    assert A.abs_link_order(['James Hunter', 'Eden Hudson'], ['James A. Hunter', 'Eden Hudson']) == ['Eden Hudson', 'James A. Hunter']
    assert A.abs_link_order(['Cixin Liu'], ['Ken Liu', 'Cixin Liu']) == ['Cixin Liu', 'Ken Liu']
    assert A.abs_link_order(['A', 'B'], ['A', 'B', 'C']) == ['A', 'B', 'C']  # an added co-author at the end: one PATCH is enough
    sys.argv = ['x']
    import abs_undo as U
    assert U.link_order(['Cixin Liu'], ['Ken Liu', 'Cixin Liu']) == ['Cixin Liu', 'Ken Liu']


def test_author_order_accepts_renamed_first(monkeypatch=None):
    old = A.DRY_RUN
    try:
        A.DRY_RUN = True
        j = []
        orig = A.journal_change
        A.journal_change = lambda *a, **k: j.append(a)
        try:
            assert A.abs_author_order('i', 'L_i', 't', ['James Hunter', 'Eden Hudson'], ['James A. Hunter', 'Eden Hudson'], 'x')
            assert not A.abs_author_order('i', 'L_i', 't', ['A', 'B'], ['A', 'B', 'C'], 'x')  # one PATCH does it
        finally:
            A.journal_change = orig
    finally:
        A.DRY_RUN = old


def test_fallback_language_in_source():
    src = open(A.__file__, encoding='utf-8').read()
    assert "lang_conflict_pre, lang_conflict, lang_target = True, True, abs_lang" in src and "verdict_fb_ = language_verdict(" in src
    a = open(os.path.join(os.path.dirname(A.__file__), 'abs_apply.py'), encoding='utf-8').read()
    assert "A.abs_link_order(cn_, nn_) != nn_" in a


class _R:
    def __init__(self, c): self.status_code, self.text = c, ''


class _Sess:
    def __init__(self, codes): self.calls, self.codes = [], list(codes)
    def patch(self, url, json=None, timeout=None):
        self.calls.append(json); return _R(self.codes.pop(0) if self.codes else 200)


def _run(old, new, codes):
    s_old, d_old, j_old = A.abs_session, A.DRY_RUN, A.journal_change
    try:
        A.abs_session, A.DRY_RUN = _Sess(codes), False
        A.journal_change = lambda *a, **k: None
        ok = A.abs_update('i', None, 't', {'authors': [{'name': n} for n in new]}, {'authors': [{'name': n} for n in old]}, 'test')
        return ok, A.abs_session.calls
    finally:
        A.abs_session, A.DRY_RUN, A.journal_change = s_old, d_old, j_old


def test_abs_update_relinks_new_first_author():
    """F402: a new FIRST author is linked alone first, then the whole list"""
    ok, calls = _run(['Plum Parrot'], ['MC Gallup', 'Plum Parrot'], [200, 200])
    assert ok and [c['metadata']['authors'] for c in calls] == [[{'name': 'MC Gallup'}], [{'name': 'MC Gallup'}, {'name': 'Plum Parrot'}]]


def test_abs_update_appended_coauthor_one_patch():
    ok, calls = _run(['A'], ['A', 'B'], [200])
    assert ok and len(calls) == 1


def test_abs_update_failure_restores_old_authors():
    ok, calls = _run(['Plum Parrot'], ['MC Gallup', 'Plum Parrot'], [200, 500, 200])
    assert not ok and calls[-1]['metadata']['authors'] == [{'name': 'Plum Parrot'}]
