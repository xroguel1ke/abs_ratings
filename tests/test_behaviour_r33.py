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
