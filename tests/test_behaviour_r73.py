"""Round 73: F534 'moved' set in the REAL cover move; F535 only a written test ASIN is promoted"""
import os
D = os.path.join(os.path.dirname(__file__), '..')
def test_sources():
    s = open(os.path.join(D, 'abs_ratings.py'), encoding='utf-8').read()
    i = s.index("journal_change(iid, key, title, 'cover', cover_path, new, 'cover_to_metadata'"); j = s.index("COVER_RETRY[key]['moved'] = True")
    assert i < j and s.count("COVER_RETRY[key]['moved'] = True") == 1
    a = open(os.path.join(D, 'abs_apply.py'), encoding='utf-8').read()
    assert "applied_asin_.get(e.get('key')) == e['new']" in a
