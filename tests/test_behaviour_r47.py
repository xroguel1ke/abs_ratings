"""Round 47: F494 ISBN-field ASIN hint rejects other volumes; F495 only a written hint ASIN is used; F496 identity markers after the write"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A


def test_other_volume_detected():
    t, o = "KonoSuba: God's Blessing on This Wonderful World!, Vol. 2", "KonoSuba: God's Blessing on This Wonderful World!, Vol. 1"
    assert A.volume_conflict(t, o, None) or A.title_number_conflict(t, [], o) or A.own_volume_conflict(t, o, [])


def test_sources():
    s = open(A.__file__, encoding='utf-8').read()
    assert "ASIN_OWNERS.setdefault(hint, set()).add(key); asin = hint  # F495" in s
    i = s.index("id_mark_ = True"); j = s.index("if meta_ok_ and id_mark_ and not DRY_RUN:"); assert i < j
    assert "IDENTITY_META.add(key); rw_json(IDENTITY_META_FILE" in s[j:j + 300]
    assert "if id_desc_mark_ and not DRY_RUN:" in s
