"""Round 30: F392 - a rejected Hardcover book's rating line goes also when the re-search finds the right book without ratings yet"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A


def test_condition_in_source():
    src = open(A.__file__, encoding='utf-8').read()
    assert "if (hc_wrong or hc_kin_) and not source_lines('Hardcover', hc_data) and old_blocks.pop('Hardcover', None):" in src


def test_zero_count_hit_has_no_lines():
    assert not A.source_lines('Hardcover', {'count': 0, 'rating': 0, 'id': 1})
    assert not A.source_lines('Hardcover', None)
