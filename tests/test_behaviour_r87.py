"""F551 (round 87): outlier / language entries of the series task do not block the embed"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import embed_new as EN


def test_outlier_does_not_block():
    rev = {'outliers': [{'id': 'o1', 'key': 'L_1', 'kind': 'outlier'}], 'other': [{'id': 'x1', 'key': 'L_2', 'kind': 'other'}]}
    assert EN.merge_blocks(rev, 'L_1', {}, {}) == []
    assert EN.merge_blocks(rev, 'L_2', {}, {}) == ['other']
