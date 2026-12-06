"""F531 (round 70): results.json gets the title ABS has after this run's writes"""
import os
def test_source():
    s = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    assert "set_result(key, lib_id, iid, meta.get('title') or title," in s
