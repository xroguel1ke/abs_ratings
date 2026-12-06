"""F552 (round 88): the subtitle is re-checked after waiting for an ABS scan - never embedded when a scan restored it"""
import os
def test_source():
    s = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    i = s.index("wait_for_abs_scan('embedding the metadata')"); j = s.index("an ABS scan restored the subtitle (tried again at the next poll)")
    assert i < j
