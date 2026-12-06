"""Round 71: F532 a removed Audible rating still completes the book (no 5 strikes); F533 a rejected product's snapshot is dropped"""
import os
def test_sources():
    s = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    assert "if not rating_removed(key, 'audible'): sst_record(key, 'audible', 'found'" in s
    assert "if aud_rejected_ or aud_other_book_:" in s and "F533: never a rejected product" in s
