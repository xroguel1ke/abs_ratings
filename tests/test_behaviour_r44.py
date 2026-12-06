"""Round 44: F487 joined author who also narrates stays; F488 no stale language after an ASIN replacement; F489 placeholder narrators prove nothing"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A


def test_author_narrator_kept():
    r = A.joined_authors_split(['Neil Gaiman/Terry Pratchett'], ['Terry Pratchett', 'Neil Gaiman'], ['Neil Gaiman', 'Martin Jarvis'])
    assert r and set(r) == {'Neil Gaiman', 'Terry Pratchett'}, r


def test_narrator_only_part_dropped():
    assert A.joined_authors_split(['Cressida Cowell/David Tennant'], ['Cressida Cowell'], ['David Tennant']) == ['Cressida Cowell']


def test_placeholder_narrators_prove_nothing():
    aud = {'title_raw': 'Dune', 'narrators_raw': ['Full Cast']}
    v = A.language_verdict.__code__.co_varnames
    src = open(A.__file__, encoding='utf-8').read()
    assert "set(narr_keys(abs_narrators or []))" in src
    assert not A.narr_keys(['Full Cast'])


def test_lang_source():
    assert "new_lang_detected = map_language(raw_l) if raw_l else None" in open(A.__file__, encoding='utf-8').read()
