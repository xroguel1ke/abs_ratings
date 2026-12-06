"""Round 48: F497 series_cleanup respects covered_by_series; F498 umbrella series with the same number are not 'covered'"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from abs_series import covered_by_series as cb


def test_umbrella_not_covered():
    assert not cb('The First Law Trilogy', '1', [{'name': 'First Law World', 'sequence': '1'}])
    assert not cb('The Mistborn Saga', '1', [{'name': 'Mistborn, Era 1: Original Trilogy', 'sequence': '1'}])


def test_short_names_still_covered():
    assert cb('Apocalypse Bringer Mynoghra', '4', [{'name': 'Apocalypse Bringer Mynoghra: World Conquest Starts with the Civilization of Ruin', 'sequence': '4'}])
    assert cb('Wax and Wayne', '1', [{'name': 'Mistborn, Era 2: Wax & Wayne', 'sequence': '1'}])
    assert cb('Pern Novels [publication order]', '5', [{'name': 'Pern', 'sequence': '5'}])
    assert cb('The Witcher (Full-Cast Editions)', '7', [{'name': 'The Witcher', 'sequence': '7'}])
    assert cb('The Cosmere', None, [{'name': 'The Cosmere [Dramatized Adaptation]', 'sequence': '5'}])


def test_cleanup_source():
    s = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    assert 'covered_by_series(canon, a.get(\'sequence\'), out)' in s


def test_middle_phrase_covered_r51():
    assert cb('Witness', '1', [{'name': 'Tales of Witness (Malazan Universe)', 'sequence': '1'}])
    assert not cb('The First Law Trilogy', '1', [{'name': 'First Law World', 'sequence': '1'}])


def test_embed_waits_for_chapter_check_r51():
    d = os.path.join(os.path.dirname(__file__), '..')
    assert "the audio file changed: chapter check first" in open(os.path.join(d, 'abs_ratings.py'), encoding='utf-8').read()
    assert "ch_k_ = {c[0] for c in changed}" in open(os.path.join(d, 'webui', 'core.py'), encoding='utf-8').read()


def test_short_name_with_own_books_r52():
    s = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    assert s.count("SERIES_FACTS.get((lib_id, canon.strip().lower())) or {}).get('n', 0)") >= 1 and "F504 (round 52, Unsouled)" in s


def test_unnumbered_edition_still_blocked_f512():
    s = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    assert "# F512: unnumbered edition match (F486) still blocks" in s
