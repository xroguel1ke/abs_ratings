"""F3596 (pkg358a): series_aliases.json - an alias you take off or lead elsewhere during a run stays so."""
import json
import pytest
import abs_ratings as A, abs_series as S, ebook_meta as E


@pytest.fixture
def f(monkeypatch, tmp_path):
    p = tmp_path / 'series_aliases.json'; monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'SERIES_ALIASES_FILE', str(p)); monkeypatch.setattr(A, 'SERIES_ALIASES', {}); monkeypatch.setattr(E, 'A', A, raising=False)
    if hasattr(A, 'ALIASES_READ3596'): monkeypatch.setattr(A, 'ALIASES_READ3596', {})
    monkeypatch.setattr(A, 'SERIES_INDEX', {}); f = type('F', (), {})(); f.put = lambda d: p.write_text(json.dumps(d)); f.now = lambda: json.loads(p.read_text())
    def begin(d): f.put(d); A.SERIES_ALIASES.update(A.rw_json(A.SERIES_ALIASES_FILE)); getattr(A, 'aliases_now3596', lambda **k: 0)(wrote=True)
    f.begin = begin; return f


def rename(old, new):
    try: E.aliases818(old, new, ['L'])
    except Exception: pass   # what follows the aliases needs a library


def test_taken_off_led_elsewhere_and_new(f):
    f.begin({'L': {'a': 'A', 'b': 'B', 'o': 'Old'}}); f.put({'L': {'b': 'Mine', 'o': 'Old', 'n': 'N'}}); rename('Old', 'New')
    assert f.now() == {'L': {'b': 'Mine', 'o': 'New', 'n': 'N', 'Old': 'New'}} == A.SERIES_ALIASES
    f.put({'L': {'b': 'Mine'}}); rename('X', 'Y'); assert f.now() == {'L': {'b': 'Mine', 'X': 'Y'}}


def test_a_name_of_our_own_that_is_not_in_the_file_yet_is_kept(f):
    f.begin({'L': {'a': 'A'}}); A.SERIES_ALIASES['L']['p'] = 'P'; rename('Old', 'New'); assert f.now() == {'L': {'a': 'A', 'p': 'P', 'Old': 'New'}}


def test_the_merge_step_takes_the_new_goal():
    s = open(S.__file__, encoding='utf-8').read(); assert "m_[mem_] = t_  # F3596" in s


def test_an_emptied_file_counts_a_broken_or_missing_one_does_not(f):
    f.begin({'L': {'a': 'A', 'b': 'B'}}); f.put({}); rename('X', 'Y'); assert f.now() == {'L': {'X': 'Y'}} == A.SERIES_ALIASES
    f.begin({'L': {'a': 'A'}}); open(A.SERIES_ALIASES_FILE, 'w').write('{"L": {'); A.aliases_now3596(); assert A.SERIES_ALIASES == {'L': {'X': 'Y', 'a': 'A'}} or A.SERIES_ALIASES == {'L': {'a': 'A'}}
    __import__('os').remove(A.SERIES_ALIASES_FILE); A.aliases_now3596(); assert A.SERIES_ALIASES['L']['a'] == 'A'


def test_a_write_that_did_not_happen_is_not_taken_for_the_files_state(f):
    f.begin({'L': {'a': 'A'}}); A.SERIES_ALIASES['L']['p'] = 'P'; A.aliases_now3596(wrote=True); rename('X', 'Y'); assert f.now() == {'L': {'a': 'A', 'p': 'P', 'X': 'Y'}}


def test_taken_off_after_the_merge_step_has_written(f, monkeypatch, tmp_path):
    f.begin({'L': {'x': 'y'}}); rec = [{'id': 'i', 'library': 'L'}]
    for n in ('collect_records', 'find_merges', 'apply_merges'): assert hasattr(S, n)
    monkeypatch.setattr(S, 'collect_records', lambda c: []); monkeypatch.setattr(S, 'franchise_books692', lambda c, r: 0); monkeypatch.setattr(S, 'find_merges', lambda *a, **k: ([], []))
    def merge(c, m): c['aliases'].setdefault('L', {})['new'] = 'Goal'; c['aliases_added'] = {'new'}; return 0
    monkeypatch.setattr(S, 'apply_merges', merge); monkeypatch.setattr(S, 'write_series_index', lambda *a: 1 / 0)   # stop behind the write
    ctx = {'merge': True, 'dry_run': False, 'aliases': A.SERIES_ALIASES, 'aliases_file': A.SERIES_ALIASES_FILE, 'aliases_wrote': lambda: A.aliases_now3596(wrote=True)}
    with pytest.raises(ZeroDivisionError): S.run(ctx)
    assert f.now() == {'L': {'x': 'y', 'new': 'Goal'}}; f.put({'L': {'x': 'y'}}); rename('X', 'Y'); assert f.now() == {'L': {'x': 'y', 'X': 'Y'}}


def test_both_calls_of_the_merge_step_say_that_it_wrote():
    s = open(A.__file__, encoding='utf-8').read(); assert s.count("'aliases_file': SERIES_ALIASES_FILE, 'aliases_wrote': lambda: aliases_now3596(wrote=True)") == 2 == s.count("'aliases_file': ")
