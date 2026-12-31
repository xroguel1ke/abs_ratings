"""F3595 (pkg357b2): manual_fields.json is merged when it is saved. 2026-12-31: 53 entries set by hand at 20:07 were gone at 20:09."""
import json, os
import pytest
import abs_ratings as A

V = lambda x: {'value': x}


@pytest.fixture
def f(monkeypatch, tmp_path):
    p = tmp_path / 'manual_fields.json'; monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'MANUAL_FIELDS_FILE', str(p)); monkeypatch.setattr(A, 'MANUAL_FIELDS', A.ManualFields())
    f = type('F', (), {})(); f.put = lambda d: p.write_text(d if isinstance(d, str) else json.dumps(d), encoding='utf-8'); f.now = lambda: json.loads(p.read_text(encoding='utf-8')); f.path = p
    def begin(d): f.put(d); getattr(A.MANUAL_FIELDS, 'load', lambda: A.MANUAL_FIELDS.update(A.rw_json(A.MANUAL_FIELDS_FILE) or {}))(); return A.MANUAL_FIELDS
    f.begin = begin; return f


def test_what_was_set_during_the_run_stays(f):
    m = f.begin({'a': {'title': V('T')}}); now = {'a': {'title': V('T'), 'series': V('S')}, 'b': {'series': V('Worlds')}}; f.put(now); m.save(); assert f.now() == now and m == now


def test_what_was_changed_during_the_run_stays(f):
    m = f.begin({'a': {'title': V('T')}}); f.put({'a': {'title': V('Mine')}}); m.save(); assert f.now() == {'a': {'title': V('Mine')}}


def test_what_was_removed_during_the_run_does_not_come_back(f):
    m = f.begin({'a': {'title': V('T'), 'series': V('S')}, 'b': {'title': V('B')}}); f.put({'a': {'title': V('T')}}); m.save(); assert f.now() == {'a': {'title': V('T')}} == dict(m)


def test_the_runs_own_changes_are_written_beside_the_others(f):
    m = f.begin({'a': {'title': V('T'), 'series': V('S')}}); m['n'] = {'isbn': V('1')}; m['a'].pop('series'); f.put({'a': {'title': V('T'), 'series': V('S')}, 'x': {'title': V('X')}}); m.save()
    assert f.now() == {'a': {'title': V('T')}, 'x': {'title': V('X')}, 'n': {'isbn': V('1')}}


def test_both_changed_the_same_field_yours_counts(f):
    m = f.begin({'a': {'title': V('T')}}); m['a']['title'] = V('Run'); f.put({'a': {'title': V('Hand')}}); m.save(); assert f.now() == {'a': {'title': V('Hand')}}


@pytest.mark.parametrize('text', ['{"a": {"tit', '[]', ''])
def test_a_file_that_cannot_be_read_is_left_alone(f, text):
    m = f.begin({'a': {'title': V('T')}}); m['b'] = {'title': V('B')}; f.put(text); m.save(); assert f.path.read_text() == text and m['b']


def test_nothing_changed_is_no_write(f, monkeypatch):
    m = f.begin({'a': {'title': V('T')}, 'e': {}}); wrote = []; monkeypatch.setattr(A, 'rw_json', lambda p, d=None, **k: wrote.append(p) if d is not None else {}); m.save(); assert not wrote


def test_twice_in_one_run(f):
    m = f.begin({'a': {'title': V('T')}}); m['b'] = {'title': V('B')}; m.save(); f.put({'b': {'title': V('B')}}); m.save(); assert f.now() == {'b': {'title': V('B')}}


def test_a_file_that_is_gone_is_written_again(f):
    m = f.begin({'a': {'title': V('T')}}); os.remove(f.path); m.save(); assert f.now() == {'a': {'title': V('T')}}


def test_a_value_that_does_not_fit_goes_as_before(f):
    m = f.begin({'k': {'narrators': V('p, h, i, l'), 'title': V('X')}}); f.put({'k': {'narrators': V('p, h, i, l'), 'title': V('X')}, 'n': {'title': V('N')}}); m.save(); assert f.now() == {'k': {'title': V('X')}, 'n': {'title': V('N')}}


def test_the_run_loads_it_so():
    s = open(A.__file__, encoding='utf-8').read(); assert 'MANUAL_FIELDS.load()' in s and 'MANUAL_FIELDS.update(rw_json' not in s
