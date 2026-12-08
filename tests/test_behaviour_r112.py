"""F615: the bare series name next to its reading-order series (other number) is the other order's stray when Audible lists it so."""
import os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
import abs_series as S

CH = "Ranger's Apprentice (chronological order)"


def rec(i, series, tags=()):
    return {'id': i, 'lib': 'l', 'title': f't{i}', 'authors': ['F'], 'year': '2007', 'tags': set(tags), 'path': f"F/Ranger's Apprentice/0{i} - t",
            'series': [{'name': n, 'sequence': q} for n, q in series]}


def _ctx(aud):
    return {'dry_run': False, 'abs_update': lambda *a: True, 'audible_series_names': set(aud)}


def _recs(tags=()):
    return [rec(i, [(CH, str(i))]) for i in (1, 2, 3, 4)] + [rec(5, [("Ranger's Apprentice", '7'), (CH, '5')], tags)]


def test_other_reading_order_stray_goes():
    recs = _recs()
    assert S.drop_duplicate_series(_ctx({CH, "Ranger's Apprentice (published order)"}), recs) == 1
    assert [x['name'] for x in recs[-1]['series']] == [CH]


def test_stays_without_audible_evidence_or_locked():
    assert S.drop_duplicate_series(_ctx({CH}), _recs()) == 0  # Audible names no other order: a real sub-series may differ
    assert S.drop_duplicate_series(_ctx({CH, "Ranger's Apprentice (published order)"}), _recs(('lock_series',))) == 0


def test_real_sub_series_with_other_numbers_stays():
    recs = [rec(1, [('The Long Saga Name', '1'), ('The Long Saga Name Novellas', '2')])]
    assert S.drop_duplicate_series(_ctx({'The Long Saga Name (published order)'}), recs) == 0
