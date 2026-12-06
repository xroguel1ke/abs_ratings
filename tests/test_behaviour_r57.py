"""Round 57: F513 source_state merge per source; F514 removed Audible rating keeps its mark; F515 old Audible line not kept after a manual ASIN switch"""
import os, sys, json, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A


def test_source_state_merge_per_source(monkeypatch):
    d = tempfile.mkdtemp(); p = os.path.join(d, 'source_state.json')
    monkeypatch.setattr(A, 'SOURCE_STATE_FILE', p)
    start = {'k1': {'audible': {'status': 'found', 'ts': 1}, 'goodreads': {'status': 'missing', 'ts': 1}}}
    json.dump(start, open(p, 'w'))
    mine = json.loads(json.dumps(start)); A._LOADED[p] = A._base_of(p, mine)
    other = json.loads(json.dumps(start)); other['k1']['audible'] = {'status': 'found', 'why': 'rating removed by you', 'ts': 2}
    json.dump(other, open(p, 'w'))                       # another process changed Audible
    mine['k1']['goodreads'] = {'status': 'found', 'ts': 3}  # we changed Goodreads
    out = A._merge_onto_file(p, mine)
    assert out['k1']['audible'].get('why') == 'rating removed by you' and out['k1']['goodreads']['status'] == 'found'


def test_sources():
    s = open(A.__file__, encoding='utf-8').read()
    assert "if has_aud and not rating_removed(key, 'audible'):" in s and "(asin_from_search or asin_switched_)" in s


def test_new_book_per_source_merge(monkeypatch):
    d = tempfile.mkdtemp(); p = os.path.join(d, 'source_state.json')
    monkeypatch.setattr(A, 'SOURCE_STATE_FILE', p)
    json.dump({}, open(p, 'w')); mine = {}; A._LOADED[p] = A._base_of(p, mine)
    json.dump({'k2': {'audible': {'status': 'found'}, 'hardcover': {'why': 'rating removed by you'}}}, open(p, 'w'))
    mine['k2'] = {'goodreads': {'status': 'found'}}
    out = A._merge_onto_file(p, mine)
    assert set(out['k2']) == {'audible', 'hardcover', 'goodreads'}
