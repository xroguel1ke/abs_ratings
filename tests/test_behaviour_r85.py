"""F548 (round 85): a book with a saved change waiting (pending_items.json) or a changed override is not embedded yet"""
import os, sys, json, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import embed_new as EN


def test_pending_keys():
    d = tempfile.mkdtemp()
    json.dump([{'kind': 'item', 'kw': {'only_items': ['L_1', 'L_2']}}, 'junk'], open(os.path.join(d, 'pending_items.json'), 'w'))
    assert EN.pending_keys(d) == {'L_1', 'L_2'}
    assert EN.pending_keys(tempfile.mkdtemp()) == set()


def test_sources():
    s = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    assert "if key in EN.pending_keys(SCRIPT_DIR): return ('a change you saved waits for its run', False)" in s
    c = open(os.path.join(os.path.dirname(__file__), '..', 'webui', 'core.py'), encoding='utf-8').read()
    assert "emb_pend = EN.pending_keys(CONFIG_DIR)" in c
