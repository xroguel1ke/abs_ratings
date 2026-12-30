import json, os, sys, tempfile, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))


def _it(i, asin):
    return {'id': i, 'media': {'size': 100, 'duration': 50, 'metadata': {'asin': asin}}}


def test_roll_takes_missing_and_due_lists_first(monkeypatch):
    import webui.core as C
    cfg = tempfile.mkdtemp(prefix='f714_')
    monkeypatch.setattr(C, 'CONFIG_DIR', cfg); monkeypatch.setattr(C, 'CHAPTER_FILES', os.path.join(cfg, 'cache', 'chapter_files.json'))
    os.makedirs(os.path.join(cfg, 'cache'))
    now = time.time()
    C._save_json(os.path.join(cfg, 'cache', 'audible_chapters.json'), {
        'FRESH': {'ts': now - 86400, 'aud': [[[0, 1, 'x']], 0, 0]},
        'OLD': {'ts': now - 40 * 86400, 'aud': [[[0, 1, 'x']], 0, 0]},
        'FAIL': {'ts': now - 2 * 86400, 'aud': None},
        'FAILNEW': {'ts': now - 3600, 'aud': None}})
    listing = {'L': [_it('f', 'FRESH'), _it('o', 'OLD'), _it('x', 'FAIL'), _it('y', 'FAILNEW'), _it('m', 'MISSING'), _it('n', '')]}
    s = {'MATCH_CHAPTERS': True, 'LIBRARY_IDS': 'L'}; C._save_json(os.path.join(cfg, 'cache', 'chapter_marks3391.json'), {'L_n': '100|50'})  # F3391: the one without an ASIN was looked at
    assert C.chapter_auto_keys(s, listing=listing) == ['L_m', 'L_o', 'L_x']
    monkeypatch.setenv('CHAPTER_ROLL_MAX', '1')
    assert C.chapter_auto_keys(s, listing=listing) == ['L_m']
