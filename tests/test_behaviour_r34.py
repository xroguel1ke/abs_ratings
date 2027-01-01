"""Round 34: F403 a 'replaced_file' chapter entry is not swept by 'more than one chapter'; F404 abs_ratings scans by day read cached
pauses only (except quick mode's new books)"""
import json, os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A


def test_replaced_file_entry_survives_sweep():
    d = tempfile.mkdtemp(); f = os.path.join(d, 'review_queue.json')
    q = [{'key': 'L_1', 'kind': 'chapters', 'candidate': 'replaced_file', 'status': 'open', 'run': 'old'},
         {'key': 'L_1', 'kind': 'chapters', 'candidate': 'no chapters', 'status': 'open', 'run': 'old'}]
    json.dump(q, open(f, 'w'))
    old = (A.REVIEW_FILE, A.DRY_RUN)
    try:
        A.REVIEW_FILE, A.DRY_RUN = f, False
        A.review_sweep('L_1', {'chapters'})
        st = {x['candidate']: x['status'] for x in json.load(open(f))}
        assert st == {'replaced_file': 'open', 'no chapters': 'obsolete'}, st
        A.review_sweep('L_1', {'chapters'}, chapters_written=True)
        assert all(x['status'] == 'obsolete' for x in json.load(open(f)))
    finally:
        A.REVIEW_FILE, A.DRY_RUN = old


def test_scan_cache_only_by_day_in_source():
    src = open(os.path.join(os.path.dirname(A.__file__), 'webui', 'core.py'), encoding='utf-8').read()
    i = src.index("# F404 (round 34)"); j = src.index("cmd = [sys.executable, '-u', os.path.join(APP_DIR, 'abs_ratings.py')]")
    assert i < j and "env['CHAPTER_NIGHT_ONLY' if __import__('chapter_audio').audio_window_open(datetime.now()) else 'CHAPTER_CACHE_ONLY'] = 'true'" in src[i:j]  # F3612: for quick mode, too
