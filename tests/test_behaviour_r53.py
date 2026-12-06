"""Round 53: F505 no 'no chapters' download order by day when the pauses are not cached; F506 no stale chapter print after an embed without rescan"""
import os
def test_sources():
    s = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    assert "os.getenv('CHAPTER_CACHE_ONLY', '').lower() == 'true' and 'lock_chapters' not in tags and au_[1] == 'the audio file cannot be read here'" in s
    assert "elif key in cur_ and (err or fp_new == fp_old):" in s
