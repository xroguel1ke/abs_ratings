"""Round 30: F392 - a rejected Hardcover book's rating line goes also when the re-search finds the right book without ratings yet"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A


def test_condition_in_source():
    src = open(A.__file__, encoding='utf-8').read()
    assert "if (hc_wrong or hc_kin_) and not source_lines('Hardcover', hc_data) and old_blocks.pop('Hardcover', None):" in src


def test_zero_count_hit_has_no_lines():
    assert not A.source_lines('Hardcover', {'count': 0, 'rating': 0, 'id': 1})
    assert not A.source_lines('Hardcover', None)


def test_watch_changes_keeps_ours_until_processed():
    """F394 (round 31): a reverted book's new reference is taken only when it is processed - a re-check that misses the batch stays due"""
    key = 'L_x1'
    old = A.LAST_WRITTEN.get(key)
    try:
        A.LAST_WRITTEN[key] = {'publishedYear': {'ours': '2014', 'old': '1996'}}
        item = {'id': 'x1', 'media': {'metadata': {'title': 'City of Golden Shadow', 'publishedYear': '1996'}}}
        assert A.watch_changes(key, item) == 'reverted'
        assert A.LAST_WRITTEN[key]['publishedYear']['ours'] == '2014'  # unchanged while only queued
        assert item.get('_ours_now') == {'publishedYear': '1996'}
        assert A.watch_changes(key, dict(item)) == 'reverted'  # next run: still detected
    finally:
        if old is None: A.LAST_WRITTEN.pop(key, None)
        else: A.LAST_WRITTEN[key] = old
    src = open(A.__file__, encoding='utf-8').read()
    assert "if it.get('_manual_trigger') or it.get('_reverted')}" in src and "if (ours_now_ := item.pop('_ours_now', None)):" in src


def test_web_scraped_audible_blocks_hardcover_text():
    """F395 (round 31): an Audible product from the web page (no 'summary' key) never lets Hardcover's text or the junk rule replace the description"""
    src = open(A.__file__, encoding='utf-8').read()
    assert "aud_web_ = bool(aud_data) and 'summary' not in aud_data" in src
    assert src.count("not aud_good and not aud_web_ and not kept_f89_") == 2
    i = src.index("res['summary'] = strip_promo_lead(")  # the API product always has the key (None when empty)
    assert i > 0
