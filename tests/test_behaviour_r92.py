"""F555 (round 92): product facts stored for a book without ratings yet; F556 (user 2026-12-06): cover retries over a day, then daily"""
import os, sys, tempfile
from datetime import datetime, timezone, timedelta
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))


def test_retry_schedule():
    import webui.core as C
    old = (datetime.now(timezone.utc) - timedelta(hours=25)).isoformat()
    C._quick['cover'].clear()
    assert C._cover_retry_due('k1', {'n': 9, 'ts': old, 'replace': False})        # missing cover: daily
    assert not C._cover_retry_due('k2', {'n': 9, 'ts': old, 'replace': True})     # replacement: ends
    assert C._cover_retry_due('k3', {'n': 5, 'ts': (datetime.now(timezone.utc) - timedelta(hours=5)).isoformat()})


def test_f555_source():
    s = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    assert "sst_record(key, 'audible', 'not_found', None, aud_facts=aud_data if" in s
