"""Round 45: F490 a failed Hardcover print-ISBN query blocks the audio-ISBN fallback in this run; F491 LN evidence in the year majority / fill"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A


def test_failed_query_blocks_audio_isbn(monkeypatch):
    monkeypatch.setattr(A, 'hc_query', lambda *a, **k: None)
    assert A.hc_replacement_isbn({'id': 1}, 'B0TEST1234', 3600) is None
    assert 'B0TEST1234' in A.HC_ISBN_FAILED
    monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True)
    aud = {'asin': 'B0TEST1234', 'runtime_sec': 3600, 'narrators_raw': ['X']}
    assert A.audio_isbn_fallback('B0TEST1234', aud, 3600, ['X'], True, 'k', None) is None


def test_ln_evidence_in_source():
    s = open(A.__file__, encoding='utf-8').read()
    assert s.count("is_light_novel(meta.get('genres'), hc_data, titles=(title, (aud_data or {}).get('title_raw')), publisher=meta.get('publisher'))") >= 3
