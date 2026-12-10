"""F638 (chain 2026-12-10, 'Bog Standard Isekai 1 - Scarred' +22.6 min, chapter 34 twice): a stretch of audio that is in the file twice
is found from the file's own pauses; only a repeat that explains the extra length over Audible's edition goes to the chain."""
import os, random, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
import abs_ratings as A
import chapter_audio as CA


def speech(dur, seed):
    """Speech-like pauses: a pause every 3-15 s, 0.6-2.5 s long."""
    r, t, out = random.Random(seed), 5.0, []
    while t < dur:
        ln = round(r.uniform(0.6, 2.5), 3); out.append((round(t, 3), round(t + ln, 3))); t += ln + r.uniform(3, 15)
    return out


def doubled(sil, a, b):
    """The audio between a and b played twice in a row (the copy right after the original)."""
    d = b - a
    return [x for x in sil if x[0] < b] + [(s + d, e + d) for s, e in sil if a <= s < b] + [(s + d, e + d) for s, e in sil if s >= b]


def test_doubled_chapter_found():
    sil = doubled(speech(20000, 1), 8000, 9360)
    r = CA.repeated_span(sil)
    assert r and abs(r[3] - 1360) < 0.5 and r[0] >= 20 and 7990 <= r[1] <= 8100


def test_clean_speech_and_other_books_no_repeat():
    for seed in range(2, 8): assert CA.repeated_span(speech(30000, seed)) is None
    assert CA.repeated_span(speech(10000, 9) + [(s + 10000, e + 10000) for s, e in speech(10000, 10)]) is None


def test_only_a_repeat_that_explains_the_extra_length(monkeypatch):
    sil = doubled(speech(20000, 3), 5000, 5600)  # 10 min twice
    monkeypatch.setattr(CA, 'available', lambda: True)
    monkeypatch.setattr(CA, 'book_silences', lambda item, d: sil)
    r, read = A.repeated_audio({}, 610)
    assert read and r and abs(r[3] - 600) < 0.5
    assert A.repeated_audio({}, 3000) == (None, True)  # +50 min: a 10 min repeat does not explain it
    monkeypatch.setattr(CA, 'book_silences', lambda item, d: None)
    assert A.repeated_audio({}, 610) == (None, False)  # by day without cached pauses: not decided


def test_wired_into_the_length_check():
    src = open(A.__file__, encoding='utf-8').read()
    i = src.index('dup_, dup_read_ = repeated_audio(item_data, abs_dur - rt_)')
    assert src.index("redownload_flag(key, item_data, 'too_long'", i) > i
    assert 'not ch_incomplete_ and not ch_dup_ and' in src  # the order is not cleared again in the same run
    assert "({'too_long'} if ch_checked_ and dup_settled_ else set())" in src
