"""F3136: Audible's chapters never take the place of a finer division of the book. Made-up books."""
import os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A, chapter_audio as CA, chapter_check as CC


def L(starts, end, names=None): return [{'id': i, 'start': float(s), 'end': float(e), 'title': names[i] if names else f'Kapitel {i + 1}'} for i, (s, e) in enumerate(zip(starts, [*starts[1:], end]))]


OWN = L([0, 900, 5000, 7200, 9900, 15000, 16100, 21000], 25000)
AUD = L([0, 20, 902, 9901, 24900], 25000, ['Opening Credits', 'Prologue', 'The Lamp', 'The Harbour', 'End Credits'])


def test_joined():
    r = CA.finer3136(OWN, AUD); assert [c['title'] for c in r] == ['Opening Credits', 'Prologue', 'The Lamp', 'The Lamp (2)', 'The Lamp (3)', 'The Harbour', 'The Harbour (2)', 'The Harbour (3)', 'The Harbour (4)', 'End Credits']
    assert [c['start'] for c in r] == [0, 20, 902, 5000, 7200, 9901, 15000, 16100, 21000, 24900] and all(a['end'] == b['start'] for a, b in zip(r, r[1:])) and r[-1]['end'] == 25000 and [c['id'] for c in r] == list(range(10))
    assert A.same_chapters(CA.finer3136(r, AUD), r, tol=4.0)  # the next look finds nothing to do


def test_a_single_chapter_is_no_division():
    new = L([0, 15, 16100], 16250, ['Opening Credits', 'The Lamp', 'End Credits']); own = L([0, 2873, 6079, 10724], 16250); assert CA.finer3136(own, new) is own
    assert CA.finer3136(L([0, 4000, 8000, 12000], 16250), new) is None and CA.finer3136(own[:1], new) is None  # cut evenly / nothing there


def test_file_parts_are_no_division():
    assert CA.finer3136(L(range(0, 25000, 300), 25000), AUD) is None                                     # tracks of five minutes
    assert CA.finer3136(L([0, 1500, 5000, 7200, 11000, 15000, 16100, 21000], 25000), AUD) is None       # Audible's chapters begin somewhere else
    assert CA.finer3136(OWN, L([0, 900, 5000, 7200, 9900, 15000, 16100, 21000], 25000, list('ABCDEFGH'))) is None  # the same division: Audible's names
    assert CA.finer3136(OWN, L([0, 900, 9900], 60000, list('ABC'))) is None and CA.finer3136([], AUD) is None  # another file


TRACKS = L([k for i in range(5) for k in range(i * 6000, i * 6000 + 4200, 300)], 30000)
AUD_T = L([0, 6000, 12000, 18000], 30000, ['The Lamp', 'The Harbour', 'The Storm', 'Home'])


def test_the_tracks_of_a_cd_are_no_chapters():
    one = lambda t: [dict(c, title=t(i)) for i, c in enumerate(TRACKS)]
    for t in (lambda i: 'The Lamp (Unabridged)', lambda i: f'Track {i + 1}', lambda i: f'{i + 1:03}', lambda i: ''): assert CA.tracks3136(one(t)) and CA.finer3136(one(t), AUD_T) is None
    assert not CA.tracks3136(one(lambda i: f'The day of {chr(97 + i % 26) * (i // 26 + 3)}')) and CA.finer3136(one(lambda i: f'The day of {chr(97 + i % 26) * (i // 26 + 3)}'), AUD_T)  # names of their own
    uneven = L([k * k * 12 for k in range(50)], 30000); assert not CA.tracks3136(uneven) and not CA.tracks3136(OWN)


def test_short_chapters_need_no_parts():
    assert CA.finer3136(L([s / 5 for s in (0, 900, 5000, 7200, 9900, 15000, 16100, 21000)], 5000), [dict(c, start=c['start'] / 5, end=c['end'] / 5) for c in AUD]) is None


def test_written_so_for_every_source_of_audible(monkeypatch):
    got = []; monkeypatch.setattr(A, 'DRY_RUN', True); monkeypatch.setattr(A, 'journal_change', lambda i, k, t, f, o, n, s, **kw: got.append((s, len(n)))); monkeypatch.setattr(A, 'undone_chapters1251', lambda k, n: False); monkeypatch.setattr(A, 'chapter_names1251', lambda k, n: n)
    for s in ('audible_chapters', 'audible_chapters_audio', 'chapter_check', 'manual', 'chapters_finer3136'): A.abs_set_chapters('i', 'k', 'T', AUD, OWN, s)
    assert got == [('audible_chapters', 10), ('audible_chapters_audio', 10), ('chapter_check', 10), ('manual', 5), ('chapters_finer3136', 5)]
    got.clear(); assert A.abs_set_chapters('i', 'k', 'T', AUD, CA.finer3136(OWN, AUD), 'chapter_check') is None and not got


def test_given_back(monkeypatch):
    j = {'source': 'audible_chapters', 'old': OWN, 'new': AUD}; monkeypatch.setattr(A, 'journal_last', lambda k, f: j)
    assert len(CC.finer_back3136('k', AUD)) == 10 and CC.finer_back3136('k', OWN) is None  # changed since
    j['source'] = 'manual'; assert CC.finer_back3136('k', AUD) is None
