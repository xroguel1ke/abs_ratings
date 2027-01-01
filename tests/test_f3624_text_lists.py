"""F3624: lists from text_chapters only for books without chapters with TEXT_LISTS=empty; a list taken before, at the file's pauses, is not replaced by Audible's. Made-up books."""
import json
import pytest
import abs_ratings as A, chapter_audio as CA, text_chapters as TC
import test_behaviour_r74 as R
from test_f1150_text_chapters import run, book, text, numbers, DUR, MARKS, OFF, ON   # noqa: F401

AUD = ([(i * R.L + 200 * (i > 0), R.L, f'Chapter {i}') for i in range(10)], None, None)   # 200 s beside the marks: the check lays it on the pauses
FIT = [dict(c, start=c['start'] + 3 * (i > 0)) for i, c in enumerate(R._chs())]


@pytest.mark.parametrize('mode,chs,ok', [(None, [], 1), (None, numbers()[:1], 1), (None, numbers(), 1), ('empty', numbers(), 0), ('nonsense', numbers(), 0), ('on', numbers(), 1), ('off', [], 0), ('0', [], 0), ('false', [], 0)])
def test_who_gets_one(run, monkeypatch, mode, chs, ok):
    monkeypatch.delenv('TEXT_LISTS') if mode is None else monkeypatch.setenv('TEXT_LISTS', mode)
    run.put(); b = book(chs=chs, marks=chs); d = str(run.dir); assert bool(TC.pending(d, [('L_w', b)])) == TC.waiting3621(d, 'L_w', b) == bool(ok)
    small = {**b, 'media': {k: v for k, v in b['media'].items() if k != 'chapters'} | {'numChapters': len(chs)}}; assert bool(TC.pending(d, [('L_w', small)])) == bool(ok)   # the web UI's listing
    run(b, aud=AUD, decide=(FIT, 'aligned')); assert (run.src == ['text_chapters']) == bool(ok)
    if not ok:
        assert run.state() == {} and run.src == ['chapter_check']      # nothing is noted, Audible's list has its turn as ever
        monkeypatch.setenv('TEXT_LISTS', 'on'); run(b, aud=AUD, decide=(FIT, 'aligned')); assert run.src == ['text_chapters']   # seen as soon as the switch allows it


def test_taken_before_and_at_the_pauses_stays(run, monkeypatch):
    run.put(); got = run(book(), aud=AUD, decide=(FIT, 'aligned'))['L_w']; monkeypatch.delenv('TEXT_LISTS'); mine = {'source': 'text_chapters', 'new': got}
    for last in (mine, None):   # None: the book had this very list before, the journal knows nothing
        assert not run(book(chs=got), aud=AUD, decide=(FIT, 'aligned'), last=last)
    run.put(v=text(ch=[dict(c) for c in MARKS], heard_share=1.0)); assert not run(book(chs=got), aud=AUD, decide=(FIT, 'aligned'), last=mine)   # the chain wrote its file anew
    assert run(book(chs=got, size=2000, mt=1798136800), aud=AUD, decide=(FIT, 'aligned'), last=mine)['L_w'] == FIT   # another audio file
    assert 'L_w' in run(book(chs=numbers(9), marks=numbers(9)), aud=AUD, decide=(FIT, 'aligned'), last=None)                       # another list
    monkeypatch.setattr(CA, 'available', lambda: True); monkeypatch.setattr(A, 'CHAPTER_AUDIO', True); monkeypatch.setattr(A, 'MATCH_CHAPTERS', True); monkeypatch.setattr(A, 'journal_last', lambda *a: mine)
    monkeypatch.setattr(CA, "known3614", lambda *a: OFF); assert TC.kept3624(str(run.dir), "L_w", book(chs=got))   # the very list this program proved and wrote
    st = run.state(); st["a.json"].pop("m"); (run.dir / TC.STATE).write_text(json.dumps(st), encoding="utf-8")   # taken before F3625
    for sil, ok in ((ON, True), (None, True), (OFF, False)):    # measured and not at the pauses: no protection
        monkeypatch.setattr(CA, "known3614", lambda *a, s=sil: s); assert bool(TC.kept3624(str(run.dir), "L_w", book(chs=got))) is ok
    monkeypatch.setattr(CA, 'known3614', lambda *a: ON); assert A.audio_chapters('w', 'L_w', 'T', book(chs=got), got, DUR, AUD) == (False, 'the chapters are those from the text of the e-book: kept')
