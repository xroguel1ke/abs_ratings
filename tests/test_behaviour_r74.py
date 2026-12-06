"""Review round 74 (chapter_check.main with fakes, no ABS / audio / network): F536 a file only re-tagged whose old chapters never fit
is no 'replaced' file (no replaced_file review entry), a true swap of fitting chapters still is; F537 a failed chapter write keeps the old
file print (None = rule skip keeps the new one); F538 the print is stored only for books really checked (no ASIN / doubled listing: no;
lock_chapters: yes - the documented choice)."""
import json, os, sys, tempfile
os.environ.setdefault('DATA_DIR', tempfile.mkdtemp(prefix='r74_'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A
import chapter_audio as CA
import chapter_check as CC

N, L = 10, 3000.0
DUR = N * L
AUD = ([(i * L, L, f"Chapter {i + 1}: {['Wolves', 'Fire', 'Sea', 'Wall', 'Road'][i % 5]}") for i in range(N)], None, None)
SIL = [(i * L + 1500.0, i * L + 1502.0) for i in range(N)]  # the new file's pauses: none at the old chapter times


def _chs(off=0.0, last_end=DUR):
    return [{'id': i, 'start': (s + off if i else 0.0), 'end': (AUD[0][i + 1][0] + off if i + 1 < N else last_end), 'title': t}
            for i, (s, _, t) in enumerate(AUD[0])]


def _book(iid, chs, size=1000, asin='B0TEST', tags=()):
    return {'id': iid, 'tags': list(tags), 'media': {'size': size, 'duration': DUR, 'chapters': chs, 'audioFiles': [],
                                                     'metadata': {'title': f"Book {iid}", 'asin': asin}}}


class _Resp:
    def __init__(s, j): s._j = j
    def json(s): return s._j


def _run(monkeypatch, books, prints=None, decide=(None, 'no safe alignment (test)'), write=True, dup=()):
    tmp = tempfile.mkdtemp(prefix='r74run_')
    for mod, name in ((CC, 'FILES_FILE'), (CC, 'AUD_CACHE_FILE'), (A, 'REVIEW_FILE'), (A, 'REDOWNLOAD_FILE'), (A, 'RESULTS_FILE'),
                      (A, 'LAST_WRITTEN_FILE')):
        monkeypatch.setattr(mod, name, os.path.join(tmp, name.lower() + '.json'))
    if prints: json.dump(prints, open(CC.FILES_FILE, 'w'))
    byid = {b['id']: b for b in books}
    writes = []
    monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(A, 'ABS_URL', 'http://abs.invalid'); monkeypatch.setattr(A, 'API_TOKEN', 'x'); monkeypatch.setattr(A, 'LIBRARY_IDS', ['L'])
    monkeypatch.setattr(A, 'setup_logging', lambda: None); monkeypatch.setattr(A, 'export_review', lambda: None)
    monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': lambda s, url, **k: _Resp({'results': [{'id': i} for i in byid]})})())
    monkeypatch.setattr(CC, 'load_full_items', lambda sess, url, items: [(it, byid[it['id']], None) for it in items])
    monkeypatch.setattr(A, 'audible_chapters', lambda asin, dom: AUD)
    monkeypatch.setattr(A, 'redownload_flag', lambda *a, **k: None)
    monkeypatch.setattr(A, 'abs_set_chapters', lambda iid, key, title, new, old, src: writes.append(key) or write)
    monkeypatch.setattr(CA, 'available', lambda: True)
    monkeypatch.setattr(CA, 'book_silences', lambda d, cache_dir: list(SIL))
    monkeypatch.setattr(CA, 'decide', lambda chs0, dur, aud, sil: (decide[0](chs0) if callable(decide[0]) else decide[0], decide[1]))
    monkeypatch.setattr(CA, 'duplicate_audio', lambda d: ['a.mp3', 'a.mp3'] if d['id'] in dup else [])
    monkeypatch.setattr(CA, 'realign_own', lambda chs0, dur, sil: (None, 'no steady shift (test)'))
    monkeypatch.setattr(CA, 'realign_on_marks', lambda chs0, fch, dur: (None, 'no marks (test)'))
    assert CC.main() == 0
    rq = A.rw_json(A.REVIEW_FILE) or []
    return (A.rw_json(CC.FILES_FILE) or {}), [x for x in rq if x.get('candidate') == 'replaced_file'], writes


def test_f536_retag_of_never_fitting_chapters_is_no_replaced_file(monkeypatch):
    # The Book of Three: own chapters 700 s off Audible's starts (never at the pauses); embed/m4b changed only the size
    prints, rf, _ = _run(monkeypatch, [_book('b3', _chs(off=700.0), size=2000)], prints={'L_b3': f"1000|{round(DUR)}"})
    assert rf == [], rf
    assert prints['L_b3'] == f"2000|{round(DUR)}"  # checked like an unchanged book: the new print is kept


def test_f536_true_swap_of_fitting_chapters_still_flagged(monkeypatch):
    # old marks at Audible's starts (why0 = CHANGED ...), new file's pauses elsewhere: F122/F338/F340 path unchanged
    prints, rf, _ = _run(monkeypatch, [_book('sw', _chs(), size=2000)], prints={'L_sw': f"1000|{round(DUR)}"})
    assert [x['key'] for x in rf] == ['L_sw'], rf


def test_f536_swap_with_new_length_is_replaced_even_if_never_fitting(monkeypatch):
    # chain swap: the length moved 600 s, old chapters never at Audible's starts -> replaced handling as before (review entry)
    _, rf, _ = _run(monkeypatch, [_book('sl', _chs(off=700.0), size=2000)], prints={'L_sl': f"1000|{round(DUR) + 600}"})
    assert [x['key'] for x in rf] == ['L_sl'], rf
    # 2 s or less (rounding / re-mux) is no swap
    _, rf, _ = _run(monkeypatch, [_book('sm', _chs(off=700.0), size=2000)], prints={'L_sm': f"1000|{round(DUR) - 2}"})
    assert rf == [], rf


def test_f537_failed_write_keeps_old_print(monkeypatch):
    newlist = lambda chs0: [dict(c, start=(c['start'] + 1500.0 if i else 0.0)) for i, c in enumerate(chs0)]
    prints, _, writes = _run(monkeypatch, [_book('w', _chs(off=700.0), size=2000)], prints={'L_w': f"1000|{round(DUR)}"},
                             decide=(newlist, 'aligned (test)'), write=False)
    assert writes == ['L_w'] and prints['L_w'] == f"1000|{round(DUR)}", prints  # checked again next run
    prints, _, _ = _run(monkeypatch, [_book('w', _chs(off=700.0), size=2000)], decide=(newlist, 'aligned (test)'), write=False)
    assert 'L_w' not in prints, prints  # first sight + failed write: no print either
    prints, _, _ = _run(monkeypatch, [_book('w', _chs(off=700.0), size=2000)], prints={'L_w': f"1000|{round(DUR)}"},
                        decide=(newlist, 'aligned (test)'), write=None)
    assert prints['L_w'] == f"2000|{round(DUR)}"  # None = a rule skip (undone list): stays as before


def test_f537_failed_cut_keeps_old_print(monkeypatch):
    # chapters run 100 s past the file's end, own marks kept: the F338 cut is written - and fails
    prints, _, writes = _run(monkeypatch, [_book('c', _chs(last_end=DUR + 100.0))], decide=(None, 'own chapters kept (test)'), write=False)
    assert writes == ['L_c'] and 'L_c' not in prints, prints
    prints, _, _ = _run(monkeypatch, [_book('c', _chs(last_end=DUR + 100.0))], decide=(None, 'own chapters kept (test)'), write=True)
    assert prints['L_c'] == f"1000|{round(DUR)}"


def test_f538_print_only_for_checked_books(monkeypatch):
    old = f"1000|{round(DUR)}"
    books = [_book('na', _chs(), size=2000, asin=None), _book('du', _chs(), size=2000), _book('lk', _chs(), size=2000, tags=['lock_chapters']),
             _book('ok', _chs(), size=1000)]
    prints, _, _ = _run(monkeypatch, books, prints={'L_na': old, 'L_du': old, 'L_lk': old}, dup={'du'})
    assert prints['L_na'] == old, prints  # no ASIN: not checked - the swap is still seen once it has one
    assert prints['L_du'] == old, prints  # doubled listing: not checked
    assert prints['L_lk'] == f"2000|{round(DUR)}", prints  # lock_chapters: print kept current (never re-flagged every quick poll)
    assert prints['L_ok'] == old, prints  # really checked: stored


def test_r74_in_source():
    src = open(CC.__file__, encoding='utf-8').read()
    assert 'if changed and (fit0 or dmv): replaced.add(key)' in src and src.count('# F537') >= 2
