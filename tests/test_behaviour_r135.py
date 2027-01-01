"""F633 (2026-12-08): ABS's embed-metadata rewrites the tags - only the file SIZE changes, not its length. Quick mode took 165 embedded
books for files the chain replaced and started chapter runs that moved the chapters of the SAME recording. Now a size-only print change
of a book abs_ratings embedded (embedded.json) stores the new print (quick_poll, chapter_auto_keys, the embed itself) and chapter_check
keeps the chapters; a length change (chain swap) still starts the chapter check as before. All fakes, no ABS / audio / network."""
import json, os, sys, tempfile, time
os.environ.setdefault('DATA_DIR', tempfile.mkdtemp(prefix='r135_'))
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp(prefix='r135c_'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A
import chapter_audio as CA
import chapter_check as CC
import embed_new as EN


def test_embed_only_change_rule():
    emb = {'L_a': '2026-12-08T10:00:00+00:00'}
    assert EN.embed_only_change('L_a', '1000|3600', '1100|3600', emb)
    assert not EN.embed_only_change('L_a', '1000|3600', '1100|3601', emb)   # length moved: a swap
    assert not EN.embed_only_change('L_b', '1000|3600', '1100|3600', emb)   # never embedded by abs_ratings
    assert not EN.embed_only_change('L_a', '1000|3600', '1000|3600', emb)   # no change
    assert not EN.embed_only_change('L_a', None, '1100|3600', emb) and not EN.embed_only_change('L_a', 'x', '1100|3600', emb)


# ------------------------------------------------------------------ web UI: quick mode + scheduled follow-up
def _quick(monkeypatch, items, prints, embedded):
    import webui.core as C
    cfg = tempfile.mkdtemp(prefix='r135q_')
    monkeypatch.setattr(C, 'CONFIG_DIR', cfg); monkeypatch.setattr(C, 'CHAPTER_FILES', os.path.join(cfg, 'cache', 'chapter_files.json'))
    os.makedirs(os.path.join(cfg, 'cache'))
    C._save_json(C.CHAPTER_FILES, prints)
    C._save_json(os.path.join(cfg, 'embedded.json'), embedded)
    C._save_json(os.path.join(cfg, 'rating_history.json'), {f"L_{it['id']}": 1 for it in items})  # all known: no 'new book' run
    started = []

    class R:
        proc = None
        def running(self): return False
        def start(self, kind, **kw): started.append((kind, kw.get('only_items')))

    class Resp:
        def json(self): return {'results': items}

    monkeypatch.setattr(C, 'RUNNER', R()); monkeypatch.setattr(C, 'abs_get', lambda *a, **k: Resp())
    C._quick['t'] = 0; C._quick['tried'] = {}
    C.quick_poll({'QUICK_MODE_MINUTES': 15, 'LIBRARY_IDS': 'L', 'MATCH_CHAPTERS': True, 'DRY_RUN': False})
    return started, json.load(open(C.CHAPTER_FILES))


def _it(i, size, dur): return {'id': i, 'media': {'size': size, 'duration': dur}}


def test_quick_mode_embed_only_size_change_starts_no_chapter_run(monkeypatch):
    started, prints = _quick(monkeypatch, [_it('e', 1100, 3600.2)], {'L_e': '1000|3600'}, {'L_e': '2026-12-08T10:00:00+00:00'})
    assert started == [] and prints == {'L_e': '1100|3600'}  # the embedded file's print stored instead of a chapter run


def test_quick_mode_length_change_still_starts_the_chapter_run(monkeypatch):
    # an embedded book the chain swapped later (other length) - and a never-embedded book with a new size: both as before
    started, prints = _quick(monkeypatch, [_it('e', 2500, 3710.0), _it('n', 1100, 3600.0)], {'L_e': '1000|3600', 'L_n': '1000|3600'},
                             {'L_e': '2026-12-08T10:00:00+00:00'})
    assert started == [('chapters', ['L_e', 'L_n'])], started
    assert prints == {'L_e': '1000|3600', 'L_n': '1000|3600'}  # the chapter check stores the new prints, not quick mode


def test_scheduled_follow_up_skips_embedded_files_and_stores_their_print(monkeypatch):
    import webui.core as C
    cfg = tempfile.mkdtemp(prefix='r135s_')
    monkeypatch.setattr(C, 'CONFIG_DIR', cfg); monkeypatch.setattr(C, 'CHAPTER_FILES', os.path.join(cfg, 'chapter_files.json'))
    C._save_json(C.CHAPTER_FILES, {'L_e': '100|50', 'L_s': '100|50'})
    C._save_json(os.path.join(cfg, 'embedded.json'), {'L_e': '2026-12-08T10:00:00+00:00', 'L_s': '2026-12-08T10:00:00+00:00'})
    os.makedirs(os.path.join(cfg, 'cache')); C._save_json(os.path.join(cfg, 'cache', 'chapter_marks3391.json'), {'L_e': '100|50', 'L_s': '100|50'})  # F3391: looked at before the embed
    listing = {'L': [_it('e', 200, 50), _it('s', 200, 61)]}  # e: embed only; s: embedded, then swapped (other length)
    assert C.chapter_auto_keys({'MATCH_CHAPTERS': True, 'LIBRARY_IDS': 'L'}, listing=listing) == ['L_s']
    assert json.load(open(C.CHAPTER_FILES)) == {'L_e': '200|50', 'L_s': '100|50'}


# ------------------------------------------------------------------ chapter_check
class _Resp:
    def __init__(s, j): s._j = j
    def json(s): return s._j


def _chapters():
    chs, t = [], 0.0
    for i in range(12):
        chs.append({'id': i, 'start': t, 'end': t + 1500.0, 'title': f"{i + 1}. Part {i + 1}"}); t += 1500.0
    return chs, t


def _check(monkeypatch, chs, dur, prints, embedded, size=1100):
    tmp = tempfile.mkdtemp(prefix='r135run_')
    for mod, name in ((CC, 'FILES_FILE'), (CC, 'AUD_CACHE_FILE'), (CC, 'EMBEDDED_FILE'), (A, 'REVIEW_FILE'), (A, 'REDOWNLOAD_FILE'),
                      (A, 'RESULTS_FILE'), (A, 'LAST_WRITTEN_FILE')):
        monkeypatch.setattr(mod, name, os.path.join(tmp, name.lower() + '.json'))
    book = {'id': 'b', 'tags': [], 'media': {'size': size, 'duration': dur, 'chapters': chs, 'audioFiles': [],
                                             'metadata': {'title': 'Same Book', 'asin': 'B0TEST'}}}
    json.dump(prints, open(CC.FILES_FILE, 'w')); json.dump(embedded, open(CC.EMBEDDED_FILE, 'w')); json.dump([], open(A.REVIEW_FILE, 'w'))
    # Audible's list = the book's marks (fast path 'ok'); the pauses sit 40 s later (as if another file) - a 'replaced' file would move them
    aud = ([(c['start'], c['end'] - c['start'], c['title']) for c in chs], None, None)
    sil = sorted([(c['start'] + 40 - 2.6, c['start'] + 40 + 0.8) for c in chs[1:]] + [(t, t + 0.8) for t in range(7, int(dur), 9)])
    writes, logs, reads = [], [], []
    monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(A, 'ABS_URL', 'http://abs.invalid'); monkeypatch.setattr(A, 'API_TOKEN', 'x'); monkeypatch.setattr(A, 'LIBRARY_IDS', ['L'])
    monkeypatch.setattr(A, 'setup_logging', lambda: None); monkeypatch.setattr(A, 'export_review', lambda: None)
    monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': lambda s, url, **k: _Resp({'results': [{'id': 'b'}]})})())
    monkeypatch.setattr(CC, 'load_full_items', lambda sess, url, items: [(it, book, None) for it in items])
    monkeypatch.setattr(A, 'audible_chapters', lambda asin, dom: aud)
    monkeypatch.setattr(A, 'redownload_flag', lambda *a, **k: None)
    monkeypatch.setattr(A, 'abs_set_chapters', lambda iid, key, title, new, old, src: writes.append(new) or True)
    monkeypatch.setattr(CA, 'available', lambda: True)
    monkeypatch.setattr(CA, 'book_silences', lambda d, cache_dir: reads.append(1) or list(sil))
    monkeypatch.setattr(CC.logging, 'info', lambda msg, *a, **k: logs.append(str(msg)))
    monkeypatch.setenv('CHAPTER_RECHECK', '')
    assert CC.main() == 0
    return writes, reads, logs, json.load(open(CC.FILES_FILE))


def test_chapter_check_keeps_chapters_of_an_embedded_file(monkeypatch):
    chs, total = _chapters()
    writes, reads, logs, prints = _check(monkeypatch, chs, total, {'L_b': f"1000|{round(total)}"}, {'L_b': '2026-12-08T10:00:00+00:00'})
    assert writes == [] and reads == [], logs  # no audio read, nothing moved
    assert any('same recording (only the embedded tags changed): chapters kept' in l for l in logs), logs
    assert prints == {'L_b': f"1100|{round(total)}"}  # the embedded file's print is stored


def test_chapter_check_still_treats_a_size_change_of_a_never_embedded_book_as_replaced(monkeypatch):
    chs, total = _chapters()
    writes, reads, logs, prints = _check(monkeypatch, chs, total, {'L_b': f"1000|{round(total)}"}, {})
    assert reads and not any('only the embedded tags changed' in l for l in logs), logs  # checked against its audio as before (F536)


# ------------------------------------------------------------------ the embed itself (abs_ratings.embed_new_books)
class _R:
    def __init__(self, code=200, js=None): self.status_code, self._js, self.text = code, js, ''
    def json(self): return self._js


def _embed(monkeypatch, stored, dur_after=3600.0):
    cfg = tempfile.mkdtemp(prefix='r135e_')
    os.makedirs(os.path.join(cfg, 'cache'))
    it = {'id': 'i1', 'addedAt': int((time.time() - 3600) * 1000),
          'media': {'size': 1000, 'duration': 3600.0, 'metadata': {'title': 'Book', 'subtitle': '', 'asin': 'B000000001'},
                    'audioFiles': [{'metadata': {'path': '/a.m4b', 'mtimeMs': 1, 'size': 1000}}]}}
    st = {'embedded': False}

    def get(url, **k):
        if url.endswith('/api/tasks'):
            return _R(js={'tasks': [{'action': 'embed-metadata', 'data': {'libraryItemId': 'i1'}, 'isFinished': True}] if st['embedded'] else [],
                          'queuedTaskData': {}})
        if st['embedded']:
            it['media']['size'], it['media']['duration'] = 1100, dur_after
            it['media']['audioFiles'][0]['metadata'].update(mtimeMs=2, size=1100)
        return _R(js=it)

    def post(url, **k):
        if 'embed-metadata' in url: st['embedded'] = True
        return _R(200, {'result': 'UPDATED'})

    json.dump({'L_i1': stored}, open(os.path.join(cfg, 'cache', 'chapter_files.json'), 'w'))
    monkeypatch.setattr(A, 'SCRIPT_DIR', cfg)
    for k_, v_ in (('EMBED_NEW_BOOKS', True), ('QUICK_RUN', True), ('DRY_RUN', False), ('ONLY_ITEMS', ['L_i1']), ('EMBED_JOBS', {}),
                   ('OUR_WRITTEN', set())):
        monkeypatch.setattr(A, k_, v_)
    monkeypatch.setitem(A.RESULTS, 'L_i1', {'run': A.RUN_ID, 'status': 'ok'})
    monkeypatch.setattr(A.recorder, 'RECORD_DIR', None, raising=False); monkeypatch.setattr(A.recorder, 'REPLAY_DIR', None, raising=False)
    monkeypatch.setattr(A.abs_session, 'get', get); monkeypatch.setattr(A.abs_session, 'post', post)
    monkeypatch.setattr(A, 'journal_change', lambda *a, **k: None)
    monkeypatch.setattr(A, 'embed_why_not', lambda *a, **k: None)
    monkeypatch.setattr(A, 'wait_for_abs_scan', lambda *a, **k: None)
    monkeypatch.setattr(EN, 'listening1795', lambda *a, **k: set())  # F1851: nobody listens
    monkeypatch.setattr(EN, 'place_why_not3612', lambda *a, **k: None)  # F3612: the file lies on the cache disk
    monkeypatch.setattr(EN, 'lock_state', lambda *a, **k: 'absent')
    monkeypatch.setattr(EN, 'TASK_POLL_SEC', 0)
    A.embed_new_books()
    assert 'L_i1' in json.load(open(os.path.join(cfg, 'embedded.json')))
    return json.load(open(os.path.join(cfg, 'cache', 'chapter_files.json'))).get('L_i1')


def test_embed_records_the_new_print_of_the_same_recording(monkeypatch):
    assert _embed(monkeypatch, '1000|3600') == '1100|3600'


def test_embed_never_hides_a_length_change(monkeypatch):
    # the rescan after the embed shows another length (a swap at the same time): the old print stays - the chapter check sees the swap
    assert _embed(monkeypatch, '1000|3600', dur_after=3700.0) == '1000|3600'
