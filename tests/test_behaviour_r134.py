"""F631 (user decision 2026-12-08: 'if it can assign the chapters correctly with certainty, it should always happen automatically'):
chapter_check.main with fakes and SYNTHETIC pause lists (no ABS / audio / network). A book with an open 'replaced_file' review entry gets
an alignment attempt in every chapter check - also when its file print did not change and its old marks sit at Audible's starts (King of
Duels, the Redwall books: compared once at the swap, then 'ok' by the fast path for good). Its own chapter list shifted onto the new
pauses is written (names kept) and the entry closes; an ambiguous pause list writes nothing and the entry stays. The automatic pass reads
audio only 02:00-06:00 unless the run allows it (AUDIO_READ_ANYTIME); the scheduled scan gets the chapter follow-up."""
import json, os, random, sys, tempfile
os.environ.setdefault('DATA_DIR', tempfile.mkdtemp(prefix='r134_'))
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp(prefix='r134c_'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A
import chapter_audio as CA
import chapter_check as CC

N, SHIFT = 24, 37.0
NAMES = ['Wolves', 'Fire', 'Sea', 'Wall', 'Road', 'Ash', 'Iron', 'Glass']


def _own(seed=11):
    rnd = random.Random(seed)
    lens = [1500.0 * rnd.uniform(0.6, 1.4) for _ in range(N)]
    starts, t = [], 0.0
    for l in lens: starts.append(t); t += l
    chs = [{'id': i, 'start': s, 'end': s + l, 'title': f"{i + 1}. The {NAMES[i % len(NAMES)]}"} for i, (s, l) in enumerate(zip(starts, lens))]
    return chs, t, rnd


def _pauses(starts, total, rnd, offsets=(SHIFT,), alternate=False):
    """Sentence pauses (0.6-1.6 s every 3-12 s) + a 3.4 s chapter pause before each start (+offset), the first word 0.8 s after it.
    alternate: the chapter pauses take the offsets in turn (chapter 1 the first, chapter 2 the second ...) - no offset explains them."""
    sil, t = [], 5.0
    while t < total + max(offsets):
        d = rnd.uniform(0.6, 1.6); sil.append((t, t + d)); t += d + rnd.uniform(3, 12)
    for i, s in enumerate(starts[1:]):
        for off in ([offsets[i % len(offsets)]] if alternate else offsets): sil.append((s + off - 2.6, s + off + 0.8))
    return sorted(sil)


class _Resp:
    def __init__(s, j): s._j = j
    def json(s): return s._j


def _run(monkeypatch, chs, dur, sil, aud, entries, prints=None, size=1000):
    tmp = tempfile.mkdtemp(prefix='r134run_')
    for mod, name in ((CC, 'FILES_FILE'), (CC, 'AUD_CACHE_FILE'), (A, 'REVIEW_FILE'), (A, 'REDOWNLOAD_FILE'), (A, 'RESULTS_FILE'),
                      (A, 'LAST_WRITTEN_FILE')):
        monkeypatch.setattr(mod, name, os.path.join(tmp, name.lower() + '.json'))
    book = {'id': 'kd', 'tags': [], 'media': {'size': size, 'duration': dur, 'chapters': chs, 'audioFiles': [],
                                              'metadata': {'title': 'King of Duels', 'asin': 'B0TEST'}}}
    fp = CA.file_print(book)
    json.dump(prints if prints is not None else {'L_kd': fp}, open(CC.FILES_FILE, 'w'))  # the print did NOT change since the swap run
    json.dump([dict({'key': 'L_kd', 'title': 'King of Duels', 'kind': 'chapters', 'status': 'open', 'reason': 'x', 'evidence': [],
                     'run': 'old', 'created_run': 'old'}, candidate=c) for c in entries], open(A.REVIEW_FILE, 'w'))
    writes, logs = [], []
    monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(A, 'ABS_URL', 'http://abs.invalid'); monkeypatch.setattr(A, 'API_TOKEN', 'x'); monkeypatch.setattr(A, 'LIBRARY_IDS', ['L'])
    monkeypatch.setattr(A, 'setup_logging', lambda: None); monkeypatch.setattr(A, 'export_review', lambda: None)
    monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': lambda s, url, **k: _Resp({'results': [{'id': 'kd'}]})})())
    monkeypatch.setattr(CC, 'load_full_items', lambda sess, url, items: [(it, book, None) for it in items])
    monkeypatch.setattr(A, 'audible_chapters', lambda asin, dom: aud)
    monkeypatch.setattr(A, 'redownload_flag', lambda *a, **k: None)
    monkeypatch.setattr(A, 'abs_set_chapters', lambda iid, key, title, new, old, src: writes.append(new) or True)
    monkeypatch.setattr(CA, 'available', lambda: True)
    monkeypatch.setattr(CA, 'book_silences', lambda d, cache_dir: list(sil))
    monkeypatch.setattr(CC.logging, 'info', lambda msg, *a, **k: logs.append(str(msg)))
    assert CC.main() == 0
    q = json.load(open(A.REVIEW_FILE))
    return writes, {x['candidate']: x['status'] for x in q}, logs


def test_shifted_own_list_is_realigned_and_entry_closes_when_audible_does_not_fit(monkeypatch):
    chs, total, rnd = _own()
    sil = _pauses([c['start'] for c in chs], total, rnd)
    # Audible's list: another cut (no fit with the file's pauses, no fit with the own marks)
    aud = ([(i * total / 9, total / 9, f"Chapter {i + 1}") for i in range(9)], None, None)
    writes, st, logs = _run(monkeypatch, chs, total + SHIFT, sil, aud, ['replaced_file'])
    assert len(writes) == 1, logs
    new = writes[0]
    assert [c['title'] for c in new] == [c['title'] for c in chs]  # the book's OWN names
    assert max(abs(n['start'] - (o['start'] + SHIFT)) for n, o in zip(new[1:], chs[1:])) < 1.6
    assert st['replaced_file'] == 'obsolete'
    assert any('moved the 24 chapters onto the new file' in l for l in logs), logs
    assert any('Automatic chapter alignment (F631): 1 open chapter review entry, 1 checked, 1 aligned and closed' in l for l in logs), logs


def test_king_of_duels_case_fast_path_ok_is_no_longer_skipped(monkeypatch):
    # own marks = Audible's starts (classify 'ok'), file print unchanged since the swap run: before F631 never compared again
    chs, total, rnd = _own(seed=12)
    sil = _pauses([c['start'] for c in chs], total, rnd)
    aud = ([(c['start'], c['end'] - c['start'], f"Chapter {i + 1}") for i, c in enumerate(chs)], None, None)
    assert CC.classify(chs, total + SHIFT, aud)[0] == 'ok'
    writes, st, logs = _run(monkeypatch, chs, total + SHIFT, sil, aud, ['replaced_file'])
    assert len(writes) == 1 and [c['title'] for c in writes[0]] == [c['title'] for c in chs], logs  # own names (own list first)
    assert abs(writes[0][5]['start'] - (chs[5]['start'] + SHIFT)) < 1.6
    assert st['replaced_file'] == 'obsolete'
    # without the open entry the fast path keeps it as before (nothing read, nothing written)
    writes, st, logs = _run(monkeypatch, chs, total + SHIFT, sil, aud, [])
    assert writes == []


def test_rival_offset_is_rejected_by_the_strict_aligner():
    chs, total, rnd = _own(seed=13)
    # the same chapter pattern twice, 60 s apart: the offset aligner sees a rival offset (> 10 s away) and declines
    sil = _pauses([c['start'] for c in chs], total, rnd, offsets=(SHIFT, SHIFT + 60.0))
    ref = [(c['start'], c['end'] - c['start'], c['title']) for c in chs]
    assert CA.silence_align(ref, total + SHIFT + 60, sil) is None


def test_ambiguous_pauses_write_nothing_and_entry_stays(monkeypatch):
    chs, total, rnd = _own(seed=13)
    # chapter pauses at two offsets 60 s apart in turn: no shift, segment, proportion or drift explains them
    sil = _pauses([c['start'] for c in chs], total, rnd, offsets=(SHIFT, SHIFT + 60.0), alternate=True)
    aud = ([(i * total / 9, total / 9, f"Chapter {i + 1}") for i in range(9)], None, None)
    writes, st, logs = _run(monkeypatch, chs, total + SHIFT + 60, sil, aud, ['replaced_file'])
    assert writes == [], writes
    assert st['replaced_file'] == 'open'
    assert any('own chapters not moved' in l for l in logs), logs
    assert any('1 checked, 0 aligned and closed, 1 stay on the review list' in l for l in logs), logs


def test_only_sentence_pauses_write_nothing(monkeypatch):
    chs, total, rnd = _own(seed=14)
    sil = [p for p in _pauses([c['start'] for c in chs], total, rnd) if p[1] - p[0] < 2]
    aud = ([(i * total / 9, total / 9, f"Chapter {i + 1}") for i in range(9)], None, None)
    writes, st, _ = _run(monkeypatch, chs, total + SHIFT, sil, aud, ['replaced_file'])
    assert writes == [] and st['replaced_file'] == 'open'


def test_switch_off_keeps_old_behaviour(monkeypatch):
    chs, total, rnd = _own(seed=12)
    sil = _pauses([c['start'] for c in chs], total, rnd)
    aud = ([(c['start'], c['end'] - c['start'], f"Chapter {i + 1}") for i, c in enumerate(chs)], None, None)
    monkeypatch.setattr(CC, 'AUTO_ALIGN', False)
    writes, st, _ = _run(monkeypatch, chs, total + SHIFT, sil, aud, ['replaced_file'])
    assert writes == [] and st['replaced_file'] == 'open'


# ---------------------------------------------------------------- audio-read window
def test_window_blocks_daytime_unless_allowed(monkeypatch):
    import datetime as dt
    monkeypatch.setattr(CA, 'CACHE_ONLY', False); monkeypatch.setattr(CA, 'NIGHT_ONLY', True); monkeypatch.setattr(CA, 'AUDIO_ANYTIME', False)
    assert CA.cache_only(dt.datetime(2026, 12, 8, 14, 0)) is True   # daytime: no audio
    assert CA.cache_only(dt.datetime(2026, 12, 8, 3, 0)) is False   # inside 02:00-04:00
    assert CA.cache_only(dt.datetime(2026, 12, 8, 4, 0)) is True    # the window has closed
    monkeypatch.setattr(CA, 'NIGHT_ONLY', False); monkeypatch.setattr(CA, 'CACHE_ONLY', True)
    assert CA.cache_only(dt.datetime(2026, 12, 8, 14, 0)) is True   # a daytime run of the web UI
    monkeypatch.setattr(CA, 'AUDIO_ANYTIME', True)
    assert CA.cache_only(dt.datetime(2026, 12, 8, 14, 0)) is False  # explicitly allowed for this run


def test_daytime_book_silences_reads_no_audio(monkeypatch, tmp_path):
    f = tmp_path / 'a.m4b'; f.write_bytes(b'x')
    monkeypatch.setattr(CA, 'FFMPEG', '/bin/true'); monkeypatch.setattr(CA, 'audio_files', lambda d: [(str(f), 100.0)])
    monkeypatch.setattr(CA, 'file_silences', lambda p: (_ for _ in ()).throw(AssertionError('audio read by day')))
    monkeypatch.setattr(CA, 'cache_only', lambda now=None: True)
    assert CA.book_silences({}, str(tmp_path / 'c')) is None
    monkeypatch.setattr(CA, 'cache_only', lambda now=None: False)
    monkeypatch.setattr(CA, 'file_silences', lambda p: [(1.0, 2.0)])
    assert CA.book_silences({}, str(tmp_path / 'c')) == [(1.0, 2.0)]


def _runner_env(monkeypatch, hour, kind, run_settings=None, trigger='manual', only=('L_kd',), **kw):
    import webui.core as C
    import datetime as dt
    seen = {}
    class P:
        pid, args = 4242, []
        def __init__(s, cmd, **kw): seen.update(kw['env']); seen['_cmd'] = cmd
        def wait(s): return 0
        def poll(s): return 0
    tick = {'n': 0}
    class F(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            tick['n'] += 1; return dt.datetime(2026, 12, 8, hour, 0, tick['n'] % 60)
    monkeypatch.setattr(C, 'datetime', F)
    monkeypatch.setattr(C.subprocess, 'Popen', P)
    monkeypatch.setattr(C, 'other_script_pids', lambda own=None: [])
    monkeypatch.setattr(C, 'load_settings', lambda: dict(C.DEFAULTS, ABS_URL='http://abs.invalid', API_TOKEN='x', LIBRARY_IDS='L'))
    monkeypatch.setenv('AUDIO_READ_ANYTIME', 'true')  # never inherited from the container's environment
    r = C.RunManager()
    rid, err = r.start(kind, only_items=list(only) or None, run_settings=run_settings, trigger=trigger, **kw)
    assert err is None, err
    return seen


def test_runner_daytime_chapter_run_is_cache_only_unless_allowed(monkeypatch):
    env = _runner_env(monkeypatch, 14, 'chapters')
    assert env.get('CHAPTER_CACHE_ONLY') == 'true' and 'AUDIO_READ_ANYTIME' not in env
    env = _runner_env(monkeypatch, 3, 'chapters', trigger='schedule')
    assert env.get('CHAPTER_NIGHT_ONLY') == 'true' and 'CHAPTER_CACHE_ONLY' not in env and 'AUDIO_READ_ANYTIME' not in env
    env = _runner_env(monkeypatch, 14, 'chapters', run_settings={'AUDIO_READ_ANYTIME': True})
    assert env.get('AUDIO_READ_ANYTIME') == 'true' and 'CHAPTER_CACHE_ONLY' not in env and 'CHAPTER_NIGHT_ONLY' not in env
    assert env['ONLY_ITEMS'] == 'L_kd' and env['_cmd'][-1].endswith('chapter_check.py')
    env = _runner_env(monkeypatch, 14, 'item', run_settings={'AUDIO_READ_ANYTIME': True})  # a single-book scan too
    assert env.get('AUDIO_READ_ANYTIME') == 'true' and 'CHAPTER_CACHE_ONLY' not in env


def test_scheduled_scan_gets_the_chapter_follow_up(monkeypatch):
    import webui.core as C
    cfg = tempfile.mkdtemp(prefix='r134s_')
    monkeypatch.setattr(C, 'CONFIG_DIR', cfg); monkeypatch.setattr(C, 'CHAPTER_FILES', os.path.join(cfg, 'chapter_files.json'))
    C._save_json(os.path.join(cfg, 'review_queue.json'), [
        {'key': 'L_a', 'kind': 'chapters', 'candidate': 'replaced_file', 'status': 'open'},
        {'key': 'L_b', 'kind': 'chapters', 'candidate': 'no chapters'},
        {'key': 'L_c', 'kind': 'chapters', 'candidate': 'replaced_file', 'status': 'obsolete'},
        {'key': 'L_d', 'kind': 'title', 'candidate': 'x', 'status': 'open'}])
    C._save_json(C.CHAPTER_FILES, {'L_s': '100|50', 'L_u': '100|50', 'L_m': '100|50'})
    C._save_json(os.path.join(cfg, 'item_paths.json'), {'L_m': ['/old']})
    os.makedirs(os.path.join(cfg, 'cache')); C._save_json(os.path.join(cfg, 'cache', 'chapter_marks3391.json'), {k: '200|50' for k in ('L_s', 'L_n')} | {'L_u': '100|50'})  # F3391: looked at already
    s = {'MATCH_CHAPTERS': True, 'LIBRARY_IDS': 'L'}
    listing = {'L': [{'id': 's', 'media': {'size': 200, 'duration': 50}},             # swapped in place (quick mode off / unreadable)
                     {'id': 'u', 'media': {'size': 100, 'duration': 50}},             # unchanged
                     {'id': 'm', 'path': '/new', 'media': {'size': 200, 'duration': 50}},  # F318: another folder - no swap
                     {'id': 'n', 'media': {'size': 200, 'duration': 50}}]}             # first sight
    assert C.chapter_auto_keys(s, listing=listing) == ['L_a', 'L_b', 'L_s']
    assert C.chapter_auto_keys(dict(s, MATCH_CHAPTERS=False), listing=listing) == []
    monkeypatch.setattr(C, 'chapter_auto_keys', lambda s_: ['L_a'])
    (k, kw), = C.scheduled_after(s)
    assert k == 'chapters' and kw['only_items'] == ['L_a'] and kw['trigger'] == 'schedule' and 'AUDIO_READ_ANYTIME' not in kw['run_settings']
    monkeypatch.setattr(C, 'chapter_auto_keys', lambda s_: []); C._save_json(os.path.join(C.CONFIG_DIR, 'chapter_verdicts3614.json'), {})  # F3620: the first look has been
    assert C.scheduled_after(s) is None
    src = open(C.__file__, encoding='utf-8').read()
    assert "RUNNER.start('full', trigger='schedule', label='Scheduled scan', after=scheduled_after(s))" in src


def test_quick_mode_swap_takes_the_same_path(monkeypatch):
    # the chain's in-place swap (quick mode starts a chapter run for the changed print): no review entry yet - the own list is moved
    # onto the new file's pauses the same way and no entry is raised
    chs, total, rnd = _own(seed=15)
    sil = _pauses([c['start'] for c in chs], total, rnd)
    aud = ([(c['start'], c['end'] - c['start'], f"Chapter {i + 1}") for i, c in enumerate(chs)], None, None)
    writes, st, logs = _run(monkeypatch, chs, total + SHIFT, sil, aud, [], prints={'L_kd': f"999|{round(total)}"})
    assert len(writes) == 1 and [c['title'] for c in writes[0]] == [c['title'] for c in chs], logs
    assert abs(writes[0][7]['start'] - (chs[7]['start'] + SHIFT)) < 1.6
    assert st == {}


def test_prop_align_rejects_a_pattern_that_fits_at_two_offsets(monkeypatch):
    # follow-up 2026-12-08 ('only WITH CERTAINTY'): the chapter pattern twice, 60 s apart - prop_align picked the copy nearest the length
    # ratio (23/23, chance 1e-14); now it rejects like silence_align's rival rule. One copy alone is still found
    for seed in (13, 14, 15):
        chs, total, rnd = _own(seed=seed)
        ref = [(c['start'], c['end'] - c['start'], c['title']) for c in chs]
        sil2 = _pauses([c['start'] for c in chs], total, random.Random(seed), offsets=(SHIFT, SHIFT + 60.0))
        assert CA.prop_align(ref, total + SHIFT + 60, sil2) is None, seed
        sil1 = _pauses([c['start'] for c in chs], total, random.Random(seed))
        r = CA.prop_align(ref, total + SHIFT, sil1)
        assert r and r['hit'] >= 0.9 * r['total'], seed
        # spoken chapter title: a second pause 5 s later is no rival
        sil5 = _pauses([c['start'] for c in chs], total, random.Random(seed), offsets=(SHIFT, SHIFT + 5.0))
        assert CA.prop_align(ref, total + SHIFT + 5, sil5), seed
    # the whole chapter check: nothing written, the entry stays
    chs, total, rnd = _own(seed=13)
    sil = _pauses([c['start'] for c in chs], total, rnd, offsets=(SHIFT, SHIFT + 60.0))
    aud = ([(i * total / 9, total / 9, f"Chapter {i + 1}") for i in range(9)], None, None)
    writes, st, _ = _run(monkeypatch, chs, total + SHIFT + 60, sil, aud, ['replaced_file'])
    assert writes == [] and st['replaced_file'] == 'open'


def test_ebook_text_check_by_day_only_for_the_run_that_asks(monkeypatch):
    """F1109: one full run on purpose; never a normal run, a single book or a broken value."""
    env = _runner_env(monkeypatch, 14, 'full', run_settings={'EBOOK_TEXT_NOW': 2500}, only=())
    assert (env.get('EBOOK_TEXT_CHECK'), env.get('EBOOK_TEXT_PER_NIGHT')) == ('all', '2500')
    for kind, rs in (('full', None), ('full', {'EBOOK_TEXT_NOW': 'x'}), ('full', {'EBOOK_TEXT_NOW': 0}), ('item', {'EBOOK_TEXT_NOW': 5})):
        assert _runner_env(monkeypatch, 14, kind, run_settings=rs, only=()).get('EBOOK_TEXT_CHECK') != 'all'
    on = {'EBOOK_TEXT_NOW': 5}  # review: a selection, the schedule, quick mode
    for kw in ({}, {'only': (), 'trigger': 'schedule'}, {'only': (), 'trigger': 'quick'}):
        assert _runner_env(monkeypatch, 14, 'full', run_settings=on, **kw).get('EBOOK_TEXT_CHECK') != 'all'
    assert _runner_env(monkeypatch, 14, 'full', run_settings=on, only=(), pending_key='x').get('EBOOK_TEXT_CHECK') == 'all'
