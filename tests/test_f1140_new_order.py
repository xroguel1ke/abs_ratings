"""F1140 ('Wolves of the Calla', 2026-12-23 14:40): the chain put the parts of the file in the right order, size and length stayed the same - 29 chapters up to
94,837 s on a file of 92,884 s were never checked again. No ABS, audio or network."""
import json, os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp()); os.environ.setdefault('DATA_DIR', tempfile.mkdtemp(prefix='f1140_'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..')); sys.path.insert(0, os.path.dirname(__file__))
import pytest
import abs_ratings as A
import chapter_audio as CA
import chapter_check as CC
import embed_new as EN
import settle as RL
import test_behaviour_r74 as R
import webui.core as C

T0, T1 = 1796500000, 1798036800  # the file times before and after the swap
EMB = '2026-12-06T06:36:04+00:00'
W = 'L_wolves'


def item(i='wolves', size=1259139855, dur=92884.2, t=(T1,), end=92884.2, upd=5, **k):
    return {'id': i, 'updatedAt': upd, 'media': {'size': size, 'duration': dur, 'tags': [], 'chapters': [{'start': 0, 'end': 50, 'title': 'a'}, {'start': 50, 'end': end, 'title': 'b'}],
                                                 'audioFiles': [{'ino': str(n), 'metadata': {'mtimeMs': x * 1000 + 653, 'path': f'/{n}.m4b'}} for n, x in enumerate(t)]}, **k}
def listing(d): return {**{k: v for k, v in d.items() if k != 'media'}, 'media': {k: d['media'][k] for k in ('size', 'duration', 'tags')}}


def test_the_print_sees_a_new_order_but_not_the_mover():
    a, b = CA.file_print(item(t=(T0,))), CA.file_print(item())
    assert a == f'1259139855|92884|{T0}' and not EN.same_print(a, b) and not EN.embed_only_change(W, a, b, {W: EMB})  # Wolves was embedded once
    m = item(); m['media']['audioFiles'][0]['ino'] = '99'; m['media']['audioFiles'][0]['metadata'].update(ctimeMs=1, birthtimeMs=2); assert CA.file_print(m) == b  # cache -> array
    assert EN.same_print('1259139855|92884', b) and EN.same_print(b, CA.file_print(listing(item()))) and not EN.same_print('1|2', b) and not EN.same_print(None, b) and not EN.same_print(b, '')
    p, q = CA.file_print(item(t=(T0, T0 + 5, T0 + 9))), CA.file_print(item(t=(T0, T1, T0 + 9))); assert not EN.same_print(p, q) and CA.file_print(item(t=(T0 + 9, T0, T0 + 5))) == p
    for bad in ([{'metadata': {}}], [{}], [None], [{'metadata': {'mtimeMs': None}}], [{'metadata': {'mtimeMs': 0}}], None):
        x = item(); x['media']['audioFiles'] = bad; assert CA.file_print(x) == C.file_print(x) == '1259139855|92884'


def test_the_embed_is_still_no_swap():
    from datetime import datetime
    ts = int(datetime.fromisoformat(EMB).timestamp())
    assert EN.embed_only_change(W, f'1000|3600|{T0}', f'1100|3600|{ts - 60}', {W: EMB}) and EN.embed_only_change(W, '1000|3600', f'1100|3600|{T1}', {W: EMB})  # F633: another size
    assert EN.embed_only_change(W, f'1000|3600|{T0}', f'1000|3600|{ts - 60}', {W: EMB})  # the same size by chance: written at the time of the embed
    assert not EN.embed_only_change(W, f'1000|3600|{T0}', f'1000|3600|{ts + 9000}', {W: EMB}) and not EN.embed_only_change(W, f'1000|3600|{T0}', f'1000|3600|{ts - 60}', {})
    assert not EN.embed_only_change(W, f'1000|3600|{T0}', '1000|3600|xabc', {W: EMB}) and not EN.embed_only_change(W, f'1000|3600|{T0}', f'1000|3601|{ts}', {W: EMB})


def test_past_the_end():
    assert EN.past_end(item(end=94837)) and not EN.past_end(item(end=92914)) and not EN.past_end(listing(item(end=94837))) and not EN.past_end({}) and not EN.past_end(None)
    assert not EN.past_end(item(end=5, dur=None)) and not EN.past_end({'media': {'duration': 5, 'chapters': [None]}})


@pytest.fixture
def quick(monkeypatch, tmp_path):
    """poll(items, prints=, embedded=) -> started runs; `asked` = the ids whose full item was loaded."""
    monkeypatch.setattr(C, 'CONFIG_DIR', str(tmp_path)); monkeypatch.setattr(C, 'CHAPTER_FILES', str(tmp_path / 'cache' / 'chapter_files.json')); os.makedirs(tmp_path / 'cache')
    class Q:
        items, started, asked, down, dir = [], [], [], False, tmp_path
        def running(self): return False
        def start(self, kind, **k): Q.started.append((kind, k.get('only_items')))
        proc = None
        prints = property(lambda s: json.load(open(C.CHAPTER_FILES)))
        def poll(self, **s):
            Q.started, Q.asked = [], []; C._quick['t'] = 0
            C.quick_poll({'QUICK_MODE_MINUTES': 5, 'LIBRARY_IDS': 'L', 'MATCH_CHAPTERS': True, 'DRY_RUN': False, 'ABS_URL': 'http://abs.invalid', 'API_TOKEN': 'x', **s}); return Q.started
        def night(self):  # F3391: the books have no ASIN; their files were looked at, here only a swap counts
            self.put('cache/chapter_marks3391.json', {f"L_{d['id']}": C.file_print(listing(d)) for d in Q.items}); Q.asked = []; return C.chapter_auto_keys({'MATCH_CHAPTERS': True, 'LIBRARY_IDS': 'L', 'ABS_URL': 'http://abs.invalid', 'API_TOKEN': 'x'}, listing={'L': [listing(d) for d in Q.items]})
        def put(self, f, v): C._save_json(str(tmp_path / f), v)
    Q.items, q = [], Q()
    class Resp:
        status_code = 200
        def __init__(s, v): s.v = v
        def json(s): return s.v
    def post(url, json=None, **k):
        assert url.endswith('/api/items/batch/get') and len(json['libraryItemIds']) <= 500
        if Q.down: raise C.requests.ConnectionError('x')
        Q.asked += json['libraryItemIds']; return Resp({'libraryItems': [d for d in Q.items if d['id'] in json['libraryItemIds']]})
    monkeypatch.setattr(C, 'RUNNER', q); monkeypatch.setattr(C, 'abs_get', lambda *a, **k: Resp({'results': [listing(d) for d in Q.items]})); monkeypatch.setattr(C.requests, 'post', post)
    monkeypatch.setitem(C._quick, 'tried', {})
    def known(items, prints, embedded=()): Q.items = items; q.put('rating_history.json', {f"L_{d['id']}": 1 for d in items}); q.put('cache/chapter_files.json', prints); q.put('embedded.json', {k: EMB for k in embedded})
    q.known = known; return q


def test_old_prints_are_completed_without_a_check(quick):
    its = [item(f'b{i}', upd=i + 1) for i in range(1300)] + [item(upd=9999, end=94837)]  # the stock of today and the one real case
    quick.known(its, {f"L_{d['id']}": '1259139855|92884' for d in its}, [W])
    assert quick.poll() == [] and len(quick.asked) == 1000 and quick.prints['L_b0'].endswith(f'|{T1}') and quick.prints['L_b1200'] == '1259139855|92884'
    assert quick.poll() == [('chapters', [W])] and len(quick.asked) == 301  # only the book whose chapters run past the end
    assert quick.poll() == [] and quick.asked == []  # tried once in this process: nothing to ask again
    C._quick['tried'].clear(); assert quick.poll() == [('chapters', [W])] and quick.asked == ['wolves']  # after a restart: looked at until it is settled
    assert quick.night() == [W]
    its[-1].update(item(upd=9999)); assert quick.night() == [] and quick.asked == ['wolves'] and quick.poll() == [] and quick.night() == [] and not quick.asked  # settled (ABS keeps updatedAt when chapters are set)


def test_a_new_order_starts_one_check(quick):
    quick.known([item(t=(T0,), upd=1), item('o', t=(T0,), upd=1)], {}, [W]); assert quick.poll() == [] and quick.prints[W].endswith(str(T0))
    quick.items[0].update(item(upd=2)); quick.items[1].update(item('o', t=(T0,), upd=3))  # o: only its tags changed / moved
    assert quick.poll() == [('chapters', [W])] and quick.prints[W].endswith(str(T0)) and quick.poll() == [] and quick.night() == [W]
    quick.put('cache/chapter_files.json', {**quick.prints, W: CA.file_print(quick.items[0])}); assert quick.night() == [] and quick.poll() == [] and quick.asked == []  # the check stored it


def test_no_look_without_need(quick):
    quick.known([item(end=94837)], {W: '1259139855|92884'})
    for s in ({'MATCH_CHAPTERS': False}, {'DRY_RUN': True}): assert quick.poll(**s) == [] and not quick.asked
    type(quick).down = True; assert quick.poll() == [] and quick.prints[W] == '1259139855|92884'; type(quick).down = False  # ABS did not answer: the next poll
    quick.put('item_paths.json', {W: ['/old']}); quick.items[0]['path'] = '/new'; assert quick.poll() == [] and quick.night() == []  # F318: another book's folder
    quick.items[0]['path'] = '/old'; assert quick.poll() == [('chapters', [W])]
    quick.items[0]['media']['tags'] = ['lock_chapters']; assert quick.night() == []


def test_never_embedded_before_the_check(monkeypatch, tmp_path):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); assert 'past the end' in A.embed_why_not(W, item(end=94837))[0]


# --- the chapter check
SIL0, FIT, SHIFT = list(R.SIL), R._chs(), R._chs(off=60)


def check(monkeypatch, tmp_path, book, sil=None, proved=False, order=None, decisions=(), queue=(), aud=R.AUD, **k):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); st = tmp_path / 'st.json'; monkeypatch.setattr(A, 'REDOWNLOAD_STATUS_FILE', str(st))
    json.dump({'L_w': {'status': 'complete' if proved else 'searching'}}, open(st, 'w')); json.dump({d: {'action': 'reject', 'ts': '2026-11-10T17:35:44'} for d in decisions}, open(tmp_path / 'review_decisions.json', 'w'))
    monkeypatch.setattr(R, 'AUD', aud); monkeypatch.setattr(A, 'refine_load712', lambda: {})
    monkeypatch.setattr(R, 'SIL', sil or SIL0)
    got = {}
    real = CC.main
    def main():
        if queue: json.dump(list(queue), open(A.REVIEW_FILE, 'w'))
        if order: json.dump({'L_w': order}, open(A.REDOWNLOAD_FILE, 'w'))
        monkeypatch.setattr(A, 'abs_set_chapters', lambda iid, key, title, new, old, src: got.setdefault('new', new) and True)
        if k.get('realign'): monkeypatch.setattr(CA, 'realign_own', lambda *a: k['realign'])
        r = real(); got['open'] = [x['candidate'] for x in A.rw_json(A.REVIEW_FILE) or [] if x.get('kind') == 'chapters' and x['status'] == 'open']; return r
    monkeypatch.setattr(CC, 'main', main)
    try: got['prints'] = R._run(monkeypatch, [book], prints=k.get('prints'), decide=k.get('decide', (None, "Audible's chapters do not line up with the pauses of the file")))[0]
    finally: monkeypatch.setattr(CC, 'main', real)
    return got


def book(over=1953.0, asin='B002UUMS76', t=T1, named=True):
    b = R._book('w', [dict(c) for c in FIT[:-1]] + [dict(FIT[-1], end=R.DUR + over)], asin=asin); b['media']['audioFiles'] = [{'ino': '1', 'chapters': [], 'metadata': {'path': '/w.m4b', 'mtimeMs': t * 1000}}]; return b
ON = [(c['start'] - 1.5, c['start'] + 1.0) for c in R._chs()[1:]] + [(R.DUR - 90, R.DUR - 88)]  # the marks sit at the pauses
ENTRY = {'key': 'L_w', 'kind': 'incomplete', 'candidate': '18', 'status': 'open'}


def test_an_old_decision_never_leaves_it_open(monkeypatch, tmp_path):
    old = ('incomplete|L_w|32', 'chapters|L_w|replaced_file', 'chapters|L_w|no chapters', 'chapters|L_w|past the end 2026-12-06 07:36')
    g = check(monkeypatch, tmp_path, book(), proved=True, order={'kind': 'incomplete'}, decisions=old, queue=[ENTRY])
    assert 'new' not in g and len(g['open']) == 1 and g['open'][0].startswith(RL.PAST_END) and f"chapters|L_w|{g['open'][0]}" not in old
    assert A.download_kind698({'kind': 'chapters', 'candidate': g['open'][0]}, {'asin': 'B0'}) is None  # the file is complete: nothing to load
    g2 = check(monkeypatch, tmp_path, book(), proved=True, order={'kind': 'incomplete'}, decisions=(*old, f"chapters|L_w|{g['open'][0]}"), queue=[ENTRY]); assert g2['open'] == []  # discarded for THIS file
    assert check(monkeypatch, tmp_path, book(), proved=True, order={'kind': 'incomplete'}, queue=[ENTRY])['open'] == ['replaced_file']  # nothing decided: the entry of F122


def test_a_standing_order_is_a_decision(monkeypatch, tmp_path):
    assert check(monkeypatch, tmp_path, book(), order={'kind': 'incomplete'}, decisions=('chapters|L_w|replaced_file',))['open'] == []


def test_only_the_end_is_cut_when_the_file_is_proved(monkeypatch, tmp_path):
    g = check(monkeypatch, tmp_path, book(), sil=ON, proved=True, queue=[ENTRY], decide=(None, 'the own chapters sit at its pauses (100%): kept'))
    assert [c['start'] for c in g['new']] == [c['start'] for c in book()['media']['chapters']] and g['new'][-1]['end'] == R.DUR and not g['open']
    # 'Heir of Fire', 'Archmage' (64 % / 82 % at the pauses as they are, a drift of 9 s): moved onto the pauses rather than only cut
    g = check(monkeypatch, tmp_path, book(), sil=ON, proved=True, queue=[ENTRY], decide=(None, 'the own chapters sit at its pauses (64%): kept'), realign=(SHIFT, '69/70')); assert g['new'] == SHIFT and not g['open']
    # Audible's list has the same starts: same_chapters() compares no ends
    g = check(monkeypatch, tmp_path, book(), sil=ON, decide=(R._chs(), 'aligned')); assert g['new'][-1]['end'] == R.DUR


def test_books_without_a_list_of_audible(monkeypatch, tmp_path):
    for k in ({'aud': None}, {}):
        b = book(asin='B0TEST' if k else None)
        g = check(monkeypatch, tmp_path, b, sil=ON, **k); assert g['new'][-1]['end'] == R.DUR and not g['open']  # 'Malice': only the last chapter ends late
        g = check(monkeypatch, tmp_path, b, **k); assert 'new' not in g and g['open'][0].startswith(RL.PAST_END)  # nothing at the pauses
        g = check(monkeypatch, tmp_path, b, realign=(FIT, 'moved'), **k); assert g['new'] == FIT and not g['open']
    b = book(asin=None); b['media']['chapters'][-1] = {'start': R.DUR + 5, 'end': R.DUR + 900, 'title': 'beyond'}
    g = check(monkeypatch, tmp_path, b, sil=ON); assert 'new' not in g and g['open']  # 'Transcendence': chapters that start after the end are never cut away


def test_what_is_not_read_or_locked_stays(monkeypatch, tmp_path):
    b = book(); b['tags'] = ['lock_chapters']; old = {'key': 'L_w', 'kind': 'chapters', 'candidate': 'past the end x', 'status': 'open'}
    g = check(monkeypatch, tmp_path, b, queue=[old]); assert 'new' not in g and g['open'] == []
    fine = book(over=0); g = check(monkeypatch, tmp_path, fine, queue=[old]); assert g['open'] == []  # the chapters end with the file now
    p = f'1000|{round(R.DUR)}|{T0}'; monkeypatch.setattr(CC, 'proved1140', lambda *a: False); monkeypatch.setattr(CC, 'WORKERS', 1)
    real = R._run
    def run(mp, *a, **k): mp.setattr(CC, 'past_list1140', None); return real(mp, *a, **k)
    monkeypatch.setattr(R, '_run', run); g = check(monkeypatch, tmp_path, book(asin=None), sil=None, prints={'L_w': p}); assert g['open'] == [] and g['prints'] == {'L_w': p}  # an error: asked again


def test_a_new_order_with_fitting_ends_is_checked_too(monkeypatch, tmp_path):
    p = {'L_w': f'1000|{round(R.DUR)}|{T0}'}; monkeypatch.setattr(EN, 'load', lambda f: {'L_w': EMB} if 'embedded' in f else {})
    g = check(monkeypatch, tmp_path, book(over=0), prints=p, realign=(SHIFT, 'moved')); assert g['new'] == SHIFT and g['prints']['L_w'].endswith(str(T1))
    g = check(monkeypatch, tmp_path, book(over=0), prints={'L_w': f'1000|{round(R.DUR)}'}); assert 'new' not in g and not g['open'] and g['prints']['L_w'].endswith(str(T1))  # an old print: completed only


def test_the_entry_is_explained():
    from webui import app as W_
    with W_.app.test_request_context('/'): x = W_.explain_entry({'kind': 'chapters', 'candidate': f'{RL.PAST_END} 2026-12-23 14:40', 'reason': 'the 29 chapters run 1953 s past the end'}, {})
    assert 'no chapters' not in str(x) and 'keine Kapitel' not in str(x)


# --- review
def with_ebook(d, n): d = json.loads(json.dumps(d)); d['media']['size'] += n; d['updatedAt'] += 1; return d


def test_an_e_book_beside_the_audio_is_no_swap(quick):
    """15 books of 2026-12-22 / 23 ('Das Parfum', 'The Bacta War', 13 without an ASIN): checked again after every start of the web UI and in every night."""
    d = item(size=559203295, dur=33815.0, end=33815, t=(T0,)); d['media']['audioFiles'][0]['metadata']['size'] = 559203295
    for old in ('559203295|33815', f'559203295|33815|{T0}'):
        quick.known([with_ebook(d, 2197511)], {W: old}); assert quick.poll() == [] and quick.prints[W] == f'561400806|33815|{T0}' and quick.night() == [] and quick.poll() == [] and not quick.asked
        quick.known([with_ebook(d, 2197511)], {W: old}); assert quick.night() == [] and quick.prints[W].endswith(str(T0))
    x = with_ebook(d, 2197511); assert not EN.same_audio('559203290|33815', x) and not EN.same_audio(f'559203295|33815|{T1}', x) and not EN.same_audio(None, x) and not EN.same_audio('559203295|33800', x) and not EN.same_audio('5|33815', listing(x))


def test_a_new_order_with_another_size_on_an_embedded_book(quick):
    ts = int(__import__('datetime').datetime.fromisoformat(EMB).timestamp()); old = item(t=(ts - 60,), upd=1); quick.known([old], {}, [W]); quick.poll()
    quick.items[0] = item(size=1259139990, t=(ts + 9000,), upd=2); assert quick.poll() == [('chapters', [W])] and quick.prints[W].endswith(str(ts - 60)) and quick.night() == [W]  # the listing alone: 'our embed'
    quick.items[0] = item(size=1259139990, t=(ts - 30,), upd=3); C._quick['tried'].clear(); assert quick.poll() == [] and quick.prints[W] == CA.file_print(quick.items[0])  # our embed


def test_a_second_swap_in_the_same_process(quick):
    quick.known([item(t=(T0,), upd=1)], {}); quick.poll()
    quick.items[0] = item(size=1300000000, t=(T1,), upd=2); assert quick.poll() == [('chapters', [W])]; quick.put('cache/chapter_files.json', {W: CA.file_print(quick.items[0])})
    quick.items[0] = item(size=1300000000, t=(T1 + 600,), upd=3); assert quick.poll() == [('chapters', [W])]  # the same size: only the file time tells
    quick.items[0] = item(size=1300000000, t=(T1 + 900,), upd=4); assert quick.poll() == [('chapters', [W])]  # swapped while the check ran: its print is an older one


def test_a_restored_backup_starts_no_storm(quick, caplog):
    its = [item(f'b{i}', t=(T0,), upd=1) for i in range(150)]; quick.known(its, {}); quick.poll()
    for i, d in enumerate(its): d.update(item(f'b{i}', t=(T1 + i,), upd=2))
    its[0].update(item('b0', t=(T1,), upd=2, end=94837)); assert quick.poll() == [('chapters', ['L_b0'])] and quick.prints['L_b7'].endswith(str(T1 + 7)) and 'restored backup' in caplog.text and quick.night() == ['L_b0']
    for d in its[1:60]: d['media']['audioFiles'][0]['metadata']['mtimeMs'] += 5e6; d['updatedAt'] = 3
    assert len(quick.poll()[0][1]) == 59  # the chain at work


def test_a_print_stored_meanwhile_is_kept(quick, monkeypatch):
    quick.known([item(t=(T0,), upd=1), item('n', t=(T0,), upd=1)], {W: '1259139855|92884'}); real = C.requests.post; other = f'77|92884|{T1}'
    def post(*a, **k): quick.put('cache/chapter_files.json', {**quick.prints, W: other}); return real(*a, **k)  # a chapter check ends during the look
    monkeypatch.setattr(C.requests, 'post', post); quick.poll(); assert quick.prints == {W: other, 'L_n': f'1259139855|92884|{T0}'}


def test_the_seen_file(quick, monkeypatch):
    f = quick.dir / 'cache' / C.FILES_SEEN; quick.known([item(t=(T0,)), item('gone', t=(T0,))], {}); quick.put('cache/' + C.FILES_SEEN, {'X_other': 1}); quick.poll(); assert set(json.load(open(f))) == {'X_other', W, 'L_gone'}
    quick.items.pop(); m = os.stat(f).st_mtime_ns; quick.poll(); assert set(json.load(open(f))) == {'X_other', W}; m = os.stat(f).st_mtime_ns; quick.poll(); assert os.stat(f).st_mtime_ns == m
    real = C._save_json; monkeypatch.setattr(C, '_save_json', lambda p, v: (_ for _ in ()).throw(OSError('full')) if p == C.CHAPTER_FILES else real(p, v))
    quick.put('cache/' + C.FILES_SEEN, {}); json.dump({W: '1259139855|92884'}, open(C.CHAPTER_FILES, 'w')); quick.poll(); assert json.load(open(f)) == {}  # the prints were not saved: looked at again


def test_every_lock_of_the_chapters_counts():
    from abs_series import expand_locks
    for t in ('lock_chapters', 'lock_metadata', 'lock_all', 'lock_title', 'x'): assert EN.chapters_locked({'media': {'tags': [t]}}) == ('lock_chapters' in expand_locks({t}))
