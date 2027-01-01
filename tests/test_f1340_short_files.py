"""F1340 ('Transcendence', 2026-12-23): a download cut off from the start, its mp3 header claimed 83,011 s, 71,729 s are in it (the import's tag clean-up set it right). The chapter check moved the old
chapters onto the pauses and called the book settled: no order, no review entry, 3 h missing. A short length is noted first and ordered by a later run. No ABS, audio or network."""
import json, os, sys, tempfile, time
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp()); os.environ.setdefault('DATA_DIR', tempfile.mkdtemp(prefix='f1340_'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..')); sys.path.insert(0, os.path.dirname(__file__))
import pytest
import abs_ratings as A
import chapter_audio as CA
import chapter_check as CC
import test_behaviour_r74 as R
import test_embed_new as E

K, ASIN, TGR = 'L_t', 'B01LXQV044', ['Tim Gerard Reynolds']
FLAG = A.redownload_flag


def item(dur=71729.0, asin=ASIN, narrators=TGR, i='t', path='/books/06 - Transcendence {Tim Gerard Reynolds}', tags=(), comment=None, **md):
    return {'id': i, 'path': path, 'media': {'duration': dur, 'size': 9, 'tags': list(tags), 'chapters': [], 'audioFiles': [{'ino': '1', 'metadata': {'path': '/a.m4b'}, 'metaTags': {'tagComment': comment}}],
                                              'metadata': {'title': 'Transcendence', 'authors': [{'name': 'R.A. Salvatore'}], 'narrators': list(narrators), 'asin': asin, **md}}}
def state(was=1384, rt=82980, asin=ASIN, raw=TGR): return {'file_min': was, 'aud': {'asin': asin, 'runtime_sec': rt, 'narrators_raw': list(raw)}}


def age(s=3700):
    """The notes are s older (-1 = forgotten)."""
    d = A.rw_json(A.short_file1340()) or {}; d = {k: dict(v, ts=v['ts'] - s) if k != '_old' else v for k, v in d.items()} if s > 0 else {}
    A.rw_json(A.short_file1340(), d)


@pytest.fixture
def lab(monkeypatch, tmp_path):
    class L:
        items, asked, down = [], [], False
        def orders(self): return A.rw_json(A.REDOWNLOAD_FILE) or {}
        def run(self): L.asked = []; return A.shrunk_files1340('L', [{**d, 'media': {k: v for k, v in d['media'].items() if k != 'audioFiles'}} for d in L.items])
        def put(self, f, v): json.dump(v, open(getattr(A, f), 'w'))
        def notes(self): return {k: v for k, v in (A.rw_json(A.short_file1340()) or {}).items() if k != '_old'}
        def order(self): age(-1); n = self.run(); assert n == 0; age(); return self.run()  # two readings, an hour apart
        def prints(self, v): os.makedirs(tmp_path / 'cache', exist_ok=True); json.dump(v, open(tmp_path / 'cache' / 'chapter_files.json', 'w'))
    for f in ('REDOWNLOAD_FILE', 'REDOWNLOAD_STATUS_FILE', 'REVIEW_FILE'): monkeypatch.setattr(A, f, str(tmp_path / f.lower()))
    for n, v in (('SOURCE_STATE', {K: state()}), ('RESULTS', {}), ('FILLED_NARR', set()), ('_AUDCH698', [{}]), ('DRY_RUN', False), ('ABS_URL', 'http://abs.invalid')): monkeypatch.setattr(A, n, v)
    def get(s, url, **k):
        if L.down: raise ConnectionError('x')
        L.asked.append(url.rsplit('/', 1)[1]); return R._Resp(next(d for d in L.items if d['id'] == L.asked[-1]))
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': get})()); L.items = [item()]; l_ = L(); l_.prints({f'L_{i}': '9|71729' for i in ['t', 'fine'] + [f'b{n}' for n in range(20)]}); return l_


# --- the stock check
def test_transcendence_is_ordered_once(lab):
    lab.items.append(item(82990.0, i='fine')); A.SOURCE_STATE['L_fine'] = state()
    assert lab.run() == 0 and lab.asked == ['t'] and lab.orders() == {} and list(lab.notes()) == [K]  # one request, for this book only; the first reading orders nothing
    A.SOURCE_STATE[K]['file_min'] = 1195; assert lab.run() == 0 and lab.asked == [] and lab.orders() == {}  # the book step has noted the new length; too early for the second reading
    age(); assert lab.run() == 1 and lab.asked == ['t'] and lab.notes() == {}
    o = lab.orders(); assert list(o) == [K] and o[K]['kind'] == 'incomplete' and o[K]['missing_min'] == 188 and o[K]['was_min'] == 1384 and o[K]['asin'] == ASIN and '1384 -> 1195 min' in o[K]['reason']
    A.SOURCE_STATE[K]['file_min'] = 1384; assert lab.run() == 0 and lab.asked == [] and lab.orders() == o and lab.notes() == {}
    lab.items[0] = item(82985.0); assert lab.run() == 0 and lab.orders() == {}  # its full length again


@pytest.mark.parametrize('then', [82990.0, 75000.0, 0])
def test_a_short_moment_orders_nothing(lab, then):
    """ABS scanned in the middle of a copy: whole again, still growing, or not readable at the second reading."""
    lab.run(); A.SOURCE_STATE[K]['file_min'] = 1195; age(); lab.items[0] = item(then); assert lab.run() == 0 and lab.orders() == {}
    assert (K in lab.notes()) == (then == 0)  # not there at the moment: says nothing
    lab.items[0] = dict(item(), isMissing=True); assert lab.run() == 0 and lab.orders() == {}


def test_still_growing_starts_anew(lab):
    lab.run(); age(); lab.items[0] = item(75000.0); assert lab.run() == 0 and lab.notes()[K]['dur'] == 75000.0 and time.time() - lab.notes()[K]['ts'] < 60


def test_the_book_got_another_asin_meanwhile(lab):
    lab.run(); age(); A.SOURCE_STATE[K] = state(1195, 71700, 'B000000000', ['Bo Reed']); lab.items[0] = item(asin='B000000000', narrators=['Bo Reed'])
    assert lab.run() == 0 and lab.orders() == {} and lab.notes() == {}
    A.SOURCE_STATE[K] = state(); lab.items[0] = item(); assert lab.order() == 1
    lab.items[0] = item(asin='B000000000'); assert lab.run() == 0 and lab.orders() == {}  # an order for the old ASIN would bring the wrong book


def test_another_file_is_no_shrunk_one(lab):
    """1984: the file was swapped for another recording, ABS shows the old reader and ASIN until the book step has searched."""
    lab.prints({K: '12|83011'}); assert lab.run() == 0 and lab.notes()[K]['swapped']; age(); assert lab.run() == 0 and lab.asked == [] and lab.orders() == {}
    lab.prints({K: '9|71729'}); assert lab.run() == 0 and lab.notes()[K]['swapped']  # the chapter check has stored the new print: still the same swap
    assert A.note_short1340(K, item(), 188, 'its chapters fit') and not lab.notes()[K].get('swapped')  # its pauses are this recording's
    A.SOURCE_STATE[K]['file_min'] = 1195; age(); assert lab.run() == 1
    os.remove(A.REDOWNLOAD_FILE); A.SOURCE_STATE[K] = state(); lab.prints({}); assert lab.order() == 0  # no print, not our embed: not known
    big = item(); big['media']['size'] = 600_500_000; lab.items[0] = big; lab.prints({K: '600000000|83011'}); assert lab.order() == 1  # our embed: the size stays
    os.remove(A.REDOWNLOAD_FILE); lab.prints({K: '607000000|83911'}); assert lab.order() == 1
    os.remove(A.REDOWNLOAD_FILE); lab.prints({K: '690000000|83011'}); assert lab.order() == 0


def test_you_discarded_it(lab):
    q = lambda m, a='reject': json.dump({f'incomplete|{K}|{m}': {'action': a}}, open(os.path.join(A.SCRIPT_DIR, 'review_decisions.json'), 'w'))
    q(187); assert lab.order() == 0
    q(8); assert lab.order() == 1  # that was about another file
    os.remove(A.REDOWNLOAD_FILE); q(188, 'accept'); assert lab.order() == 1


def test_old_books_five_a_day(lab, monkeypatch):
    lab.items[:] = [item(i=f'b{i}') for i in range(12)]; A.SOURCE_STATE.update({f'L_b{i}': state(1195) for i in range(12)})
    for i, d in enumerate(lab.items): assert A.note_short1340(f"L_{d['id']}", d, 188, 'short', old=i < 9)
    assert lab.run() == 0; age(); assert lab.run() == 5 + 3 and len(lab.notes()) == 4 and len(lab.asked) == 8  # three new files are not limited
    assert lab.run() == 0 and lab.asked == []
    d = A.rw_json(A.short_file1340()); d['_old'] = [t - 86401 for t in d['_old']]; A.rw_json(A.short_file1340(), d); assert lab.run() == 4 and lab.notes() == {} and len(lab.orders()) == 12


def test_a_test_run_and_a_failed_answer(lab, monkeypatch, caplog):
    type(lab).down = True; assert lab.run() == 0 and lab.notes() == {}
    type(lab).down = False; lab.run(); age(); type(lab).down = True; assert lab.run() == 0 and K in lab.notes() and lab.orders() == {}
    type(lab).down = False; monkeypatch.setattr(A, 'DRY_RUN', True); caplog.set_level('INFO'); n = lab.notes(); assert lab.run() == 1 and lab.orders() == {} and lab.notes() == n and 'would be handed' in caplog.text
    json.dump({}, open(A.short_file1340(), 'w')); caplog.clear(); assert lab.run() == 0 and lab.notes() == {} and 'would be handed' in caplog.text


@pytest.mark.parametrize('it, st', [
    (item(82990.0), state()),                                  # nothing happened
    (item(82990.0), state(was=1500)),                          # 'Shantaram': a longer file was replaced by one as long as Audible's
    (item(71729.0), state(was=1195)),                          # short from the start: the chapter check's case
    (item(71729.0), state(was=1384, rt=71700)),                # another edition came, Audible's runtime is that of the new file
    (item(78900.0), state(was=1384, rt=78850)),                # re-timed, as long as its edition
    (item(82700.0), state()),                                  # 5 min
    (item(82300.0), state()),                                  # 11 min of 23 h: under 1 %
    (item(71729.0, asin='B000000000'), state()),               # another product
    (item(71729.0, asin=None), state()),
    (item(71729.0, narrators=['Michael Scherer']), state()),   # another reader
    (item(71729.0, narrators=[]), state()),
    (item(71729.0, comment='Read by Michael Scherer'), state()),  # F665b: ABS still shows the reader of the old file
    (item(71729.0, abridged=True), state()), (item(71729.0, subtitle='Abridged'), state()), (item(71729.0, path='/b/Transcendence (gekürzt)'), state()),
    (item(71729.0, tags=['lock_all']), state()), (dict(item(), isMissing=True), state()),
    (item(None), state()), (item(), {'file_min': 1384}), (item(), {'aud': state()['aud']}), (item(), {}), (item(), None)])
def test_no_order(lab, it, st):
    lab.items[:] = [it]; A.SOURCE_STATE[K] = st; assert lab.order() == 0 and lab.orders() == {} and lab.notes() == {}


def test_what_is_the_same_recording(lab):
    A.FILLED_NARR.add(K); assert A.shrunk1340(K, item())  # copied from Audible, but the file had exactly its length
    assert not A.same_edition1340(K, item(), state()['aud']); A.FILLED_NARR.clear(); assert A.same_edition1340(K, item(), state()['aud'])
    cast = ['Ann Moon', 'Bo Reed', 'Cy Lane']; A.SOURCE_STATE[K] = state(raw=cast); it = item(narrators=['Full Cast']); assert A.shrunk1340(K, it) and not A.same_edition1340(K, it, state(raw=cast)['aud'])
    assert A.shrunk1340(K, item(narrators=['Bo Reed'], subtitle='Unabridged')); A.RESULTS[K] = {'status': 'other_edition'}; assert not A.shrunk1340(K, item(narrators=['Bo Reed']))


def test_credits_and_previews_are_nothing_missing(lab):
    A._AUDCH698[0][ASIN] = {'aud': [[[0, 71700, 'Chapter 1'], [71700, 11280, 'Preview of the next book']], None, None]}; assert lab.order() == 0
    A._AUDCH698[0][ASIN]['aud'][0][1][2] = 'Epilogue'; assert lab.order() == 1


def test_ordered_or_proved_already(lab):
    lab.put('REDOWNLOAD_FILE', {K: {'kind': 'too_long'}}); assert lab.order() == 0
    lab.put('REDOWNLOAD_FILE', {K: {'kind': 'chapters', 'since': '2026-12-01'}}); assert lab.order() == 1 and lab.orders()[K]['since'] == '2026-12-01' and lab.orders()[K]['kind'] == 'incomplete'
    os.remove(A.REDOWNLOAD_FILE); lab.put('REDOWNLOAD_STATUS_FILE', {K: {'status': 'complete'}}); assert lab.order() == 0
    os.remove(A.REDOWNLOAD_STATUS_FILE); e = {'key': K, 'kind': 'incomplete', 'status': 'noted', 'proved': 71729}
    lab.put('REVIEW_FILE', [e]); assert lab.order() == 0
    lab.put('REVIEW_FILE', [dict(e, proved=82900)]); assert lab.order() == 1  # proved for the file before


def test_many_at_once_are_a_trouble_of_abs(lab):
    lab.items[:] = [item(i=f'b{i}') for i in range(A.SHRUNK1340_MAX + 1)]; A.SOURCE_STATE.update({f"L_{d['id']}": state() for d in lab.items}); assert lab.order() == 0 and lab.orders() == {} and lab.asked == []
    lab.items.pop(); assert lab.order() == A.SHRUNK1340_MAX


def test_wiring():
    src = open(A.__file__, encoding='utf-8').read(); q, b = src.index('def run_libraries('), src.index('def build_queue(')
    for a in (q, b): assert src.index('shrunk_files1340(lib_id', a) - a < 6000
    assert src.index('order_shrunk1340(key, item_data)  # F1340') < src.index("SOURCE_STATE[key]['file_min'] = round(abs_dur / 60)")


# --- a new import: ABS measures the file after our embed
def test_after_the_embed(monkeypatch, tmp_path):
    abs_, _, _ = E.setup(monkeypatch, E.item(asin=ASIN)); m = abs_.it['media']; m['duration'] = 83011.0; m['metadata']['narrators'] = TGR; said = []
    monkeypatch.setattr(A, 'REDOWNLOAD_FILE', str(tmp_path / 'r')); monkeypatch.setattr(A, 'REDOWNLOAD_STATUS_FILE', str(tmp_path / 's')); monkeypatch.setattr(A, 'note_short1340', lambda k, d, m, w, was=None: said.append((k, m, was)))
    monkeypatch.setattr(A, 'SOURCE_STATE', {E.KEY: state()}); monkeypatch.setattr(A, '_AUDCH698', [{}]); post = abs_.post
    def scan(url, **k):
        if url.endswith('/scan'): m['duration'] = 71729.0
        return post(url, **k)
    monkeypatch.setattr(A.abs_session, 'post', scan); A.embed_new_books()
    assert said == [(E.KEY, 188, 1384)]


# --- the chapter check: Audible 10 x 3,000 s, the file 28,000 s
D = 28000.0
CUT = [dict(c, end=min(c['end'], D)) for c in R._chs() if c['start'] < D]
MOVED = [dict(c, start=c['start'] + (60 if i else 0)) for i, c in enumerate(CUT)]
NO = "Audible's chapters do not line up with the pauses of the file"


def check(monkeypatch, tmp_path, chs=None, dur=D, decide=(None, NO), realign=None, marks=None, was=None, order=None, status=None, added=0, size=900, narrators=('Ann Moon',), raw=('Ann Moon',), sil=None, files=None, prints=True, dry=False):
    monkeypatch.setenv('CHAPTER_ORDERS', 'new')   # F3640 off: these are about the 'incomplete' orders
    b = R._book('t', [dict(c) for c in chs or R._chs()]); b['media'].update(duration=dur); b['media']['metadata']['narrators'] = list(narrators); b['addedAt'] = added
    if files: b['media']['audioFiles'] = files
    for f in ('SOURCE_STATE_FILE', 'REDOWNLOAD_STATUS_FILE', 'FILLED_NARR_FILE'): monkeypatch.setattr(A, f, str(tmp_path / f))
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, '_AUDCH698', [{}]); monkeypatch.setattr(A, 'FILLED_NARR', set()); monkeypatch.setattr(A, 'refine_load712', lambda: {})
    json.dump({K: {'file_min': was, 'aud': {'asin': 'B0TEST', 'runtime_sec': R.DUR, 'narrators_raw': list(raw)}}}, open(A.SOURCE_STATE_FILE, 'w')); json.dump({K: {'status': status}} if status else {}, open(A.REDOWNLOAD_STATUS_FILE, 'w'))
    got, real = {'new': None}, CC.main
    def main():
        monkeypatch.setattr(A, 'redownload_flag', FLAG); monkeypatch.setattr(A, 'DRY_RUN', dry)
        monkeypatch.setattr(A, 'abs_set_chapters', lambda iid, key, title, new, old, src: got.update(new=new) or True)
        if realign: monkeypatch.setattr(CA, 'realign_own', lambda *a: (realign, 'moved (test)'))
        if marks: monkeypatch.setattr(CA, 'realign_on_marks', lambda *a: (marks, 'marks (test)'))
        if sil is None: monkeypatch.setattr(CA, 'book_silences', lambda d, c: None)
        else: monkeypatch.setattr(CA, 'book_silences', lambda d, c: sil)
        if order: json.dump({K: order}, open(A.REDOWNLOAD_FILE, 'w'))
        if os.path.exists(A.short_file1340()): os.remove(A.short_file1340())
        r = real(); got.update(first=(A.rw_json(A.REDOWNLOAD_FILE) or {}).get(K), note=(A.rw_json(A.short_file1340()) or {}).get(K)); age(); monkeypatch.setattr(A, 'SOURCE_STATE', A.rw_json(A.SOURCE_STATE_FILE))
        monkeypatch.setattr(A, 'RESULTS', {}); monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': lambda s, url, **k: R._Resp(b)})()); A.shrunk_files1340('L', [b])  # the next run, an hour later
        got['order'] = (A.rw_json(A.REDOWNLOAD_FILE) or {}).get(K); return r
    monkeypatch.setattr(CC, 'main', main)
    p_ = {K: f'{size}|{round(R.DUR)}'} if prints else {K: f'1000|{round(dur)}'}; os.makedirs(tmp_path / 'cache', exist_ok=True); json.dump(p_, open(tmp_path / 'cache' / 'chapter_files.json', 'w'))
    try: R._run(monkeypatch, [b], prints=p_, decide=decide)
    finally: monkeypatch.setattr(CC, 'main', real)
    return got
OFF = list(R.SIL)  # no pause at any chapter start
AT = [(c['start'] - 1.5, c['start'] + 1.0) for c in CUT[1:]]  # every mark at a pause

LATE = [dict(c, start=c['start'] + (700 if i else 0)) for i, c in enumerate(CUT)]
AT700 = [(c['start'] - 1.5, c['start'] + 1.0) for c in LATE[1:]]


BRANCHES = {
    'own_': dict(realign=MOVED, sil=OFF, prints=False),                                 # past the end, the unchanged print
    'moved': dict(chs=CUT, realign=MOVED, sil=OFF),
    'moved by marks': dict(chs=CUT, marks=MOVED, sil=OFF),
    'moved within 3 s': dict(chs=CUT, realign=[dict(c, start=c['start'] + (1 if i else 0)) for i, c in enumerate(CUT)], sil=OFF),
    'own_first': dict(chs=CUT, decide=(R._chs(1500.0)[:9], 'aligned'), realign=MOVED, sil=OFF),
    'kept': dict(chs=LATE, decide=(None, 'the own chapters sit at its pauses (100%): kept'), sil=AT700, prints=False),
    "at Audible's starts": dict(chs=CUT, prints=False)}                                 # nothing is read


@pytest.mark.parametrize('b', BRANCHES)
def test_corrected_and_ordered(monkeypatch, tmp_path, b):
    k = BRANCHES[b]; g = check(monkeypatch, tmp_path, **k)
    assert g['order'] and g['order']['kind'] == 'incomplete' and g['order']['missing_min'] == 33 and g['first'] is None, g  # noted only, ordered by the next run
    assert (g['new'] is None) == (b in ('moved within 3 s', 'kept', "at Audible's starts"))  # the chapters are corrected all the same
    assert check(monkeypatch, tmp_path, **k, dry=True)['order'] is None
    o = {'kind': 'incomplete', 'reason': 'ours', 'updated': 'x'}; assert check(monkeypatch, tmp_path, **k, order=o)['order'] == o  # ordered already: untouched
    assert check(monkeypatch, tmp_path, **k, status='complete')['order'] is None  # the whole text is read
    assert check(monkeypatch, tmp_path, **k, narrators=['Bo Reed'])['order'] is None
    assert check(monkeypatch, tmp_path, **k, raw=[])['order'] is None
    assert check(monkeypatch, tmp_path, **k, order={'kind': 'chapters'})['order']['kind'] == 'incomplete'  # its chapters fit now, the length does not


def test_a_complete_file_gets_no_order_and_loses_the_old_one(monkeypatch, tmp_path):
    for k in (dict(realign=R._chs(60.0), sil=OFF), dict(chs=R._chs(last_end=R.DUR + 100), decide=(None, 'the own chapters sit at its pauses: kept'), sil=AT, prints=False)):  # moved; the last one cut
        g = check(monkeypatch, tmp_path, dur=R.DUR, order={'kind': 'incomplete', 'was_min': 500}, **k); assert g['order'] is None and g['new']


def test_shrunk_is_seen_without_reading_audio(monkeypatch, tmp_path):
    """By day the pauses are not read (F409): the order does not wait for the night."""
    g = check(monkeypatch, tmp_path, was=500, size=1000); assert g['new'] is None and g['order']['was_min'] == 500 and g['order']['missing_min'] == 33
    assert check(monkeypatch, tmp_path)['order'] is None and check(monkeypatch, tmp_path, was=467)['order'] is None
    g = check(monkeypatch, tmp_path, was=500, size=1000, chs=CUT, realign=MOVED, sil=OFF); assert g['new'] and g['order']['was_min'] == 500  # one order, by the first rule


def test_a_faster_copy_is_whole(monkeypatch, tmp_path):
    """The file plays at 28/30 of Audible's length: all its chapters are shorter by that factor, nothing is missing."""
    f = D / R.DUR; fast = [dict(c, start=c['start'] * f, end=c['end'] * f) for c in R._chs()]; at = [(c['start'] - 1.5, c['start'] + 1.0) for c in fast[1:]]
    assert check(monkeypatch, tmp_path, realign=fast, sil=OFF)['order'] is None                                                            # moved onto it now
    assert check(monkeypatch, tmp_path, chs=fast, decide=(None, 'the own chapters sit at its pauses (100%): kept'), sil=at, prints=False)['order'] is None  # moved long ago
    assert not A.pace1340(fast[:7], [[[i * 3000, 3000, 'x'] for i in range(10)]], 20000.0, R.DUR)  # faster and short all the same


def test_another_file_waits_for_its_pauses(monkeypatch, tmp_path):
    k = dict(was=500, size=900, chs=[dict(c, start=c['start'] + (700 if i else 0)) for i, c in enumerate(CUT)], sil=AT)  # 900 -> 1000 bytes: not the file of the last check
    g = check(monkeypatch, tmp_path, **k); assert g['note']['swapped'] and g['order'] is None  # its chapters fit nowhere: another recording, perhaps
    g = check(monkeypatch, tmp_path, **k, realign=MOVED); assert g['new'] and not g['note'].get('swapped') and g['order']['missing_min'] == 33


def test_only_changed_and_new_files_are_unlimited(monkeypatch, tmp_path):
    b = dict(chs=CUT, prints=False); assert check(monkeypatch, tmp_path, **b)['note']['old'] and 'old' not in check(monkeypatch, tmp_path, **b, added=time.time() * 1000 - 86400000)['note']
    assert 'old' not in check(monkeypatch, tmp_path, **BRANCHES['moved'])['note']


def test_numbers_only_on_a_short_file(monkeypatch, tmp_path):
    """F721 called every file 'full length': the order for the missing hours became one for chapters."""
    f = [{'ino': '1', 'metadata': {'path': '/t.m4b'}, 'chapters': [dict(c, title=str(i + 1)) for i, c in enumerate(CUT)]}]; old = [dict(c, start=c['start'] + (700 if i else 0)) for i, c in enumerate(CUT)]
    g = check(monkeypatch, tmp_path, chs=old, files=f, sil=AT); assert g['new'] and g['order']['kind'] == 'incomplete'
    g = check(monkeypatch, tmp_path, chs=old, files=f, sil=AT, narrators=['Bo Reed']); assert g['order']['kind'] == 'chapters'
