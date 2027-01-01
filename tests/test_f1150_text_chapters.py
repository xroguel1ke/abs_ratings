"""F1150: chapter marks the audiobook chain found with the text of the e-book are taken over by the chapter check. No ABS, audio or network; made-up books."""
import json, os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp()); os.environ.setdefault('DATA_DIR', tempfile.mkdtemp(prefix='f1150_'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..')); sys.path.insert(0, os.path.dirname(__file__))
import pytest
import abs_ratings as A
import chapter_audio as CA
import chapter_check as CC
import test_behaviour_r74 as R
import text_chapters as TC
import webui.core as C

DUR, P = R.DUR, '/data/media/books/audiobooks/Ada Quill/Saltmarsh/01 - The Glass Harbour'
NAMES = ['Wolves', 'Fire', 'Sea', 'Wall', 'Road', 'Lamps', 'Mill', 'Boats', 'Rain', 'Home']
MARKS = [{'title': n, 'start': i * R.L + (14 if not i else 0)} for i, n in enumerate(NAMES)]
ON = [(c['start'] - 1.5, c['start'] + 1.0) for c in MARKS[1:]] + [(DUR - 90, DUR - 88)]
OFF = [(i * R.L + x, i * R.L + x + 2) for i in range(R.N) for x in (1000.0, 1700.0)]; ON = sorted(ON + OFF)


def text(ch=MARKS, **k): return {'asin': 'B0TEST', 'title': 'The Glass Harbour', 'path': P, 'duration': DUR, 'audio_bytes': 1000, 'chapters': ch, **k}
def numbers(n=len(MARKS)): return [{'id': i, 'start': i * R.L, 'end': (i + 1) * R.L, 'title': f'Chapter {i + 1}'} for i in range(n)]


def book(iid='w', chs=(), asin='B0TEST', tags=(), path=P, size=1000, marks=(), mt=1798036800):
    b = R._book(iid, [dict(c) for c in chs], size=size, asin=asin, tags=tags); b['path'] = path
    b['media']['audioFiles'] = [{'ino': '1', 'index': 1, 'duration': DUR, 'chapters': [dict(c) for c in marks], 'metadata': {'path': path + '/a.m4b', 'size': size, 'mtimeMs': mt * 1000}}]; return b


@pytest.fixture
def run(monkeypatch, tmp_path):
    monkeypatch.setenv('TEXT_LISTS', 'on'); monkeypatch.setenv('CHAPTER_ORDERS', 'new'); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'refine_load712', lambda: {}); monkeypatch.setattr(A, 'REDOWNLOAD_STATUS_FILE', str(tmp_path / 'rs.json')); monkeypatch.delenv('TEXT_CHAPTERS_DIR', raising=False)
    (tmp_path / 'text_chapters').mkdir()
    class X:
        dir = tmp_path
        def put(self, name='a.json', v=None): (tmp_path / 'text_chapters' / name).write_text(v if isinstance(v, str) else json.dumps(v or text()), encoding='utf-8')
        def state(self): return A.rw_json(str(tmp_path / TC.STATE)) or {}
        def __call__(self, *books, sil=ON, aud=R.AUD, decide=(None, "Audible's chapters do not line up"), dry=False, last=None):
            self.new, self.src = {}, []; real = CC.main; monkeypatch.setattr(R, 'SIL', sil); monkeypatch.setattr(R, 'AUD', aud)
            monkeypatch.setattr(A, 'journal_last', lambda *a: last)
            def main():
                json.dump({'L_w': {'kind': 'chapters', 'title': 'x'}, 'L_o': {'kind': 'incomplete'}}, open(A.REDOWNLOAD_FILE, 'w'))
                if dry: monkeypatch.setattr(A, 'DRY_RUN', True)
                monkeypatch.setattr(A, 'abs_set_chapters', lambda iid, key, t, new, old, src: (self.new.__setitem__(key, new), self.src.append(src), None if dry else self.ok)[2])
                r = real(); self.orders = set(A.rw_json(A.REDOWNLOAD_FILE) or {}); return r
            monkeypatch.setattr(CC, 'main', main)
            try: self.prints = R._run(monkeypatch, list(books), decide=decide)[0]
            finally: monkeypatch.setattr(CC, 'main', real)
            return self.new
    X.ok = True; return X()


def test_taken_and_the_order_goes(run):
    run.put(); new = run(book())['L_w']
    assert [c['title'] for c in new] == NAMES and new[0]['start'] == 0 and new[-1]['end'] == DUR and all(a['end'] == b['start'] for a, b in zip(new, new[1:]))
    assert run.src == ['text_chapters'] and run.orders == {'L_o'} and run.state()['a.json']['v'] == 'taken'
    assert not run(book())                                                          # decided once: chapters set in ABS afterwards stay
    run.put(v=text([dict(c, title=c['title'] + '!') for c in MARKS])); assert run(book())['L_w'][0]['title'] == 'Wolves!'  # another file of the chain


def test_without_asin_or_list_of_audible(run):
    run.put(); assert 'L_w' in run(book(asin=None)); os.remove(run.dir / TC.STATE); assert 'L_w' in run(book(), aud=None)


def test_only_numbers_become_names(run): run.put(); assert run(book(chs=numbers(), marks=numbers()), aud=None)['L_w'][1]['title'] == 'Fire'


@pytest.mark.parametrize('v,why', [
    (text(audio_bytes=999), 'another audio file'), (text(duration=DUR + 5), 'another audio file'), (text(duration=None), 'unknown'),
    (text([MARKS[0], MARKS[2], MARKS[1]]), 'do not rise'), (text([MARKS[0], *MARKS[2:3], *MARKS[2:]]), 'do not rise'),
    (text(MARKS + [{'title': 'x', 'start': DUR}]), 'after the end'), (text([dict(MARKS[0], start=223.0), *MARKS[1:]]), 'stands before it'),
    (text([dict(c, title=f'page-{n}') for n, c in enumerate(MARKS)]), 'places in the e-book'), (text([dict(MARKS[0], title=''), *MARKS[1:]]), 'without a name'),
    (text([dict(c, title=f'Chapter {n + 1 + (n > 4)}') for n, c in enumerate(MARKS)]), 'one is missing'), (text([{'title': 'x'}, *MARKS]), 'usable start'), (text(MARKS[:1]), 'fewer than two')])
def test_refused_with_a_reason(run, caplog, v, why):
    caplog.set_level('INFO'); run.put(v=v); assert not run(book()); s = run.state()['a.json']; assert s['v'] == 'refused' and why in s['why'] and why in caplog.text and 'L_w' in run.orders


def test_marks_must_sit_at_the_pauses(run):
    run.put(); assert not run(book(), sil=OFF) and 'sit at a pause' in run.state()['a.json']['why']
    assert not run(book())                                                          # the same audio: not asked again
    os.remove(run.dir / TC.STATE); assert not run(book(), sil=ON[:2]) and 'too few' in run.state()['a.json']['why']


def test_refused_ones_again_with_another_audio(run):
    run.put(v=text(audio_bytes=2000)); assert not run(book()); assert 'L_w' in run(book(size=2000))


def test_the_list_from_the_text_goes_before_audibles(run):
    """F3621 (owner 2027-01-01, before: Audible's list that fits won): made for this very file and sound. For another file, or unsound, Audible's list is laid on the pauses as before."""
    fit = R._chs(); run.put(); assert [c['title'] for c in run(book(), decide=(fit, 'aligned'))['L_w']] == NAMES and run.src == ['text_chapters'] and run.state()['a.json']['v'] == 'taken'
    for n, v in (('b.json', text(audio_bytes=2000)), ('c.json', text(duration=DUR - 60)), ('d.json', text([dict(c, start=c['start'] + 400 * (i > 0)) for i, c in enumerate(MARKS)]))):
        (run.dir / 'text_chapters' / 'a.json').unlink(missing_ok=True); [x.unlink() for x in (run.dir / 'text_chapters').iterdir()]; run.put(n, v); assert run(book(), decide=(fit, 'aligned'))['L_w'] == fit and run.src != ['text_chapters'] and run.state()[n]['v'] == 'refused', n


def test_the_book_step_waits_for_it(run):
    """F3621: Audible's list is not laid on the pauses while such a list waits; it does not touch the audio file."""
    run.put(); b = book(); d = str(run.dir); w = lambda b_=b: TC.waiting3621(d, 'L_w', b_); assert w() and not w(book(size=2000)) and not w({**b, 'media': {**b['media'], 'tags': ['lock_chapters']}})
    run(book()); assert not w()   # decided
    run.put(v=text(duration=DUR - 60)); assert not w()


def test_the_audio_file_is_never_touched(run, tmp_path):
    """The chain still works on these files: taking a list over, or laying Audible's on the pauses, writes to ABS only."""
    f = tmp_path / 'a.m4b'; f.write_bytes(b'x' * 1000); os.utime(f, (1, 1)); b = book(); b['media']['audioFiles'][0]['metadata']['path'] = str(f); run.put()
    for k in ({}, {'decide': (R._chs(), 'aligned')}): assert run(b, **k) is not None and f.read_bytes() == b'x' * 1000 and f.stat().st_mtime == 1 and sorted(x.name for x in tmp_path.glob('*.m4b*')) == ['a.m4b']


def test_locked_chapters_stay_and_are_not_noted(run):
    run.put(); assert not run(book(tags=['lock_chapters'])) and not run.state(); assert 'L_w' in run(book())


def _judge(chs0, v=None, marks=(), last=None): return TC.judge(v or text(), book(chs=chs0, marks=marks), DUR, chs0, ON, None, lambda: last)


def test_own_chapters_stay():
    named = [dict(c, title=f'The {n}') for c, n in zip(numbers(), NAMES)]; assert 'named' in _judge(named, marks=named)[1] and _judge(named, marks=named)[0] is None
    assert 'by hand' in _judge(numbers())[1] and _judge(numbers(), marks=numbers())[0]                                      # numbers of the file are no work of yours
    assert _judge(numbers(), last={'new': numbers()})[0]                                                                    # nor our own last list
    late = [dict(c, start=c['start'] + (900 if c['start'] else 0)) for c in named]; assert 'by hand' in _judge(late)[1]     # its names would be lost (F3628)
    late = [dict(c, title=f'{n} by Night') for c, n in zip(late, NAMES)]; assert [(c['title'], c['start']) for c in _judge(late, marks=late)[0]] == [(f'{c["title"]} by Night', c['start'] if i else 0) for i, c in enumerate(MARKS)]                   # the file's own names, the times of the text


def test_dry_run_writes_nothing(run):
    run.put(); run(book(), dry=True); assert not (run.dir / TC.STATE).exists() and run.orders == {'L_w', 'L_o'}


def test_failed_write_comes_again(run):
    run.put(); run.ok = False; run(book()); assert not run.state() and 'L_w' in run.orders; run.ok = True; assert 'L_w' in run(book())


def test_whose_file_it_is():
    f = {'a.json': {'d': text(asin='B1')}, 'b.json': {'d': text(asin='B2', path='/x/Somewhere/Else')}}
    assert TC.assign(f, [('k', P, None)]) == {'k': 'a.json'} and TC.assign(f, [('k', '/n/New Folder', 'b2')]) == {'k': 'b.json'}
    assert TC.assign(f, [('k', '/n/1', 'B2'), ('l', '/n/2', 'B2')]) == {}                                                   # two books with one ASIN: whose?
    assert TC.assign(f, [('k', '/other/01 - The Glass Harbour', None)]) == {}


def test_broken_files_harm_nothing(run):
    run.put('b.json', '{'); run.put('c.json', '[]'); run.put('d.json', '{"chapters": 3, "asin": "B0TEST"}'); run.put(); assert 'L_w' in run(book())
    s = run.state(); assert {n for n in s if s[n]['v'] == 'refused'} == {'b.json', 'c.json', 'd.json'}


def test_the_nightly_follow_up_knows(run):
    run.put(); its = {'L_w': book(), 'L_x': book('x', path='/x/y')}; its['L_w']['media']['duration'] = DUR; assert TC.pending(str(run.dir), its.items()) == ['L_w']
    run(book()); assert TC.pending(str(run.dir), its.items()) == []; assert 'text_chapters' in open(C.__file__, encoding='utf-8').read()


def test_folder_can_be_set(run, monkeypatch, tmp_path): monkeypatch.setenv('TEXT_CHAPTERS_DIR', str(tmp_path / 'x')); assert TC.load(str(run.dir)) == {} and TC.folder('/c') == str(tmp_path / 'x')


def test_numbers_of_titles():
    assert TC.numbers(['Prologue', 'Chapter Six', '12: CROZIER', 'IV. Gifts', 'Chapter Twenty One', 'I, Robot']) == [6, 12, 4, 21]


def test_shipped(): assert ' text_chapters.py ' in open('Dockerfile').read() and ' text_chapters.py ' in open('.github/workflows/docker.yml').read()
