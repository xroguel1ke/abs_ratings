"""F1740 - F1743: the tool's own title is no other book's metadata, covers out of the book folders on the disks, the lower volumes of a trilogy whose third one stands here."""
import json, os, time

import abs_ratings as A
import chapter_audio as CA
import ebook_meta as E
import folder_covers as F
import pytest
from test_f1160_reader_cases import shelf  # noqa: F401 - the fake Hardcover lists
from test_f1290_night_pass import n, ui, w  # noqa: F401

E.A = A
KEY = 'L_i1'


# ---- F1740
@pytest.fixture
def swap(monkeypatch, tmp_path):
    p = tmp_path / 'changes.jsonl'; monkeypatch.setattr(A, 'CHANGES_FILE', str(p)); monkeypatch.setattr(A, 'DRY_RUN', False); done = []
    monkeypatch.setattr(E, 'repair_from_opf731', lambda l, it, d: done.append(it['media']['metadata']['title']) or True); monkeypatch.setattr(E, 'read_opf731', lambda i: '')

    def go(title, opf, folder, *writes, author='Miya Kazuki'):
        """writes: (old, new, source) of the journal"""
        p.write_text(''.join(json.dumps({'run': 'r', 'ts': f'2026-12-2{i}T10:00:00+00:00', 'item': 'i1', 'key': KEY, 'title': o, 'field': 'title', 'old': o, 'new': t, 'source': s, 'dry_run': False}) + '\n' for i, (o, t, s) in enumerate(writes)))
        A._JOURNAL_LAST.clear(); A._TITLES1740.clear(); done.clear(); monkeypatch.setattr(E, 'parse_opf731', lambda x: {'title': opf, 'authors': [author], 'series': []})
        it = {'id': 'i1', 'libraryId': 'L', 'path': f'/data/media/books/ebooks/{author}/S/{folder}', 'relPath': f'{author}/S/{folder}', 'media': {'metadata': {'title': title, 'authorName': author, 'seriesName': 'Ascendance of a Bookworm #23'}}}
        E.hidden_swap738('L', it, False, {}); return bool(done)
    yield go
    A._JOURNAL_LAST.clear(); A._TITLES1740.clear()


FILE, OURS, DIR = 'Part 5 - Avatar of a Goddess Volume 2', 'Ascendance of a Bookworm: Part 5, Volume 2', '23 - Part 5 - Avatar of a Goddess Volume 2'


def test_f1740_our_own_title_stays(swap):
    assert not swap(OURS, FILE, DIR, (FILE, OURS, 'clean_title879'))
    assert not swap(OURS, FILE, DIR, (FILE, 'Bookworm 23', 'ebook_fields733'), ('Bookworm 23', OURS, 'clean_title879'))  # in two steps


def test_f1740_another_books_title_is_still_repaired(swap):
    assert swap(OURS, FILE, DIR)                                                                        # nobody wrote it
    assert swap('Ascendance of a Bookworm: Part 4, Volume 1', FILE, DIR, (FILE, OURS, 'clean_title879'))                    # ABS shows another one than ours
    assert swap(OURS, FILE, DIR, ('Season of Storms', OURS, 'ebook_twin725'))                           # the file's title never stood here
    assert swap(OURS, FILE, DIR, (FILE, OURS, 'clean_title879'), (OURS, FILE, 'ebook_opf731'))          # repaired after that


def test_f1740_a_title_written_in_this_run(swap):
    swap('x', FILE, DIR); A.journal_last(KEY, 'title')  # the journal was read before
    A.journal_change('i1', KEY, FILE, 'title', FILE, OURS, 'clean_title879'); assert E.own_title1740(KEY, OURS, FILE) and not E.own_title1740(KEY, 'Another', FILE)


def test_f1740_review_the_journal_alone_is_no_proof(swap):
    P4 = 'Ascendance of a Bookworm: Part 4, Volume 1'; d = '23 - ' + FILE
    assert swap(P4, FILE, DIR, (P4, FILE, 'ebook_fields733'), (FILE, P4, 'ebook_twin725'))                                       # the other volume's title, once written by the tool
    assert swap('Ascendance of a Bookworm: Part 2, Volume 5', FILE, DIR, (FILE, 'Ascendance of a Bookworm: Part 2, Volume 5', 'ebook_twin725'))  # the same numbers, another order
    assert swap('The Tyrant Baru Cormorant', 'The Traitor Baru Cormorant', '01 - The Traitor Baru Cormorant', ('The Traitor Baru Cormorant', 'The Tyrant Baru Cormorant', 'ebook_twin725'))
    assert not swap('The Faraway Paladin: Volume 2', 'The Archer of Beast Woods', '02 - The Archer of Beast Woods', ('The Archer of Beast Woods', 'The Faraway Paladin: Volume 2', 'x'), author='The Faraway Paladin')


def test_f1740_review_without_a_journal():
    it = lambda t, folder: {'path': f'/data/media/books/ebooks/Miya Kazuki/Ascendance of a Bookworm (Light Novel)/{folder}', 'media': {'metadata': {'title': t, 'seriesName': 'Ascendance of a Bookworm #22'}}}
    A._JOURNAL_LAST.clear(); A._TITLES1740.clear(); A._JOURNAL_LAST['_'] = True; own = lambda t, f=FILE, d=DIR: E.own_title1740('L_new', t, f, it(t, d))
    try:
        assert own(OURS) and own('Ascendance of a Bookworm: Part Five, Volume 2') and not own('Ascendance of a Bookworm: Part 5, Volume 3') and not own('Ascendance of a Bookworm: Part 2, Volume 5')
        assert not own('Ascendance of a Bookworm') and not own('Fanbook: Part 5, Volume 2') and not own('Fool Moon')  # no number, a strange word
        A._TITLES1740['L_new'] = ['Ascendance of a Bookworm', {'The Last Light'}]; assert not own('Ascendance of a Bookworm', 'The Last Light', '05 - The Last Light')  # the bare name of the series
        A._TITLES1740.clear(); assert not own('ヘルモード ~5', 'Hell Mode: Volume 5', '05 - Hell Mode') and not own('Ascendance of a Bookworm: Volume 2', 'A Journey of Two Lifetimes', '28 - A Journey of Two Lifetimes')
    finally: A._JOURNAL_LAST.clear(); A._TITLES1740.clear()


# ---- F1741
@pytest.fixture
def cov(monkeypatch, tmp_path):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'COVERS_TO_METADATA', True); monkeypatch.setattr(A, 'COVERS_SET', set()); monkeypatch.setattr(A, 'ONLY_ITEMS', None, raising=False)
    monkeypatch.setitem(E._COVERLIST763, 'd', {}); monkeypatch.setattr(E, 'audio_waiting799', lambda: False); c = type('C', (), {})(); c.night, c.ok, c.sent = False, True, []
    root = tmp_path / 'ssd'; root.mkdir(); monkeypatch.setattr(CA, 'CACHE_BOOKS_ROOT', str(root)); monkeypatch.setattr(CA, 'audio_window_open', lambda now=None: c.night)
    monkeypatch.setattr(A, 'cover_to_metadata', lambda i, k, t, p: c.sent.append((i, p)) or c.ok); c.root = root
    c.it = lambda i, p=None: ('L', {'id': i, 'path': f'/data/media/books/ebooks/{i}', 'updatedAt': 5, 'media': {'coverPath': p or f'/data/media/books/ebooks/{i}/cover.jpg', 'metadata': {'title': i}}})
    c.file = lambda: json.loads((tmp_path / F.FILE).read_text()) if (tmp_path / F.FILE).exists() else None
    c.go = lambda rows, state=None, **k: (c.sent.clear(), F.run(A, E, rows, state if state is not None else {}, k.pop('dry', False), {}, **k))[1]
    return c


def test_f1741_the_disks_only_at_night_the_ssd_at_once(cov):
    (cov.root / 'ebooks' / 'new').mkdir(parents=True); (cov.root / 'ebooks' / 'new' / 'cover.jpg').write_bytes(b'x')
    rows = [cov.it('a'), cov.it('new'), cov.it('m', '/metadata/items/m/cover.jpg')]; state = {'a': {'t': 10}, 'new': {'t': 3}}
    assert cov.go(rows, state) == 1 and [x[0] for x in cov.sent] == ['new'] and state['new']['t'] == 3 and cov.file()['n'] == 1 and F.open_work(cov.file())  # 'new' was changed since its last step: stays due
    cov.night = True; assert cov.go(rows, state) == 1 and [x[0] for x in cov.sent] == ['a'] and state['a']['t'] > 10**12  # our write alone makes no book due
    assert cov.file()['n'] == 0 and not F.open_work(cov.file()) and cov.go(rows, state) == 0 and not cov.sent


def test_f1741_portions_and_no_loop(cov, monkeypatch):
    def next_night(): d = cov.file(); d['b'] = {k: [n_, t - 86400] for k, (n_, t) in d['b'].items()}; A.rw_json(os.path.join(A.SCRIPT_DIR, F.FILE), d)
    cov.night = True; monkeypatch.setattr(F, 'PER_RUN', 2); rows = [cov.it(str(i)) for i in range(5)]
    assert [cov.go(rows) for _ in range(4)] == [2, 2, 1, 0]
    back = lambda: [cov.it(str(i)) for i in range(2)]; assert cov.go(back()) == 0; next_night(); assert cov.go(back()) == 2; next_night(); assert cov.go(back()) == 0 and cov.file()['n'] == 0  # ABS went back to the folder: twice, then a month's rest
    d = cov.file(); d['b']['0'][1] -= F.AGAIN + 5; A.rw_json(os.path.join(A.SCRIPT_DIR, F.FILE), d); assert cov.go(back()) == 1


def test_f1741_review_an_outage_does_not_use_up_the_tries(cov):
    cov.night, cov.ok = True, False; rows = [cov.it(str(i)) for i in range(5)]
    assert cov.go(rows) == 0 and len(cov.sent) == 3 and F.open_work(cov.file())
    assert cov.go(rows) == 0 and [x[0] for x in cov.sent] == ['3', '4'] and not F.open_work(cov.file())  # the next ones, not the same three; then the night is over
    assert cov.go(rows) == 0 and not cov.sent and cov.file()['n'] == 5 and F.open_work({**cov.file(), 'full': '2026-01-01'}) and all(v[0] == 1 for v in cov.file()['b'].values())  # tomorrow again


def test_f1741_review_your_undo_stays(cov, monkeypatch, tmp_path):
    p = tmp_path / 'changes.jsonl'; monkeypatch.setattr(A, 'CHANGES_FILE', str(p)); w = lambda ts, src, **k: json.dumps({'run': 'r', 'item': 'a', 'key': 'L_a', 'field': 'cover', 'ts': ts, 'source': src, 'dry_run': False, **k}) + '\n'
    p.write_text(w('1', 'ebook_cover763') + w('2', 'cover_to_metadata', cover_move=True)); cov.night = True
    for ids, undone in ((set(), False), ({'r|a|cover|1'}, True), ({'r|a|cover|2'}, True)):  # a copy after your undo made the undone cover come back
        monkeypatch.setattr(A, '_UNDONE_VAL', {'_ids': ids}); assert A.cover_undone('L_a') is undone
    assert cov.go([cov.it('a')]) == 0 and not cov.sent


def test_f1741_what_is_left_alone(cov, monkeypatch):
    cov.night = True; E._COVERLIST763['d']['L_a'] = {'code': 'WRONG'}; assert cov.go([cov.it('a')]) == 0 and not cov.sent and not F.open_work(cov.file())  # its better one is searched
    E._COVERLIST763['d'].clear(); assert cov.go([cov.it('a')], only={'b'}) == 0 and cov.go([cov.it('a')], dry=True) == 1 and not cov.sent
    monkeypatch.setattr(A, 'COVERS_TO_METADATA', False); assert cov.go([cov.it('a')]) == 0
    monkeypatch.setattr(A, 'COVERS_TO_METADATA', True); cov.ok = False; assert cov.go([cov.it(str(i)) for i in range(9)]) == 0 and len(cov.sent) == 3 and F.open_work({**cov.file(), 'full': ''})  # ABS does not take them


def test_f1741_night_job_and_web_ui(ui, cov, monkeypatch):
    ui.put(n=0); assert ui.poll() == 0; import chapter_audio as CA_; (ui.tmp / F.FILE).write_text(json.dumps({'n': 7, 'b': {}})); ui.core._texts.update(next=0)
    monkeypatch.setattr(CA_, 'audio_window_open', lambda *a: False); assert ui.poll() == 0; monkeypatch.setattr(CA_, 'audio_window_open', lambda *a: True)   # F3612: the folders lie on the hard disks, 02:00 - 04:00
    ui.core._texts.update(next=0); (ui.tmp / F.FILE).write_text(json.dumps({'n': 7, 'b': {}})); assert ui.poll() == 1
    ui.core._texts.update(next=0); ui.s['COVERS_TO_METADATA'] = False; assert ui.poll() == 0; ui.s.pop('COVERS_TO_METADATA')
    (ui.tmp / F.FILE).write_text(json.dumps({'n': 7, 'full': time.strftime('%Y-%m-%d')})); assert ui.poll() == 0
    A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_state.json'), {'a': {'t': 10}}); cov.night = True; F.night(A, E, [cov.it('a')], False)
    assert cov.sent and json.load(open(os.path.join(A.SCRIPT_DIR, 'ebook_state.json')))['a']['t'] > 10**12


def test_f1741_is_called_and_shipped():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); assert all(' folder_covers.py ' in open(os.path.join(root, f)).read() for f in ('Dockerfile', '.github/workflows/docker.yml'))
    s = open(os.path.join(root, 'ebook_meta.py'), encoding='utf-8').read(); assert s.index('try: apple_text.run(') < s.index('folder_covers.run(A') < s.index('import stock_check\n') and 'folder_covers.night(A' in s


# ---- F1742
MM, T3, EN = ['Michael Moorcock'], 'The Dreamquest Trilogy', 'english'


def test_f1742_a_trilogy_with_one_volume_here():
    k = (E.series_key732(T3), 'moorcock'); one = lambda n, q: E.gaps1161([('a', "The White Wolf's Son", MM, [('Elric Saga', ''), (n, q)], EN)])
    assert one(T3, '3')[k] == ({1, 2}, {T3}, {EN}) and one(T3, '1') == {}
    assert one('The Dreamquest Saga', '3') == {} and one(T3, '4') == {} and one('Trilogy of Dreams', '3') == {}  # nobody says how many, it counts otherwise


def test_f1742_review_franchise_and_end():
    dl = lambda *s: E.gaps1161([('a', 'Dark Lord', ['James Luceno'], [('The Dark Lord Trilogy', '3'), *s], EN)]); assert dl() and dl(('Star Wars Legends', '')) == {}  # Star Wars has names of its own (F692)
    b = lambda q: E.gaps1161([('a', 'x', MM, [(T3, q)], EN)], True); k = (E.series_key732(T3), 'moorcock'); assert b('3')[k][0] == {1, 2} and b('1')[k][0] == {2}  # no fourth volume of a trilogy
    two = E.gaps1161([('a', 'x', MM, [('Elric Saga', '1')], EN), ('b', 'y', MM, [('Elric Saga', '3')], EN)], True); assert two[(E.series_key732('Elric Saga'), 'moorcock')][0] == {2, 4}


def test_f1742_written_only_with_hardcovers_list(shelf):
    mk, out, ans, _ = shelf; eb = [mk('e', 'w3', "The White Wolf's Son", [(T3, '3'), ('Elric Saga', '')], MM[0]), mk('e', 'd1', "The Dreamthief's Daughter", [('Elric Saga', '')], MM[0]), mk('e', 's2', 'Stormbringer', [('Elric Saga', '6')], MM[0])]
    run = lambda: E.sub_series1161(eb, [], False, {}); ans[A.HC_CACHE['e_s2']['id']] = ('Stormbringer', [('The Elric Saga', 6)]); ans[A.HC_CACHE['e_d1']['id']] = ("The Dreamthief's Daughter", [('The Elric Saga', 10), (T3, 1)])
    assert run() == {'e_d1'} and [(k, [(n, q or '') for n, q in s], src) for k, s, src in out] == [('e_d1', [('Elric Saga', ''), (T3, '1')], 'series_gap1161')]
    out.clear(); assert run() == set() and out == []


# ---- F1743
def test_f1743_the_own_number_inside_the_genre_line():
    from first_run import tagline1410 as g
    t, s = 'Arcane Kingdom Online: The Siege (A LitRPG Adventure, Book 5)', [{'name': 'Arcane Kingdom Online', 'sequence': '5'}]
    assert g(t, s) == ('Arcane Kingdom Online: The Siege', 'A LitRPG Adventure')
    assert g(t, [{'name': 'Arcane Kingdom Online', 'sequence': '4'}]) is None and g(t, []) is None  # another volume's
    assert g('Healing Skies: A Fantasy LitRPG Adventure (Iron Tyrant Book 3)', [{'name': 'Iron Tyrant', 'sequence': '3'}]) == ('Healing Skies', 'A Fantasy LitRPG Adventure') and g('The Siege (Arcane Kingdom Online, Book 5)', s) is None
