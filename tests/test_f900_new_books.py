"""F900: self-check of new books - the first result is kept, later corrections by the tool are counted, empty fields go to the review lists.
Run: python -m pytest tests/test_f900_new_books.py"""
import json, os, sys, tempfile, time
import pytest
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp()); os.environ.setdefault('DATA_DIR', tempfile.mkdtemp())
sys.path.insert(0, ROOT)
import abs_ratings as A  # noqa: E402
import ebook_meta as E  # noqa: E402
import new_books as NB  # noqa: E402

T0 = 1_790_000_000.0  # the first run
H = 3600


def item(iid='1', added=T0 + H, ebook=False, **kw):
    m = {'title': 'Dune', 'authorName': 'Frank Herbert', 'seriesName': 'Dune #1', 'narratorName': 'Scott Brick', 'publishedYear': '1965', 'publisher': 'Ace',
         'language': 'English', 'description': 'A long story.', 'genres': ['Science Fiction'], 'asin': 'B0AAAAAAAA'}
    med = {'coverPath': '/c.jpg', 'duration': 0 if ebook else 3600}
    for k, v in kw.items(): (med if k in ('coverPath', 'duration') else m)[k] = v
    if ebook: m.pop('narratorName'); m.pop('asin')
    return {'id': iid, 'addedAt': int(added * 1000), 'mediaType': 'book', 'media': dict(med, metadata=m)}


class World:
    """abs_ratings with its own data folder; run() = one run that sees these listings."""
    def __init__(self, tmp, mp):
        self.tmp, self.mp = tmp, mp
        for k, v in {'SCRIPT_DIR': str(tmp), 'REVIEW_FILE': str(tmp / 'review_queue.json'), 'CHANGES_FILE': str(tmp / 'changes.jsonl'), 'EBOOK_FAULTS_FILE': str(tmp / 'faults.json'),
                     'LIBRARY_IDS': ['A'], 'EBOOK_LIBRARY_IDS': ['E'], 'DRY_RUN': False, 'ONLY_ITEMS': [], 'FOLLOW_UP_TASKS': False, 'EBOOK_ONLY': False, 'SERIES_ONLY': False,
                     'LISTING_FAILED': set(), 'TASK_FAILED': set(), 'LIB_SERIES_NAMES': {}, 'stats': dict(A.stats, aborted_ratelimit=False)}.items(): mp.setattr(A, k, v)
        A._UNDONE_VAL.clear(); A._RW_BLOCKED.clear(); A._CORRUPT_KEPT.clear(); A.net_guard.GAVE_UP.clear()

    def run(self, t, audio=(), ebooks=(), writes=(), done=True, history=None, **flags):
        with self.mp.context() as m:
            for k, v in flags.items(): m.setattr(A, k, v)
            NB.begin(A, t)
            NB.note('A', list(audio)); NB.note('E', list(ebooks))
            for key, field, old, new, src in writes: A.journal_change(key.split('_')[1], key, 'x', field, old, new, src)
            NB.finish(A, {f"A_{i['id']}" for i in audio} if history is None else history, done, t)

    def journal(self, key, field, old, new, src):
        A.journal_change(key.split('_')[1], key, 'x', field, old, new, src)

    def state(self): return json.load(open(self.tmp / NB.FILE))
    def book(self, key='A_1'): return self.state()['books'].get(key)
    def save(self, name, d): (self.tmp / name).write_text(json.dumps(d))
    def week(self, t): return NB.summary(self.state(), t)['week']
    def reviews(self): return [x for x in (json.load(open(A.REVIEW_FILE)) if os.path.exists(A.REVIEW_FILE) else []) if x['kind'] == 'missing' and x.get('status', 'open') == 'open']


@pytest.fixture
def w(tmp_path, monkeypatch):
    monkeypatch.setattr(NB, 'LATE_DAYS', 36500)  # F1350: the runs here have an invented time, their journal lines the real one
    x = World(tmp_path, monkeypatch); x.run(T0, [item('stock', T0 - 999)])
    yield x
    NB.RUN.reset(); A._UNDONE_VAL.clear()


def test_stock_books_are_not_taken_in(w):
    assert w.state() == {'since': T0 * 1000, 'pos': 0, 'books': {}}
    w.run(T0 + 2 * H, [item('stock', T0 - 999), item()])
    assert list(w.state()['books']) == ['A_1']


def test_first_result_holds_the_writes_of_the_run_and_stays(w, monkeypatch):
    monkeypatch.setenv('CODE_VERSION', 'n33')
    raw = item(title='01 Dune (Unabridged)', authorName='', coverPath=None, description='')
    w.run(T0 + 2 * H, [raw], writes=[('A_1', 'title', '01 Dune (Unabridged)', 'Dune', 'audible_meta'), ('A_1', 'authors', [], [{'name': 'Frank Herbert'}], 'audible_meta'),
                                     ('A_1', 'series', [], [{'name': 'Dune', 'sequence': '1'}, {'name': 'Classics', 'sequence': None}], 'x'), ('A_1', 'cover', None, 'http://x', 'audible')])
    b = w.book()
    assert b['first']['title'] == 'Dune' and b['first']['authors'] == 'Frank Herbert' and b['first']['series'] == 'Dune #1, Classics' and b['first']['cover'] is True
    assert b['miss'] == ['description'] and b['v'] == 'n33' and b['t'] == T0 + 2 * H
    w.run(T0 + 5 * H, [item(title='Dune Messiah')])  # restart, another value now
    assert w.book()['first'] == b['first'] and w.book()['t'] == b['t']


def test_corrected_later_by_the_tool(w):
    w.run(T0 + 2 * H, [item(), item('2')])
    w.run(T0 + 5 * H, [item(), item('2')], writes=[('A_1', 'narrators', ['Scott Brick'], ['Simon Vance'], 'audible_meta')])
    s = NB.summary(w.state(), T0 + 6 * H)
    assert (s['week']['ok'], s['week']['n'], s['week']['pct']) == (1, 2, 50) and s['last']['n'] == 2 and s['weeks'][0][1]['a']['ok'] == 1
    assert [(x['title'], x['field'], x['before'], x['after']) for x in s['list']] == [('Dune', 'narrators', 'Scott Brick', 'Simon Vance')]
    w.run(T0 + 9 * H, [item(), item('2')])  # back to the first value: nothing was wrong with it
    assert w.week(T0 + 9 * H)['ok'] == 2


def test_a_correction_of_a_stopped_run_is_still_the_tools(w):
    w.run(T0 + 2 * H, [item()])
    w.journal('A_1', 'series', [{'name': 'Dune', 'sequence': '1'}], [{'name': 'Dune', 'sequence': '2'}], 'number859')  # that run never reached its end
    w.run(T0 + 5 * H, [item(seriesName='Dune #2')])
    assert w.book()['fix']['series']['by'] == 'tool' and w.week(T0 + 5 * H)['ok'] == 0


def test_level():
    w2 = NB.level
    assert w2('authors', 'Frank Herbert, J. R. R. Tolkien', 'JRR Tolkien, Fránk Herbert') == 'spelling' and w2('authors', 'Lars Machmüller', 'Lars Machmueller') == 'spelling'
    assert w2('series', 'Dune #01, Classics', 'Classics, DUNE #1') == 'spelling' and w2('series', 'Dune #1', 'Dune #2') == 'content' and w2('series', 'Dune', 'Dune #1') == 'content'
    assert w2('title', "The Hero's Way", 'the heros way') == 'spelling' and w2('title', 'Harry Poter', 'Harry Potter') == 'spelling'
    assert w2('title', 'Dragon', 'Dragons') == 'content' and w2('title', 'Part II', 'Part III') == 'content' and w2('title', 'Overlord 1', 'Overlord 2') == 'content'
    assert w2('year', '1965', '1965-08-01') == '' and w2('title', '', '') == '' and w2('title', '', 'X') == 'content'


def test_only_spelling_and_side_fields_leave_the_book_right(w):
    w.run(T0 + 2 * H, [item()])
    w.run(T0 + 5 * H, [item()], writes=[('A_1', 'title', 'Dune', 'DUNE', 'x'), ('A_1', 'publishedYear', '1965', '1963', 'x'), ('A_1', 'publisher', 'Ace', 'Tor', 'x')])
    k = w.week(T0 + 5 * H)
    assert (k['ok'], k['n'], k['spelling'], k['side']) == (1, 1, 1, 1) and not NB.summary(w.state(), T0 + 5 * H)['list']


def test_your_change_counts_as_yours(w):
    w.run(T0 + 2 * H, [item(), item('2'), item('3')])
    w.journal('A_1', 'title', 'Dune', 'My Dune', 'manual')  # web UI
    w.run(T0 + 5 * H, [item(title='My Dune'), item('2', authorName='Somebody'), item('3', title='Chosen')],  # 2 = changed in Audiobookshelf
          writes=[('A_3', 'title', 'Chosen', 'CHOSEN', 'title_spelling875')])  # yours, only spelled differently by the tool
    f = w.state()['books']
    assert f['A_1']['fix']['title']['by'] == f['A_2']['fix']['authors']['by'] == f['A_3']['fix']['title']['by'] == 'you'
    s = NB.summary(w.state(), T0 + 5 * H); t = s['kinds'][0]['last']; assert (t['ok'], t['n'], t['you'], t['wrong']) == (0, 3, 3, 3) and {x['by'] for x in s['list']} == {'you'}  # F1350: they count, too


def test_who():
    e = lambda old, new, src='audible_meta': {'old': old, 'new': new, 'source': src}
    assert NB.who('title', 'A1', 'C3', [e('A1', 'B2'), e('B2', 'C3')]) == 'tool'
    assert NB.who('title', 'A1', 'D4', [e('A1', 'B2'), e('C3', 'D4')]) == 'tool'  # it replaced your value with another one
    assert NB.who('title', 'A1', 'C3', [e('A1', 'B2')]) == 'you'
    assert NB.who('title', 'A1', 'B2', [e('A1', 'B2', 'applied:review-20261222-1')]) == 'you'
    assert NB.who('title', 'A1', 'B2', [e('A1', 'B2', 'applied:20261222-062400')]) == 'tool'  # the tool's own test run, released by you
    assert NB.who('series', 'Old #1', 'New #1', [], [{'old': 'Old', 'new': 'New'}]) == 'tool'  # the whole series was renamed


def test_replaced_file_or_edition_is_not_counted(w):
    w.run(T0 + 2 * H, [item(str(i)) for i in range(1, 5)])
    w.run(T0 + 5 * H, [item('1', duration=9000, narratorName='Other'), item('2', asin='B0BBBBBBBB', narratorName='Other'), item('3', duration=3610), item('4')],
          writes=[('A_4', 'asin', 'B0AAAAAAAA', 'B0CCCCCCCC', 'asin_repair'), ('A_4', 'title', 'Dune', 'Another Book', 'x')])
    b = w.state()['books']
    assert b['A_1']['rep'] and b['A_2']['rep'] and not b['A_3'].get('rep')
    assert not b['A_4'].get('rep') and b['A_4']['fix']['title']['by'] == 'tool'  # the tool corrected its own match, the file is the same
    k = w.week(T0 + 5 * H); assert (k['ok'], k['n'], k['replaced']) == (1, 2, 2)


def test_missing_after_24_hours_on_and_off_the_list(w):
    bad = item(narratorName='', coverPath=None, publisher='')
    w.run(T0 + 2 * H, [bad]); assert w.book()['miss'] == ['narrators', 'cover', 'publisher'] and not w.reviews()
    w.run(T0 + 20 * H, [bad]); assert not w.reviews()
    w.run(T0 + 27 * H, [bad]); w.run(T0 + 28 * H, [bad])
    assert [(x['key'], x['reason']) for x in w.reviews()] == [('A_1', 'still missing 24 hours after the import: narrator, cover')] and w.week(T0 + 28 * H)['open'] == 1
    w.run(T0 + 30 * H, [item(coverPath=None)]); assert w.reviews()[0]['reason'].endswith(': cover')
    w.run(T0 + 31 * H, [item(publisher='')]); assert not w.reviews() and w.week(T0 + 31 * H)['open'] == 0  # an empty publisher is only noted
    w.run(T0 + 32 * H, [bad]); assert len(w.reviews()) == 1  # gone again: the same entry opens again


def test_discarded_entry_stays_away(w):
    w.run(T0 + 2 * H, [item(language='')]); w.save('review_decisions.json', {'missing|A_1|new_book': 'reject'})
    w.run(T0 + 30 * H, [item(language='')]); assert not w.reviews()


def test_ebooks(w):
    rv = lambda: json.load(open(w.tmp / 'ebook_review.json'))
    w.save('ebook_review.json', {'E_9|folder': {'title': 'x', 'reason': 'y'}})
    b = item('5', ebook=True, coverPath=None)
    w.run(T0 + 2 * H, ebooks=[b]); assert not w.state()['books']  # its steps have not run yet
    w.save('ebook_state.json', {'5': {'t': 1, 'mm': 3}}); w.run(T0 + 3 * H, ebooks=[b]); assert not w.state()['books']  # skipped: another book in the folder
    w.save('ebook_state.json', {'5': {'t': 1, 'sv': 787}}); w.run(T0 + 4 * H, ebooks=[b], EBOOK_ONLY=True)
    assert w.book('E_5')['eb'] and w.book('E_5')['miss'] == ['cover']  # no narrator needed
    w.run(T0 + 30 * H, ebooks=[b]); assert rv()['E_5|missing']['reason'].endswith(': cover') and 'E_9|folder' in rv() and not w.reviews()
    w.run(T0 + 31 * H, ebooks=[item('5', ebook=True)]); assert list(rv()) == ['E_9|folder']
    w.save('faults.json', {'E_5': {}}); w.run(T0 + 32 * H, ebooks=[item('5', ebook=True, title='Other')]); assert w.book('E_5')['rep']


@pytest.mark.parametrize('flags', [{'ONLY_ITEMS': ['A_1']}, {'SERIES_ONLY': True}, {'LISTING_FAILED': {'E'}}, {'TASK_FAILED': {'series task failed'}}, {'done': False},
                                   {'stats': {'aborted_ratelimit': 1}}, {'history': set()}, {'EBOOK_ONLY': True}])
def test_a_half_finished_run_is_no_first_result(w, flags):
    w.run(T0 + 2 * H, [item()], **flags); assert not w.state()['books']
    w.run(T0 + 3 * H, [item()]); assert w.book()['t'] == T0 + 3 * H


def test_network_outage_and_quick_mode(w):
    A.net_guard.GAVE_UP['x'] = ('down', 1)
    try: w.run(T0 + 2 * H, [item()]); assert not w.state()['books']
    finally: A.net_guard.GAVE_UP.clear()
    w.run(T0 + 3 * H, [item()], ONLY_ITEMS=['A_1'], FOLLOW_UP_TASKS=True); assert w.book()  # quick mode does all later steps


def test_dry_run_writes_nothing(tmp_path, monkeypatch):
    x = World(tmp_path, monkeypatch); monkeypatch.setattr(A, 'PLANNED_FILE', str(tmp_path / 'p' / 'planned.jsonl'))
    x.run(T0, [item()], DRY_RUN=True); assert not os.listdir(tmp_path)
    x.run(T0); x.run(T0 + 2 * H, [item(narratorName='')]); before = {f: (tmp_path / f).read_bytes() for f in os.listdir(tmp_path)}
    x.run(T0 + 40 * H, [item(title='Other', narratorName='')], writes=[('A_1', 'title', 'a', 'b', 'x')], DRY_RUN=True)
    assert {f: (tmp_path / f).read_bytes() for f in os.listdir(tmp_path) if f != 'p'} == before


@pytest.mark.parametrize('text', ['{"since": 17', '[]', '{"since": "x", "books": 5}', 'null'])
def test_damaged_file(w, text):
    (w.tmp / NB.FILE).write_text(text)
    w.run(T0 + 2 * H, [item()]); assert w.state()['books'] == {} and w.state()['since'] == (T0 + 2 * H) * 1000  # starts again, no stock taken in
    w.run(T0 + 4 * H, [item(added=T0 + 3 * H)]); assert w.book()


def test_broken_entry_is_left_out(w):
    w.run(T0 + 2 * H, [item()]); d = w.state(); d['books'].update(A_7={'first': 5}, A_8='x'); w.save(NB.FILE, d)
    w.run(T0 + 3 * H, [item(), item('2')]); assert list(w.state()['books']) == ['A_1', 'A_2']


def test_an_error_never_stops_the_run(w, monkeypatch):
    monkeypatch.setattr(NB, '_compare', lambda *a: 1 / 0); w.run(T0 + 2 * H, [item()]); assert not NB.RUN.on
    NB.begin(A, T0); NB.note('A', [None, 'x']); NB.wrote('A_1', 'title', None)


def test_deleted_and_old_books_go(w):
    w.run(T0 + 2 * H, [item(), item('2')])
    w.run(T0 + 3 * H, []); assert len(w.state()['books']) == 2  # an empty listing proves nothing
    w.run(T0 + 4 * H, [item('2')]); assert list(w.state()['books']) == ['A_2']
    w.run(T0 + 91 * 86400, [item('2')]); w.run(T0 + 92 * 86400, [item('2')]); assert not w.state()['books']  # and it is not taken in again


def test_log_line_only_when_there_is_something_to_say(w, caplog):
    caplog.set_level('INFO'); w.run(T0 + 2 * H, [item()])
    assert [r.message for r in caplog.records if 'New books' in r.message] == ['🆕 New books: 1 with their first result, 0 corrected later | last 7 days: 1 of 1 right at once (100 %)']
    caplog.clear(); w.run(T0 + 3 * H, [item()]); assert not [r for r in caplog.records if 'New books' in r.message]


def test_journal_is_read_from_the_books_place_and_without_undone_writes(w):
    w.journal('A_1', 'title', 'Dune', 'Wrong', 'x')  # before its first result
    w.run(T0 + 2 * H, [item()])
    w.journal('A_1', 'title', 'Dune', 'Later', 'x'); e = json.loads(open(A.CHANGES_FILE).read().splitlines()[-1])
    es, _ = NB._journal(A, {'A_1': w.book()}); assert [x['new'] for x in es[('A_1', 'title')]] == ['Later']
    (w.tmp / 'undone.jsonl').write_text(json.dumps({'id': f"{e['run']}|{e['item']}|{e['field']}|{e['ts']}"}) + '\n'); A._UNDONE_VAL.clear()
    assert NB._journal(A, {'A_1': w.book()})[0] == {}


class Resp:
    status_code, text = 200, ''
    def __init__(self, d): self.d = d
    def json(self): return self.d


@pytest.mark.parametrize('ebook_only', [False, True])
def test_main_wiring(w, monkeypatch, ebook_only):
    """main() itself: the listing of the e-book task, a write after it, the end of the run."""
    asked = []
    class S:
        def get(self, url, **kw): asked.append(url); return Resp({'results': [item('5', time.time(), ebook=True)] if '/E/' in url else []})
    for k, v in {'abs_session': S(), 'ABS_URL': 'http://abs', 'API_TOKEN': 'x', 'EBOOK_ONLY': ebook_only, 'GR_BACKGROUND': False, 'ABS_BACKUP': False, 'REWRITE_RATING_SYMBOLS': False,
                 'REMOVE_RATINGS': [], 'SERIES_MERGE': False, 'LIBRARY_REPORT': False, 'FILL_COVERS': False, 'UPDATE_COVERS': False, 'MISSING_SERIES': False, 'AUTHOR_META': False,
                 'EMBED_NEW_BOOKS': False, 'MANGA_LIBRARY_IDS': [], 'GRAPHIC_AUDIO_LIBRARY_IDS': []}.items(): monkeypatch.setattr(A, k, v)
    monkeypatch.setattr(A.YO, 'ENABLED', False)
    for f in ('setup_logging', 'log_run_header', 'log_run_summary', 'write_env_file', 'write_debug_bundle', 'source_canaries', 'backfill_release_dates', 'run_libraries', 'group_confirm',
              'export_review', 'save_reports', 'save_source_caches', 'wait_for_abs_scan'): monkeypatch.setattr(A, f, lambda *a, **k: None)
    for f in dir(A):  # every state file in the test folder
        v = getattr(A, f)
        if f.endswith('_FILE') and isinstance(v, str) and not v.startswith(str(w.tmp)): monkeypatch.setattr(A, f, str(w.tmp / os.path.basename(v)))
    def task(mod, libs, *a, **k):
        E.A = mod; its = E.items('E'); A.journal_change('5', 'E_5', 'x', 'title', 'Dune', 'Dune Messiah', 'ebook_fields733')
        w.save('ebook_state.json', {'5': {'t': 1, 'sv': 787}}); return {}
    monkeypatch.setattr(E, 'run_task', task); monkeypatch.setattr(A.HC2620, 'look', lambda *a: 0)  # F2620 lists them first, the real session keeps that answer (F951)
    A.main()
    assert w.book('E_5')['first']['title'] == 'Dune Messiah' and not NB.RUN.on
    assert len([u for u in asked if '/E/items' in u]) == 1 and len([u for u in asked if '/items' in u]) <= 3  # no request of its own (the others: the audiobook listing of F3564 and F1994; the real session answers the second from memory, F951)


def test_main_quick_run_then_full_run(w, monkeypatch):
    """main() + run_libraries(): the quick run of an imported audiobook stores its result at its end (also with a strike), a stopped quick run is made up for,
    and what the next full run corrects is counted."""
    now = time.time(); shelf = {i: item(i, now - 600, title='01 Dune') for i in '12'}; plan = {}
    class S:
        def get(self, url, **kw): return Resp({'results': list(shelf.values()) if '/A/items' in url else [], 'total': 2 if '/A/items' in url else 0})
    for k, v in {'abs_session': S(), 'ABS_URL': 'http://abs', 'API_TOKEN': 'x', 'GR_BACKGROUND': False, 'ABS_BACKUP': False, 'REWRITE_RATING_SYMBOLS': False, 'REMOVE_RATINGS': [], 'EBOOK_LIBRARY_IDS': [],
                 'SERIES_MERGE': False, 'LIBRARY_REPORT': False, 'FILL_COVERS': False, 'UPDATE_COVERS': False, 'MISSING_SERIES': False, 'AUTHOR_META': False, 'EMBED_NEW_BOOKS': False, 'MANGA_LIBRARY_IDS': []}.items(): monkeypatch.setattr(A, k, v)
    monkeypatch.setattr(A.YO, 'ENABLED', False)
    for f in ('setup_logging', 'log_run_header', 'log_run_summary', 'write_env_file', 'write_debug_bundle', 'source_canaries', 'backfill_release_dates', 'group_confirm', 'export_review', 'save_reports',
              'save_source_caches', 'wait_for_abs_scan', 'load_series_names', 'refresh_own_fingerprints'): monkeypatch.setattr(A, f, lambda *a, **k: None)
    for f in dir(A):
        v = getattr(A, f)
        if f.endswith('_FILE') and isinstance(v, str) and not v.startswith(str(w.tmp)): monkeypatch.setattr(A, f, str(w.tmp / os.path.basename(v)))
    def queue(batch, history, failed, recheck):
        for i, title in plan['write'].items():
            m = shelf[i]['media']['metadata']; w.journal(f'A_{i}', 'title', m['title'], title, 'audible_meta'); m['title'] = title
            A.record_attempt(f'A_{i}', history, failed, recheck, complete=plan.get('rated', True))
        if plan.get('stop'): raise KeyboardInterrupt
    monkeypatch.setattr(A, 'process_queue', queue); monkeypatch.setattr(A, 'build_queue', lambda lib, h, r: NB.note(lib, list(shelf.values())) or [])
    monkeypatch.setattr(A, 'OUR_WRITTEN', set()); monkeypatch.setattr(A, 'RESULTS', {})
    def run(rid, only=(), **kw):
        plan.clear(); plan.update(kw); monkeypatch.setattr(A, 'RUN_ID', rid); monkeypatch.setattr(A, 'ONLY_ITEMS', list(only)); monkeypatch.setattr(A, 'FOLLOW_UP_TASKS', bool(only)); A.main()
    run('q1', ['A_1'], write={'1': 'Dune'}, rated=False)
    assert w.book('A_1')['first']['title'] == 'Dune' and not w.book('A_2')
    with pytest.raises(KeyboardInterrupt): run('q2', ['A_2'], write={'2': 'Dune'}, stop=True)
    assert not w.book('A_2')
    run('full', write={'1': 'Dune Messiah', '2': 'Children of Dune'})
    k = w.week(now); assert (k['ok'], k['n']) == (0, 2) and w.book('A_2')['first']['title'] == 'Dune' and w.book('A_2')['fix']['title']['b'] == 'Children of Dune'


S_ = lambda *a: [{'name': n, 'sequence': q} for n, q in a]


def test_series_renamed_joined_or_added_is_no_error(w):
    """The series of a book: renamed as a whole, joined with another spelling, one more series - and what stays an error."""
    names = ['Kingkiller #1', 'Alcatraz vs. the Librarians #2', 'Dune #1', 'Dune, Classics', 'Star Wars', 'Dune #1', '', 'Legends of Dune #1', 'Dune #1, Old Kingdom']
    its = lambda ns: [item(str(i), seriesName=n) for i, n in enumerate(ns, 1)]
    w.run(T0 + 2 * H, its(names))
    A.journal_change('series:9', '', 'x', 'series_name', 'Kingkiller', 'The Kingkiller Chronicle', 'series_spelling788', {'lib': 'A'})
    A.journal_change('series:9', '', 'x', 'series_name', 'Dune', 'Other Lib', 'series_spelling788', {'lib': 'B'})
    now = ['The Kingkiller Chronicle #1', 'Evil Librarians #2', 'Dune #1, Classics', 'Classics, Dune', 'Phase I #1, Star Wars', 'Dune #2, Classics', 'Dune #1', 'Dune Legends #1', 'Dune #1']
    w.run(T0 + 5 * H, its(now), writes=[('A_2', 'series', S_(('Alcatraz vs. the Librarians', '2')), S_(('Evil Librarians', '2')), 'series_merge'), ('A_3', 'series', S_(('Dune', '1')), S_(('Dune', '1'), ('Classics', None)), 'folder_series'),
          ('A_5', 'series', S_(('Star Wars', None)), S_(('Phase I', '1'), ('Star Wars', None)), 'franchise692'), ('A_6', 'series', S_(('Dune', '1')), S_(('Dune', '2'), ('Classics', None)), 'number880'),
          ('A_7', 'series', [], S_(('Dune', '1')), 'audible_meta'), ('A_8', 'series', S_(('Legends of Dune', '1')), S_(('Dune Legends', '1')), 'audible_meta'),
          ('A_9', 'series', S_(('Dune', '1'), ('Old Kingdom', None)), S_(('Dune', '1')), 'folder_only_series')])
    b = w.state()['books']
    assert {k: b[f'A_{k}']['fix']['series']['lv'] for k in range(1, 10)} == {1: 'joined', 2: 'joined', 3: 'joined', 4: 'spelling', 5: 'content', 6: 'content', 7: 'content', 8: 'content', 9: 'content'}
    k = w.week(T0 + 5 * H); assert (k['ok'], k['n'], k['joined']) == (4, 9, 3)
    w.run(T0 + 6 * H, its(now)); assert w.week(T0 + 6 * H)['joined'] == 3


def test_series_joined_under_another_number_is_an_error():
    e = {'old': S_(('Old', '1')), 'new': S_(('New', '2')), 'source': 'series_merge', 'field': 'series', 'ts': '2026-12-22T00:00:00+00:00'}
    assert not NB.series_kept('Old #1', 'New #2', [e]) and NB.series_kept('Old #1', 'New #1', [dict(e, new=S_(('New', '1')))])
    assert NB.series_kept('Alcatraz vs, Alcatraz versus #1', 'Alcatraz versus #1', [dict(e, old=S_(('Alcatraz vs', None), ('Alcatraz versus', '1')), new=S_(('Alcatraz versus', '1')), source='duplicate_series')])


def test_same_person():
    same = lambda a, b: NB.level('authors', a, b) == 'spelling'
    assert same('Richard Feynman', 'Richard P. Feynman') and same('J.K. Rowling', 'Joanne K. Rowling') and same('Dr. Sarah Alam Malik', 'Sarah Alam Malik') and same('S. King, Peter Straub', 'Peter Straub, Stephen King')
    assert not same('James Smith', 'Jane Smith') and not same('Frank Herbert', 'Brian Herbert') and not same('J.K. Rowling', 'J.R. Rowling') and not same('Stephen King', 'Stephen King, Peter Straub')


def test_a_new_release_without_ratings_counts_from_its_first_run(w):
    """No ratings yet = a strike per run, in the history only after the 5th: four runs corrected it unseen."""
    w.run(T0 + 2 * H, [item()], history=NB.processed(A, {}, {'A_1': 1})); assert w.book()
    w.run(T0 + 26 * H, [item()], history=NB.processed(A, {}, {'A_1': 2}), writes=[('A_1', 'title', 'Dune', 'Dune Messiah', 'audible_meta')])
    assert w.week(T0 + 26 * H)['ok'] == 0


def test_a_crashed_book_is_not_processed(monkeypatch):
    monkeypatch.setattr(A, 'RESULTS', {'A_1': {'status': 'error'}, 'A_2': {'status': 'ok'}, 'A_3': {'status': 'error'}})
    assert NB.processed(A, {'A_3': 'x'}, {'A_1': 1, 'A_2': 1}) == {'A_2', 'A_3'}


def test_the_result_of_a_stopped_first_run_is_the_first_result(w, monkeypatch):
    """Quick run stopped after the book step (2026-12-22: 81 new books): the next run corrects a title - counted; its series task still belongs to the first processing."""
    t = time.time(); its = lambda **kw: [item(str(i), t - H, **kw) for i in (1, 2, 3, 4)]
    monkeypatch.setattr(A, 'RUN_ID', 'r1')
    for i in '123': w.journal(f'A_{i}', 'title', '01 Dune', 'Dune', 'audible_meta'); w.journal(f'A_{i}', 'description', '', 'x', 'ratings')
    w.journal('A_4', 'series', [], S_(('Dune', '1')), 'series_merge')  # only the library task: the book itself was not processed yet
    monkeypatch.setattr(A, 'RUN_ID', 'you'); w.journal('A_3', 'title', 'Dune', 'Mine', 'applied:book-1')
    monkeypatch.setattr(A, 'RUN_ID', 'r2')
    w.run(t, [item('1', t - H, title='Dune'), item('2', t - H), item('3', t - H, title='Mine'), item('4', t - H, title='Dune')],
          writes=[('A_1', 'title', 'Dune', 'Dune Messiah', 'audible_meta'), ('A_2', 'series', S_(('Dune', '1')), S_(('Dune', '2')), 'folder_number'), ('A_4', 'title', 'Dune', 'Children of Dune', 'audible_meta')])
    b = w.state()['books']
    assert b['A_1']['first']['title'] == 'Dune' and b['A_1']['fix']['title']['by'] == 'tool' and b['A_1']['fix']['title']['b'] == 'Dune Messiah'
    assert b['A_2']['first']['series'] == 'Dune #2' and not b['A_2']['fix'] and b['A_3']['fix']['title']['by'] == 'you' and b['A_4']['first']['title'] == 'Children of Dune' and not b['A_4']['fix']
    k = w.week(t); assert (k['ok'], k['n']) == (2, 4)  # A_1 by the tool, A_3 by you (F1350)
    w.run(t + H, [item('1', t - H, title='Dune Messiah')]); assert w.book()['fix']['title']['by'] == 'tool'


def test_a_failing_note_never_costs_the_journal_line(w, monkeypatch):
    NB.begin(A, T0); NB.note('A', [item()]); monkeypatch.setattr(NB, '_joined', lambda *a: 1 / 0)
    w.journal('A_1', 'title', 'Dune', 'B', 'x'); assert '"new": "B"' in open(A.CHANGES_FILE).read()


def test_no_message_and_no_order_for_empty_fields(w, monkeypatch):
    from webui import core
    monkeypatch.setattr(core, 'CONFIG_DIR', str(w.tmp)); sent = []
    monkeypatch.setattr(core, 'notify', lambda *a, **k: sent.append(a)); monkeypatch.setattr(core, 'notify_events', lambda s: ['review_new'])
    for n in ('REDOWNLOAD_FILE', 'RESULTS_FILE', 'REVIEW_EXPORT_FILE'): monkeypatch.setattr(A, n, str(w.tmp / f'{n}.json'))
    monkeypatch.setattr(A, 'broken_audio', lambda: [])
    w.run(T0 + 2 * H, [item(language='')]); w.run(T0 + 30 * H, [item(language='')]); assert len(w.reviews()) == 1
    core.notify_run({}, {'id': A.RUN_ID, 'status': 'ok', 'label': 'x'}); assert not sent
    A.export_review(); assert json.load(open(A.REVIEW_EXPORT_FILE)) == {}


# ---------------------------------------------------------------- web UI
@pytest.mark.parametrize('bad', [{'fix': {'title': {'lv': 'content', 'by': 'tool', 'd': 'x'}}}, {'added': 1e300}, {'added': float('nan')}, {'open': 5}, {'open': [{}]}, {'t': -1}])
def test_odd_values_do_not_break_the_page(w, monkeypatch, bad):
    from webui import core
    monkeypatch.setattr(core, 'CONFIG_DIR', str(w.tmp)); r = {'t': 1, 'added': 1000, 'first': {'title': 'x'}, 'fix': {}}
    w.save(NB.FILE, {'since': 1, 'books': {'A_1': dict(r, **bad), 'A_2': r, 'nokey': r}}); assert core.new_books()['last']['n'] == 1
    monkeypatch.setattr(NB, 'clean', lambda d: 1 / 0 if d else {'books': {}}); assert core.new_books()['last']['n'] == 0


@pytest.fixture
def ui(w, monkeypatch):
    from webui import app as W, core
    monkeypatch.setattr(core, 'CONFIG_DIR', str(w.tmp))
    def get(path, lang):
        monkeypatch.setattr(core, 'load_settings', (lambda f: lambda *a, **k: dict(f(*a, **k), UI_LANGUAGE=lang, must_change_password=False))(core.load_settings))
        c = W.app.test_client()
        with c.session_transaction() as s: s['auth'] = True
        r = c.get(path); assert r.status_code == 200; return r.get_data(as_text=True)
    return get


def test_overview_block(w, ui):
    now = time.time(); assert 'Erscheint, sobald das erste neue Buch bearbeitet ist.' in ui('/', 'de')
    w.save(NB.FILE, {'since': 1, 'books': {}})
    w.run(now - 2 * H, [item('1', now - 3 * H, title='Dune <b>'), item('2', now - 3 * H)])
    w.run(now - H, [item('1', now - 3 * H, title='Dune <b>', narratorName=''), item('2', now - 3 * H)], writes=[('A_1', 'narrators', ['Scott Brick'], ['Simon Vance'], 'x')])
    h = ui('/', 'de')
    assert '<h2 id="newbooks">Neue Bücher</h2>' in h and '<td>Hörbücher</td><td class="num">2</td><td class="num">1</td><td class="num">1</td>' in h and 'Später geändert (1)' in h
    assert 'Dune &lt;b&gt;' in h and '<td class="small">Scott Brick</td><td class="small">Simon Vance</td><td class="small">War falsch</td>' in h
    assert 'Changed later (1)' in ui('/', 'en')
    (w.tmp / NB.FILE).write_text('{"books'); ui('/', 'de')  # a damaged file does not break the page


def test_review_page_explains_the_entry(w):
    from webui import app as W
    x = {'kind': 'missing', 'key': 'A_1', 'candidate': 'new_book', 'reason': NB.REASON + 'narrator, cover'}
    with W.app.test_request_context():
        W.g.lang = 'de'; assert W.explain_entry(x, {})['what'] == 'Einen Tag nach dem Import noch leer: Sprecher, Cover'
        assert W.explain_entry(dict(x, reason=NB.REASON + 'title, author, language'), {})['what'].endswith(': Titel, Autor, Sprache')


def test_empty_fields_have_no_apply_button(w, ui):
    from webui import app as W
    e = {'kind': 'missing', 'key': 'A_1', 'candidate': 'new_book', 'title': 'Dune <b>', 'reason': NB.REASON + 'cover', 'status': 'open'}
    w.save('review_queue.json', [e, dict(e, key='A_2', status='resolved', closed_by='revalidate698', closed_ts='2999-01-01', closed_reason='the missing fields are filled now')])
    h = ui('/review', 'de')
    assert 'Dune &lt;b&gt;' in h and 'Angaben fehlen' in h and 'data-c="reject"' in h and 'data-c="accept"' not in h and 'die fehlenden Angaben sind jetzt da' in h


# ------------------------------------------------------------------------------------------------ F974: the subtitle
def test_f974_the_subtitle_is_watched_beside_the_figure(w):
    a, b = item(subtitle='Stories of Faith and Doubt from Atlantic Canada'), item('2', subtitle=None)
    w.run(T0 + 2 * H, [a, b]); assert w.book()['first']['subtitle'].startswith('Stories') and w.book('A_2')['first']['subtitle'] == '' and w.book('A_2')['miss'] == []
    w.run(T0 + 5 * H, [a, b], writes=[('A_1', 'subtitle', a['media']['metadata']['subtitle'], '', 'main_fields924')])
    s = NB.summary(w.state(), T0 + 5 * H); assert (s['week']['ok'], s['week']['n'], s['week']['side']) == (2, 2, 1) and not s['list']  # counted beside year / publisher, no error of the book
    assert w.book()['fix']['subtitle']['by'] == 'tool' and w.book()['fix']['subtitle']['lv'] == 'content'


def test_f974_an_entry_from_before_is_no_correction(w):
    w.run(T0 + 2 * H, [item(subtitle='A Novel')]); d = w.state(); d['books']['A_1']['first'].pop('subtitle'); w.save(NB.FILE, d)
    w.run(T0 + 5 * H, [item(subtitle='Another')], writes=[('A_1', 'subtitle', 'A Novel', 'Another', 'x')]); assert w.book()['fix'] == {} and w.week(T0 + 5 * H)['side'] == 0
