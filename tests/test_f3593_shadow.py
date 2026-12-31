"""F3593 (pkg357b): the picture of a book with our proposals laid over it is what Audiobookshelf shows; the shadow asks nothing and changes nothing."""
import copy, json, types
import pytest
import abs_ratings as A, one_write as O

LIB = '11111111-aaaa'; K = LIB + '_b1'


class Abs:
    """An Audiobookshelf of one library: answers like the real one, links in the order they were made."""
    def __init__(self): self.asked = []; self.ids = {}; self.m = {'title': 'Old', 'subtitle': None, 'authors': [], 'series': []}; self.after = None
    def id(self, f, n): return self.ids.setdefault((f, n), f'{f[:2]}{len(self.ids)}')
    def link(self, f, new):
        cur = [x['name'] for x in self.m[f]]; q = {x['name']: x.get('sequence') for x in new}; order = A.abs_link_order(cur, [x['name'] for x in new])
        self.m[f] = [{'id': self.id(f, n), 'name': n, **({'sequence': q[n]} if f == 'series' else {})} for n in order]
    def book(self, listing):
        m = copy.deepcopy(self.m); m['authorName'] = ', '.join(x['name'] for x in m['authors']); m['seriesName'] = ', '.join(x['name'] + (f" #{x['sequence']}" if x['sequence'] else '') for x in m['series'])
        if listing: del m['authors'], m['series']
        return {'id': 'b1', 'libraryId': LIB, 'addedAt': 0, **({} if listing else {'lastScan': getattr(self, 'scan', 0)}), 'media': {'metadata': m, 'tags': []}}
    def request(self, s, method, url, *a, **k):
        self.asked.append((method, url.split('/api/')[1])); d = {}
        if method.upper() == 'PATCH':
            for f, v in k['json']['metadata'].items(): self.link(f, v) if f in ('authors', 'series') else self.m.update({f: v or None})
            if self.after: self.after()
        elif url.endswith('/items'): d = {'results': [self.book(True)]}
        elif url.endswith('batch/get'): d = {'libraryItems': [self.book(False)]}
        elif url.endswith('/b1'): d = self.book(False)
        else: d = {'filterdata': {f: [{'id': i, 'name': n} for (g, n), i in self.ids.items() if g == f] for f in ('authors', 'series')}}
        b = json.dumps(d).encode(); return types.SimpleNamespace(status_code=200, content=b, text=b.decode(), json=lambda **q: json.loads(b), headers={})


@pytest.fixture
def abs_(monkeypatch, tmp_path):
    w = Abs(); O.reset(); A.lists_forget951(); monkeypatch.setattr(O, 'MODE', 'shadow')
    monkeypatch.setattr(A.requests.Session, 'request', lambda s, m, u, *a, **k: w.request(s, m, u, *a, **k))
    for n, v in dict(SCRIPT_DIR=str(tmp_path), CHANGES_FILE=str(tmp_path / 'changes.jsonl'), DRY_RUN=False, ABS_URL='http://abs', LIBRARY_IDS=[LIB], EBOOK_LIBRARY_IDS=[], brake922=lambda *a, **k: False).items(): monkeypatch.setattr(A, n, v)
    w.log = lambda: [json.loads(x) for x in open(tmp_path / O.FILE, encoding='utf-8')] if (tmp_path / O.FILE).exists() else []
    w.read = lambda: [A.abs_session.get('http://abs/api/items/b1').json(), A.abs_session.get(f'http://abs/api/libraries/{LIB}/items').json(), A.abs_session.post('http://abs/api/items/batch/get', json={}).json(),
                      A.abs_session.get(f'http://abs/api/libraries/{LIB}', params={'include': 'filterdata'}).json()]
    yield w
    O.reset()


def write(w, source='step', **up):
    old = w.book(False)['media']['metadata']; O.begin('b1'); assert A.send357('b1', K, 'T', up, old, source); O.note(A, 'b1', K, 'T', up, old, source)


NAMES = lambda *n: [{'name': x} for x in n]
ROW = lambda *n: [{'name': x, 'sequence': q} for x, q in n]


def test_every_answer_shows_what_we_lay_over(abs_):
    w = abs_; w.link('authors', NAMES('A', 'B')); w.link('series', ROW(('Saga', '1')))
    write(w, title='New', subtitle='Line'); w.read(); write(w, title='Newer', subtitle=''); w.read()
    write(w, authors=NAMES('C', 'A')); w.read(); write(w, authors=NAMES('B', 'A', 'C')); w.read()
    write(w, series=ROW(('Other', '2'), ('Saga', '1'))); w.read(); write(w, series=ROW(('Star Wars: X', '1'), ('Star Wars', None))); w.read(); write(w, series=[]); w.read()
    assert w.log() == [] and O.N['compared'] > 40 and O.N['faults'] == 0


def test_the_umbrella_goes_last_and_a_kept_series_stays_first(abs_):
    w = abs_; w.link('series', ROW(('Star Wars', None))); write(w, series=ROW(('Star Wars: X', '1'), ('Star Wars', None))); w.read(); assert not w.log() and [x['name'] for x in w.m['series']] == ['Star Wars: X', 'Star Wars']
    write(w, series=ROW(('Zed', '1'), ('Star Wars: X', '1'))); w.read(); assert not w.log() and [x['name'] for x in w.m['series']] == ['Star Wars: X', 'Zed']


@pytest.mark.parametrize('theirs, kind', [('Old', 'back'), ('Old', 'open'), ('NEW', 'form'), ('Yours', 'other')])
def test_a_difference_is_noted_once_with_book_field_steps_and_both_values(abs_, theirs, kind):
    w = abs_; w.scan = 9e15 if kind == 'back' else 0; write(w, 'clean_title879', title='New'); w.m['title'] = theirs; A.PU.at('E-books'); got = [w.read(), w.read()]
    assert len(l := w.log()) == 1 and {k: l[0][k] for k in ('book', 'key', 'field', 'by', 'at', 'ours', 'theirs', 'kind')} == dict(book='T', key=K, field='title', by='clean_title879', at='E-books', ours='New', theirs=theirs, kind=kind)
    assert got[0][0]['media']['metadata']['title'] == theirs   # the step reads what Audiobookshelf says


def test_no_question_of_its_own_and_the_answers_unchanged(abs_, monkeypatch):
    w = abs_; write(w, title='New', series=ROW(('Saga', '1'))); n = len(w.asked); a = w.read(); m = len(w.asked) - n
    monkeypatch.setattr(O, 'MODE', 'off'); A.lists_forget951(); assert w.read() == a and len(w.asked) - n == 2 * m


def test_an_answer_from_before_the_write_says_nothing(abs_):
    w = abs_; r = A.abs_session.get('http://abs/api/items/b1'); write(w, title='New'); assert r.json()['media']['metadata']['title'] == 'Old' and w.log() == []
    w2 = A.abs_session.get('http://abs/api/items/b1'); O.begin('b1'); w.m['title'] = 'Next'; w2.json(); assert w.log() == []


def test_a_rename_reaches_the_books(abs_):
    w = abs_; write(w, series=ROW(('Saga', '1'))); i = w.ids.pop(('series', 'Saga')); w.ids['series', 'The Saga'] = i; w.m['series'][0]['name'] = 'The Saga'; O.renamed('series', 'Saga', 'The Saga', LIB); A.lists_forget951(); w.read(); assert w.log() == []


def test_the_count(abs_):
    w = abs_; write(w, title='A'); write(w, title='B'); write(w, subtitle='x'); write(w, subtitle=''); assert O.flush(A, 'here', only={'zz'}) == 0 and O.flush(A, 'here', lib='other') == 0 and O.flush(A, 'here') == 1
    assert (O.N['proposals'], O.N['fields'], O.N['writes'], O.N['nothing']) == (4, 2, 1, 1); O.close(A); assert w.log()[-1]['sum']['writes'] == 1 and O.N['proposals'] == 0


def test_a_fault_of_the_shadow_stops_nothing(abs_, monkeypatch):
    w = abs_; write(w, title='New'); monkeypatch.setattr(O, '_compare', lambda *a: 1 / 0); assert w.read()[0]['media']['metadata']['title'] == 'New' and O.N['faults'] > 0


SAGA = lambda w: write(w, series=ROW(('Saga', '1')))
def listing(w, **m): O.seen(A, f'http://abs/api/libraries/{LIB}/items', O.time.monotonic() + 1, {'results': [{'id': 'b1', 'libraryId': LIB, 'media': {'metadata': m}}]})


def test_a_field_that_differed_goes_on_being_compared_and_counts_as_what_it_is(abs_):
    w = abs_; SAGA(w); listing(w, seriesName='old'); listing(w, seriesName='old'); assert len(w.log()) == 1 and O.N['again'] == 1
    w.m['series'] = [{'id': 'x', 'name': 'Quite another', 'sequence': '9'}]; w.read(); assert len(w.log()) >= 2; O.flush(A, 'x'); assert (O.N['writes'], O.N['nothing'], O.N['differed']) == (1, 0, 1)


def test_an_old_listing_is_no_scan(abs_, caplog):
    import logging; caplog.set_level(logging.INFO); w = abs_; write(w, title='New'); listing(w, title='Old'); assert w.log()[0]['kind'] == 'open' and w.log()[0]['answer'].endswith('/items'); O.close(A); assert '1 UNEXPLAINED' in caplog.text


def test_every_library_has_its_own_ids(abs_):
    w = abs_; O.seen(A, 'http://abs/api/items/zz', 1, {'id': 'zz', 'libraryId': 'other', 'media': {'metadata': {'authors': [{'id': 'FAR', 'name': 'B'}]}}}); write(w, authors=NAMES('A', 'B'))
    m = {'authors': []}; O.lay_over(m, O._B['b1']['now'], LIB); assert [x['id'] for x in m['authors']] == [None, None]; w.read(); m = {'authors': []}; O.lay_over(m, O._B['b1']['now'], LIB); assert [x['id'] for x in m['authors']] == [w.ids['authors', 'A'], w.ids['authors', 'B']]
    assert not w.log(); O._IDS['authors', LIB, 'b'] = ('WRONG', 'B'); w.read(); assert w.log()[0]['kind'] == 'id' and O.N['id'] == 1


def test_a_name_without_a_known_id_is_told(abs_, caplog):
    import logging; caplog.set_level(logging.INFO); w = abs_; write(w, authors=NAMES('New')); w.read(); w.read(); assert O.N['gaps'] == 1; O.close(A); assert '1 gaps' in caplog.text


def test_a_write_that_failed_leaves_the_picture(abs_):
    w = abs_; write(w, title='New'); O.begin('b1'); O.failed('b1'); w.m['title'] = 'Theirs'; w.read(); assert w.log()


@pytest.mark.parametrize('f', ['begin', 'note', 'renamed', 'flush', 'failed', 'seen', 'sending', 'close'])
def test_a_spoiled_picture_stops_nothing(abs_, f):
    w = abs_; write(w, title='New'); O._B['b1'] = {'key': K, 'title': 'T', 'now': {'title': 5, 'series': [7]}, 'first': None, 'way': None}; O._B['b2'] = 5
    {'begin': lambda: O.begin('b2'), 'note': lambda: O.note(A, 'b1', K, 'T', {'title': 'x'}, {}, 's'), 'renamed': lambda: O.renamed('series', 'S', 'Z', LIB), 'flush': lambda: O.flush(A, 'x'), 'failed': lambda: O.failed('b2'), 'seen': w.read,
     'sending': lambda: O.sending('patch', 'http://abs/api/items/b2/media', {'metadata': {'title': 'x'}}), 'close': lambda: O.close(A)}[f]()


def test_the_co_authors_that_are_linked_again_tell_the_shadow(abs_, monkeypatch):
    import ebook_meta as E; w = abs_; w.link('authors', NAMES('A')); monkeypatch.setattr(E, 'A', A, raising=False); monkeypatch.setattr(E, 'full', lambda i: w.book(False), raising=False); monkeypatch.setattr(A, 'journal_last', lambda k, f: None)
    json.dump({K: {'id': 'b1', 't': 'T', 'cur': ['A'], 'new': ['A', 'B'], 'ts': 1}}, open(A.SCRIPT_DIR + '/' + A.RELINK_FILE1375, 'w')); E.relink_repair1375({}); assert [x['name'] for x in w.m['authors']] == ['A', 'B'] and O.N['proposals'] == 1 and O.N['unannounced'] == 0
    w.read(); assert not w.log()


def test_a_write_that_goes_past_it_is_told(abs_, caplog):
    w = abs_; A.link_authors1375('b1', ['A', 'B']); assert O.N['unannounced'] == 1 and 'went past' in caplog.text; write(w, title='New'); assert O.N['unannounced'] == 1


def test_who_sends():
    """The three functions that write a book's four fields, and who calls them: a new caller has to tell one_write (begin / note)."""
    import glob, os, re; hit = {}
    for p in glob.glob(os.path.join(os.path.dirname(os.path.abspath(A.__file__)), '*.py')):
        at = ''
        for l in open(p, encoding='utf-8'):
            if d := re.match(r'\s*def (\w+)', l): at = d[1]; l = l.split('):', 1)[-1]
            for n in re.findall(r'\b(send357|link_authors1375)\(', l): hit.setdefault(n, set()).add(at)
    assert hit == {'send357': {'abs_update'}, 'link_authors1375': {'abs_author_order', 'relink_repair1375'}}


def test_every_sender_is_known():
    """Title, subtitle, authors and series leave the program at these places only (a new one has to tell one_write)."""
    import glob, os, re
    hit = {}
    for p in glob.glob(os.path.join(os.path.dirname(os.path.abspath(A.__file__)), '*.py')):
        n = len(re.findall(r'''\.patch\([^\n]*/(?:media|series/|authors/)''', open(p, encoding='utf-8').read()))
        if n: hit[os.path.basename(p)] = n
    assert hit == HIT
HIT = {'abs_ratings.py': 8, 'abs_series.py': 1, 'abs_undo.py': 6, 'audio_year.py': 1, 'ebook_meta.py': 1, 'scan_memory.py': 1}
