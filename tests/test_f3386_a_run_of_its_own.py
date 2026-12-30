"""F3386 ('The Great Cleric' #5, single-book run 20261230-052341): the first write with a series ended in "'NoneType' object has no attribute 'map_language'", the series task behind it in "... 'RE_LANG_TAG723'":
ebook_meta.A was None. Every test and the replays import the modules and set it themselves, so it could not show there. Here the real program runs in a process of its own, against the fake ABS, with
Audible's answer from memory and no step before the book that binds anything."""
import ast, json, os, re, socket, subprocess, sys, time
import pytest, requests

ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
LIB, NEW = 'lib1', 'it5'
LONG, ROW = 'The Great Cleric: White-Collar Survival in Another World', 'The Great Cleric'
PRODUCT = {'asin': 'B0F8L61PX1', 'title': f'{LONG}, Vol. 5', 'authors': [{'name': 'Broccoli Lion', 'asin': 'B07XQ5WF5Z'}], 'narrators': [{'name': 'Dillon Sickels'}], 'series': [{'asin': 'B0DXTEST01', 'title': ROW, 'sequence': '5'}],
           'language': 'english', 'runtime_length_min': 600, 'publisher_name': 'Podium Audio', 'release_date': '2025-06-10', 'format_type': 'unabridged', 'content_type': 'Product', 'content_delivery_type': 'SinglePartBook',
           'publisher_summary': '<p>Luciel the healer goes to the labyrinth city once more and meets old friends there. He has to find a way to live a long and quiet life in this new world.</p>',
           'category_ladders': [], 'rating': {}, 'product_images': {}}  # Audible files this book nowhere: with one shelf the genre step (F1450) had bound the module just in time, that is why no other run failed
# every request outside this machine is answered here: Audible knows the one product, all others are out of reach. Then the program as the web UI starts it
DRIVER = r'''
import json, os, runpy, sys
import requests, requests.adapters as RA
P = json.loads(os.environ['T_PRODUCT']); real = RA.HTTPAdapter.send
def send(self, req, *a, **k):
    if req.url.startswith('http://127.0.0.1:'): return real(self, req, *a, **k)
    if '://api.audible.' not in req.url: raise requests.exceptions.ConnectionError('closed', request=req)
    r = requests.Response(); r.request, r.url = req, req.url; r.headers['Content-Type'] = 'application/json'; have = P['asin'] in req.url
    one = '/products/' in req.url
    r.status_code = 200 if have or not one else 404; r._content = json.dumps({'product': P} if one and have else {'products': [P] if have else [], 'total_results': int(have)}).encode()
    return r
RA.HTTPAdapter.send = send
sys.path.insert(0, os.environ['T_ROOT']); f = os.path.join(os.environ['T_ROOT'], os.environ['T_PROGRAM']); sys.argv = [f, *sys.argv[1:]]
try: runpy.run_path(f, run_name='__main__')
finally: print('KNOWN AS', getattr(sys.modules.get('abs_ratings'), '__name__', None))
'''


def book(n, title, series, asin, lang='English', **md):
    i = f'it{n}'; path = f'/books/Broccoli Lion/The Great Cleric/{n:02d} - {title}'; t = int(time.time() * 1000); s = [{'id': f's{k}', 'name': a, 'sequence': q} for k, (a, q) in enumerate(series)]
    m = {'title': title, 'subtitle': None, 'authors': [{'id': 'au1', 'name': 'Broccoli Lion'}], 'narrators': ['Dillon Sickels'], 'series': s, 'description': 'A healer in another world.', 'language': lang, 'asin': asin,
         'isbn': None, 'genres': ['Fantasy'], 'publisher': 'Podium Audio', 'publishedYear': '2025', **md}
    base = {'id': i, 'libraryId': LIB, 'path': path, 'relPath': path[7:], 'addedAt': t, 'updatedAt': t, 'mediaType': 'book'}
    lm = {**{k: v for k, v in m.items() if k not in ('authors', 'narrators', 'series')}, 'authorName': 'Broccoli Lion', 'narratorName': 'Dillon Sickels', 'seriesName': ', '.join(f'{a} #{q}' for a, q in series)}
    return {**base, 'media': {'metadata': m, 'tags': [], 'duration': 36000, 'audioFiles': [], 'chapters': []}}, {**base, 'media': {'metadata': lm, 'tags': [], 'duration': 36000}}


class World:
    """The fake ABS with four volumes that are done and a fifth that is new; run(): the program in its own process -> its log."""
    def __init__(self, d, new):
        self.d = d; os.makedirs(d, exist_ok=True); books = [book(n, f'The Great Cleric: Volume {n}', [(ROW, str(n))], f'B0DXTEST1{n}') for n in range(1, 5)] + [new]
        snap = {'libraries': {'libraries': [{'id': LIB, 'name': 'Books', 'mediaType': 'book'}]}, 'lists': {LIB: {'results': [b[1] for b in books], 'total': len(books)}}, 'items': {b[0]['id']: b[0] for b in books}}
        p = os.path.join(d, 'snap.json'); json.dump(snap, open(p, 'w'))
        with socket.socket() as s: s.bind(('127.0.0.1', 0)); self.port = s.getsockname()[1]
        self.fake = subprocess.Popen([sys.executable, os.path.join(ROOT, 'tools', 'fake_abs.py'), '--snapshot', p, '--port', str(self.port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(100):
            try: requests.get(f'http://127.0.0.1:{self.port}/ping', timeout=1); break
            except requests.RequestException: time.sleep(0.1)

    def run(self, program='abs_ratings.py', *args, **env):
        e = {k: v for k, v in os.environ.items() if k not in ('CONFIG_DIR', 'DRY_RUN', 'REPLAY_DIR', 'RECORD_DIR')}
        e.update({'DATA_DIR': self.d, 'ABS_URL': f'http://127.0.0.1:{self.port}', 'API_TOKEN': 'test', 'LIBRARY_IDS': LIB, 'SOURCE_CANARY': 'false', 'GOODREADS_ENABLED': 'false', 'HARDCOVER_ENABLED': 'false', 'ABS_BACKUP': 'false', 'NET_WAIT_MINUTES': '0',
                  'YEAR_WIKIDATA': 'false', 'PYTHONDONTWRITEBYTECODE': '1', 'T_ROOT': ROOT, 'T_PROGRAM': program, 'T_PRODUCT': json.dumps(PRODUCT), **env})
        r = subprocess.run([sys.executable, '-c', DRIVER, *args], cwd=self.d, env=e, capture_output=True, text=True, timeout=300); return r.stdout + r.stderr

    def series(self, i=NEW): return [(x['name'], x['sequence']) for x in requests.get(f'http://127.0.0.1:{self.port}/api/items/{i}', timeout=5).json()['media']['metadata']['series']]


@pytest.fixture
def world(tmp_path):
    made = []
    def make(*a, **k): w = World(str(tmp_path / 'd'), book(*a, **k)); made.append(w); return w
    yield make
    for w in made: w.fake.terminate(); w.fake.wait()


def clean(log): return not re.search(r"NoneType|Item Error|task failed|Traceback", log)


def test_a_run_for_one_new_book_in_two_rows(world):
    w = world(5, f'{LONG}, Vol. 5', [(LONG, '5')], 'B0F8L61PX1'); w.run(SERIES_ONLY='true')  # the library's rows are known from an earlier run (series_index.json): Audible's row is added to the file's
    log = w.run(ONLY_ITEMS=f'{LIB}_{NEW}', QUICK_RUN='true', FOLLOW_UP_TASKS='true')
    assert 'Single-book mode' in log and f"Series '{ROW}' #5: Audible lists it" in log and 'Audible API: found' in log and 'SERIES & LIBRARY TASK' in log, log[-3000:]
    assert clean(log), log[-6000:]
    assert w.series() == [(ROW, '5')], log[-3000:]
    assert 'KNOWN AS __main__' in log, log[-1500:]  # sys.modules['abs_ratings'] is the running program: neither nobody (births2447) nor a second copy (tags3281)


def test_the_series_task_alone(world):
    """The book stands in both rows already: the task takes the longer one off, and nothing ran before it. For this book something was settled before (series_proofs1610.json): guard() compares the names."""
    import ebook_meta as E
    w = world(5, 'The Great Cleric: Volume 5', [(LONG, '5'), (ROW, '5')], 'B0F8L61PX1'); e = {'t': E.fold('The Great Cleric: Volume 5'), 'was': [['Labyrinth City', '5'], ['Healer Tales', '5']], 'now': [['Labyrinth City', '5']]}
    json.dump({f'{LIB}_{NEW}': e}, open(os.path.join(w.d, 'series_proofs1610.json'), 'w')); log = w.run(SERIES_ONLY='true')
    assert 'SERIES & LIBRARY TASK' in log and clean(log), log[-6000:]
    assert w.series() == [(ROW, '5')], log[-3000:]


GUARD = '''
import sys; sys.path.insert(0, %r)
import abs_ratings as A, series_proofs as SP, series_places as P, ebook_meta as E
assert E.A is None; A.LIBRARY_IDS = ['l']; up = {'series': [{'name': 'Row', 'sequence': '1'}, {'name': 'Row Two', 'sequence': '1'}], 'language': 'English', 'authors': ['A B']}
%s
assert E.A is A; print('fine')
'''


@pytest.mark.parametrize('call', ["assert SP.guard(A, 'l_1', dict(up), {}, 'audible_meta')['series'] == up['series']", "assert P.guard2862(A, E, 'l_1', dict(up), {})['series'] == up['series']",
                                  "SP.STATE['l_1'] = {'t': E.fold('T'), 'was': [['Row', '1'], ['Row Zwei', '1']], 'now': [['Row', '1']]}; SP.guard(A, 'l_1', {**up, 'title': 'T'}, {}, 'audible_meta')"])
def test_the_guard_brings_the_module_itself(call, tmp_path):
    """abs_update is called from tools as well: with the module it is given it needs nobody before it."""
    r = subprocess.run([sys.executable, '-c', GUARD % (ROOT, call)], env={**os.environ, 'DATA_DIR': str(tmp_path)}, capture_output=True, text=True, timeout=120); assert r.stdout.strip().endswith('fine'), r.stderr[-2000:]


def test_every_module_with_a_late_module_is_bound():
    """A new file with 'A = None' at its top has to stand in BOUND3386; bind3386 fills all of them and leaves the steps' own notes alone."""
    late = set()
    for f in os.listdir(ROOT):
        if not f.endswith('.py'): continue
        for n in ast.parse(open(os.path.join(ROOT, f), encoding='utf-8').read()).body:
            if isinstance(n, ast.Assign) and isinstance(n.value, ast.Constant) and n.value.value is None and any(isinstance(t, ast.Name) and t.id == 'A' for t in n.targets): late.add(f[:-3])
    code = f"import sys, json; sys.path.insert(0, {ROOT!r}); import abs_ratings as A; A.bind3386(); m = [__import__(n) for n in A.BOUND3386]; import ebook_meta as E, first_run as F\n" \
           "print(json.dumps([sorted(A.BOUND3386), all(x.A is A for x in m), all(x.E is E for x in m if hasattr(x, 'E')), F._DONE is None]))"
    r = subprocess.run([sys.executable, '-c', code], env=dict(os.environ), capture_output=True, text=True, timeout=120); assert r.returncode == 0, r.stderr[-2000:]
    assert json.loads(r.stdout.strip().splitlines()[-1]) == [sorted(late), True, True, True]


@pytest.mark.parametrize('f', ['abs_ratings', 'abs_apply', 'abs_verify', 'chapter_check'])
def test_every_program_binds_at_its_start(f):
    t = ast.parse(open(os.path.join(ROOT, f + '.py'), encoding='utf-8').read()); m = next(n for n in t.body if isinstance(n, ast.FunctionDef) and n.name == 'main')
    assert any(isinstance(n, ast.Call) and getattr(n.func, 'attr', getattr(n.func, 'id', '')) == 'bind3386' for n in ast.walk(m))
    if f != 'abs_ratings': assert any(isinstance(n, ast.Import) and any(a.name == 'abs_ratings' for a in n.names) for n in t.body)
