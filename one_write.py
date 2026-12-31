"""F3593 (2026-12-31): one place writes title, subtitle, authors and series - step 2, the shadow.

The aim (user): every step proposes a value, ONE place writes it, once per book and run. For that the later steps must see a proposal although Audiobookshelf does not have it yet: the
answers of Audiobookshelf (listing, book, batch) are read with the proposals laid over them (`lay_over`). This step proves that before anything depends on it: everything is still written at
once, and every answer that Audiobookshelf gives anyway is compared with what `lay_over` would have shown. No question of its own, no other value: a difference is only noted.

one_write3593.jsonl in the data folder: one line per difference {ts, run, book, key, field, by (the step that wrote), at (the step that read), ours, theirs, kind} and one line per run
{run, sum}. kind: 'back' = the book has a value again that we had replaced, and the answer itself proves a scan after our write (lastScan); 'form' = the same value written differently (blanks, capitals),
'order' = the same names in another order, 'open' = an old value of ours without a proven scan, 'id' = the right name with another id, 'other' = somebody else's value or a gap in our picture.
open, id and other are unexplained: each one has to be explained before step 3. A field that differed goes on being compared; the same difference again is counted ('again'), not written once more.
ONE_WRITE=off switches the shadow off."""
import copy, functools, json, logging, os, re, threading, time
from datetime import datetime, timezone

MODE = os.getenv('ONE_WRITE', 'shadow').strip().lower()
FILE = 'one_write3593.jsonl'
FIELDS = ('title', 'subtitle', 'authors', 'series')
RE_BOOKS = re.compile(r'/api/(?:libraries/[^/?]+/items|items/[^/?]+|items/batch/get)$')
_ANSWER = ['']  # the answer that is compared at the moment
RE_MEDIA = re.compile(r'/api/items/([^/?]+)/media$')
RE_LIB = re.compile(r'/api/libraries/([^/?]+)$')
MOST = 40  # differences shown in the log of a run; the file has all

_L = threading.RLock()
_B = {}    # item -> {'key', 'title', 'now': {field: value}, 'first': {field: value before our first write}, 'way': {field: [{source, old, new, at}]}, 'began', 'done'}
_IDS = {}  # ('authors' / 'series', library, name in small letters) -> (id, name as Audiobookshelf writes it), from the answers seen. F1045: every library has its own id for the same name
N = {}
KINDS = ('back', 'form', 'order', 'id', 'open', 'other'); OPEN = ('id', 'open', 'other')
_W = threading.local()  # the book this thread is writing right now


def reset():
    with _L: _B.clear(); _IDS.clear(); N.clear(); N.update(proposals=0, fields=0, books=0, writes=0, nothing=0, compared=0, back=0, form=0, order=0, id=0, open=0, other=0, again=0, differed=0, unannounced=0, gaps=0, faults=0)


reset()


def on(): return MODE != 'off'


def _safe(default=None):
    """A fault of the shadow stops nothing: it is counted and told, the run goes on."""
    def wrap(fn):
        @functools.wraps(fn)
        def f(*a, **k):
            if not on(): return default
            try: return fn(*a, **k)
            except Exception as e: _fault(e); return default
        return f
    return wrap


def _lib(b): return str(b.get('key') or '').split('_', 1)[0]


# ---- what a book shows after a write
def _names(v): return [str((x.get('name') if isinstance(x, dict) else x) or '') for x in v or [] if x]


def _same(f, a, b):
    if f in ('title', 'subtitle'): return str(a or '') == str(b or '')
    return _rows(f, a) == _rows(f, b)


def _rows(f, v):
    if f == 'authors': return _names(v)
    return [(str(x.get('name') or ''), str(x.get('sequence') if x.get('sequence') is not None else '')) for x in v or [] if isinstance(x, dict)]


def plain(f, v):
    """A value in the form of the journal: a text, [{'name'}], [{'name', 'sequence'}]."""
    if f in ('title', 'subtitle'): return str(v) if v not in (None, '') else ''
    if f == 'authors': return [{'name': n} for n in _names(v)]
    return [{'name': n, 'sequence': q or None} for n, q in _rows(f, v)]


def shown(A, f, old, new):
    """What Audiobookshelf shows after send357 has written `new` over `old`. The authors stand as written (F402 links the first one alone when the order would not hold);
    series stay in the order they were linked in, unless the umbrella was unlinked first (F694)."""
    if f != 'series' or not new: return new
    os_, ns_ = [n for n, _ in _rows(f, old)], [n for n, _ in _rows(f, new)]
    if A.abs_link_order(os_, ns_) == ns_: return new
    U = __import__('abs_series').umbrella_series692; first = [n for n in ns_ if not U(n)]
    if U(ns_[-1]) and any(U(n) for n in os_) and first and A.abs_link_order(os_, first) == first: return new
    at = {n: i for i, n in enumerate(A.abs_link_order(os_, ns_))}
    return sorted(new, key=lambda x: at.get(str(x.get('name') or ''), 99))


# ---- our writes
@_safe()
def begin(iid):
    """A write of this book is on its way: an answer from now on may show either value."""
    if not iid: return
    _W.item = iid
    with _L:
        if iid in _B: _B[iid]['began'] = time.monotonic()


@_safe()
def failed(iid):
    """Audiobookshelf has not taken it: the book shows what it showed before. Did it take it after all (no answer in time), the next answer tells."""
    _W.item = None
    with _L:
        if iid in _B: _B[iid]['done'] = time.monotonic()


@_safe()
def sending(method, url, body):
    """Every request of the session passes here: one that writes one of the four fields without begin() has gone past the shadow."""
    if str(method).upper() != 'PATCH' or not (m := RE_MEDIA.search(str(url))) or getattr(_W, 'item', None) == m[1]: return
    up = [f for f in FIELDS if f in ((body or {}).get('metadata') or {})]
    if not up: return
    N['unannounced'] += 1; b = _B.get(m[1]) or {}
    if N['unannounced'] <= MOST: logging.warning(f"One write (shadow): a write of {', '.join(up)} of '{b.get('title') or m[1]}' went past it")


def note(A, iid, key, title, updates, old_meta, source):
    """A step has written these fields."""
    if not on() or not iid: return
    _W.item = None
    try:
        up = {f: updates[f] for f in FIELDS if f in (updates or {})}
        with _L:
            b = _B.get(iid)
            if not up:
                if b: b['done'] = time.monotonic()
                return
            if b is None: b = _B[iid] = {'key': key, 'title': title, 'now': {}, 'first': {}, 'way': {}, 'began': 0.0, 'apart': set(), 'told': {}}
            at = datetime.now(timezone.utc).isoformat(timespec='seconds')
            for f, v in up.items():
                old = b['now'][f] if f in b['now'] else plain(f, (old_meta or {}).get(f)); new = shown(A, f, old, plain(f, v))
                b['first'].setdefault(f, old); b['way'].setdefault(f, []).append({'source': str(source), 'old': old, 'new': new, 'at': at}); b['now'][f] = new; N['proposals'] += 1
                b['told'] = {k: v_ for k, v_ in b['told'].items() if k[0] != f}
            b['done'] = time.monotonic(); b['wall'] = time.time()
    except Exception as e: _fault(e)


@_safe()
def renamed(field, old, new, lib=None):
    """A series or an author got another name on every book: the books we have written show it, too."""
    with _L:
        for b in _B.values():
            if lib and _lib(b) != lib: continue
            for w in (b['now'], b['first']):
                if w.get(field): w[field] = [dict(x, name=new) if x.get('name') == old else x for x in w[field]]
            for w in b['way'].get(field, []):
                for q in ('old', 'new'): w[q] = [dict(x, name=new) if x.get('name') == old else x for x in w[q] or []]
        for k in [k for k in _IDS if k[0] == field and k[2] == str(old).strip().lower() and lib in (None, k[1])]: _IDS.pop(k)


def _fault(e):
    N['faults'] += 1
    if N['faults'] <= 3: logging.warning(f"One write (shadow): {type(e).__name__}: {e} - noted, nothing else is touched")


# ---- the answers
def _id(f, name, have, lib):
    if name in have: return have[name]
    return (_IDS.get((f, lib, name.strip().lower())) or (None,))[0]


def lay_over(m, now, lib=None):
    """The metadata m of an answer with our values: only the keys the answer has, in Audiobookshelf's own form. -> [fields without a known id]"""
    gaps = []
    for f, v in now.items():
        if f in ('title', 'subtitle'):
            if f in m: m[f] = v or None
            continue
        if isinstance(m.get(f), list):
            have = {str(x.get('name')): x.get('id') for x in m[f] if isinstance(x, dict)}; out = []
            for x in v:
                i = _id(f, x['name'], have, lib); out.append({'id': i, **x} if f == 'series' else {'id': i, 'name': x['name']})
                if i is None: gaps.append(f)
            m[f] = out
        if f == 'authors':
            if 'authorName' in m: m['authorName'] = ', '.join(_names(v))
        elif 'seriesName' in m: m['seriesName'] = ', '.join(f"{n} #{q}" if q else n for n, q in _rows(f, v))
    return gaps


def _learn(m, lib):
    for f in ('authors', 'series'):
        if isinstance(m.get(f), list):
            for x in m[f]:
                if isinstance(x, dict) and x.get('id') and x.get('name'): _IDS[f, lib, str(x['name']).strip().lower()] = (x['id'], x['name'])


def _books(data):
    if not isinstance(data, dict): return []
    return [x for x in (data.get('results') or data.get('libraryItems') or [data]) if isinstance(x, dict)]


SHOWN = {'title': ('title',), 'subtitle': ('subtitle',), 'authors': ('authors', 'authorName'), 'series': ('series', 'seriesName')}


def seen(A, url, asked, data):
    """An answer of Audiobookshelf that a step reads: compared, never changed. asked: when the question went out (a write after that may or may not be in it)."""
    if not on(): return data
    try:
        with _L:
            _ANSWER[0] = str(url).split('/api/', 1)[-1]
            if RE_BOOKS.search(str(url)):
                for it in _books(data):
                    m = (it.get('media') or {}).get('metadata')
                    if not isinstance(m, dict): continue
                    if b := _B.get(it.get('id')):
                        if asked is not None and b.get('done') and b['began'] <= b['done'] < asked: _compare(A, it['id'], b, m, it)
                    if it.get('libraryId') or b: _learn(m, it.get('libraryId') or _lib(b))
            elif (g := RE_LIB.search(str(url))) and isinstance(data, dict) and isinstance(data.get('filterdata'), dict): _compare_names(A, g.group(1), asked, data['filterdata'])
    except Exception as e: _fault(e)
    return data


def _compare(A, iid, b, m, it=None):
    lib = _lib(b); ours = {k: copy.deepcopy(m[k]) for f in b['now'] for k in SHOWN[f] if k in m}
    known = {(f, n): _id(f, n, {}, lib) for f in ('authors', 'series') if f in b['now'] for n in _names(b['now'][f])}
    lay_over(ours, b['now'], lib); N['gaps'] += sum(1 for (f, _), i in known.items() if i is None and isinstance(m.get(f), list))  # step 3 would have to show this name without its id
    for f in list(b['now']):
        for k in SHOWN[f]:
            if k not in m: continue
            N['compared'] += 1
            x, y = ((_rows(f, ours[k]), _rows(f, m[k])) if k == f and f in ('authors', 'series') else (str(ours[k] or ''), str(m[k] or '')))
            if x == y:
                if k == f in ('authors', 'series') and (z := [(q['name'], known[f, q['name']], q.get('id')) for q in m[k] if isinstance(q, dict) and q.get('id') and known.get((f, q.get('name'))) not in (None, q.get('id'))]):
                    _differs(A, iid, b, f, 'id', [f'{n} = {i}' for n, i, _ in z], [f'{n} = {i}' for n, _, i in z], it)
                continue
            _differs(A, iid, b, f, k, x, y, it)
            if k == f: b['now'][f] = plain(f, m[k])  # told; the steps after this one work with what the book holds now
            break


def _scanned(b, it):
    """Does the answer itself say that Audiobookshelf has read the files after our write? (a listing does not say it)"""
    try: return float((it or {}).get('lastScan') or 0) / 1000 > b['wall']
    except (KeyError, TypeError, ValueError): return False


def _differs(A, iid, b, f, k, x, y, it=None):
    b['apart'].add(f)
    if b['told'].get((f, k)) == (x, y): N['again'] += 1; return
    b['told'][f, k] = (x, y); fold = lambda v: re.sub(r'\s+', ' ', str(v)).strip().casefold()
    was = [w['old'] for w in b['way'].get(f, [])]
    if k in ('authorName', 'seriesName'): was = [', '.join(_names(w)) if f == 'authors' else ', '.join(f"{n} #{q}" if q else n for n, q in _rows(f, w)) for w in was]
    elif f in ('authors', 'series'): was = [_rows(f, w) for w in was]
    scan = _scanned(b, it)
    kind = 'id' if k == 'id' else ('back' if scan else 'open') if y in was or y == '' and None in was else 'form' if fold(x) == fold(y) else 'order' if isinstance(x, list) and sorted(map(str, x)) == sorted(map(str, y)) else 'other'
    N[kind] += 1; way = b['way'].get(f) or [{}]
    e = {'ts': datetime.now(timezone.utc).isoformat(timespec='seconds'), 'run': getattr(A, 'RUN_ID', ''), 'book': b['title'], 'key': b['key'], 'field': f, 'shown': k, 'by': way[-1].get('source'), 'written': way[-1].get('at'),
         'at': getattr(A.PU, '_S', {}).get('at'), 'answer': _ANSWER[0], 'scan': scan, 'lastScan': (it or {}).get('lastScan'), 'updatedAt': (it or {}).get('updatedAt'), 'ours': x, 'theirs': y, 'kind': kind, 'way': [w.get('source') for w in way]}
    _put(A, e)
    if sum(N[q] for q in KINDS) <= MOST:
        logging.info(f"   ✍️ One write (shadow): '{b['title']}' {f}: ours '{_text(x)}' ({e['by']}), Audiobookshelf shows '{_text(y)}' ({kind}; seen in: {e['at'] or '?'}, {e['answer'][:60]})")


def _text(v): return v if isinstance(v, str) else ', '.join(str(x) if isinstance(x, str) else ' #'.join(q for q in x if q) for x in v)


def _compare_names(A, lib, asked, d):
    """The names of a library (new series and authors) hold what we have given its books."""
    for f in ('authors', 'series'):
        have = {str(x.get('name')).strip().lower() for x in d.get(f) or [] if isinstance(x, dict)}
        if not have: continue
        for x in d[f]:
            if isinstance(x, dict) and x.get('id') and x.get('name'): _IDS[f, lib, str(x['name']).strip().lower()] = (x['id'], x['name'])
        for iid, b in list(_B.items()):
            if _lib(b) != lib or f not in b['now'] or asked is None or not (b.get('done') and b['began'] <= b['done'] < asked): continue
            N['compared'] += 1; miss = [n for n in _names(b['now'][f]) if n.strip().lower() not in have]
            if miss: _differs(A, iid, b, f, 'names', _names(b['now'][f]), [n for n in _names(b['now'][f]) if n not in miss])


def _put(A, e):
    if getattr(A, 'DRY_RUN', False): return
    try: A.append_jsonl(os.path.join(A.SCRIPT_DIR, FILE), e, A.IO_LOCK)
    except OSError as x: _fault(x)


# ---- the places where step 3 will write
@_safe(0)
def flush(A, where, only=None, lib=None):
    """Step 3 writes here what stands waiting. The shadow counts: one write per book with a value that is not the one it had; a value that differed is counted by itself."""
    n = 0
    with _L:
        for iid in [i for i, x in _B.items() if (only is None or i in only) and (lib is None or _lib(x) == lib)]:
            b = _B.pop(iid)
            try:
                left = [f for f in b['first'] if not _same(f, b['first'][f], b['way'][f][-1]['new'])]; apart = [f for f in b['first'] if f in b['apart']]
                N['books'] += 1; N['fields'] += len(b['first']); N['differed'] += len(apart); N['nothing'] += len([f for f in b['first'] if f not in left and f not in apart])
                if left: n += 1
            except Exception as e: _fault(e)
        N['writes'] += n
    if n: logging.debug(f"One write (shadow): {where}: {n} books would be written here")
    return n


def close(A):
    """The end of a run."""
    if not on(): return
    try:
        flush(A, 'the end of the run')
        if not any(N[q] for q in ('proposals', 'compared', 'unannounced', 'faults')): return
        d, o = sum(N[q] for q in KINDS), sum(N[q] for q in OPEN)
        logging.info(f"✍️ One write (shadow): {N['proposals']} writes of title / subtitle / authors / series for {N['fields']} values of {N['books']} book(s); written once they would have been {N['writes']} ({N['nothing']} values ended as they had begun{', ' + str(N['differed']) + ' differed' if N['differed'] else ''}). "
                     f"{N['compared']} answers compared, {d} differ" + (f" ({', '.join(f'{N[q]} {q}' for q in KINDS if N[q])}: {FILE})" if d else '')
                     + ''.join(f', {N[q]} {t}' for q, t in (('again', 'seen again'), ('gaps', 'gaps (a new name, its id not known yet)'), ('unannounced', 'WRITES WENT PAST IT'), ('faults', 'FAULTS')) if N[q]) + (f' - {o} UNEXPLAINED' if o else ''))
        _put(A, {'ts': datetime.now(timezone.utc).isoformat(timespec='seconds'), 'run': getattr(A, 'RUN_ID', ''), 'sum': dict(N)})
    except Exception as e: _fault(e)
    finally: reset()
