"""F1095: an audiobook without a Hardcover book takes the one of its e-book (the way back of ebook_meta.twin_hc759).

The e-book gives a CANDIDATE only - one book id. Whether that Hardcover book is the audiobook is decided from the audiobook's own title, author, series, number and
Audible product, by the same checks a title search has to pass (all of its values are used then), or by fit762's (then only its rating is: rating_only). So the e-book's errors are not confirmed: what it got wrong does not fit the audiobook either.
The other half of the circle: an entry taken this way carries 'eb' (the e-book's key) and is no witness for the e-book any more (twin_hc759, sib_index762,
index_hc833 pass over it); when the e-book changes to another Hardcover book, the entry is asked again.
Nothing is asked for the pairing: the e-books come from the kept listing of the last e-book run (ebook_snapshot.json)."""
import os, re, threading

A = E = None
RULE = 1  # raised when the checks change: refused candidates are looked at once more
_LOCK = threading.RLock()
_IDX = {}  # 'at': (file time, size), 'folder' / 'title' -> [(library, id, metadata)]
RE_DRAMA1095 = re.compile(r'(?i)graphic ?audio|dramati[sz]ed|dramati[sz]ation|h(?:ö|oe)rspiel')
# review ('The Adventure of the Christmas Pudding', BBC, 'Full Cast': 44 minutes, one tale of the collection of that name): a cast may be a reading, but nothing here can tell
RE_CAST1095 = re.compile(r'(?i)\bfull[- ]cast\b')
RE_COMIC1095 = re.compile(r'(?i)\b(?:manga|manhwa|manhua|webtoon|comics?|graphic novels?)\b')


def _bind():
    global A, E
    if A is None:
        import sys, ebook_meta
        A = next(m for n in ('abs_ratings', '__main__') if (m := sys.modules.get(n)) is not None and hasattr(m, 'HC_CACHE')); E = ebook_meta
    if E.A is None: E.A = A


def _meta(lid, m):
    """Metadata of a listing entry or a full item in one form: authors and series as lists."""
    m = dict(m or {})
    if not isinstance(m.get('authors'), list): m['authors'] = [{'name': a} for a in E.author_list732(m.get('authorName'))]
    m['authors'] = [a if isinstance(a, dict) else {'name': a} for a in m['authors']]
    if not isinstance(m.get('series'), list):
        m['series'] = [{'name': n, 'sequence': q or None} for n, q in A.split_series_name(m['seriesName'], E.lib_series_names732(lid)) if n] if m.get('seriesName') else []
    if t_ := __import__('franchise_place').tail2651(m.get('title'), [(str(s.get('name') or ''), s.get('sequence')) for s in m['series'] if isinstance(s, dict)]): m['title'] = t_[0]  # F2651: 'The Sundering:: World of Warcraft: ..., Book 3' against Hardcover's 'The Sundering': title 0.39
    return m


def _title_key(m): return E.core_title(m.get('title')), E.surname(((m.get('authors') or [{}])[0] or {}).get('name'))


def _index():
    p = os.path.join(A.SCRIPT_DIR, E.SNAP803)
    try: s_ = os.stat(p); at = (s_.st_mtime_ns, s_.st_size)
    except OSError: return {'folder': {}, 'title': {}, 'keys': ()}
    with _LOCK:
        if _IDX.get('at') != at:
            fo, ti, ks = {}, {}, set()
            for k, v in (A.rw_json(p, track=False) or {}).items():
                l_, _, i_ = k.partition('_')
                if l_ not in A.EBOOK_LIBRARY_IDS or not isinstance(v, dict): continue
                m = _meta(l_, v.get('m')); x = (l_, i_, m); ks.add(k)
                if f_ := E.folder_key739(v.get('p')): fo.setdefault(f_, []).append(x)
                if m.get('title'): ti.setdefault(_title_key(m), []).append(x)
            _IDX.clear(); _IDX.update(at=at, folder=fo, title=ti, keys=ks)
        return _IDX


def candidate(key, am, path):
    """(Hardcover id, e-book key) of the audiobook's e-book, when both entries are the same book and the e-book's match stands -> or None. am: _meta()."""
    ix = _index(); c = ix['folder'].get(E.folder_key739(path)) or []; folder = len(c) == 1
    if not folder: c = ix['title'].get(_title_key(am)) or []
    if len(c) != 1 or not _title_key(am)[0]: return None  # none, or two: not known which
    l_, i_, em = c[0]; ek = f"{l_}_{i_}"; h = A.HC_CACHE.get(ek) or {}
    if not str(h.get('id') or '').isdigit() or not E.sure812(em, am, folder)[0]: return None
    num = lambda m: {E.series_key732(s.get('name')): E.num(s.get('sequence')) for s in m.get('series') or [] if s.get('name') and s.get('sequence')}
    a_, e_ = num(am), num(em)
    if any(a_[n] != e_[n] for n in a_.keys() & e_.keys()): return None  # 'The Duchy of Terra' = 'Duchy of Terra' under another number
    rng = next((str(s.get('sequence')) for s in em.get('series') or [] if re.search(r'\d\s*[-–]\s*\d', str(s.get('sequence') or ''))), '')
    if E.omnibus759(am, {'title': em.get('title'), 'subtitle': em.get('subtitle'), 'range': rng, 'series': []}): return None  # a box set beside a single volume
    say = ' '.join(str(x or '') for x in (am.get('title'), am.get('subtitle'), am.get('publisher'), am.get('narratorName'), *(n for n in am.get('narrators') or [] if isinstance(n, str))))
    if RE_DRAMA1095.search(say) or RE_CAST1095.search(say): return None
    if RE_COMIC1095.search(' '.join(str(x or '') for x in (em.get('title'), em.get('subtitle'), *(em.get('genres') or [])))): return None
    if str(h['id']) in (A.HC_WRONG849.get(ek) or {}) and not (A.OVERRIDES.get(ek) or {}).get('hardcover'): return None  # proven wrong there
    url = f"https://hardcover.app/books/{h.get('slug')}"
    if A.hc_rejected(ek, url) or A.hc_rejected(key, url) or A.rating_removed(ek, 'hardcover'): return None
    return int(h['id']), ek


def _left(e, c=None):
    """The e-book holds another Hardcover book than the entry e taken from it, or none any more (its check found it wrong), or had this one proven wrong; or another e-book has
    taken its place (c = candidate) with another book. An e-book that is gone from the library says nothing."""
    h, i = (A.HC_CACHE.get(e['eb']) or {}).get('id'), str(e.get('id'))
    if i in (A.HC_WRONG849.get(e['eb']) or {}) or h and str(h) != i: return True
    if not h and e['eb'] in _index()['keys']: return True
    return bool(c and c[1] != e['eb'] and str(c[0]) != i)


def _sig(c, am):
    """What a refusal holds for. The same text for the listing (joined names) and the full item (lists): the queue asks with the one, take() keeps it with the other."""
    au = ', '.join(E.author_list732(', '.join(str(a.get('name') or '') for a in am['authors'])))
    return f"{RULE}|{c[0]}|{am.get('title')}|{am.get('subtitle') or ''}|{au}|" + ', '.join(f"{s.get('name')} #{s['sequence']}" if s.get('sequence') else str(s.get('name')) for s in am['series'])


def plan(key, meta, path, aud=None, due=True):
    """_plan(); an error in the pairing never stops the book's own lookup."""
    try: return _plan(key, meta, path, aud, due)
    except Exception as e: (A or __import__('abs_ratings')).logging.warning(f"        ⚠️ The e-book of '{key}' not paired ({type(e).__name__}: {e})"); return None


def _plan(key, meta, path, aud=None, due=True):
    """What the lookup of this audiobook may do with its e-book -> {'am', 'aud', 'c': candidate or None, 'first', 'only'} or None (as before F1095).
    first: the own lookup has already come back empty and this candidate was not looked at yet: it is asked before the search. only: the own lookup itself is not due -
    the waiting time after a miss holds for it, not for a book id nobody has asked about."""
    _bind()
    if not A.HARDCOVER_ENABLED or not A.EBOOK_LIBRARY_IDS or A.recorder.RECORD_DIR or A.recorder.REPLAY_DIR or key.split('_', 1)[0] in A.EBOOK_LIBRARY_IDS: return None
    if (A.OVERRIDES.get(key) or {}).get('hardcover') or A.rating_removed(key, 'hardcover'): return None
    cur = A.HC_CACHE.get(key) or {}; st = A.SOURCE_STATE.get(key) or {}
    if not due and cur.get('id') and not cur.get('eb'): return None
    am = _meta(key.split('_', 1)[0], meta); c = candidate(key, am, path); out = {'am': am, 'aud': aud or {}, 'c': c, 'first': False, 'only': False, 'stale': False}
    if cur.get('eb'):  # its e-book holds another book by now
        if _left(cur, c): out.update(first=bool(c), stale=True)
        return out if due or out['stale'] else None
    if c and not cur.get('id') and (st.get('hardcover') or {}).get('st') in ('missing', 'paused') and st.get('hc_eb') != _sig(c, am): out.update(first=True, only=not due)
    return out if due or out['first'] else None


def _authors_foreign(hc): return bool(hc.get('authors')) and not any(re.search(r'[A-Za-z]', a) for a in hc['authors'])


def _parts_same(am, hc):
    """'Dämonenblut / Nachtfeuer / Perlmond' #1-3 = 'Die Chroniken von Waldsee 1-3: Dämonenblut Nachtfeuer Perlmond: ...' (1-3): every volume named, the same range."""
    p = [E.fold(x) for x in re.split(r'\s+/\s+', str(am.get('title') or ''))]; r = {re.sub(r'\s', '', str(s.get('sequence') or '')).replace('–', '-') for s in am.get('series') or []}
    return len(p) >= 3 and all(len(x) >= 4 for x in p) and ' '.join(p) in E.fold(hc.get('title')) and bool(r & {str(hc.get('range') or '').replace(' ', '').replace('–', '-')} - {''})


def fits(key, am, aud, book, targets, authors, abs_series):
    """Is this Hardcover book (raw answer) the audiobook, by the audiobook's own values? -> (hc_result or None, why). Runs inside get_hardcover_data (HC_CTX is set)."""
    hc = A.hc_result(book, 'cache'); own = [a.get('name') for a in am['authors'] if a.get('name')]
    if A.hc_rejected(key, hc['url']): return None, 'you discarded this book on the review list'
    if why := E.bad849(key, am, hc): return None, why
    if E.omnibus759(am, hc): return None, 'omnibus / collection on one side only'
    # 'The Primal Hunter (Light Novel), Vol. 4' is a new edition of the web novels, divided otherwise than the audiobooks: not for a book that is no light novel
    if re.search(r'(?i)\blight novel\b', str(hc.get('title') or '')) and not A.is_light_novel(am.get('genres'), titles=(am.get('title'), aud.get('title_raw')), publisher=am.get('publisher')): return None, 'the light novel edition of a book that is none'
    ok, _, why = A.hc_acceptable(targets, authors, book, 0.85, abs_series, pure=True)
    fit, why2 = E.fit762(am, hc, own)
    if not fit and _authors_foreign(hc): fit, why2 = E.fit762(am, hc, own, (), True)  # 'ハム男' = Hamuo: the same series and volume decide
    box = _parts_same(am, hc) and A.match_author(own, ', '.join(hc['authors'])); fit = fit or box
    if not ok and not fit: return None, why2 if why2 == why else f"{why2}; {why}"
    # 'Sabbat War: Whose Voice is Heard No More' for 'Sabbat War' #16: a tail nobody else knows, and Hardcover's number does not say it is this volume
    tail = str(hc.get('title') or '').split(':', 1)[1] if ':' in str(hc.get('title') or '') else ''
    es = {E.num(s.get('sequence')) for s in am.get('series') or [] if s.get('sequence')}
    if es and tail and not box and not es & E._positions762(hc) and not E.RE_TAGLINE.search(tail) \
            and E._words(tail) - E._words(' '.join(str(x or '') for x in (am.get('title'), am.get('subtitle'), aud.get('title_raw'), aud.get('subtitle_raw'), *(s.get('name') for s in am['series'])))) - {'book', 'volume', 'vol', 'novel', 'band'}:
        return None, f"nothing shows that '{hc['title']}' is volume {'/'.join(sorted(es))}"
    if aud.get('title_raw'):
        # 'Steve' / 'Stephen Brusatte', an anthology's editor, a pen name beside the same title, series and number: fit762 has proved the author, the comparison of names cannot
        # a cached id waives the title of a translation ('tied'), but it was never checked here: also as a search hit, unless Hardcover's title is exactly ours
        # ('Himmelsturm', Audible: 'Die Phileasson-Saga - Himmelsturm')
        for src in ('cache',) if E.fold(hc.get('title')) == E.fold(am.get('title')) else ('search', 'cache'):
            cc, why = A.hc_audible_crosscheck({**hc, 'source': src, **({} if ok else {'authors': []})}, aud)
            if not cc: return None, why
    if ok: return hc, ''
    hc = rating_only(hc)
    if aud.get('title_raw') and not (cc := A.hc_audible_crosscheck(hc, aud))[0]: return None, cc[1]
    return hc, ''


def rating_only(hc):
    """A book only fit762 accepts - a title search would have refused it ('Passage to Dawn' #10, Hardcover: #4, first published 1993 instead of 1996; authors spelled
    otherwise): it gives its rating. Year, series, genres, subtitle, description, ISBN, ASIN and names are not taken from it, now or later (cache entry 'ro')."""
    return {**{k: hc.get(k) for k in ('id', 'slug', 'url', 'val', 'count', 'title', 'gr_ids')}, 'source': 'e-book', 'rate1095': 1, 'authors': [], 'contributions': [], 'year': None,
            'subtitle': '', 'edition_years': [], 'alts': [], 'range': '', 'series_raw': '', 'description': '', 'genre_votes': None, 'series': []}


def _ask(hid):
    b = A.HC_PREFETCH.get(hid)
    if b: return b
    d = A.hc_query(f"query($id:Int!){{ books(where:{{id:{{_eq:$id}}}}, limit:1){{ {A.HC_BOOK_FIELDS} }} }}", {'id': hid})
    return None if d is None else (d.get('books') or [{}])[0]  # None = no answer, {} = no such book


def take(key, tw, targets, authors, abs_series):
    """The candidate of plan(), checked -> hc_result or None. A refused one is remembered (source_state 'hc_eb') and not asked again until one of the two changes."""
    if not tw or not tw.get('c') or tw.get('done'): return None
    if A.LOOKUP_HITS.get('hardcover', 0) is None: return None  # a query of the own search got no answer: that is not 'not found' - both again next time
    hid, ek = tw['c']; tw['done'] = True; kin = hid in (A.HC_CTX.get('kin') or ()); b = {} if kin else _ask(hid)
    if b is None: return None
    hc, why = (None, 'this very lookup has proved it to be another book') if kin else fits(key, tw['am'], tw['aud'], b, targets, authors, abs_series) if b else (None, 'not on Hardcover any more')
    if hc:
        A.logging.info(f"        📖 Hardcover book of its e-book taken: '{hc.get('title')}' (F1095)"); hc['eb1095'] = ek
        if not A.DRY_RUN:
            with A.IO_LOCK: (A.SOURCE_STATE.get(key) or {}).pop('hc_eb', None)
        return hc
    A.logging.info(f"        ✖ Hardcover book of its e-book '{(b or {}).get('title') or hid}' not taken: {why}")
    if not A.DRY_RUN:
        with A.IO_LOCK: A.SOURCE_STATE.setdefault(key, {})['hc_eb'] = _sig(tw['c'], tw['am'])
    return None


def again(key, cached, book, tw, targets, authors, abs_series):
    """A cached entry that came from the e-book: checked anew with the audiobook's values of today -> hc_result, or None (drop it, search again)."""
    if tw:
        if _left(cached, tw.get('c')): A.logging.info(f"        ♻️ Hardcover '{book.get('title')}' dropped: its e-book has another book or none by now"); return None
        hc, why = fits(key, tw['am'], tw['aud'], book, targets, authors, abs_series)
        if not hc: A.logging.info(f"        ♻️ Hardcover '{book.get('title')}' of the e-book dropped ({why}): searching again..."); return None
    else:
        hc = A.hc_result(book, 'cache')
        if cached.get('ro'): hc = rating_only(hc)
    hc['eb1095'] = cached['eb']; return hc
