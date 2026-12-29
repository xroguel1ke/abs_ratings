"""F1990 - F2009 (owner 2026-12-25): the year of an AUDIOBOOK in ABS is, by a switch (AUDIOBOOK_YEAR), the first publication of the book ('book', as before) or the release of the recording ('audio'). E-books always
keep the first publication.
F1990 one border, not a hundred places. Every rule of this program reads and writes publishedYear as the FIRST PUBLICATION of the book, and goes on doing so, whatever ABS shows: `inward` puts the kept book year into every
      answer of ABS before a rule sees it (TimeoutSession), `outward` keeps what a rule writes and gives ABS the year it is to show (abs_update). So the search for the first publication, the comparison with the e-book, the folder and
      series rules, new_books and the reports work on as before, and no e-book can take an audio year from its audiobook. Who reads ABS WITHOUT abs_session (web UI, data base, other programs) sees what ABS shows.
F1991 the store year_both.json, one entry per audiobook: b / bs the book year and its source, a / as / at the audio year, its source and the ASIN it is proven for, s: the year ABS shows instead of b (absent: ABS shows b),
      h: the year you set by hand while the switch stood on 'audio', d: length of the recording at the last look, n: a new book that is not decided yet, no: audio years you undid, was: years the file or the tool had before. Written BEFORE ABS is (a crash between both is understood: ABS shows
      b or s, both are known). A second copy beside it; both gone: rebuilt from the journal (`rebuild`), field 'year_shown'.
F1992 the audio year (`proof`): 1. what a caller proved itself (`offer`), 2. the (P) year in the text of the edition - the recording's own year: Audible's date of an old recording is the day the shop got it ('The White Dragon':
      (P)1993, Audible 2008) -, 3. Audible's release date of the matched edition. Never a date still to come ('The Hanging Tree' 2027, placeholders like 2200), never a year before the first publication, never an edition that is not
      proven to be this recording. Nothing proven: the book year stays, the book is listed in reports/year_audio.tsv.
F1993 a lock of the year and a year set by hand while ABS showed the first publication protect the FIRST PUBLICATION: no rule changes it, it comes back with 'book'; with 'audio' the proven release is shown there too (owner 2026-12-25).
      Only a year you set by hand while the switch stands on 'audio' is shown whichever way it stands. A book that is locked as a whole (lock_all, 'ignore') is left alone.
F1994 `run`: after the last step of a run that touches a year, before the embed (a new file gets the year the switch says). Only NEW books and books that show the audio year already; the stock is changed by
F1995 `switch` = 'Change now': only the years, only from the store, only ABS, both ways. Journal: field 'year_shown' (never 'publishedYear': the rules read that as the book year), sources 'year_switch' (free of the brake, for this
      field only) and 'year_audio' (counted by it).
F1996 undo: abs_undo.py puts 'year_shown' back in ABS and in the store; a single book undone keeps the refused audio year for good, a whole run undone does not.
F1998 (review): a year that came with the tags of a REPLACED recording (another length) is not taken for one you typed; after the switch such a book, and one whose proof comes later, follows it by itself.
F2317 a recording no source has a date for ('Orphans of the Sky', gone from Audible, showed the 1963 of the book): its own closing credits, heard by spoken_narrators.py: 'audio recording copyright 2009 by Audible'. Checked 2026-12-26 on
      95 books: 74 times Audible's year, 16 times an earlier one, never a later one. Only when nothing else is known.
The year is no reason to write a file again (embed_new.AGAIN_FIELDS)."""
import json, logging, os, re, threading, time

FILE, FIELD, SWITCH, SOURCE = 'year_both.json', 'year_shown', 'year_switch', 'year_audio'
FIRST_SHOP, FIRST_REC = 1995, 1930  # Audible sells since 1997: an older 'release' there is a placeholder; no recording of a book is older than the second one
LOCKS = {'lock_all', 'lock_year', 'lock_publishedYear', 'lock_metadata'}
HAND = ('manual', 'review', 'series_page', 'book_page')
SOURCES = {'audible': "Audible's release date", 'recording': 'the (P) year of the recording in the text', 'given': 'given by its own source', 'spoken': 'the closing credits name the year of the recording'}
WHY = {'none': 'no source names the release of this recording', 'before': 'the audio year lies before the first publication', 'future': 'its release date is still to come', 'edition': 'not proven to be this recording',
       'refused': 'you undid the audio year', 'hand': 'you set the year by hand after the switch', 'locked': 'the whole book is locked'}
RE_P = re.compile(r'(?i)(?:\(\s*p\s*\)|℗|&#8471;|&#x2117;)\s*(?:copyright\s*)?((?:19|20)\d\d)(?!\d)')
RE_P2450 = re.compile(r'(?i)(?:\(\s*p\s*\)|℗|&#8471;|&#x2117;)\s*(?:by\s+)?[^\W\d_][^\d<>©.!?]{2,60}?\b((?:19|20)\d\d)(?!\d)')  # F2450 '(P) Penguin Audio 2022': the year behind the house
RE_MADE = re.compile(r'\bProduktion:\s*[^.<>\d]{3,60}\b((?:19|20)\d\d)(?!\d)')  # 'Produktion: Hessischer Rundfunk 2005'
RE_READER = re.compile(r'(?i:\b(?:read|narrated|performed) by|\bgelesen von)\s+((?:[^\W\d_a-z][\w.\'’-]*\s+){1,3}[^\W\d_a-z][\w\'’-]+)')
_Y2317 = r'((?:19|20)\d\d)(?![\d-])'  # not '2020-6' (misheard 2026)
RE_SPOKEN2317 = [re.compile(r'(?i)(?<!music master )\b(?:audio|sound|production|recording|audiobook)(?:\s+(?:recording|production|edition))?,?\s+(?:is\s+|was\s+)?copyright(?:ed)?,?\s+' + _Y2317),
                 re.compile(r'(?i)\bcopyright,?\s+(?:by\s+)?(?:[a-z][\w.&\'’-]*\s+){0,3}(?:audio|audiobooks|recorded books)(?:\s+(?:inc\w*|llc|ltd|limited|publishing))?[.,]?\s+' + _Y2317),
                 re.compile(r'(?i)\bthis recording\b[^.]{0,200}?\bwas produced in\s+' + _Y2317 + r'\s+by\b')]  # F3345 ('King Rat': 'This recording ... was produced in 1999 by Books on Tape')
_HEARD2317 = {}  # file -> (stamp, transcripts)
_LOCK = threading.RLock()
PLANNED = set()  # a test run: (key, year) it would have written itself
_S = {}  # folder -> {'d': store, 'mt': stamp of the file, 'at': last look, 'ids': {item id: key}}


def year4(v):
    m = re.fullmatch(r'\s*(\d{4})\s*', str(v if v is not None else '')); return m[1] if m else ''


# ---- the store
BOTH = ('b', 'bs', 'a', 'as', 'at', 'first', 'fh', 'p', 'pt')  # what the journal keeps of an entry (`rebuild`)


def _paths(folder): p = os.path.join(folder, FILE); return p, p + '.copy'


def _read(path):
    """The store in this file; None: missing, damaged or no store."""
    try:
        with open(path, encoding='utf-8') as f: d = json.load(f)
    except (OSError, ValueError): return None
    return {k: e for k, e in d.items() if isinstance(e, dict)} if isinstance(d, dict) else None


def store(folder):
    """The store of this data folder, read once and again when another process wrote it."""
    with _LOCK:
        s = _S.get(folder); now = time.monotonic()
        if s and (s.get('dirty') or now - s['at'] < 2): return s['d']
        try: mt = os.stat(_paths(folder)[0]).st_mtime_ns
        except OSError: mt = 0
        if s and s['mt'] == mt: s['at'] = now; return s['d']
        d = _read(_paths(folder)[0]) if mt else None
        if d is None:
            copy = _read(_paths(folder)[1])
            if mt: logging.warning(f"⚠️ {FILE} is damaged - {'its copy is used' if copy is not None else 'rebuilt from the journal'}")
            d = copy if copy is not None else rebuild(folder)
        _S[folder] = {'d': d, 'mt': mt, 'at': now, 'ids': {k.split('_', 1)[-1]: k for k in d if k != '_'}}
        return d


def save(folder):
    with _LOCK:
        s = _S.get(folder)
        if not s: return
        text = json.dumps(s['d'], ensure_ascii=False, separators=(',', ':'), sort_keys=True); os.makedirs(folder, exist_ok=True)
        for p in reversed(_paths(folder)):
            with open(f'{p}.tmp', 'w', encoding='utf-8') as f: f.write(text); f.flush(); os.fsync(f.fileno())
            os.replace(f'{p}.tmp', p)
        s['mt'], s['dirty'] = os.stat(_paths(folder)[0]).st_mtime_ns, False


def _entry(folder, key, make=True):
    d = store(folder); e = d.get(key)
    if e is None and make: e = d[key] = {}; _S[folder]['ids'][key.split('_', 1)[-1]] = key
    return e


def rebuild(folder):
    """Both files gone while ABS shows audio years: what stands in the journal. Books never switched need nothing (ABS shows their book year)."""
    d, undone = {}, set()
    try:
        with open(os.path.join(folder, 'undone.jsonl'), encoding='utf-8', errors='replace') as f:
            for l in f:
                if f'|{FIELD}|' in l or '|publishedYear|' in l:
                    try: undone.add(json.loads(l).get('id'))
                    except (ValueError, AttributeError): pass
    except OSError: pass
    try:
        with open(os.path.join(folder, 'changes.jsonl'), encoding='utf-8', errors='replace') as f:
            for l in f:
                if f'"{FIELD}"' not in l and not (d and '"publishedYear"' in l): continue
                try: x = json.loads(l)
                except ValueError: continue
                if not isinstance(x, dict) or x.get('dry_run') or not x.get('key') or f"{x.get('run')}|{x.get('item')}|{x.get('field')}|{x.get('ts')}" in undone: continue
                k = x['key']
                if x.get('field') == 'publishedYear':
                    if k in d: d[k].update(b=year4(x.get('new')), bs=str(x.get('source') or ''))
                elif x.get('field') == FIELD and isinstance(x.get('both'), dict):
                    d[k] = {q: v for q, v in x['both'].items() if q in BOTH}
                    if year4(x.get('new')) != d[k].get('b', ''): d[k]['s'] = year4(x.get('new'))
    except OSError: pass
    d = {k: e for k, e in d.items() if 's' in e}
    if d: logging.warning(f"⚠️ {FILE} was missing: {len(d)} audiobook(s) with their audio year rebuilt from the journal")
    return d


# ---- the border
def _length(it):
    try: return round(float((it.get('media') or {}).get('duration') or 0))
    except (TypeError, ValueError): return 0


def swapped(e, it):
    """F1998: another recording lies in this entry than at the last look (the chain replaced the file in place; an embed changes the size, never the length): a year nobody here knows came with its tags, you did not type it."""
    return bool(e.get('d') and (n := _length(it)) and n != e['d'])


def meaning(e, raw):
    """What the year in ABS is for this entry -> 'book' (it shows the book year, or the file's old one came back), 'audio' (it shows s), 'hand' (you wrote another one)."""
    raw = str(raw if raw is not None else '').strip()
    if e.get('h') and raw == e['h']: return 'hand'
    if raw == e.get('s'): return 'audio'
    return 'book' if 'b' not in e or raw in ('', e['b'], e.get('a')) or raw in e.get('was', ()) else 'hand'


def blocked(folder, key, cur):
    """F1993: the year this step read in ABS was written by you: no step overwrites it."""
    e = store(folder).get(key) if key else None; return bool(e and cur and meaning(e, cur) == 'hand' and (key, str(cur)) not in PLANNED)


def inward(folder, data):
    """F1990: an answer of ABS (a book, a listing, batch/get) with the book year at every audiobook that shows its audio year. The year ABS really has stays at the book as '_year1990'."""
    if not isinstance(data, dict): return data
    d = store(folder)
    if not d: return data
    ids = _S[folder]['ids']
    for it in data.get('results') or data.get('libraryItems') or [data]:
        k = ids.get(it.get('id')) if isinstance(it, dict) else None; e = d.get(k) if k else None
        if not e or 'b' not in e or '_year1990' in it: continue
        m = (it.get('media') or {}).get('metadata')
        if not isinstance(m, dict) or 'publishedYear' not in m: continue
        raw = m['publishedYear']
        if 's' not in e:  # F1998: ABS shows the book year, unless a scan just read the audio year from a file that was embedded with it
            if not (d.get('_') or {}).get('done') or not raw or str(raw).strip() != e.get('a') or e['a'] in (e['b'], e.get('h')): continue
        if meaning(e, raw) != 'hand' or swapped(e, it): it['_year1990'] = raw; m['publishedYear'] = e.get('b') or None
    return data


def raw_year(it):
    """The year ABS really has."""
    return str((it['_year1990'] if '_year1990' in it else ((it.get('media') or {}).get('metadata') or {}).get('publishedYear')) or '').strip()


def _old_year(e, *years):
    """A year the file may still carry: when ABS reads it again it is none of yours."""
    if new := [y for y in dict.fromkeys(map(year4, years)) if y and y not in e.get('was', ())]: e['was'] = [*e.get('was', ()), *new][-8:]


def outward(folder, key, new, source, audio, dry=False):
    """F1990: a step writes the year `new` (the first publication): kept, -> the year ABS gets. A book that shows its book year takes it as it is. Your own entry (book page, 'manual') is a year set by hand (F1993), with the switch on 'book' it is the first publication."""
    new = str(new if new is not None else '').strip(); e = _entry(folder, key, make=False)
    if dry or e is None or e.get('h') == new != '': return new
    with _LOCK:
        if audio and str(source).startswith(HAND):
            _old_year(e, e.get('s')); e['h'] = new; e.pop('s', None); send = new
        else:
            keep = 's' in e or 'h' in e; e.pop('h', None); _old_year(e, e.get('b'), e.get('s')); e.update(b=new, bs=str(source)); send = new
            if 's' in e:
                send, _ = target(e, audio)
                if send == new: e.pop('s')
                else: e['s'] = send
            if not keep: _S[folder]['dirty'] = True; return send  # ABS shows the book year: ABS and the journal are the truth, `collect` reads them
        save(folder); return send


def before(folder, key):
    """The entry as it is, for `back` (ABS did not take the write)."""
    e = _entry(folder, key, make=False); return None if e is None else json.loads(json.dumps(e))


def hand(folder, key, new, audio=True):
    """F1993: you set this year yourself (a button of the web UI) -> the entry before it, for `back`."""
    old = before(folder, key)
    if old is not None and audio:
        with _LOCK: e = _entry(folder, key); _old_year(e, e.get('s')); e['h'] = str(new or '').strip(); e.pop('s', None); save(folder)
    return old


def back(folder, key, old):
    if old is not None:
        with _LOCK: store(folder)[key] = old; save(folder)


# ---- the audio year
def keep_p2450(folder, key, old, new, asin=''):
    """F2450: the notice '© Terry Pratchett 1983 (P) Penguin Audio 2022' goes from the end of a description (text_ends); its (P) year stays the proof of this edition: 'p' = the notice, 'pt' = the ASIN it was read with, 'pn' = in this very run.
    Only when the new text is the old one without it."""
    import text_ends as TE
    p = TE.rights(old)
    if not key or not p or TE.rights(new): return False
    if (r := RE_READER.search(re.sub(r'\s+', ' ', TE.lines(old)[0]))) and r[0] not in p: p = f'{r[0]} … {p}'  # whose recording it is: `proof` asks ('World War Z')
    n = lambda t: re.sub(r'\W+', '', TE.lines(t)[0]).lower()
    if (x := n(new))[:300] not in n(old) or not x: return False
    with _LOCK:
        new_ = store(folder).get(key) is None; e = _entry(folder, key)
        if new_: e['n'] = 1
        if (e.get('p'), e.get('pt')) != (p, asin := str(asin or '').strip()): e.update(p=p, pt=asin)
        e['pn'] = 1; _S[folder]['dirty'] = True
    return True


def proof(A, it, rec, b='', kept=''):
    """F1992: -> (year, source, ASIN, '') or ('', '', '', why). it: a book of ABS, rec: the kept answer of Audible (source_state 'aud')."""
    m = (it.get('media') or {}).get('metadata') or {}; rec = rec or {}; asin = str(m.get('asin') or '').strip(); today = time.strftime('%Y-%m-%d'); names = m.get('narrators') or [x for x in str(m.get('narratorName') or '').split(', ') if x]
    day = str(rec.get('release') or '')[:10]; why, shop = 'none', ''
    if rec.get('asin') and re.match(r'(?:19|20|21|22)\d\d', day):
        rt, dur = rec.get('runtime_sec') or 0, (it.get('media') or {}).get('duration') or 0; off = abs(dur - rt) / rt if rt and dur else None
        reads = bool(A.narr_keys(names) & A.narr_keys(rec.get('narrators_raw') or []))
        same = reads or off is not None and off <= (0.02 if rec.get('narrators_raw') else 0.05) if rec['asin'] == asin else not asin and reads and off is not None and off <= 0.03 and A.normalize_title_text(m.get('title')) == A.normalize_title_text(rec.get('title_raw'))
        if not same: why = 'edition'
        elif day > today or int(day[:4]) < FIRST_SHOP: why = 'future' if day > today else 'none'
        else: shop = day[:4]
    text = re.sub(r'(?:&nbsp;|\s)+', ' ', A.strip_rating_block(m.get('description') or ''))
    said_ = lambda t: {x for x in RE_P.findall(t) + RE_P2450.findall(t) + RE_MADE.findall(t)}
    if not (years := said_(text)) and kept: years, text = said_(kept), kept  # F2450: the notice this very text ended with
    if len(years) == 1 and why != 'edition':
        p = next(iter(years)); said = RE_READER.search(text)  # 'Read by William Dufris (p) 2006': the text of another recording
        if FIRST_REC <= int(p) <= int(shop or today[:4]) and not (said and names and not A.narr_keys([said[1]]) & A.narr_keys(names)) and not (year4(b) and int(p) < int(b)): return p, 'recording', asin, ''
    if not shop and why in ('none', 'edition') and (y := spoken2317(A, it, b, why == 'edition')): return y, 'spoken', asin, ''
    if shop and (y := spoken2317(A, it, b, shop=shop)): return y, 'spoken', asin, ''
    return (shop, 'audible', rec['asin'], '') if shop else ('', '', '', why)


def spoken2317(A, it, b='', house=False, shop=''):
    """F2317: the year of the recording its reader names in the credits, or ''. Not from the transcript of another recording (length), not a year before the first publication, not two different years.
    house, F3356 ('King Rat', 'All the Weyrs of Pern': Audible's kept answer is another reader's edition, so the year of the text was not even looked for): only a year that stands beside a house which makes nothing but recordings.
    shop, F3358 ('The Alienist': 'This recording is copyrighted 2002 by Recorded Books', Audible sells it since 2012): the year of Audible's own record; the recording's goes first when it is two years older or more (one year: it was made before it came out), and only from the very file that was heard."""
    p = os.path.join(A.SCRIPT_DIR, 'spoken_narrators.json')
    try: at = os.stat(p).st_mtime_ns
    except OSError: return ''
    if (_HEARD2317.get(p) or ('',))[0] != at:
        try:
            with open(p, encoding='utf-8') as f: _HEARD2317[p] = (at, json.load(f))
        except (OSError, ValueError): return ''
    d = _HEARD2317[p][1]; h = (d.get(it.get('id')) if isinstance(d, dict) else None) or {}; dur, was = _length(it) or 0, h.get('duration') or 0
    if not h or not dur or not was or abs(dur - was) > 0.01 * was: return ''
    if shop and abs(dur - was) > __import__('spoken_check').SAME_S: return ''  # not the path: a renamed folder would show the shop's year until it is heard again
    if house and (h.get('path') != it.get('path') or abs(dur - was) > __import__('spoken_check').SAME_S): return ''  # right after a file was exchanged Audible's kept answer fits no more either: only the very file that was heard
    t = re.sub(r'\s+', ' ', f"{h.get('intro') or ''} . {h.get('credits') or ''}"); SC = __import__('spoken_check'); own = {y for y, _ in SC.closing3349(SC.ends3349(h))} | SC.made3356(t); ys = {y for r in RE_SPOKEN2317 for y in r.findall(t)} | own; y = next(iter(ys), '')
    return y if len(ys) == 1 and (own or not house) and (not shop or int(y) <= int(shop) - 2) and FIRST_REC <= int(y) <= time.localtime().tm_year and not (year4(b) and int(y) < int(b)) else ''


def target(e, audio):
    """The year ABS is to show -> (year, why not the audio year or '')."""
    b, a = e.get('b', ''), e.get('a', '')
    if e.get('h'): return e['h'], 'hand'
    if not audio: return b, ''
    if not a: return b, e.get('x') or 'none'
    if a in e.get('no', ()): return b, 'refused'
    if year4(b) and int(a) < int(b) and e.get('first') != a: return b, 'before'  # F2033: 'Doctor Aphra' was an audio drama (2020) before the script was printed (2021); Hardcover knows two or more editions of that year. 'Der Augensammler' 2009 at Audible, no edition before 2010: a slip of the shop
    return a, ''


def _whole(A, key, tags):
    """The whole book is locked: hands off (F1993)."""
    return 'lock_all' in {t.strip() for t in tags or [] if isinstance(t, str)} or bool((A.OVERRIDES.get(key) or {}).get('ignore'))


def _kept(A, key, year, tags):
    """The first publication is locked or was set by hand: only you change it."""
    from abs_series import expand_locks
    return bool(LOCKS & set(expand_locks({t.strip() for t in tags or [] if isinstance(t, str)})) or 'publishedYear' in (A.MANUAL_FIELDS.get(key) or {}) or A.user_year666(key, year, False))


def first2033(A, key, e):
    """F2033: 'first' = the recording's year when Hardcover's kept record of this book has two or more editions of it, and no fewer than of the book year (Hardcover's editions of a slip of the shop are the shop's own, two stray ones beside
    many printed ones prove nothing); 'fh' the record it is read from. No kept record (outage, lost file) changes nothing; a record proven to be another book, one for the rating only or another one without years takes it back."""
    rec = getattr(A, 'HC_CACHE', {}).get(key) or {}; h = str(rec.get('id') or ''); eds = [] if rec.get('ro') else [str(q) for q in rec.get('ey') or ()]
    if not eds and e.get('a') and str(e.get('fh') or '-') not in (getattr(A, 'HC_WRONG849', {}).get(key) or {}) and not rec.get('ro') and h in ('', e.get('fh')): return
    e.pop('first', None); e.pop('fh', None)
    if e.get('a') and eds.count(e['a']) >= max(2, eds.count(str(e.get('b')))):
        e['first'] = e['a']
        if h: e['fh'] = h


def collect(A, items, full):
    """F1991: both years of these audiobooks [(key, book as ABS lists it)] into the store; asks nobody. Stock found the first time is only noted; a book that comes later is new ('n')."""
    d, F = store(A.SCRIPT_DIR), A.SCRIPT_DIR; known, stood = bool((d.get('_') or {}).get('full')), (d.get('_') or {}).get('m') == 'audio'; n = 0
    with _LOCK:
        _S[F]['dirty'] = True
        for key, it in items:
            m = (it.get('media') or {}).get('metadata') or {}; raw, new = raw_year(it), key not in d; e = _entry(F, key); was = json.dumps(e, sort_keys=True)
            if new and known: e['n'] = 1
            src, val = A.RUN_YEAR1866.get(key) or (lambda j: (j.get('source'), j.get('new')))(A.journal_last(key, 'publishedYear') or {}); mine = str(src or '') if src and str(val or '').strip() == raw else ''
            if 'b' not in e:  # the first time: what ABS has is the book year
                e.update(b=raw, bs=mine or 'ABS'); _old_year(e, *(y for y in (((A.LAST_WRITTEN.get(key) or {}).get('publishedYear') or {}).get('old'), *(y for _, y, hand_ in A.year_writes666().get(it['id']) or () if not hand_)) if y != raw))
            how, other = meaning(e, raw), swapped(e, it)
            if how == 'hand' and raw != e.get('h'):
                if other and ('s' in e or 'h' in e or _kept(A, key, e['b'], A.item_tags(it))): _old_year(e, raw); how = 'book'  # F1998
                elif not other and ('s' in e or stood and not (mine and not mine.startswith(HAND))): _old_year(e, e.get('s')); e['h'] = raw; e.pop('s', None)  # F1993: typed while the switch stood on 'audio'
                else: _old_year(e, e['b']); e.update(b=raw, bs=mine or ('ABS' if other else 'set by hand')); e.pop('h', None); how = 'book'  # typed over the first publication, or written by a run whose store was not saved
            elif how != 'hand' and not other: e.pop('h', None)  # one of the tool's years stands there again
            if how == 'book' and not {'s', 'h'} & set(e) and raw and raw != e['b'] and (mine or raw == e.get('a') and A.AUDIOBOOK_YEAR == 'book' and not (d.get('_') or {}).get('done')):
                _old_year(e, e['b']); e.update(b=raw, bs=mine or 'set by hand')  # the last write of the tool whose store was not saved; or typed, and by chance the release year
            if other and A.AUDIOBOOK_YEAR == 'audio' and 'h' not in e: e['n'] = 1  # F1998: a new recording follows the switch like a new book
            if _length(it): e['d'] = _length(it)
            if how == 'book' and 's' not in e and raw and raw == e.get('a') != e['b'] and not mine and (A.AUDIOBOOK_YEAR == 'audio' or (d.get('_') or {}).get('done')): e['s'] = raw  # a scan of ABS read it from a file that was embedded with it
            if other and not e.get('pn') or 'p' in e and e.get('pt') != str(m.get('asin') or '').strip(): [e.pop(q, None) for q in ('p', 'pt')]  # F2450: the notice of another recording
            e.pop('pn', None)
            y, src, asin, why = proof(A, it, (A.SOURCE_STATE.get(key) or {}).get('aud'), e.get('b'), e.get('p', ''))
            if e.get('as') == 'given': pass  # the caller's own proof
            elif y: e.update({'a': y, 'as': src, 'at': asin}); e.pop('x', None)
            elif e.get('a') and e.get('at') and e['at'] == str(m.get('asin') or '').strip() and why == 'none': pass  # the kept answer is gone (outage, another state file): what was proven for this edition stays
            else: [e.pop(q, None) for q in ('a', 'as', 'at')]; e['x'] = why
            first2033(A, key, e)
            n += was != json.dumps(e, sort_keys=True)
        if full:
            d['_'] = {**(d.get('_') or {}), 'full': True, 'm': A.AUDIOBOOK_YEAR}; here, today = {k for k, _ in items}, time.strftime('%Y-%m-%d')
            for k in [k for k in d if k != '_']:  # a book that has left ABS: kept for two months
                if k in here: d[k].pop('gone', None)
                elif d[k].setdefault('gone', today) < time.strftime('%Y-%m-%d', time.localtime(time.time() - 60 * 86400)): del d[k]
    return n


def offer(A, key, year, source='given'):
    """F1992, for a module with a source of its own (F1950 ff. Graphic Audio): the proven release year of this audiobook. Outranks (P) and Audible's date, stays until another one is offered; ABS shows it at the end of the run when
    the switch says 'audio'. -> True: taken. Asks and writes nothing in ABS. A new book counts as new until it is shown."""
    y = year4(year)
    if not y or not FIRST_REC <= int(y) <= time.localtime().tm_year or not key: return False
    with _LOCK:
        new = store(A.SCRIPT_DIR).get(key) is None; e = _entry(A.SCRIPT_DIR, key)
        if new: e['n'] = 1
        if (e.get('a'), e.get('as')) != (y, 'given'):
            e.update({'a': y, 'as': 'given', 'at': str(source)}); e.pop('x', None)
            if not A.DRY_RUN: save(A.SCRIPT_DIR)
            else: _S[A.SCRIPT_DIR]['dirty'] = True
    return True


def years(folder, key):
    """Both years for a page or a report: {'book', 'book_source', 'audio', 'audio_source', 'hand'} ('' = not known)."""
    e = store(folder).get(key) or {}; return {'book': e.get('b', ''), 'book_source': e.get('bs', ''), 'audio': e.get('a', ''), 'audio_source': SOURCES.get(e.get('as'), ''), 'hand': e.get('h', '')}


# ---- writing
def put(A, key, it, new, source):
    """ABS shows `new` from now on -> True. Only a year the store holds for this book; kept first, journaled as FIELD with both years."""
    F = A.SCRIPT_DIR; m = (it.get('media') or {}).get('metadata') or {}; raw, e = raw_year(it), _entry(F, key); title = m.get('title')
    if new not in (e.get('b', ''), e.get('a'), e.get('h')): return False
    if raw == new: return True
    if A.brake922(key, title, {FIELD: (raw, new)}, source): return False
    old = before(F, key)
    if not A.DRY_RUN:
        with _LOCK:
            _old_year(e, e.get('s'))  # the file may be embedded with it
            e.pop('n', None)
            if new in (e.get('b', ''), e.get('h')):
                e.pop('s', None)
                if A.AUDIOBOOK_YEAR == 'audio' and not e.get('a'): e['n'] = 1  # F1998: only without a proof for now (a replaced recording, its edition is not matched yet)
            else: e['s'] = new
            _S[F]['dirty'] = True
        try:
            r = A.abs_session.patch(f"{A.ABS_URL}/api/items/{it['id']}/media", json={'metadata': {'publishedYear': new or None}}, timeout=30); ok = r.status_code == 200
            if not ok: logging.error(f"        ❌ ABS update failed for '{title}' (HTTP {r.status_code})")
        except A.requests.exceptions.RequestException as x:
            try: ok = raw_year(A.abs_session.get(f"{A.ABS_URL}/api/items/{it['id']}", timeout=30).json()) == new  # taken, only answered late
            except Exception: ok = None
            if not ok: logging.warning(f"  ⚠️ {title}: year not written ({type(x).__name__})")
        if ok is None: return False  # not known: the store says 'shown', and ABS having the book year still is understood
        if not ok:
            with _LOCK: store(F)[key] = old
            return False
    A.journal_change(it['id'], key, title, FIELD, raw, new, source, {'both': {q: e[q] for q in BOTH if e.get(q)}})
    if not A.DRY_RUN:
        with A.IO_LOCK: A.OUR_WRITTEN.add(key)
    return True


def _listing(A, only=()):
    """-> ([(key, book)], every library was read)."""
    out, ok = [], True
    for lib in A.LIBRARY_IDS:
        if only and not any(k.startswith(f'{lib}_') for k in only): continue
        try:
            r = A.abs_session.get(f"{A.ABS_URL}/api/libraries/{lib}/items", timeout=120); its = r.json().get('results')
            if r.status_code != 200 or not isinstance(its, list): raise ValueError(f'HTTP {r.status_code}')
        except Exception as x:  # 404: this server has no such library (the other steps pass over it, too); the run still counts it as not read
            (logging.warning if str(x) == 'HTTP 404' else logging.error)(f"Library {lib}: {x}"); A.TASK_FAILED.add('a library could not be read'); ok = False; continue
        out += [(f"{lib}_{it['id']}", it) for it in its]
    return out, ok


def _plan(A, items, audio, due):
    """-> ([(key, book)], {why not: count}, rows of the report)."""
    from collections import Counter
    F, todo, n, rows = A.SCRIPT_DIR, [], Counter(), []; d = store(F)
    for key, it in items:
        e = d.get(key) or {}; m = (it.get('media') or {}).get('metadata') or {}; raw = raw_year(it); want, why = target(e, audio)
        if _whole(A, key, A.item_tags(it)): want, why = raw, 'locked'
        rows.append((key, m.get('title') or '', m.get('authorName') or '', m.get('narratorName') or '', e.get('b', ''), e.get('bs', ''), e.get('a', ''), SOURCES.get(e.get('as'), ''), want, WHY.get(why or target(e, True)[1], '')))
        if why: n[why] += 1
        if raw == want: n['right'] += 1
        elif due(e): todo.append((key, it))
    return todo, n, rows


def _report(A, rows):
    try:
        os.makedirs(A.REPORT_DIR, exist_ok=True)
        with open(os.path.join(A.REPORT_DIR, 'year_audio.tsv'), 'w', encoding='utf-8') as f:
            f.write('\t'.join(('key', 'title', 'author', 'reader', 'book year', 'its source', 'audio year', 'its source', 'shown', 'why not the audio year')) + '\n')
            f.writelines('\t'.join(re.sub(r'\s+', ' ', str(x)) for x in r) + '\n' for r in sorted(rows, key=lambda r: (not r[9], r[9], r[1])))
    except OSError as x: logging.warning(f"  year_audio.tsv not written ({x})")


def run(A, only=()):
    """F1994: at the end of a run: both years of every audiobook (quick mode: of its books) into the store; switch on 'audio': new books and those that show their audio year already follow it."""
    F, audio = A.SCRIPT_DIR, A.AUDIOBOOK_YEAR == 'audio'
    full = not only or not (store(F).get('_') or {}).get('full'); items, ok = _listing(A, () if full else only)
    if not full: items = [x for x in items if x[0] in set(only)]
    if not items: return 0
    collect(A, items, full and ok); d = store(F)
    if not audio: [e.pop('n', None) for e in d.values()]
    all_book = not audio and (d.get('_') or {}).get('done') == 'book'  # 'Change now' went back to the book year: an audio year there came from a scan of a file
    all_audio = audio and (d.get('_') or {}).get('done') == 'audio'  # F1998: the whole stock was changed: a proof that comes later (an edition is matched, a file replaced) is followed too, counted by the brake
    done = 0; todo, n, rows = _plan(A, items, audio, lambda e: 's' in e and (audio or all_book) or 'n' in e and audio or 'h' in e or all_audio) if audio or full else ([], {}, [])
    if not A.DRY_RUN: save(F)
    if full: _report(A, rows)
    if todo and not A.DRY_RUN: A.wait_for_abs_scan('the years of the audiobooks')
    for key, it in todo: done += put(A, key, it, target(d.get(key) or {}, audio)[0], SOURCE)
    if audio:
        for key, _ in items:  # decided: the audio year stands there, or it is the book's own; without a proof it stays open
            if 'n' in (e := d.get(key) or {}) and e.get('a') and target(e, True)[0] == e.get('b', ''): e.pop('n')
        if done: logging.info(f"   📅 Audiobooks: {done} now show the year of the recording{' (planned, DRY RUN)' if A.DRY_RUN else ''}")
        if full and (k := n['none'] + n['edition'] + n['future'] + n['before']): logging.info(f"   📅 {k} audiobook(s) keep the first publication, no usable release year is known (reports/year_audio.tsv)")
    if not A.DRY_RUN: save(F)
    return done


def switch(A):
    """F1995 'Change now' (run settings {'YEARS_NOW': True, 'AUDIOBOOK_YEAR': 'audio' | 'book'}): every audiobook shows the chosen year. Only ABS is asked. The listing says what is due, each hundred is read again right before
    its write (a year you change meanwhile is seen); a book already right costs nothing: a stopped run is started again. -> 'stopped' or None."""
    from collections import Counter
    from concurrent.futures import ThreadPoolExecutor
    import signal
    F, audio, t0 = A.SCRIPT_DIR, A.AUDIOBOOK_YEAR == 'audio', time.monotonic()
    if not A.DRY_RUN: A.wait_for_abs_scan('the years are changed')
    A.lists_forget951(); items, ok = _listing(A); only = set(A.ONLY_ITEMS or ())
    collect(A, items, ok)
    if only: items = [x for x in items if x[0] in only]
    todo, n, rows = _plan(A, items, audio, lambda e: True)
    if not A.DRY_RUN: save(F)  # both years of all books first
    _report(A, rows)
    logging.info(f"Year of the audiobooks = {'release of the recording' if audio else 'first publication of the book'}: {len(todo)} of {len(items)} book(s) change{' - DRY RUN' if A.DRY_RUN else ''}; already right {n['right']}, "
                 f"set by hand since then {n['hand']}, whole book locked {n['locked']}" + (f"; the first publication stays at {n['none'] + n['edition'] + n['future']} without a proven release and {n['before']} with an earlier one (reports/year_audio.tsv)" if audio else ''))
    st, done, written = {'stop': '', 'row': 0, 'busy': False}, Counter(), {}
    def write(x):
        key, it = x
        if st['stop']: return 'open'
        raw, m = raw_year(it), (it.get('media') or {}).get('metadata') or {}; e = _entry(F, key)
        if meaning(e, raw) == 'hand' or _whole(A, key, (it.get('media') or {}).get('tags')): return 'kept'  # changed since the listing
        if put(A, key, it, target(e, audio)[0], SWITCH):
            st['row'] = 0
            if not A.DRY_RUN: written[it['id']] = (it.get('updatedAt') or 0, int(time.time() * 1000) + 1000)
            return 'changed'
        st['row'] += 1
        if st['row'] >= 12 and not st['stop']: st['stop'] = 'ABS took 12 changes in a row not'
        return 'failed'
    def read(part):
        for w in (*A.RESTART_WAIT1049, None):
            try: return {x['id']: x for x in A.abs_session.post(f"{A.ABS_URL}/api/items/batch/get", json={'libraryItemIds': [it['id'] for _, it in part]}, timeout=120).json()['libraryItems']}
            except Exception as x:
                logging.warning(f"  ⚠️ {len(part)} book(s) not read ({type(x).__name__})" + (f", asked again in {w} s" if w else ''))
                if w: time.sleep(w)
    def on_stop(*_):
        st['stop'] = 'stopped'
        if not st['busy']: raise SystemExit(143)
    old = signal.signal(signal.SIGTERM, on_stop) if threading.current_thread() is threading.main_thread() else None
    try:
        with ThreadPoolExecutor(max_workers=4) as ex:
            for i in range(0, len(todo), 100):
                part = todo[i:i + 100]; t1 = time.monotonic()
                if not A.DRY_RUN:
                    A.scan_gate()
                    if (now := read(part)) is None: st['stop'] = st['stop'] or 'ABS does not answer'; break
                    done['gone'] += sum(it['id'] not in now for _, it in part); part = [(k, now[it['id']]) for k, it in part if it['id'] in now]
                    with _LOCK:  # before ABS has them: see F1991
                        plan = {k: before(F, k) for k, _ in part}
                        for k, _ in part:
                            e = _entry(F, k); y = target(e, audio)[0]
                            if y not in (e.get('b', ''), e.get('h')): _old_year(e, e.get('s')); e['s'] = y
                        save(F)
                        for k, e in plan.items(): store(F)[k] = e  # in memory each book turns with its own write
                        _S[F]['dirty'] = True
                st['busy'] = True; done.update(ex.map(write, part))
                if not A.DRY_RUN: save(F)
                st['busy'] = False
                if st['stop']: break
                k = min(i + 100, len(todo)); left = (time.monotonic() - t0) / k * (len(todo) - k)
                logging.info(f"({k}/{len(todo)}) [ETA: {A.format_time(left)}] {'would change' if A.DRY_RUN else 'changed'}: {(((todo[k - 1][1].get('media') or {}).get('metadata')) or {}).get('title')} [ASIN: -]")
                if not A.DRY_RUN and (took := time.monotonic() - t1) > 50: time.sleep(min(30, took / 2))
    except SystemExit: pass
    finally:
        st['busy'] = True
        if not A.DRY_RUN:
            [e.pop('n', None) for e in store(F).values() if not audio or not st['stop'] and e.get('a')]
            if not st['stop'] and ok and not only and not done['failed']: store(F).setdefault('_', {})['done'] = A.AUDIOBOOK_YEAR
            save(F)
        if written: A._stamps1626(written)  # covers and chapter files are not looked at again for a year
        if old is not None: signal.signal(signal.SIGTERM, old)
        if st['stop']:
            logging.warning(f"  ⚠️ Not finished ({st['stop']}): {done['changed']} of {len(todo)} book(s) changed - start it again, it goes on with the rest")
            if st['stop'] != 'stopped': A.TASK_FAILED.add('the years were not changed everywhere')
    logging.info(f"Years changed in {done['changed']} audiobook(s){' (planned, DRY RUN)' if A.DRY_RUN else ''}; not written {done['failed']}, changed meanwhile and left alone {done['kept']}")
    A.stats['failed'] += done['failed']
    return 'stopped' if st['stop'] == 'stopped' else None


# ---- undo (abs_undo.py, a process of its own)
def undone(folder, e, single):
    """F1996: ABS has this change's old year again. e: its journal line; single: this book was chosen, not a whole run."""
    with _LOCK:
        x = _entry(folder, e.get('key'), make=False)
        if x is None: return
        old = str(e.get('old') or '').strip()
        if e.get('field') == 'publishedYear':
            x.update(b=old, bs='undo')
            if x.pop('h', None) is not None: x['n'] = 1  # your own year is taken back: the book follows the switch again
        else:
            if old == x.get('b', ''): x.pop('s', None)
            else: x['s'] = old
            if not single: store(folder).get('_', {}).pop('done', None)  # the stock is no longer changed as a whole: no run goes on with it
            if single and e.get('new') == x.get('a') and x['a'] not in x.get('no', ()): x['no'] = [*x.get('no', ()), x['a']]
        save(folder)


def apply(A, key, it, e, source):
    """'Apply test run': one planned line of FIELD -> 'applied' / 'conflict' / 'failed'."""
    raw = raw_year(it); new = str(e.get('new') or '').strip(); x = _entry(A.SCRIPT_DIR, key)
    if raw != str(e.get('old') or '').strip() or x.get('h') or _whole(A, key, (it.get('media') or {}).get('tags')): return 'conflict'
    if 'b' not in x: x.update({q: v for q, v in (e.get('both') or {}).items() if q in BOTH})
    if new not in (x.get('b', ''), x.get('a')): return 'conflict'
    ok = put(A, key, it, new, source); save(A.SCRIPT_DIR); return 'applied' if ok else 'failed'
