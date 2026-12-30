"""F1680 - F1684 (user 2026-12-25: 'more authors with a biography and a picture'): two more sources for authors_meta.py, both reached through OUR BOOK, never through a search for a name.

F1680 Wikidata: the entry of the book year_source.py has already found (year_cache.json: title and author fit) names its author (P50). That person's entry has a picture (P18, Wikimedia
      Commons: free licences only) and the title of the Wikipedia article. The author must carry our author's full name or have it as an alias, be one human being (Q5), and all our books must lead to the same one.
      Addresses, each only for authors who still lack something, in batches: www.wikidata.org/w/api.php (50 works or 50 people a request), commons.wikimedia.org/w/api.php (50 pictures),
      en.wikipedia.org / de.wikipedia.org/w/api.php (20 introductions); the chosen picture itself from upload.wikimedia.org. Pacing and stop after an error: year_source._get(free) - 3 s apart.
F2481 works WITHOUT a date and series (query.wikidata.org, 30 titles a question); F2482 Open Library: book -> author's record -> his Wikidata number, text (openlibrary.org, at most 40 people a run, 3 s apart).
F1682 the e-book's own 'About the author' page. Read through ABS like the text check (ebook_content.fetch), only the pages that can hold it. New e-books at once, the stock 02:00-05:00.
      F1884 - F1887: pages without a heading of their own, several people on one page, the cover flap.
No answer is never 'no': only an answer is kept (author_meta_cache.json: 'wdw' works, 'wdp' people, 'eb' e-books, 'wdb' entries found by title), anything else is asked again."""
import html, logging, os, re, time, zipfile, zlib
import pulse as PU  # F2621

M = YS = None   # authors_meta / year_source, set by bind()
WIKI = '(Wikipedia, CC BY-SA 4.0)'   # the licence of the text asks for its source; the only addition to a biography
API = 'https://%s/w/api.php'
NOW_MAX, NOW_SEC = 3000, 7200         # the one-time reading by day: files a day, seconds a run
STOCK, RETRY = 60, 180               # e-books of the stock opened in a night run; a file that could not be read: again after so many days
EBV = 2                              # version of about(): a new one reads the files once more
PV = 2484                            # F1760: version of what is kept about a person and the picture: older answers are asked once more
WIDTH = 500                          # one of the sizes Wikimedia keeps ready


def bind(m):
    global M, YS
    import year_source
    M, YS = m, year_source


# ---------------------------------------------------------------------------------------------------------------- Wikidata
def _val(c): return ((c.get('mainsnak') or {}).get('datavalue') or {}).get('value')


def _claims(x, p):
    """The values of a property: the preferred ones if there are any; never the deprecated ones."""
    cs = [c for c in (x.get('claims') or {}).get(p) or [] if c.get('rank') != 'deprecated' and _val(c) is not None]
    return [_val(c) for c in [c for c in cs if c.get('rank') == 'preferred'] or cs]


def works_of(books):
    """The Wikidata works year_source.py has accepted for these books (no series, film, other volume: 'x'; the title is a label of the entry: 'l')."""
    out = []
    for b in books:
        for w in b.get("wd") or YS.cached(b.get("key") or "").get("wd") or []:
            if isinstance(w, dict) and re.fullmatch(r'Q\d+', str(w.get('q'))) and w.get('l') and not w.get('x') and w['q'] not in out: out.append(w['q'])
        if b.get('same') or all(str(x.get('key') or '').split('_', 1)[0] in getattr(M.A, 'MANGA_LIBRARY_IDS', ()) for x in books): out += [q for q in __import__('manga_meta').works1958(M.A, b['key']) if q not in out]  # F1958: a volume has no entry of its own, its series has; same (F2121): the author at the other books is proven to be this one
    return out


def by_title(people, cache):
    """F2123 ('Hideyuki Kikuchi'): a book of the Graphic Audio library that no other library has was never looked up at Wikidata by the years. Its entry, or that of its series, is asked for by title AND author (year_source's own query; no search for a name):
    at most 3 books a person, one request each, kept in the author cache ('wdb'); year_cache.json stays the four libraries'."""
    W = cache.setdefault("wdb", {})
    for p in PU.each(people, 'Authors, further sources', 'people'):
        if "apart" not in p or works_of(p["books"]): continue
        for b in M.spread([b["id"] for b in p["books"] if b.get("same") and M.kind_of(b["key"].split("_", 1)[0]) == "ga"], 3):
            b = next(x for x in p["books"] if x["id"] == b); s = re.sub(r"\s*#[\d.,–-]+$", "", re.split(r",\s+", b.get("series") or "")[0]); t = b["title"]
            if not M._fresh(W.get(b["id"])):
                d = YS._get(YS.WD_URL, {"query": YS.wd_query(list(dict.fromkeys(x for x in (t, s and f"{s}: {t}", s) if x))), "format": "json"}, "application/sparql-results+json")
                if d is None: return
                W[b["id"]] = {"t": int(time.time()), "wd": YS.wd_parse(d, p["names"])}
            b["wd"] = W[b["id"]]["wd"]
            if works_of([b]): break


def _entities(ids, props, languages='en|de|mul|en-gb|en-us'):
    d = YS._get(API % 'www.wikidata.org', {'action': 'wbgetentities', 'ids': '|'.join(ids), 'props': props, 'languages': languages, 'sitefilter': 'enwiki|dewiki', 'format': 'json'}, 'application/json', free=True)
    return d['entities'] if d and isinstance(d.get('entities'), dict) else None


def _batches(ids, n): return [ids[i:i + n] for i in range(0, len(ids), n)]


def load(people, cache, stock=True):
    """Fills the cache for these people ([{'names', 'books', ...}]). -> False when a request had no answer (what is missing is asked again next run)."""
    if not YS.ENABLED or YS.SIMULATED: return False
    by_title(people, cache)
    W, P, ok = cache.setdefault('wdw', {}), cache.setdefault('wdp', {}), True
    now = lambda: int(time.time())
    for ids in PU.each(_batches(sorted({q for p in people for q in works_of(p['books'])[:12] if not M._fresh(W.get(q))}), 50), 'Authors, further sources: Wikidata, the books', 'requests'):
        d = _entities(ids, 'claims')
        if d is None: return False
        for q in ids:
            if q in d or len(ids) == 1: W[q] = {'t': now(), 'a': [v['id'] for v in _claims(d.get(q) or {}, 'P50') if isinstance(v, dict) and v.get('id')][:12]}
    ask = sorted({a for p in people for q in works_of(p['books'])[:12] for a in (W.get(q) or {}).get('a') or [] if not (M._fresh(P.get(a)) and P[a].get('v') == PV)})
    wants = lambda e: any(M.same_name(n, x) for p in people for n in p['names'] for x in e['n'])   # a co-author we do not look for costs nothing more
    ok = _people(ask, wants, P, now) and ok
    return more2481(people, cache, wants, P, now, OL_RUN if stock else OL_NEW) and ok


def again(cache, urls):
    """F1760: the people whose picture we wrote (its addresses) are asked once more when more is kept about a picture now. -> False without a complete answer."""
    if not YS.ENABLED or YS.SIMULATED: return False
    P, files = cache.setdefault('wdp', {}), {file_of(u) for u in urls}
    ask = sorted(q for q, e in P.items() if e.get('v') != PV and e.get('url') and file_of(e['url']) in files)
    return _people(ask, lambda e: True, P, lambda: int(time.time()))


def file_of(u):
    """Which file at Commons an address shows ('a/ab/Jane.jpg'), whatever its host, size and 'utm_...' are."""
    m = re.search(r'/commons/(?:thumb/)?(\w/\w\w/[^/?#]+)', str(u or '')); return m[1] if m else str(u or '')


def _people(ask, wants, P, now):
    ok, got = True, {}
    for ids in PU.each(_batches(ask, 50), 'Authors, further sources: Wikidata, the people', 'requests'):
        d = _entities(ids, 'labels|aliases|claims|sitelinks|descriptions')
        if d is None: ok = False; break
        for q in ids:
            x = d.get(q) or {}
            nm = [v.get('value') for v in (x.get('labels') or {}).values()] + [a.get('value') for l in (x.get('aliases') or {}).values() for a in l]
            more = {'d': ((x.get('descriptions') or {}).get('en') or {}).get('value') or '', 'ol': [v for v in _claims(x, 'P648') if isinstance(v, str)][:5], 'az': [v for v in _claims(x, 'P4862') if re.fullmatch(r'B[0-9A-Z]{9}', str(v))][:3]}   # F2481, F2482, F2484
            got[q] = {'lab': list(dict.fromkeys(v.get('value') for v in (x.get('labels') or {}).values() if v.get('value'))), 'n': list(dict.fromkeys(n for n in nm if n))[:60], 'q5': 'Q5' in {v.get('id') for v in _claims(x, 'P31') if isinstance(v, dict)}, 'pic': next((v for v in _claims(x, 'P18') if isinstance(v, str)), ''), 'born': _year(x, 'P569'), 'died': _year(x, 'P570'),
                      'en': ((x.get('sitelinks') or {}).get('enwiki') or {}).get('title') or '', 'de': ((x.get('sitelinks') or {}).get('dewiki') or {}).get('title') or '', **more}
    wanted = {q for q, e in got.items() if e['q5'] and wants(e)}
    pics = {('File:' + got[q]['pic']).replace('_', ' '): q for q in wanted if got[q]['pic']}
    for names in PU.each(_batches(sorted(pics), 50), 'Authors, further sources: Wikimedia Commons', 'requests'):
        d = YS._get(API % 'commons.wikimedia.org', {'action': 'query', 'titles': '|'.join(names), 'prop': 'imageinfo', 'iiprop': 'url|mime|size|extmetadata', 'iiurlwidth': WIDTH, 'format': 'json'}, 'application/json', free=True)
        if not d or not isinstance((d.get('query') or {}).get('pages'), dict): ok = False; break
        back = {n.get('to'): n.get('from') for n in d['query'].get('normalized') or []}
        for pg in d['query']['pages'].values():
            q = pics.get(back.get(pg.get('title')) or pg.get('title')) or pics.get(pg.get('title'))
            if q: got[q].update(picture(pg, got[q]['pic']))
        for n in names:
            if 'url' not in got[pics[n]]: got[pics[n]].setdefault('why', 'no picture at Wikimedia Commons')
    for l in ('en', 'de'):
        of = {got[q][l]: q for q in wanted if got[q][l]}
        for ts in PU.each(_batches(sorted(of), 20), f'Authors, further sources: Wikipedia ({l})', 'requests'):
            d = YS._get(API % f'{l}.wikipedia.org', {'action': 'query', 'titles': '|'.join(ts), 'prop': 'extracts|pageprops', 'ppprop': 'wikibase_item|disambiguation', 'exintro': 1, 'explaintext': 1, 'exlimit': 20, 'redirects': 1, 'format': 'json'}, 'application/json', free=True)
            if not d or not isinstance((d.get('query') or {}).get('pages'), dict): ok = False; break
            for pg in d['query']['pages'].values():
                q = (pg.get('pageprops') or {}).get('wikibase_item')   # the article says itself whose it is: a moved or redirected title brings no other person
                if q in wanted and 'disambiguation' not in pg['pageprops']: got[q]['t' + l] = intro(pg.get('extract'))
            for t in ts: got[of[t]].setdefault('t' + l, '')
    for q, e in got.items():
        if q not in wanted or (not e['pic'] or 'url' in e or 'why' in e) and all(not e[l] or 't' + l in e for l in ('en', 'de')): P[q] = {'t': now(), 'v': PV, **e}   # complete answers only
    return ok


RE_FREE = re.compile(r'(?i)^(?:cc0|cc[ -]by(?:[ -]sa)?[ -]\d|cc[ -]by(?:[ -]sa)?$|public domain|pd\b|gfdl|attribution\b|no restrictions|ogl|fal\b)')
RE_NO_FACE = re.compile(r"(?i)\b(?:signature|autograph|unterschrift|grave\w*|grab\w*|tomb\w*|plaque|gedenk\w*|memorial|monument|denkmal|statue|bust|büste|logo|cover|title ?page|book|house|haus|birthplace|geburtshaus|coat of arms|wappen|street|stra(?:ß|ss)e|"
                        r"museum|manuscript|letter|stamp|briefmarke|star on|hands?|group|family|familie|couple|panel|left|right|links|rechts|meets?|meeting|interview\w*|audience|wife|brothers?|sisters?|firma|tombe|tumba|and|und|with|mit|et|y)\b|&|\+")


def picture(pg, name):
    """{'url', 'lic'} of a free portrait at Commons, else {'why'}. Two people in one picture and a grave are told by the name of the file ('Lindqvist und Meyer.jpg', 'Grab von ...')."""
    i = (pg.get('imageinfo') or [{}])[0]; x = i.get('extmetadata') or {}
    g = lambda k: re.sub(r'\s+', ' ', html.unescape(re.sub(r'<[^>]*>', ' ', str((x.get(k) or {}).get('value') or '')))).strip()
    if not i.get('thumburl') and not i.get('url'): return {'why': 'no picture at Wikimedia Commons'}
    if i.get('mime') not in ('image/jpeg', 'image/png', 'image/webp'): return {'why': 'no jpg / png / webp'}
    if RE_NO_FACE.search(re.sub(r'[_\W]+', ' ', re.sub(r'&|\+', ' and ', name.rsplit('.', 1)[0]))): return {'why': 'the picture shows no single person (name of the file)'}
    if not RE_FREE.match(g('LicenseShortName')): return {'why': f"no free licence ({g('LicenseShortName')[:30] or 'not stated'})"}
    u = i['thumburl'] if i.get('thumburl') and (i.get('width') or 0) > WIDTH else i['url']
    return {'url': u, 'date': g('DateTimeOriginal')[:80], 'up': g('DateTime')[:10], 'said': ' | '.join(x for x in (g('ImageDescription')[:600], g('ObjectName')[:100], g('Categories')[:600]) if x), 'lic': f"{name[:80]}, {g('LicenseShortName')[:30]}" + (f", {g('Artist')[:50]}" if g('Artist') else '')}


def _year(x, p):
    v = next((v for v in _claims(x, p) if isinstance(v, dict) and (v.get('precision') or 0) >= 9), {})
    m = re.match(r'\+(\d{4})-', str(v.get('time') or '')); return int(m[1]) if m else 0


_years = lambda t: [int(y) for y in re.findall(r'(?<!\d)(1[5-9]\d\d|20\d\d)(?!\d)', str(t or ''))]
RE_COPY = re.compile(r'(?i)\b(?:scan\w*|reprodu\w*|photograph of|copy|repro|postcard|postkarte|painting|painted|gemälde|drawing|zeichnung|engraving|stich|lithograph\w*|oil on|restored|restoration|archives?|archiv|collection|sammlung|museum|library|before \d|vor \d)\b')
GROWN = 15
RE_TAKEN = re.compile(r'(?i)\b(?:published|taken|photo\w*|picture|portrait|yearbook|aufgenommen|aufnahme|foto\w*|circa|ca?\.)[^|.;]{0,25}?(?<!\d)(1[5-9]\d\d|20\d\d)(?!\d|s\b)')
RE_MAKER = re.compile(r'(?i)\b(?:photo\w*|foto\w*|by|von|creator|artist|collection|sammlung|paint\w*|founded|gegründet)\b')


def _latest(date):
    """The last year the date of a picture allows ('1970s' = 1979, 'after 1935' = open, 'circa 1932' = 1937); 0 = none, or only the start value of a camera's clock."""
    d = str(date or ''); ys = _years(d)
    if not ys or re.match(r'\s*(?:1970|1980|2000)-01-01\b', d): return 0
    if re.search(r'(?i)\b(?:after|since|nach|seit)\b', d): return 9999
    return max(ys + [int(y) + 9 for y in re.findall(r'(?<!\d)(\d{3}0)(?:s\b|er\b)', d)]) + 5 * bool(re.search(r'(?i)\b(?:circa|ca?\.|um|about)', d))


def _by_upload(e):
    """The date is the day the file was scanned / uploaded (at most a month before the upload), not surely the day of the picture."""
    try: a, b = (time.mktime(time.strptime(re.search(r'\d{4}-\d\d-\d\d', str(e.get(k) or ''))[0], '%Y-%m-%d')) for k in ('date', 'up'))
    except (TypeError, ValueError, OverflowError): return False
    return -2 <= (b - a) / 86400 <= 31


_BORN2447 = {'m': None, 'd': {}}
_Y2447 = r'(1[0-9]\d\d|20[01]\d)'
_DAY2447 = r'(?:(?:on|am|in|im|circa|c\.|um)\s+)?(?:the\s+)?(?:\d{1,2}(?:st|nd|rd|th|\.)?\s+)?(?:(?:of\s+)?[A-Za-zÄä]{3,9}\.?,?\s+)?(?:\d{1,2}(?:st|nd|rd|th)?,?\s+)?'


def born2447(text, name):
    """The year of birth a biography names for exactly this person: 'X (born 7 May 1948', 'X (1904 - 1990)', 'X was born in Bayonne on ... 1948', 'X, geboren 1966'. A prize, a debut, 'wurde 2007 ausgezeichnet' say nothing. -> year or 0"""
    t = re.sub(r'\s+', ' ', re.sub(r'<[^>]+>', ' ', str(text or '')))[:500]; w = re.escape((str(name or '').split() or ['?'])[-1]); Y, D = _Y2447, _DAY2447
    for rx in (rf'{w}[^().]{{0,40}}\((?:[^()\d]{{0,60}}\b)?(?:born|b\.|geb\.|geboren|\*)\s*{D}{Y}\b', rf'{w}[^().]{{0,40}}\(\s*{D}{Y}\s*[–—-][^()\d]{{0,20}}(?:\d{{1,2}},? )?\d{{4}}\s*\)',
               rf'{w}(?: \([^()]*\))?,? (?:was |wurde |is |ist )?(?:an? [\w-]+ [\w-]+ )?(?:born|geboren)(?: {D}| (?:in|at|on) [^.;\d]{{2,50}}?,? (?:in |on |im |am )?{D}){Y}\b', rf'{w},? (?:wurde )?(?:am )?{D}{Y} (?:in [\w ./()-]{{2,40}} )?geboren', rf'{w},? geboren {D}{Y}\b'):
        if m := re.search(rx, t): return int(m[1])
    return 0


def births2447():
    """{name key: year of birth} out of the answers kept for the authors' pages (Wikidata's people, the biographies of Audible and Hardcover); a name two answers date differently is left out. No request. Stock: 205 names, 1,844 books, none of their years is contradicted."""
    p = os.path.join(A.SCRIPT_DIR, (M.CACHE if M else 'author_meta_cache.json')) if (A := __import__('sys').modules.get('abs_ratings')) else ''
    try: at = os.path.getmtime(p)
    except OSError: at = 0
    if _BORN2447['m'] == (p, at): return _BORN2447['d']
    d, got = (A.rw_json(p, track=False) or {}) if at else {}, {}; key = lambda n: re.sub(r'[\W_]+', '', str(n or '')).casefold()
    say = lambda n, y: got.setdefault(key(n), set()).add(int(y)) if key(n) and str(y or '').isdigit() and int(y) else None
    # F2481 / F2482 look at everybody of the name who wrote a book called like ours, and the ones person2481() turns down stay in 'wdp' ('Andrew Roberts', two historians): only people our books' own entries name ('wdw') give a birth
    ours = {a for w in (d.get('wdw') or {}).values() if isinstance(w, dict) for a in w.get('a') or ()}
    maybe = ({a for w in (d.get('wdt') or {}).values() if isinstance(w, dict) for a in w.get('a') or ()} | {r.get('q') for w in (d.get('olp') or {}).values() if isinstance(w, dict) for r in w.get('r') or () if isinstance(r, dict)}) - ours
    for q, v in (d.get('wdp') or {}).items():
        for n in (v.get('lab') or []) if isinstance(v, dict) and v.get('born') and q not in maybe else (): say(n, v['born'])
    for v in (d.get('aud') or {}).values():
        if isinstance(v, dict) and v.get('name'): say(v['name'], born2447(v.get('description'), v['name']))
    for v in (d.get('hc') or {}).values():
        for a in (v.get('a') or []) if isinstance(v, dict) else ():
            if isinstance(a, dict) and a.get('name'): say(a['name'], born2447(a.get('bio'), a['name']))
    who = {}  # F3388: two people of one name are known to us, whoever they are: nothing is said about either
    for q, v in (d.get('wdp') or {}).items():
        for n in (v.get('lab') or []) if isinstance(v, dict) else (): who.setdefault(key(n), set()).add(q)
    _BORN2447.update(m=(p, at), d={k: min(v) for k, v in got.items() if max(v) - min(v) <= 2 and len(who.get(k) or ()) < 2}); return _BORN2447['d']


def too_early2447(year, authors):
    """F2447 ('Sophie's World' 1905 by Jostein Gaarder, born 1952; Hardcover's 1859 for 'The Year of Magical Thinking'): a book is not older than its author. F3388: only when the year of birth of EVERY author is known and the year lies before
    the 15th birthday of all of them: a translator or editor of our days can stand in front of a classic's author. -> the year of birth of the oldest, else 0"""
    n = [str(a) for a in authors or () if a]; y = str(year or '')
    if not n or not y.isdigit() or int(y) < 1000: return 0
    try: d = births2447(); b = [d.get(re.sub(r'[\W_]+', '', a).casefold()) or 0 for a in n]
    except Exception as e: logging.debug(f"Years of birth not read ({type(e).__name__}: {e})"); return 0
    return min(b) if all(b) and int(y) < min(b) + 15 else 0


def portrait_fault(e):
    """F1760 ('John Williams' of 'Stoner', born 1922: Wikidata's picture 'John Edward Williams.png' is a man out of the 'History of Virginia, Volume VI', published in 1924): what Commons says about the picture contradicts the person's dates.
    Dates nobody can read, or none, are no contradiction. Seen: picture older than the grown person; a photo taken years after the death (a grave, a namesake); other dates of life in the description or a category 'YYYY births'.
    Not seen: another person without any date - nothing but the wrong entry itself tells it."""
    born, died = e.get('born') or 0, e.get('died') or 0
    if not born:   # the article's own first bracket: '(August 29, 1922 – March 3, 1994)', '(* 1959 in ...'
        m = next((m for t in (e.get('ten'), e.get('tde')) if (m := re.search(r'\(([^()]{0,160}\d{4}[^()]*)\)', str(t or '')[:400])) and re.search(r'(?i)\bborn\b|\bgeb\.|\bgeboren|\*|\d{4}[^()\d]*[–—-][^()]*\d{4}|†', m[1])), None); y = _years(m[1]) if m else []   # '(2005)' is the year of a book
        born = y[0] if y else 0
    if not born: return ''
    name, said, date = (str(e.get('lic') or '')).rsplit(',', 2)[0], str(e.get('said') or ''), _years(e.get('date'))
    own = {M._toks(n)[-1] for n in e.get('n') or [] if M._toks(n)}
    for m in re.finditer(r'(?<!\d)(1[5-9]\d\d|20\d\d)\s*(?:[-–—]|bis|to)\s*(1[5-9]\d\d|20\d\d)(?!\d)', t := f'{name} {said}'):
        a, b, lead = m[1], m[2], re.split(r'[|;]', t[max(0, m.start() - 40):m.start()])[-1]
        if RE_MAKER.search(lead) or re.match(r'(?i)[)\], ]*(?:photogra|fotogra)', t[m.end():]) or own and not own & set(M._toks(re.sub(r'[^\w\s.\'’-]', ' ', lead))): continue   # 'Carl Van Vechten (1880-1964), photographer', 'publishing house 1920-1980': not said of the person shown
        if 25 <= int(b) - int(a) <= 105 and abs(int(a) - born) > 2 and abs(int(b) - (died or int(b) + 9)) > 2: return f'the picture is of somebody who lived {a} - {b}'
    births = [int(y) for y in re.findall(r'(?i)(?<!\d)(\d{4}) births\b|\bborn (?:in )?(\d{4})', said) for y in y if y]
    if births and all(abs(y - born) > 2 for y in births): return f'the picture is of somebody born in {births[0]}'
    text = [y for y in _years(f'{name} {said}') if abs(y - born) > 1]
    grown = born + (min(GROWN, max(3, (died - born) // 2)) if died else GROWN)   # Anne Frank (1929 - 1945): every photo of her shows a child
    last = _latest(e.get('date'))
    if last and last < grown and max(text, default=0) < grown: return f'the picture is older ({max(date)}) than the grown author (born {born})'
    shot = [int(y) for y in RE_TAKEN.findall(said)]   # a bare year is anything: '1984' (a novel), 'founded in 1636', the number of a catalogue
    if shot and max(text + shot) < grown and (not date or max(date) > (died or 9999)): return f'the picture is older ({max(shot)}) than the grown author (born {born})'   # the date is only the day of the upload
    free = re.search(r'(?i)public domain|\bpd\b|cc0', str(e.get('lic') or ''))
    if date and died > 1850 and min(date) > died + 1 and not free and not _by_upload(e) and not RE_COPY.search(f'{name} {said}') and not any(born < y <= died + 1 for y in text): return f'the picture was taken after the death ({min(date)}, died {died})'
    return ''


IPA = '[ˈˌəɪʊɛɔæʃʒŋɡɑɒʌːɜθðɹʁɐœøɻʔɾɲʲ]'
LANGS = r'(?:US|UK|British|American|English|French|German|Austrian|Swiss|Spanish|Italian|Polish|Dutch|Danish|Swedish|Norwegian|Czech|Hungarian|Russian|Hebrew|Portuguese|Mandarin|Welsh|Irish|Scottish(?: Gaelic)?)'
WHEN = r'(?:born|née|né|geb\.|geboren|\*|†|c\.|circa|\d{1,2}[ .]|\d{4}|January|February|March|April|May|June|July|August|September|October|November|December)'


def brackets(t):
    """F1762: the pronunciation out of the brackets behind the name, the dates stay: '(DOYTCH; born 18 May 1953)', '(French pronunciation: December 6, 1904 - ...)', '(BAY-dər GHINZ-burg; née Bader; ...)', 'Cham (Spanish) (born 1976)', 'de Waal, (born'.
    '(pronounced Owen)' and names in another script can be read and stay."""
    t = str(t or '')
    def one(m):
        x = m[2]
        if not re.search(rf'{IPA}|(?i:pronunciation|\blisten)|^\s*[;,:]|^{LANGS}:?\s+(?={WHEN})|^[^;()\d]*[A-Z]{{2,}}[^;()\d]*;|^\s*$', x): return m[0]
        y = re.sub(rf'(?i:listeni?)?\s*(?:/[^/()]*{IPA}[^/()]*/|\[[^\]()]*{IPA}[^\]()]*\])', '', x)
        y = re.sub(rf'(?:\b{LANGS}\s+)?(?i:pronunciation|pronounced|IPA)\s*:?\s*(?=$|[;,]|{WHEN})|\b(?i:listeni?)\b', '', y); y = re.sub(rf'(?:^|(?<=;))\s*(?:{LANGS}(?:,?\s*(?:and |also )?{LANGS})*)\s*:?\s*(?=$|[;,]|{WHEN})', '', y)
        ps = [p.strip(' ,:') for p in y.split(';')]
        keep = [p for i, p in enumerate(ps) if p and not (len(ps) > 1 and not re.search(r'\d', p) and (re.search(IPA, p) or re.fullmatch(r"(?=.*(?:[A-Z]{3,}-|-[A-Z]{3,}|^[A-Z]{5,}$))[A-Za-z' -]+", p)))]
        return f"{m[1]}({'; '.join(keep)})" if keep else ''
    h, r = t[:600], t[600:]
    if h.count('(') > h.count(')'): i = h.rfind('('); h, r = h[:i], h[i:] + r
    h = re.sub(r'(\s*)\(([^()]*)\)', one, h)
    h = re.sub(rf'\s*\({LANGS}\)(?=\s*\((?:born|\*|\d))', '', h); h = re.sub(rf',\s*(?=\({WHEN})', ' ', h)
    return re.sub(r'(?<=\S) {2,}(?=\()| +(?=[,;.](?:\s|$))', lambda m: ' ' if m[0] and m.end() < len(h) and h[m.end()] == '(' else '', h) + r


def intro(t):
    """Wikipedia's introduction without what the plain text leaves behind: pronunciation, empty brackets, other scripts."""
    t = brackets(re.sub(r'\s+', ' ', str(t or '')))
    t = re.sub(r'/[^/()\n]{2,60}/\s*[;,]?\s*|\[[^\]\n]{2,60}\]\s*[;,]?\s*', '', t)
    t = re.sub(r'\b(?:pronounced|IPA|listen|pronunciation)\b:?\s*[;,]?\s*(?=[);])', '', t)
    t = re.sub(r'\(\s*[;,:]\s*', '(', re.sub(r'\s*[;,:]\s*\)', ')', t)); t = re.sub(r'\s*\(\s*\)', '', t)
    return re.sub(r'\s+([,.;])', r'\1', brackets(t)).strip()[:6000]


RE_SHARED = re.compile(r'(?i)\b(?:shared|joint(?:ly)?|collective(?:ly)?|house name|collaborat\w*|co-?(?:writ|author)\w*|together|one of (?:the |several |many )?(?:authors|writers)|wife|husband|brothers?|sisters?|both|duo|couple|team|gemeinsam\w*|zusammen|mehrere\w*|sammelpseudonym)\b')


def pen_name(e, names):
    """Our name is only an ALIAS of this person (Joanne Rowling = 'Robert Galbraith'): the article has to say so, and must not speak of a shared one there ('Erin Hunter', 'James S. A. Corey', 'Ilona Andrews' are several people:
    neither the face nor the life of one of them)."""
    said = [s for t in (e.get('ten'), e.get('tde')) if t for s in M.sentences(t) for n in names if f' {M._phrase(n)} ' in f' {M._phrase(s)} ']
    return bool(said) and not any(RE_SHARED.search(s) for s in said)


# ------------------------------------------------------------------------------------- F2481, F2482 (2026-12-26): two more ways from our book to its author
PEOPLE_RUN, OL_RUN, OL_NEW = 300, 40, 3   # people a run, of these at Open Library (2 - 5 requests a person, 3 s apart, 10 - 15 s), and in a quick run after an import (review: 3, about 45 s; 8 took 2 minutes, and the next import waits for this run); the rest a day later
OL_SEC, OL_SPENT = 120, [0.0]          # F2993: seconds a run at Open Library, all libraries together (2026-12-27: 40 people took 8:52 min, new books waited); spent in this run, reset by authors_meta.run_task
ASK_TITLES = 30                     # titles in one question to Wikidata
ROWS = 3000
RE_MIXED = re.compile(r'(?i)undifferentiated|catch[- ]?all|need(?:s)? to be (?:distributed|split|separated)|(?:several|multiple|different|various) (?:authors|people|persons|writers)|more than one')   # Open Library's own remark on a record that holds namesakes
OL_AUTHOR = 'https://openlibrary.org/authors/%s.json'


def _key2481(p):
    """Name AND books: the novelist and a manga artist of one name are asked about apart, and a new book is a new question."""
    return f"{M.key_of(p['names'][0])}|{zlib.crc32('|'.join(sorted(asked2481(p))).encode()):x}"


def asked2481(p):
    """{title or series as somebody else may call it: strong} of the books of p, at most 8. strong: nobody else's book of that name is likely (two words, 8 letters)."""
    names, out = {w for n in p['names'] for w in M._toks(n)}, {}
    ser = list(dict.fromkeys(re.sub(r'\s*#[\d.,–-]+$', '', s).strip() for b in p['books'] for s in re.split(r',\s+', b.get('series') or '')[:1]))
    tit = list(dict.fromkeys(b['title'] for b in p['books']))
    for t in [x for s in M.spread([s for s in ser if s], 3) for x in (s, re.sub(r'(?i)^the ', '', s))] + [x for t in M.spread(tit, 5) for x in (t, re.split(r'\s*[:(]', t)[0])]:
        w = re.findall(r'\w+', t)
        if len(t) > 2 and not {x.lower() for x in w} <= names: out.setdefault(t, len(w) > 1 and len(t) >= 8)
    return out


def by_work2481(people, cache):
    """F2481 ('Kugane Maruyama', 'Alex Haley', 'Charles C. Mann'): year_source asks for a DATE as well: a work without one, or a series, was never found. One question for the titles and series of several people: who is the author (P50, a human being)
    of an entry with exactly this name? No article of a scientific journal (Wikidata has millions). The author's own name is compared in person2481(). -> False without an answer"""
    T, now = cache.setdefault('wdt', {}), int(time.time())
    ask = [(_key2481(p), asked2481(p), p['names']) for p in people]; ask = [x for x in ask if x[1] and not M._fresh(T.get(x[0]))]
    most = ASK_TITLES
    while ask:
        part, ts = [], []
        while ask and (not part or len(ts) + len(ask[0][1]) <= most): part.append(ask.pop(0)); ts += [x for x in part[-1][1] if x not in ts]
        q = ('SELECT ?t ?au (GROUP_CONCAT(DISTINCT ?an; separator="|") AS ?ans) WHERE { VALUES ?t { %s } { ?w rdfs:label ?t } UNION { ?w skos:altLabel ?t } ?w wdt:P50 ?au . ?au wdt:P31 wd:Q5 . FILTER NOT EXISTS { ?w wdt:P31 wd:Q13442814 } '
             '?au rdfs:label|skos:altLabel ?an . FILTER(LANG(?an) IN ("en", "de", "mul")) } GROUP BY ?t ?au LIMIT %d' % (' '.join(f'{YS._lit(t)}@{l}' for t in ts for l in ('en', 'de', 'mul')), ROWS))
        d = YS._get(YS.WD_URL, {'query': q, 'format': 'json'}, 'application/sparql-results+json', free=True)
        if d is None or not isinstance((d.get('results') or {}).get('bindings'), list): return False
        rows = [(r['t']['value'], r['au']['value'].rsplit('/', 1)[-1], r['ans']['value'].split('|')) for r in d['results']['bindings'] if 't' in r and 'au' in r and 'ans' in r]
        if len(rows) >= ROWS and len(part) > 1: ask, most = part + ask, max(8, most // 2); continue   # cut off: fewer at once
        for k, t, names in part:
            a = {}
            for x, au, ns in rows:
                if x in t and any(M.same_name(n, y) for n in names for y in ns): a.setdefault(au, []).append(x)   # only people of this name are looked up further (www.wikidata.org refuses hundreds: 429 on 2026-12-26)
            T[k] = {'t': now, 'a': {au: sorted(set(x)) for au, x in a.items()}}
    return True


def by_ol2482(p, cache):
    """F2482 ('Alice Roberts', 'Neil MacGregor', 'Mary Beard'): Open Library's record of our book (title AND author) -> its record of the author, which names the person's number at Wikidata and may have a text. Kept: 'olp'. -> False without an answer"""
    O, k = cache.setdefault('olp', {}), _key2481(p)
    if M._fresh(O.get(k)): return True
    recs = {}
    for t in M.spread([x for x, s in asked2481(p).items() if ':' not in x and '(' not in x and any(x == re.split(r'\s*[:(]', b['title'])[0] for b in p['books'])], 3):
        d = YS._get(YS.OL_URL, {'title': t, 'author': p['names'][0], 'limit': 5, 'fields': 'key,title,author_name,author_key'}, 'application/json', free=True)
        if d is None or not isinstance(d.get('docs'), list): return False
        ft = YS.fold(t)
        for x in d['docs']:
            dt = YS.fold(x.get('title'))
            if dt != ft and not (len(ft) >= 8 and dt.startswith(ft + ' ')): continue
            for n, i in zip(x.get('author_name') or [], x.get('author_key') or []):
                if any(M.same_name(n, y) for y in p['names']) and re.fullmatch(r'OL\d+A', str(i)): recs.setdefault(i, set()).add(t)
    out = []
    for i, ts in sorted(recs.items(), key=lambda x: -len(x[1]))[:3]:
        d = YS._get(OL_AUTHOR % i, None, 'application/json', free=True)
        if d is None: return False
        bio = d.get('bio'); bio = bio.get('value') if isinstance(bio, dict) else bio; q = (d.get('remote_ids') or {}).get('wikidata'); az = str((d.get('remote_ids') or {}).get('amazon') or '')
        out.append({'k': i, 'ts': sorted(ts), 'name': str(d.get('name') or '')[:100], 'q': q if re.fullmatch(r'Q\d+', str(q)) else '', 'az': az if re.fullmatch(r'B[0-9A-Z]{9}', az) else '', 'bio': str(bio or '')[:4000]})
    O[k] = {'t': int(time.time()), 'r': out}
    return True


def more2481(people, cache, wants, P, now, most=OL_RUN):
    """The people our books' own entries did not lead to: F2481, then F2482 for the rest and for a person without a text there. An answer that did not come leaves them open (person2481 -> None; p['later']: only Open Library is missing)."""
    ways = [(p, _direct(p, cache)) for p in people if not p.get('split')]
    lost = [p for p, e in ways if e == {}][:PEOPLE_RUN]
    if lost and not by_work2481(lost, cache): return False
    if not _people(sorted({a for p in lost for a in _hits(p, cache) if _stale(P.get(a))}), wants, P, now): return False
    ask = []
    for p, e in ways:
        if e is None or 'no' in e: continue
        e = e or person2481(p, cache, True)
        if not e or not (e.get('ten') or e.get('tde')): ask.append(p)
    n, t0, before, rest, fails = 0, time.monotonic(), OL_SPENT[0], [], 0; todo = [p for p in ask if not M._fresh((cache.get('olp') or {}).get(_key2481(p)))]
    for i, p in enumerate(todo):
        OL_SPENT[0] = before + time.monotonic() - t0; full = n >= most or OL_SPENT[0] >= OL_SEC
        ok = not full and by_ol2482(p, cache)
        if not full and not ok and not fails: fails = 1; p['later'] = 1; continue   # one record without an answer does not keep everybody behind it waiting
        if not ok:
            rest = todo[i:]
            for x in rest: x['later'] = 2 if full else 1   # 2 = only this run's share is used up: due again in the next full run
            logging.info(f"   👤 Open Library: {n} people asked in {time.monotonic() - t0:.0f} s, {len(todo) - i} wait for the next run" + ('' if full else ' (no answer)'))
            if full: break   # what the others' records lead to is asked now
            return False
        n += 1
    OL_SPENT[0] = before + time.monotonic() - t0
    if (n or fails) and not rest: logging.info(f"   👤 Open Library: {n} people asked in {time.monotonic() - t0:.0f} s, {'one without an answer' if fails else 'nobody'} waits")
    if not back2482([p for p in ask if p in lost], cache): return False
    return _people(sorted({r['q'] for p in lost for r in ((cache.get('olp') or {}).get(_key2481(p)) or {}).get('r', ()) if r['q'] and _stale(P.get(r['q']))}), wants, P, now) and not rest and not fails


def back2482(people, cache):
    """The other direction ('Svante Pääbo', 'Sonia Purnell'): Open Library's record of the author of our book names no Wikidata number, but Wikidata names that record at one person (P648). One question for all; kept in the record ('back'). -> False without an answer"""
    rs = [r for p in people for r in ((cache.get('olp') or {}).get(_key2481(p)) or {}).get('r', ()) if not r['q'] and 'back' not in r]
    for part in _batches(rs, 80):
        d = YS._get(YS.WD_URL, {'query': 'SELECT ?p ?k WHERE { VALUES ?k { %s } ?p wdt:P648 ?k . ?p wdt:P31 wd:Q5 }' % ' '.join(f'"{r["k"]}"' for r in part), 'format': 'json'}, 'application/sparql-results+json', free=True)
        if d is None or not isinstance((d.get('results') or {}).get('bindings'), list): return False
        of = {}
        for b in d['results']['bindings']: of.setdefault(b['k']['value'], set()).add(b['p']['value'].rsplit('/', 1)[-1])
        for r in part: q = of.get(r['k']) or (); r['back'] = 1; r['q'] = next(iter(q)) if len(q) == 1 else ''
    return True


def _stale(e): return not (M._fresh(e) and e.get('v') == PV)


def _hits(p, cache): return list(((cache.get('wdt') or {}).get(_key2481(p)) or {}).get('a') or {})[:40]


def _ours2481(e, p):
    """The person's main name at Wikidata is our author's, or an alias the article itself explains."""
    alias = [x for x in e.get('n') or [] if any(M.same_name(n, x) for n in p['names'])]
    if e.get('q5') and any(len(M._toks(l)) > 1 and set(M._toks(l)) <= set(M._toks(x)) for l in e.get('lab') or [] for x in alias): return True   # 'Baroness Emma Orczy' = 'Emma Orczy' with her title, no pen name
    return bool(e.get('q5')) and (any(M.same_name(n, x) for n in p['names'] for x in e.get('lab') or []) or any(M.same_name(n, x) for n in p['names'] for x in e.get('n') or []) and pen_name(e, p['names']))


def _fits2481(e, p):
    """What Wikidata or Wikipedia says of the person fits our books: names one, the profession or subject; a novelist for novels."""
    t = ' '.join(x for x in (e.get('ten'), e.get('tde'), e.get('d')) if x); fiction = not any(b.get('nf') for b in p['books'])
    return bool(t) and M.supported(t, p['books'], M.owned_phrases(p['books'], p['names']), fiction)


def full_name(e, p): return any(len(w) > 2 and w <= set(M._toks(x)) for w in (set(M._toks(n)) for n in p['names']) for x in e.get('n') or [])


WIDE = {'history', 'histori', 'science', 'scienti', 'fiction', 'nonfict', 'biograp', 'english', 'british', 'america'}   # words two people of one name can share by chance


def own_subject(e, p):
    """Review of F2482 (Andrew Roberts who wrote 'A History of Zambia' stands in the record of Lord Roberts, who writes on Napoleon: both historians): a record can hold two people of one trade, so 'historian' for a book on history is not enough. The life
    has to name a book of ours or share a word of its subject. 23 of 120 known authors came by this way, 4 of them (right ones, 'Marc Morris') are lost; of the 7 who were open here none."""
    t = ' '.join(x for x in (e.get('ten'), e.get('tde'), e.get('d')) if x)
    return bool(M.names_our_book(t, M.owned_phrases(p['books'], p['names'])) or (set().union(*(M._content(f"{b['title']} {b.get('series') or ''} {' '.join(b.get('genres') or [])}") for b in p['books'])) & M._content(t)) - WIDE)


def long_dead(e):
    """Review of F2481 ('Straw Dogs' of the philosopher John Gray stands at Wikidata with an art critic, 1850 - 1894): a life that ended before 1925 and says nothing of our books."""
    y = re.search(r'\b1[0-9]{3}\s*[-–—]\s*(?:\d{1,2} )?(?:[A-Z][a-z]+ )?(?:\d{1,2}, )?(1[0-9]{3})\b', f"{e.get('d') or ''} | {(e.get('ten') or '')[:200]}"); return bool(y) and int(y[1]) < 1925


def person2481(p, cache, half=False):
    """The one person F2481 / F2482 lead to -> his entry, {} (nobody, or two), None = not completely asked. half: only F2481 (is Open Library needed?)."""
    if not asked2481(p): return {}   # 'Malcolm X': his book is called like him, there is nothing to ask for
    k, P = _key2481(p), cache.get('wdp') or {}; T = (cache.get('wdt') or {}).get(k)
    if not T: return None
    if any(a not in P for a in _hits(p, cache)): return None
    strong = asked2481(p); hit = {a: ts for a, ts in T['a'].items() if a in P and _ours2481(P[a], p)}
    if len(hit) > 1: return {}   # 'David Mitchell'
    if hit:
        a, ts = next(iter(hit.items()))
        full = full_name(P[a], p)   # 'Charles C. Mann' and '1491': a name of three parts is no coincidence
        if (any(strong.get(t) for t in ts) and not long_dead(P[a])) or len(ts) > 1 or full or _fits2481(P[a], p): return {'q': a, **P[a]}
        return {}   # one common word ('Cosmology') and nothing else
    if half: return {}
    O = (cache.get('olp') or {}).get(k)
    if not O: return None
    recs = [r for r in O['r'] if r['q']]
    if any(r['q'] not in P for r in recs): return None
    hit = {r['q']: r for r in recs if _ours2481(P[r['q']], p) and not RE_MIXED.search(r['bio'])}
    if len({r['q'] for r in recs}) != 1 or not hit: return {}
    q, r = next(iter(hit.items()))
    return {'q': q, **P[q]} if r['k'] in (P[q].get('ol') or ()) and _fits2481(P[q], p) and (full_name(P[q], p) or len(r['ts']) > 1 or own_subject(P[q], p)) else {}   # both sides name each other, and the life fits the books


def ol2482(p, cache):
    """Open Library's own record of the author -> {'bio', 'az'}. No photo from there: of 59 looked at (2026-12-26) one is another man ('Edward Rutherfurd', born 1948, in a picture of the fifties), one cannot be told and one shows no face; anybody can put one there.
    Without a person at Wikidata the only record of this name may give a text that fits our books ('Ken Binmore', game theorist)."""
    rs = ((cache.get('olp') or {}).get(_key2481(p)) or {}).get('r') or []; w = p.get('wiki') or {}
    if p.get('split') or any(RE_MIXED.search(r['bio']) for r in rs): return {}
    r = next((r for r in rs if r['q'] and r['q'] == w.get('q')), None) or (rs[0] if len(rs) == 1 and not rs[0]['q'] and (len(rs[0]['ts']) > 1 or not w.get('q')) else None)
    if not r or not any(M.same_name(r['name'], n) for n in p['names']): return {}
    bio = '' if re.search(r'(?i)wikipedia', r['bio']) else re.sub(r'\[(\w[^\]]*)\]\([^)]*\)', r'\1', r['bio']).replace('*', '')
    if not w.get('q') and bio and not _fits2481({'d': bio}, p): bio = ''
    return {'bio': bio, 'az': [r['az']] if w.get('q') and r.get('az') else []}


def person(p, cache):
    """The one Wikidata person behind the books of p -> {'q', 'n', 'url', 'lic', 'ten', 'tde', ...}, {} (none, or two different ones), None = not (completely) asked."""
    e = _direct(p, cache)
    if e == {} and not p.get('split'): e = person2481(p, cache)
    if e and e.get('url') and (f := portrait_fault(e)): e = dict(e); e.pop('url'); e['why'] = f
    return {} if e and 'no' in e else e


def _direct(p, cache):
    """By the entry of the book year_source.py found (F1680). {}: no such entry, or it leads to nobody of this name; two people or an unexplained pen name count as 'no' for good ({'no': 1})."""
    W, P, found = cache.get('wdw') or {}, cache.get('wdp') or {}, {}
    if p.get('split'): return {}
    works = works_of(p['books'])[:12]
    for q in works:
        if q not in W: return None
        for a in W[q]['a']:
            if a not in P or P[a].get('v') != PV and P[a].get('url') and any(M.same_name(n, x) for n in p['names'] for x in P[a].get('n') or []): return None   # review: a picture nobody could judge yet (Commons gave no answer) waits
            if P[a].get('q5') and any(M.same_name(n, x) for n in p['names'] for x in P[a].get('n') or []):
                if any(M.same_name(n, x) for n in p['names'] for x in P[a].get('lab') or P[a]['n']) or len(W[q]['a']) == 1 and pen_name(P[a], p['names']): found[a] = P[a]
                else: return {'no': 1}   # a pen name that is not proven to be this one person's
    if len(found) != 1: return {'no': 1} if found else {}
    e = dict(next(iter(found.values())))   # the picture is judged in person(), from what is kept: a stricter rule needs no new request
    return {'q': next(iter(found)), **e}


# ------------------------------------------------------------------------------------------------------- the e-book's own page
RE_ABOUT = re.compile(r"(?i)^\W*(?:(?:a note )?(?:about|meet|on) the (?:authors?|writers?|editors?)|(?:the )?author(?:['’]?s)? (?:bio(?:graphy)?|profile|page)|biographical note|about the author and .{3,60}|"
                      r"(?:über|zu|zum|zur) (?:den |die |der |dem )?autor(?:in|en|innen)?|(?:der autor|die autor(?:in|en))|autoren(?:porträt|portrait|info(?:rmation)?|vita)|(?:zur person|vita))\W*$")
RE_NAME_HEAD = re.compile(r"(?i)^\W*(?:about|meet|über)\s+(.{3,60}?)\W*$")
RE_NEXT = re.compile(r"(?i)^\W*(?:about the (?:publisher|narrator|translator|illustrator|artist|series|book|type)|(?:the |about )?(?:translator|illustrator)\b|(?:also|other|more|further)\b.{0,40}\b(?:by|from|books|titles|novels)\b|books by\b|by the same|by [\w. ]{3,40}\W*$|"
                     r"acknowledge?ments?|copyright|newsletter|connect with|stay in touch|follow\b|discover (?:more|your)|table of contents|contents|glossary|appendix|notes|index|weitere (?:titel|bücher)|über das buch|impressum|danksagung|chapter \d|kapitel \d|the end|"
                     r"(?:a )?(?:note|word) (?:from|on|about)|(?:about|meet|über)\s+[A-ZÄÖÜ].{2,50}$|if you (?:enjoyed|liked|loved)\b|look out for\b|turn the page\b|read on\b|keep reading\b|praise for\b|soundtrack\b|wenn (?:ihnen|dir)\b|(?:an? )?(?:interview|excerpt|extract|leseprobe|preview)\b)")
RE_LEGAL = re.compile(r"(?i)©|\(c\)\s*\d|\bcopyright\b|\ball rights reserved\b|\balle rechte\b|\bisbn\b|\bgmbh\b|\bfirst published\b|\bpublished by\b|\bprinted in\b")   # 'Die Therapie': the imprint stands under the text about Sebastian Fitzek


def _is_head(x, names):
    if len(x) > 70: return False
    if RE_ABOUT.match(x): return True
    m = RE_NAME_HEAD.match(x)
    return bool(m) and any(M.key_of(m[1]) == M.key_of(n) for n in names)


def _tells(t, name):
    """The text speaks of this person by name near its beginning - the full name ('Jane Doe', 'Jane A. Doe', 'Abraham (Avi) Loeb'), not only the surname."""
    k = M._toks(name)
    if not k: return False
    for h in dict.fromkeys((t[:260], re.sub(r'\w+ \((\w+)\)', r'\1', t[:260]))):
        w = M._toks(h)
        if len(k) == 1:
            if k[0] in w: return True
            continue
        long = [x for x in (k[0], k[-1]) if len(x) > 1]
        if k[-1] in w and all(x in w for x in long) and (len(k[0]) > 1 or any(a[:1] == k[0] and k[-1] in w[i + 1:i + 5] for i, a in enumerate(w))): return True
    return False


RE_IMPRINT = re.compile(r'(?i)©\s*(?:by |\d)|\bcopyright ©|\ball rights reserved\b|\balle rechte\b|\bisbn\b|\bprinted in\b')   # 'The Phantom Menace©' is none
RE_PRAISE = re.compile(r"[—–―]\s*[A-Z][^.!?]{2,90}$")
RE_CREDIT = re.compile(r'(?i)^\W*(?:©|\(c\)|copyright\b|photo|foto|image\b|portrait\b|courtesy\b)')
RE_ALSO = re.compile(r"(?i)\b(?:also known as|better known as|a\.?k\.?a\.?|writing as|writes as|writes under|under the (?:pen ?name|pseudonym|name)|pen ?name|pseudonym)\b")
RE_PAIR = re.compile(r"(?:They|Both|Together|The (?:couple|two|pair|authors|brothers|sisters)|The [A-Z][\w’'-]+s)\b")
RE_SOMEBODY = re.compile(r"(?:(?:Dr\.?|Prof\.?|Professor|Sir|Dame) )?(?:[A-Z][\w.'’-]+ ){2,4}(?:is|was|has|had|lives|writes|teaches|makes|holds|grew|works|ist|lebt|wurde)\b")


def _other_first(y, names, others):
    """review ('Zach makes comics.' behind Kelly Weinersmith's sentences): the text goes on with another author of the book by his first name or surname alone; a surname both have says nothing."""
    m = re.match(r"(?:(?:Dr|Mr|Mrs|Ms|Prof)\.? |Professor )?([^\W\d_][\w’'-]+)", y); w = M._toks(re.sub(r"[’']s$", '', m[1])) if m else []
    mine = {x for n in names for x in M._toks(n)}
    return bool(w) and any(w[0] in (k[0], k[-1]) for o in others if (k := M._toks(o))) and w[0] not in mine


def _somebody_else(y, names):
    """review ('John Roe is the author of the Fox series, written with Jane Doe'): the paragraph begins with the full name of somebody who is not our author, and no 'also known as' ties the two."""
    m = RE_SOMEBODY.match(y) or re.match(r"(?:[A-Z][\w.'’-]+ ){2,4}(?=\((?:co-?)?(?:editor|illustrator|translator|narrator|consultant|photographer)\b)", y)
    return bool(m) and not re.match(r"(?:The|A|An|In|His|Her|My|Our|Mr|Mrs|Ms|New York|USA|Wall Street|Sunday Times)\b", y) and not any(_tells(m[0], n) or n.lower() in m[0].lower() for n in names) and not RE_ALSO.search(y[:260]) and not any(re.search(rf"(?i)\bas {re.escape(n)}\b", y[:260]) for n in names)


def _own_part(p, names, others):
    """F1886: a paragraph about several people ('The Weinersmiths ... Dr. Kelly Weinersmith is an adjunct faculty member ... Zach Weinersmith makes ...'): the sentences from the one that begins with our author to the next person's or the couple's."""
    out = []
    for s in M.sentences(p):
        mine = any(_tells(s[:60], n) for n in names) and bool(RE_SOMEBODY.match(s)) and not any(_tells(s[:60], o) for o in others)
        if not mine and (RE_PAIR.match(s) or RE_SOMEBODY.match(s) or _other_first(s, names, others) or any(_tells(s[:40], o) for o in others)):
            if out: break
            continue
        if mine or out: out.append(s)
    return ' '.join(out)


def about(lines, names, others=(), headed=False):
    """The biography on one page (its lines) -> '' or the text. names: spellings of our author, others: the book's other authors.
    A page about several people gives only the paragraphs that begin with our author, up to the next one's name.
    headed (F1884): the table of contents or the name of the file calls the whole page 'About the Author', on the page itself the heading is a picture or missing."""
    heads = [i for i, x in enumerate(lines) if _is_head(x, names)]
    for i in heads or ([-1] if headed and sum(map(len, lines)) < 60000 else []):
        x = lines[i] if i >= 0 else 'about the authors' if others else 'about the author'
        rest = lines[i + 1:]
        while rest and (len(rest[0]) < 80 and RE_CREDIT.match(rest[0]) or len(rest[0]) < 40 and re.match(r'(?i)\W*(?:&|and|und)\W+(?:the )?(?:illustrator|translator|editor|narrator|artist|contributor)s?\W*$', rest[0])):   # F1884 ('Brian Klaas', 'Avi Loeb'): the photo's credit under the heading is no imprint
            if re.search(r'(?i)illustrator|translator|editor|narrator|artist|contributor', rest[0]): x = 'about the authors'
            rest = rest[1:]
        many = i < 0 or bool(others) or bool(re.search(r'(?i)\b(?:authors|editors|autoren|contributors)\b|\bauthor (?:and|&) \w+', x)); out, head_ = [], False   # i < 0: the introducer or the illustrator may follow without any heading ('We Have Always Lived in the Castle')
        for y in rest[:400 if many else 39]:
            if RE_NEXT.match(y) and len(y) < 90 and not (many and any(_tells(y, n) for n in names)) or RE_LEGAL.search(y) and not (many and len(y) > 200 and (RE_SOMEBODY.match(y) or not RE_IMPRINT.search(y))) or out and len(y) < 120 and re.search(r'[:?]\W*$', y) and not _tells(y, names[0]): break   # questions to the author, 'Lieblingssatz aus dem Buch:'
            out.append(y)
            if sum(map(len, out)) > (60000 if many else 4000): break
        while out and re.match(r"['‘\"“„»]", out[0]) and not any(_tells(out[0][:90], n) for n in names): out.pop(0)   # a motto of the author in front ('Sapiens')
        while out and len(out[0]) < 60 and not re.search(r'[.!?]\W*$', out[0]) and not (many and any(_tells(out[0], n) for n in names)): out.pop(0)   # the name as a second heading, 'Photo: ...'
        if not out: continue
        if many:
            mine, on = [], False
            for y in out:
                head = y[:90]; both = bool(RE_ALSO.search(y[:160])) and any(_tells(y[:160], n) for n in names)   # F1886 ('Christopher Hall, also known as Maxlex, is ...'): the other name on the cover is his own
                if both or any(_tells(head, n) for n in names) and not _somebody_else(y, names) and not any(_tells(y[:40], o) for o in others) and not (others and RE_PAIR.match(y)): on = True
                elif any(_tells(head, o) for o in others) or on and (_other_first(y, names, others) or RE_PAIR.match(y) or RE_SOMEBODY.match(y) or len(y) > 60 and re.match(r"(?:[A-Z][A-Z.'’-]+ ){2,4}", y)): on = False   # the next person, also one ABS does not name
                if i < 0 and mine and re.match(r"['‘\"“„»]", y): on = False   # praise
                if on and len(y) < 40 and not re.search(r'[.!?]\W*$', y) and any(_tells(y, n) for n in names): head_ = True; continue   # his name as a heading
                if on: mine.append((_own_part(y, names, others) if others and not both and any(_other_first(s, names, others) for s in M.sentences(y)[1:]) else '') or y)
            if not mine and others and len(others) < 4: mine = [y for y in out if len(y) > 100 and any(_tells(y[:120], n) for n in names) and all(_tells(y[:120], o) for o in others)][:1]   # F1886 ('STEVEN NAIFEH and GREGORY WHITE SMITH graduated from ...'): one text about all of them
            if not mine: mine = [z for y in out if (z := _own_part(y, names, others))][:1]
            out = mine
        elif _somebody_else(out[0], names): continue   # review: an author advertised at the end of the book, the foreword's writer
        else: out = out[:next((j for j, y in enumerate(out) if j and _somebody_else(y, names)), None)]   # 'Jeff Kirkham (editor/consultant) served ...', 'BEN MCSWEENEY is an illustrator ...'
        t = '\n'.join(out)
        if re.match(r'(?:His|Her|Their|Seine?|Ihre?)\b', t): continue   # the beginning is missing
        if len(set(re.findall(r'\b(?!Ma?c|De|La|Le|Van|Fitz)[A-Za-z]*[a-z][A-Z][a-z]{2,}', t))) >= 4: continue   # review: the file lost its spaces ('New YorkTimes', 'TheKill Order')
        if i < 0 and not (M.RE_PERSON.search(t) and re.search(r"\b(?:is|was|has|lives|born|writes|grew|ist|wurde|lebt)\b", t[:300])): continue   # without a heading of its own the page has to sound like one
        if out and (head_ or any(_tells(t, n) for n in names)): return t[:4000]
    return ''


def flap(lines, names):
    """F1887 ('Author Ryo Kawakami is an award-winning novelist as well as a game designer', Kij Johnson's cover flap): a short page without a heading, one paragraph of which begins with the author's full name and says what he is or where he lives."""
    if sum(map(len, lines)) > 3000 or any(RE_LEGAL.search(x) for x in lines): return ''
    for j, y in enumerate(lines):
        after = lines[j + 1] if j + 1 < len(lines) else ''
        if RE_PRAISE.search(y) or re.match(r'\s*[—–―-]', after) or len(after) < 70 and re.search(r'(?i)\b(?:times|review|post|guardian|kirkus|weekly|journal|author of)\b', after): continue   # review ('Jane Doe has written a masterpiece. —John Roe, bestselling author of ...'): praise
        for n in names:
            if len(M._toks(n)) > 1 and 90 < len(y) < 2000 and re.match(rf"(?i:author |dr\.? |professor )?(?i:{re.escape(n)})(?: \([^)]*\))? (?i:is|was|lives|has (?:written|worked|won|published|been)|teaches|works|grew up|studied|ist|wurde|lebt)\b", y) and RE_TRADE.search(y[:400]): return re.sub(r'^(?i:author) (?=[A-Z])', '', y)
    return ''


RE_TRADE = re.compile(r"(?i)\b(?:author|co-?author|writer|novelist|professor|journalist|historian|physicist|scientist|biologist|psychologist|philosopher|economist|mathematician|curator|lecturer|researcher|born in|bestselling|autorin?|schriftsteller(?:in)?|geboren)\b")
RE_FILE = re.compile(r'(?i)about[-_ ]?the[-_ ]?(?:author|contributor)|author[-_ ]?bio|(?:^|[_-])ata\d?(?:[_.-]|$)|^about[-_ ]?author|ueber[-_ ]?(?:den|die)[-_ ]?autor')


def read_about(f, people, others):
    """{key of the name: text} for people ([[spellings]]) of one EPUB (file object). Only pages called 'about...', and the first 12 and last 25 of the reading order."""
    import ebook_content as C
    try: z = zipfile.ZipFile(f)
    except Exception as e: raise C.Unreadable(f'no EPUB ({type(e).__name__})')
    out, spare = {}, {}
    with z:
        info = {i.filename: i for i in z.infolist()}
        order = [n for n in info if re.search(r'(?i)\.x?html?$', n)]
        opf = next((n for n in info if n.lower().endswith('.opf')), None)
        if opf:   # the reading order of the file's own record
            import posixpath, urllib.parse
            page = lambda n, cap=1_500_000: z.open(info[n]).read(cap).decode('utf-8', 'replace')
            with z.open(info[opf]) as h: o = h.read(3_000_000).decode('utf-8', 'replace')
            at = lambda tag: {k.lower(): html.unescape(v) for k, _, v in re.findall(r'([\w:-]{1,40})\s*=\s*(["\'])(.*?)\2', tag, re.S)}
            man = {a.get('id'): posixpath.normpath(posixpath.join(posixpath.dirname(opf), urllib.parse.unquote(a.get('href') or ''))) for a in map(at, re.findall(r'<(?:\w{1,20}:)?item\b[^<>]{0,5000}>', o))}
            order = [n for n in (man.get(at(t).get('idref')) for t in re.findall(r'<(?:\w{1,20}:)?itemref\b[^<>]{0,5000}>', o)) if n in info] or order
        near, calls = [], set()
        if opf:   # what the table of contents calls so, wherever it stands (long previews behind it)
            try: near = [t[2] for t in C.toc_of(page, info, next((posixpath.normpath(posixpath.join(posixpath.dirname(opf), urllib.parse.unquote(a.get('href') or ''))) for a in map(at, re.findall(r'<(?:\w{1,20}:)?item\b[^<>]{0,5000}>', o)) if 'nav' in (a.get('properties') or '').split()), '')) if t[2] in info and any(_is_head(t[1], ns) for ns in people)]
            except Exception: pass
        calls = set(near)
        order = list(dict.fromkeys(order)); near += [n for n in order if re.search(r'(?i)about|author|autor|\bata\b|bio', n.rsplit('/', 1)[-1])]
        calls |= {n for n in order if RE_FILE.search(n.rsplit('/', 1)[-1])}
        for n in dict.fromkeys([*near, *order[:-26:-1], *order[:12]]):
            if info[n].file_size > 1_500_000: continue
            try:
                with z.open(info[n]) as h: raw = h.read().decode('utf-8', 'replace')
            except Exception: continue   # one damaged or encrypted page
            if n not in calls and info[n].file_size > 9000 and not re.search(r'(?i)author|autor|about|über|meet|biograph|vita|zur person', re.sub(r'<[^<>]*>', '', raw)): continue   # F1884 ('A<small>BOUT</small> ...'): small capitals
            L = C.lines_of(raw)
            for names in people:
                k = M.key_of(names[0])
                if k not in out and (t := about(L, names, others, n in calls)): out[k] = t
                elif k not in out and k not in spare and (t := flap(L, names)): spare[k] = t
            if len(out) == len(people): break
    return {**spare, **out}


def _import_waits(at=[0, False]):
    """ABS has got a book since this run began (asked every 30 s): the reading by day makes room for it."""
    if time.time() - at[0] < 30: return at[1]
    at[0], at[1] = time.time(), False
    for l in dict.fromkeys([*M.A.LIBRARY_IDS, *M.A.EBOOK_LIBRARY_IDS]):
        try: new = (M.A.abs_session.get(f'{M.A.ABS_URL}/api/libraries/{l}/items', params={'sort': 'addedAt', 'desc': 1, 'limit': 3, 'minified': 1}, timeout=20).json() or {}).get('results') or []
        except Exception: continue
        if any(float(i.get('addedAt') or 0) / 1000 > M.A.PROC_START for i in new if isinstance(i, dict)): at[1] = True
    return at[1]


def ebooks(people, cache, budget=STOCK, save=lambda: None):
    """F1682: opens e-books for the people without a biography -> number of files still to be read (another night). At most 3 files a person, never the same file twice."""
    import ebook_content as C
    st, left, opened, fails, night = cache.setdefault('eb', {}), 0, 0, 0, C.night()
    # review: AUTHOR_EBOOKS_NOW = files (run setting of ONE run started on purpose, with AUTHORS_NOW): the stock at any hour, so many files a day, two hours at most, not after AUTHOR_EBOOKS_UNTIL, and it stops when an import waits
    now_, until, t0, why, day = int(getattr(M.A, 'AUTHOR_EBOOKS_NOW', 0) or 0), str(getattr(M.A, 'AUTHOR_EBOOKS_UNTIL', '') or ''), time.time(), '', time.strftime('%Y-%m-%d')
    done = (cache.get('ebn') or {}).get(day, 0) if now_ else 0
    if now_: night, budget = True, max(0, min(now_, NOW_MAX) - done)
    for p in PU.each(people, "Authors, 'About the author' in the e-books", 'people'):
        k = M.key_of(p['names'][0])
        have = [b for b in p['books'] if b.get('epub')]
        seen = lambda b: (e := st.get(b['id'])) and e.get('v') == EBV and (k in e.get('n', ()) or 'fail' in e and time.time() - e['t'] < RETRY * 86400)
        if any((st.get(b['id']) or {}).get('a', {}).get(k) for b in have): continue
        tried = sum(1 for b in have if seen(b))
        for b in sorted(have, key=lambda b: (b.get('lang') not in (None, '', 'English', 'en'), -(b.get('added') or 0))):
            if tried >= 3: break
            if seen(b): continue
            fresh = (b.get('added') or 0) > (time.time() - C.NEW_H * 3600) * 1000   # still on the cache disk, as F1190
            if now_ and not why: why = 'the time given is over' if until and time.strftime('%Y-%m-%d %H:%M') >= until else 'two hours are over' if time.time() - t0 > NOW_SEC else 'an import waits' if _import_waits() else ''
            if why or fails >= 3 or opened >= budget or not (fresh or night): left += 1; break
            opened += 1; tried += 1
            if now_:
                cache['ebn'] = {day: done + opened}
                if opened % 50 == 0: save(); logging.info(f'   👤 "About the author": {opened} e-books read in {time.time() - t0:.0f} s')
            try: t = read_about(C.fetch(M.A, b['id'], b.get('size') or 0), [p['names']], [n for n in b.get('au') or [] if not any(M.same_name(n, x) for x in p['names'])])
            except (C.Unreadable, zipfile.BadZipFile) as e: st[b['id']] = {'t': int(time.time()), 'v': EBV, 'fail': str(e)[:80]}; continue
            except Exception as e: fails += 1; left += 1; logging.debug(f"   👤 e-book '{b['title']}' not read ({type(e).__name__}) - again next run"); break   # ABS did not deliver it: no answer
            e = st.get(b['id']) or {}
            if e.get('v') != EBV or 'fail' in e: e = {'v': EBV, 'n': [], 'a': {}}
            st[b['id']] = {'t': int(time.time()), 'v': EBV, 'n': [*e['n'], k], 'a': {**e['a'], **t}}
            if t: break
    if opened: logging.info(f'   👤 "About the author" looked for in {opened} e-books' + (f', stopped: {why}' if why else ''))
    return left


def unread(p, cache):
    """An e-book of p that may still hold the page (at most three files a person are opened)."""
    k, st = M.key_of(p['names'][0]), cache.get('eb') or {}
    have = [b for b in p['books'] if b.get('epub')]; seen = [b for b in have if (e := st.get(b['id'])) and e.get('v') == EBV and (k in e.get('n', ()) or 'fail' in e)]
    return len(seen) < min(3, len(have))


RE_GLUED = re.compile(r'\b(of|the|and|by|for|to|with|from|series|author)(?=[A-Z][a-z]{2})')   # F2483 ('Jeff Grubb is the author ofStarcraft: ...'): the file has no space before the title in italics


def own_pages(p, cache):
    """The texts of the e-books' own pages about p."""
    k = M.key_of(p['names'][0])
    return list(dict.fromkeys(RE_GLUED.sub(r'\1 ', t) for b in p['books'] if (t := ((cache.get('eb') or {}).get(b['id']) or {}).get('a', {}).get(k))))
