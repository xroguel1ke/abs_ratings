"""F690 (user decision 2026-12-15): publishedYear = ALWAYS the year of the first BOOK publication.

Hardcover's own year proved unreliable (edition years: Fall of Giants 2005, Lamentation 2000, The Year of the Locust 2018).
Measured on 30 known books (gold.tsv): Wikidata's earliest publication date (P577) of the WORK had a year for 24/30, 22 right;
Open Library's first_publish_year is noisy alone (Fall of Giants 1800, another book for The Year of the Locust) but good as an
agreement check. Order (decide()):
  1) Wikidata: earliest P577 of the work (not an edition / translation entity (P629), not a film / series / audiobook ...), an
     author (P50) whose label holds the book author's surname, the title as en / de / mul label (preferred) or alias; years
     before 1450 or after this recording's release are ignored; a serialisation date (P577 qualified 'published in' a periodical /
     'distribution format') only counts when the work has no other date.
  2) else Hardcover's own year when Open Library's top match (same title, author matched) names the same year.
  3) else the existing F689 Hardcover logic, 4) else the verified Audible edition year (abs_ratings).
  Exception to 1: Hardcover and Open Library AGREE on an earlier year than Wikidata (The Last Full Measure: Wikidata 2000, the book
  1998) - two independent sources for the earlier first publication win.

Answers are cached on disk (DATA_DIR/year_cache.json) per book key with the query they answer; a negative answer is asked again after
NEG_DAYS, a positive one after POS_DAYS. Network errors / HTTP errors / a used-up per-run budget are NO answer: nothing cached, nothing
changed, no notification. Live requests: at most LOOKUPS_PER_RUN per run (env YEAR_LOOKUPS_PER_RUN, default 150), >= GAP seconds apart,
one at a time (lock). Replays (recorder.py) answer from recordings; a missing recording is HTTP 599 = no answer.
"""
import json, os, re, threading, time, unicodedata, logging

import requests

UA = 'abs-ratings/1.0 (audiobook metadata tool)'
WD_URL = 'https://query.wikidata.org/sparql'
OL_URL = 'https://openlibrary.org/search.json'

# record / replay test runs (recorder.py): the step is OFF unless YEAR_REPLAY=1 - the recordings made before F690 hold no Wikidata / Open Library
# answers (every book would be an HTTP-599 miss) and a copied year_cache.json would change the replays' years. YEAR_REPLAY=1: the cache
# of the test's DATA_DIR + recorded answers (RECORD_DIR records them, within YEAR_LOOKUPS_PER_RUN)
SIMULATED = bool(os.getenv('RECORD_DIR', '').strip() or os.getenv('REPLAY_DIR', '').strip())
ENABLED = os.getenv('YEAR_WIKIDATA', 'true').lower() == 'true' and (not SIMULATED or os.getenv('YEAR_REPLAY') == '1')
LOOKUPS_PER_RUN = int(os.getenv('YEAR_LOOKUPS_PER_RUN', '150') or 0)
# library books (not added in the last NEW_BOOK_DAYS) get the year only with YEAR_WD_LIBRARY=true - F693 (user 2026-12-15: library years
# may be corrected directly): default true, YEAR_WD_LIBRARY=false = new books only
LIBRARY_WRITES = os.getenv('YEAR_WD_LIBRARY', 'true').lower() == 'true'
GAP = 0.0 if SIMULATED else float(os.getenv('YEAR_LOOKUP_GAP', '1.1') or 1.1)  # record mode: recorder.py spaces live requests
NEG_DAYS, POS_DAYS = 60, 365
MIN_YEAR = 1450

# instance-of classes that are not the book itself
NOT_BOOK = {
    'Q11424', 'Q5398426', 'Q21191270', 'Q106833', 'Q7889', 'Q3331189', 'Q482994', 'Q134556', 'Q7366', 'Q2188189', 'Q25379', 'Q1259759',
    'Q24856', 'Q24862', 'Q506240', 'Q105543609', 'Q3305213', 'Q277759', 'Q1667921', 'Q7725310', 'Q117467246', 'Q63952888', 'Q202866',
    'Q581714', 'Q15416', 'Q1366112', 'Q196600', 'Q169672',
    'Q104213567', 'Q21198342',  # F809: light novel series, manga series ('The Great Cleric 6' got the series' 2016)
}

_STATE = {'live': 0, 'last': 0.0, 'stopped': None}
_LOCK = threading.Lock()      # one live request at a time
_CLOCK = threading.Lock()     # cache dict
CACHE = {}
_CACHE_FILE = [None]
_DIRTY = [False]


def fold(s):
    s = unicodedata.normalize('NFKD', str(s or '')).encode('ascii', 'ignore').decode('ascii').lower()
    return re.sub(r'\s+', ' ', re.sub(r"[^a-z0-9 ]+", ' ', s)).strip()


_SUFFIX = {'jr', 'sr', 'ii', 'iii', 'iv', 'phd', 'md', 'dr', 'prof'}


def surname(name):
    toks = [t for t in fold(name).split() if t not in _SUFFIX]
    toks = [t for t in toks if len(t) > 1] or toks
    return toks[-1] if toks else ''


def surnames(authors):
    return [s for s in dict.fromkeys(surname(a) for a in authors or [] if a) if s]


def author_ok(labels, authors):
    """An author label of the work holds one of the book author's surnames (as a word)."""
    sns = surnames(authors)
    return bool(sns) and any(re.search(r'\b' + re.escape(s) + r'\b', fold(l)) for l in labels for s in sns)


# F700 (live import B005IZ9C5Q 'Heir to the Empire: Behind the Scenes', a 2011 companion documentary, got 1991 = Wikidata Q2076844, the
# NOVEL 'Heir to the Empire', matched by the title's part before ':'): words that make a title ANOTHER work about the work it names - a
# companion / guide / making-of / summary. Matched on fold()ed text.
RE_COMPANION700 = re.compile(
    r"\b(?:behind the scenes|the making of|making of|companion|(?:official|essential|visual|ultimate|complete|illustrated|unofficial|definitive|"
    r"insider s|reader s|readers|study|episode|character|viewer s) guide|guide to the (?:novel|novels|series|book|books|film|films|trilogy|saga)|"
    r"the art of|documentary|featurette|commentary|workbook|study notes|summary of|summary and analysis|analysis of|"
    r"a conversation with|an interview with)\b")


def other_work700(own, other):
    """F700: True when the book's own title holds companion words ('Behind the Scenes', 'Companion', 'Official Guide', 'The Making of')
    that the other title (a matched work, a title cut at ':') lacks - 'Heir to the Empire' is another work than 'Heir to the Empire:
    Behind the Scenes'; its year is never this book's."""
    o, x = fold(own), fold(other)
    return bool(o and x and o != x and RE_COMPANION700.search(o) and not RE_COMPANION700.search(x))


RE_ABBR718 = re.compile(r"\b(Mr|Mrs|Ms|Dr|St)\b(\.?)")
RE_ABBR718_FOLD = re.compile(r"\b(?:mr|mrs|ms|dr|st)\b")


# F2112: set by abs_ratings (first_proofs.other_book2110 / rest2111): the words in front of the colon are the name of a series or world, no title ('World of Warcraft: The Shattering')
BRAND2110, REST2111 = (lambda *a, **k: ''), (lambda *a, **k: ('', True))


def title_variants(titles):
    out = []
    for t in titles or []:
        t = re.sub(r'\s+', ' ', str(t or '')).strip()
        if len(t) < 2: continue
        vs = [t]
        # F700: never the part before ':' when the cut drops the companion words ('Heir to the Empire: Behind the Scenes')
        if ':' in t and len(t.split(':')[0].strip()) >= 3 and not other_work700(t, t.split(':')[0]):
            rest_, bare_ = REST2111(t)
            vs += ([t.split(':')[0].strip()] if bare_ else []) + ([rest_] if rest_ else [])
        for v in list(vs):  # F718 (import 2026-12-18 'Mr Midshipman Hornblower' 1920 = Hardcover + Open Library's shared error; Wikidata's
            # label is 'Mr. Midshipman Hornblower', 1950): an abbreviation is asked with and without its period
            if RE_ABBR718.search(v): vs.append(RE_ABBR718.sub(lambda m: m.group(1) + ('' if m.group(2) else '.'), v))
        for v in list(vs):
            if "'" in v: vs.append(v.replace("'", '’'))
            if '’' in v: vs.append(v.replace('’', "'"))
        out += vs
    return list(dict.fromkeys(out))[:6]


def _lit(s):
    return '"' + s.replace('\\', '\\\\').replace('"', '\\"') + '"'


def wd_query(titles):
    vals = ' '.join(f'{_lit(v)}@{l}' for v in title_variants(titles) for l in ('en', 'de', 'mul'))
    return ('SELECT ?w ?how ?d ?prec ?rk ?pin ?fmt ?ed (GROUP_CONCAT(DISTINCT ?an; separator="|") AS ?ans) '
            '(GROUP_CONCAT(DISTINCT STRAFTER(STR(?ty), "entity/"); separator="|") AS ?tys) WHERE { '
            f'hint:Query hint:optimizer "None" . VALUES ?t {{ {vals} }} '
            '{ ?w rdfs:label ?t . BIND("l" AS ?how) } UNION { ?w skos:altLabel ?t . BIND("a" AS ?how) } '
            '?w wdt:P50 ?au . ?au rdfs:label ?an . FILTER(LANG(?an) IN ("en", "de", "mul")) '
            '?w p:P577 ?st . ?st wikibase:rank ?rk . ?st psv:P577 ?tv . ?tv wikibase:timeValue ?d ; wikibase:timePrecision ?prec . '
            'OPTIONAL { ?st pq:P1433 ?pin } OPTIONAL { ?st pq:P437 ?fmt } OPTIONAL { ?w wdt:P629 ?ed } OPTIONAL { ?w wdt:P31 ?ty } '
            '} GROUP BY ?w ?how ?d ?prec ?rk ?pin ?fmt ?ed LIMIT 400')


# F809 (new imports 2026-12-22): Wikidata's own short description corrects its date ('1965 spy novel by John le Carré' with the date 1969) and
# names what is no single book ('Japanese light novel series')
RE_DESC_YEAR809 = re.compile(r"^(\d{4})\b(?!.*\b(?:film|movie|series|adaptation|based on|translation|edition|short stor(?:y|ies)|game|album|song)\b)[^.]{0,60}\b(?:novel|novella|book|memoir|roman|biography)\b", re.I)  # no play / short story: that year is the stage's / the magazine's, not the book's
RE_DESC_SERIES809 = re.compile(r"^(?!.*\b(?:in|of|from)\b.*\bseries\b)[\w\s'-]{0,50}\b(?:novel|book|manga|fantasy|fiction)s?\s+series\b", re.I)


def desc_facts809(de):
    """English description -> (year or 0, True for a series entry)."""
    m = RE_DESC_YEAR809.match(str(de or '').strip())
    return (int(m.group(1)) if m else 0), bool(RE_DESC_SERIES809.match(str(de or '').strip()))


RE_VOL816 = re.compile(r'\b(?:vol|volume|book|band|part|teil|buch)\s+0*(\d{1,3})\b')


def foreign816(t0, w, others=()):
    """F816 (2026-12-22: nine Great Cleric volumes and seven of Mushoku Tensei had the year of ONE entry, the series start; 'How to Betray a
    Dragon's Hero' that of book 1): is this entry another volume / the series for the folded title t0? Asked with the cut title too, so a hit
    says little: a later volume needs its number in a label of the entry; any title needs a label that begins or ends like it.
    others = the titles of the author's other books that hold this entry: 'Artemis Fowl: The Last Guardian' next to 'Artemis Fowl'."""
    lb = [x for x in w.get('lb') or [] if x]
    if not lb: return False  # no labels known: as before
    if t0 in lb: return False
    m = RE_VOL816.search(t0) or re.search(r'\D 0*(\d{1,3})$', t0)  # review: also 'mushoku tensei 6' (a title like 'catch 22' is a label of its entry)
    if m and int(m.group(1)) >= 2: return not any(re.search(r'\b0*' + m.group(1) + r'\b', x) for x in lb)
    bare = lambda x: re.sub(r'^(?:the|a|an|der|die|das) ', '', x)
    b0 = bare(t0)
    if any(bare(o) in {bare(x) for x in lb} and b0.startswith(bare(o) + ' ') for o in others): return True
    return not any(b0 == (b := bare(x)) or b0.startswith(b + ' ') or b.startswith(b0 + ' ') or b.endswith(' ' + b0) or b0.replace(' ', '') == b.replace(' ', '') for x in lb)


def mark816(e, sib=None):
    """Marks the entries of other volumes in this book's own candidate list (x = 2: not used by wd_year)."""
    t0 = str(e.get('sig') or '').split(' | ')[0]
    for w in e.get('wd') or []:
        if isinstance(w, dict) and not w.get('x') and foreign816(t0, w, (sib or {}).get(w.get('q')) or ()): w['x'] = 2


def _facts809(works, ids):
    """Asks the descriptions + types of these entries (one request, at most 50) and notes them in the candidate dicts. -> False = no answer."""
    d = _get('https://www.wikidata.org/w/api.php', {'action': 'wbgetentities', 'ids': '|'.join(ids), 'props': 'descriptions|claims|labels|aliases', 'languages': 'en|de|mul|en-gb|en-us', 'format': 'json'}, 'application/json', free=True)
    if not d or not isinstance(d.get('entities'), dict): return False  # (an API error comes with HTTP 200 - it was noted as 'no year' for good)
    val = lambda c: ((c.get('mainsnak') or {}).get('datavalue') or {}).get('value')
    with _CLOCK:  # save() walks through these dicts
        for w in works:
            if w.get('q') not in ids or 'lb' in w and 'na' in w: continue
            x = d['entities'].get(w['q']) or {}; w['na'] = len({val(c).get('id') for c in (x.get('claims') or {}).get('P50') or [] if isinstance(val(c), dict)})  # F3172
            if 'lb' in w: continue
            y_, ser = desc_facts809(((x.get('descriptions') or {}).get('en') or {}).get('value'))
            if ser or {val(c).get('id') for c in (x.get('claims') or {}).get('P31') or [] if isinstance(val(c), dict)} & NOT_BOOK: w['x'] = 1
            w['dy'] = y_
            w['lb'] = sorted({fold(v_.get('value')) for v_ in list((x.get('labels') or {}).values()) + [a_ for l_ in (x.get('aliases') or {}).values() for a_ in l_] if isinstance(v_, dict)})[:40]  # F816
    return True


def coauthors3172(e):
    """F3172: several authors, and Wikidata knows works of this title from different years: one of them may be another work by one of the authors."""
    ws = [w for w in e.get('wd') or [] if isinstance(w, dict) and not w.get('x')]
    return len((str(e.get('sig') or '').split(' | ') + [''])[1].split()) > 1 and len({min(ys) for w in ws if (ys := w.get('y') or w.get('s'))}) > 1


def wd_backfill809(max_calls=6):
    """Descriptions for the cached candidates from before F809 (50 entries per request, a few requests per run)."""
    if not ENABLED or SIMULATED: return 0
    with _CLOCK: works = [w for e in CACHE.values() if isinstance(e, dict) and isinstance(e.get('wd'), list) for w in e['wd'] if isinstance(w, dict) and w.get('q') and ('lb' not in w or 'na' not in w and coauthors3172(e))]
    todo = sorted({w['q'] for w in works}); n = 0
    for i in range(0, min(len(todo), 50 * max_calls), 50):
        if not _facts809(works, todo[i:i + 50]): break
        n += len(todo[i:i + 50]); _DIRTY[0] = True
    if n:
        with _CLOCK:
            es_ = [e for e in CACHE.values() if isinstance(e, dict) and isinstance(e.get('wd'), list)]
            sib = {}
            for e in es_:
                for w in e['wd']:
                    if isinstance(w, dict): sib.setdefault(w.get('q'), set()).add(str(e.get('sig') or '').split(' | ')[0])
            for e in es_: mark816(e, sib)
    return n


def wd_parse(data, authors):
    """SPARQL JSON -> candidate works [{'q', 'l' (label match), 'y': [book-form years], 's': [serialisation years]}], sorted."""
    works = {}
    for b in ((data or {}).get('results') or {}).get('bindings') or []:
        g = lambda k: (b.get(k) or {}).get('value')
        q = str(g('w') or '').rsplit('/', 1)[-1]
        if not q.startswith('Q'): continue
        if g('ed'): continue  # an edition / translation entity (P629 'edition or translation of')
        if set(str(g('tys') or '').split('|')) & NOT_BOOK: continue
        if 'Deprecated' in str(g('rk') or ''): continue
        try:
            if int(g('prec') or 0) < 9: continue  # decade / century precision
        except ValueError: continue
        m = re.match(r'^(-?)(\d{1,4})-', str(g('d') or ''))
        if not m or m.group(1): continue
        if not author_ok(str(g('ans') or '').split('|'), authors): continue
        w = works.setdefault(q, {'q': q, 'l': False, 'y': set(), 's': set()})
        w['l'] = w['l'] or g('how') == 'l'
        (w['s'] if (g('pin') or g('fmt')) else w['y']).add(int(m.group(2)))
    out = [{'q': w['q'], 'l': w['l'], 'y': sorted(w['y']), 's': sorted(w['s'])} for w in works.values()]
    return sorted(out, key=lambda w: (not w['l'], (w['y'] or w['s'] or [9999])[0], w['q']))


def wd_year(cands, max_year=None):
    """The first book publication from the cached candidates: label matches first, else alias matches; per work its book-form years
    (its serialisation years only without any), 1450 .. max_year; the earliest. Returns (year, qid) or (None, None)."""
    hi = int(max_year) if max_year else time.gmtime().tm_year
    for lab in (True, False):
        best = None
        for w in cands or []:
            if bool(w.get('l')) != lab or w.get('x'): continue
            ys = [y for y in (w.get('y') or []) if MIN_YEAR <= y <= hi] or [y for y in (w.get('s') or []) if MIN_YEAR <= y <= hi]
            if ys and MIN_YEAR <= (w.get('dy') or 0) < min(ys): ys = [w['dy']]  # F809
            if ys and (best is None or min(ys) < best[0]): best = (min(ys), w.get('q'))
        if best: return best
    return None, None


def few3014(weak):
    """F3014: is a Hardcover match weak (hc_weak697) for nothing but its few ratings? Then F2854 may use it: Open Library is a second source ('Batman: The Stone King', the rule's own example, has 2 ratings and was shut out)."""
    return not weak or bool(re.fullmatch(r'\d+ ratings', str(weak)))


def reprint2854(cur, hc_year, eys, e):
    """F2854 ('The Sword and the Flame' 2011: Hardcover 1983, Open Library 1984; 'Batman: The Stone King' 2011: 2001 / 2002), e-books: Wikidata was asked and knows nothing, Hardcover's first year and Open Library's are one year apart and both five years or
    more before the year here: that one is the file's. Open Library's is taken: where Wikidata knows the book, it is right in 43 of 49 such pairs, Hardcover's earlier one in 2. -> the year or None"""
    if not isinstance(e.get('wd'), list) or e['wd'] or not re.fullmatch(r'\d{4}', str(cur or '')) or not str(hc_year or '').isdigit(): return None
    o = (e.get('ol') or {}).get('y') if isinstance(e.get('ol'), dict) else None; ys = [int(y) for y in eys or [] if str(y).isdigit() and int(y) > 1400]
    return o if o and int(hc_year) == o - 1 and (not ys or min(ys) == int(hc_year)) and int(cur) - o >= 5 else None


def ol_doubt2681(title, subtitle, genres, ol):
    """F2681: why Open Library's year ALONE (year_ol697) is no proof for this book, or ''. Its search is asked with the main title and its answers have no subtitle.
    - 'Stephen Hawking' / 'His Life and Work' (2012): the answer 'Stephen Hawking', 1991, is the same author's 'Quest for a Theory of Everything'. A biography called after its subject is told from another one by its subtitle only;
    - 'The White Wolf' (the omnibus of 2022): 'The White Wolf's Son', 2005."""
    head, _, tail = str(title or '').partition(':'); a, b = fold(head), fold((ol or {}).get('t')); sub_ = str(subtitle or '').strip() or tail.strip()
    if a and re.match(rf"{re.escape(a)} s \S", b) and not re.match(rf"{re.escape(a)} s \S", fold(f'{title} {subtitle or ""}')): return f"'{ol.get('t')}' is another title"
    if sub_ and a == b and any('biograph' in str(g).lower() or 'biografi' in str(g).lower() for g in genres or []) and re.fullmatch(r"[^\W\d_a-z][\w.'’-]*(?: (?:the|de|van|von|of|da|la) | )(?:[^\W\d_a-z][\w.'’-]*)(?: [^\W\d_a-z][\w.'’-]*)?", head.strip()):
        return f"a biography named after its subject, Open Library does not say which one ('{sub_}')"
    return ''


def ol_parse(data, title, authors):
    """Open Library search -> {'y': first_publish_year, 't': title} of the top doc with the same title and a matching author, else None."""
    sns, ft = surnames(authors), fold(title)
    ft0 = fold(str(title or '').split(':')[0])
    for d in ((data or {}).get('docs') or [])[:5]:
        dt = fold(d.get('title'))
        if not (dt == ft or dt == ft0 or (len(ft0) >= 8 and dt.startswith(ft0))): continue
        if BRAND2110([title], d.get('title')): continue  # F2112: 'Mistborn: The Hero of Ages' is not 'Mistborn: The Final Empire'
        if other_work700(title, d.get('title')): continue  # F700: the novel for its companion ('Heir to the Empire' for '...: Behind the Scenes')
        if not any(re.search(r'\b' + re.escape(s) + r'\b', fold(a)) for a in d.get('author_name') or [] for s in sns): continue
        y = d.get('first_publish_year')
        return {'y': int(y) if isinstance(y, int) else None, 't': d.get('title')}
    return None


def main840(eds):
    """(Hardcover's clear main edition year or None, {year: editions}): 3+ editions and half of all."""
    ey = [int(y) for y in (eds or {}).get('ey') or [] if str(y).isdigit() and MIN_YEAR <= int(y) <= time.gmtime().tm_year]
    n = {y: ey.count(y) for y in set(ey)}; m = min(n, key=lambda y: (-n[y], y)) if n else None
    return (m if m and n[m] >= 3 and n[m] >= 0.5 * len(ey) else None), n


def veto840(wy, eds, oy=None):
    """F840 (measured 2026-12-22, 3,095 books with a Wikidata year and Hardcover's editions): Hardcover's clear main year against a Wikidata year no
    edition knows. Earlier than it = the short story / serial before the book (Ender's Game 1977, Exhalation 2008, The Silent Blade 1996: 14 of 14
    right with Hardcover); 2+ years later = a later edition (Hereticus 2007, Metro 2033 2007: 5 of 6, the sixth a German title). ONE year later
    is mostly Wikidata's case (Hardcover dates by a pre-release entry: The Third Kingdom 2012, Cloak of Deception 2000). 20+ years earlier = Hardcover knows reprints only.
    eds: {'ey': edition years, 'tr': translated? None = unknown, 'ln': light novel, 'en': English book}. -> Hardcover's year or None."""
    m, n = main840(eds)
    if not wy or not m or eds.get('ln') or oy == wy: return None
    if wy < m: return m if wy not in n and m - wy < 20 and not any(v >= 2 for y, v in n.items() if y < m) else None
    return m if wy - m >= 2 and n.get(wy, 0) < 3 and eds.get('en') else None


def contradicted919(wy, eds, oy, ay=None):
    """F919 (all 9,900 books 2026-12-23): Wikidata's year against BOTH others - Open Library's earlier year is Hardcover's first AND most frequent one (five or more
    editions) and Hardcover has no edition at all of Wikidata's: 'Stalingrad' 1999 / 1998, 'Magic's Price' 1991 / 1990, 'Mortalis' 2001 / 2000. Not 'The Third Kingdom' (Wikidata's 2013
    is right: two editions). The list holds the 60 earliest editions: a full one that ends before Wikidata's year says nothing. -> the earlier year or None.
    Review: Wikidata's year is Audible's release too (ay, eds['rec']: 'The Third Kingdom' again, should its two editions be missing), or another Hardcover entry of the book has an
    edition of it (eds['all']): not contradicted."""
    _, n = main840(eds)
    if wy and wy in {ay, *(eds or {}).get('rec', ()), *(eds or {}).get('all', ())}: return None
    if not wy or not oy or oy >= wy or not n or eds.get('ln') or n.get(wy) or n.get(oy, 0) < 5 or min(n) != oy or sum(1 for v in n.values() if v >= n[oy]) != 1: return None
    return None if len(eds['ey']) >= 60 and max(n) < wy else oy


def own_date1163(wd_cands, wy, oy, eds):
    """F1163 ('In Enemy Hands' 1996 -> 1997, July 1997): Wikidata's entry carries a publication date of its own ('dy') later than the year taken from it, and everybody else has that date: it is Open Library's year
    and the most frequent one of Hardcover's editions (three or more; another year may be as frequent), no edition is of Wikidata's year or between the two. 13 books have such an entry; the 12 others fail one of these
    ('Stardust', 'The Physician', 'Little Women', 'Effi Briest'). -> the year or None"""
    _, n = main840(eds); d = {int(w['dy']) for w in wd_cands or [] if isinstance(w, dict) and wy in (w.get('y') or []) and str(w.get('dy') or '').isdigit()}
    if not wy or not n or (eds or {}).get('ln') or len(d) != 1 or (dy := d.pop()) != oy or dy <= wy: return None
    return dy if n.get(dy, 0) >= 3 and n[dy] == max(n.values()) and not any(wy <= y < dy for y in n) else None


def book_date1246(wd_cands, wy, hy, oy, eds):
    """F1246 ('Effi Briest' 1894 -> 1895: the serial in a magazine and the book): one year apart nothing general decides between Wikidata and Hardcover, but here Wikidata's own date ('dy'), Hardcover's year of the book and half of its
    editions (three or more) name the later one, and Open Library knows none. 'Little Women', 'The Lost Heir' (Hardcover's year is the early one), 'Stardust' stay.
    An audiobook's own Hardcover answer often has no year: that of the entry the edition years come from (eds840 'hy') counts. -> the year or None"""
    m, _ = main840(eds); hy = hy or (eds or {}).get('hy'); d = {int(w['dy']) for w in wd_cands or [] if isinstance(w, dict) and wy in (w.get('y') or []) and str(w.get('dy') or '').isdigit()}
    return m if m and wy and str(hy or '').isdigit() and not oy and not (eds or {}).get('ln') and m == int(hy) == wy + 1 and d == {m} else None


def lone1211(hy, eds, ay=None):
    """F1211 ('The Romanovs' 2016: Hardcover's editions 2012: 1, 2016: 13; Open Library repeats the 2012): one lone early edition is an advance entry when eight or more are of the most frequent later
    year, none lies between and the recording came out in that very year. Measured on the stock 2026-12-23: 90 such books have a year at Wikidata, 88 times the later one, twice a short story's, never the
    lone one's. Without the recording's witness the lone one was right 6 times of 203 ('The Lords of the North', 'Emperor Mage'), so then it stays; a first edition by the author himself with few
    later ones ('Die Eherne Stadt' 2017: 1, 2020: 4) stays too. A book its author published first and a big publisher later has this very shape ('Spark of the Everflame' 2021: 1, 2023: 11): so decide() writes
    neither year, the one that stands there stays. -> the later year or None"""
    _, n = main840(eds)
    if not n or (eds or {}).get('ln') or min(n) != hy or n[hy] != 1: return None
    b = max(n, key=lambda y: n[y])
    if b == hy or n[b] < 8 or sum(1 for v in n.values() if v == n[b]) > 1 or any(hy < y < b for y in n): return None
    return b if b in {int(y) for y in (ay, *(eds.get('rec') or ())) if str(y or '').isdigit()} else None


def late1415(wy, hy, eds):
    """F1415 (import 2026-12-24 'The Adventure of Johnnie Waverly': Wikidata's only date is 1979, a later print; Hardcover's year is 1923 with editions of 1923, 1923, 1939 and 1940): Wikidata's year is later than EVERY edition Hardcover
    knows, by two years or more, so it is no first publication; Hardcover's own year is its earliest edition and two or more editions carry it. veto840 wants a clear main year (three editions, half of all) and was silent.
    One lone early edition is often an announcement or another book: then nothing changes. -> the year or None"""
    ey = [int(y) for y in (eds or {}).get('ey') or [] if str(y).isdigit() and int(y) >= MIN_YEAR]
    return hy if wy and hy and ey and not (eds or {}).get('ln') and not (eds or {}).get('tr') and (eds or {}).get('en') and len(ey) < 60 and max(ey) <= wy - 2 and min(ey) == hy and ey.count(hy) >= 2 else None


def second1270(wd_cands, wy, eds):
    """F1270 ('Murder in the Mews' 1936 -> 1937, 'Burning Chrome' 1982 -> 1986): Wikidata has two entries with this title and author, the short story and the later book named after it; the earliest year won. Hardcover's
    clear main year names the other entry and no edition or only a stray one the first (7 books of the stock: 'Ender's Game', 'The Gunslinger', 'Excalibur' ... all right). -> (year, entry) or None"""
    m, n = main840(eds)
    if not wy or not m or m <= wy or (eds or {}).get('ln') or n.get(wy, 0) * 10 > n[m]: return None
    return next(((m, w.get('q')) for w in wd_cands or [] if isinstance(w, dict) and w.get('l') and not w.get('x') and min(w.get('y') or [0]) == m), None)


def decide(wd_cands, hc_year, ol, max_year=None, hc_weak=None, eds=None, cur=None):
    """(year, source, why) by the F690 order, or (None, None, why) = the existing Hardcover / Audible logic decides, or (None, 'unclear840', why) =
    the sources contradict each other: the year that stands there stays (cur = that year).
    hc_weak (F697): why the cross-checked Hardcover match is weak (<= 3 ratings, an edition / franchise label in its title, a foreign-language
    edition) - without a Wikidata year Open Library's EARLIER year then wins over it ('Il Sentiero della Distruzione' 2012 vs Open Library 2006)."""
    hi = int(max_year) if max_year else time.gmtime().tm_year
    wy, wq = wd_year(wd_cands, max_year); m0 = main840(eds)[0]
    if wy and m0 and wy < m0 and (p_ := wd_year([dict(w, dy=0) for w in wd_cands if isinstance(w, dict)], max_year))[0] == m0: wy, wq = p_  # F840: a description's earlier year against Wikidata's own date AND Hardcover's main year ('Stardust': the 1998 comic, the novel is from 1999)
    if (s_ := second1270(wd_cands, wy, eds)) and s_[0] <= hi: wy, wq = s_
    hy = int(hc_year) if str(hc_year or '').strip().isdigit() else None
    oy = (ol or {}).get('y') if isinstance(ol, dict) else None
    agree = bool(hy and oy and hy == oy and MIN_YEAR <= hy <= hi)
    if wy and (m840 := veto840(wy, eds, oy)):
        if agree and m840 < hy < wy:  # F971 ('The Secret Garden' 1910 / 1911 / 1912): the editions carry the magazine serial's year, Hardcover's own year and Open Library the book's
            return hy, 'year_hc_ol', f"Hardcover and Open Library agree on {hy}, between Hardcover's editions ({m840}) and Wikidata ({wy})"
        if not hy and oy and m840 < oy < wy: return None, 'unclear840', f"Wikidata {wq} says {wy}, most of Hardcover's editions {m840}, Open Library {oy}"  # F971 without Hardcover's own year this time: the year above stays
        why840 = f"Wikidata {wq} says {wy}, most of Hardcover's editions {m840}"
        if m840 > wy and (eds or {}).get('tr') is not False: return None, 'unclear840', why840 + (' - a translation, the original may be older' if eds.get('tr') else ' - who translated it is not known')
        return m840, 'year_hc_ed840', why840
    if y1246 := book_date1246(wd_cands, wy, hy, oy, eds): return y1246, 'year_hc_ed840', f"Wikidata's own date ({wq}), Hardcover's year and most of its editions say {y1246}, {wy} is the year before"
    if y1163 := own_date1163(wd_cands, wy, oy, eds): return y1163, 'year_hc_ed840', f"Wikidata's own date ({wq}), Open Library and Hardcover's editions say {y1163}, nothing is of {wy}"
    if y1415 := late1415(wy, hy, eds): return y1415, 'year_hc_ed840', f"Wikidata {wq} says {wy}, later than every edition Hardcover knows; the first ones are of {y1415}"
    if y919 := contradicted919(wy, eds, oy, max_year): return y919, 'year_hc_ed840', f"Open Library and most of Hardcover's editions say {y919}, no edition is of Wikidata's {wy} ({wq})"
    if wy and m0 == oy == wy - 1 and str(cur or '').strip() == str(m0) and not (eds or {}).get('ln'):
        # F840 review: one year apart, Hardcover's main year AND Open Library against Wikidata - 4 of 6 right (House of Open Wounds 2023, Magic's Price 1990,
        # The Invisible Library 2014, The Wright Brothers 2015; wrong: The Third Kingdom, The Caves of Steel): not sure enough to move a year that stands there
        return None, 'unclear840', f"Wikidata {wq} says {wy}, Hardcover's editions and Open Library {m0}"
    if wy:
        # F713 (user 2026-12-18 'so richtig wie möglich'; all 6 live cases): 1 year earlier = mostly the magazine serial / an announcement
        # (The Valley of Fear 1914, Sad Cypress 1939, Malorie 2019 - only Oliver Twist 1838 was right), 4+ years = a data error (Shadow of
        # the Giant 2000 for 2005); 2-3 years = Wikidata's later edition (The Last Full Measure 1998 for 2000) - only then Hardcover + Open Library win
        ey_ = (eds or {}).get('ey') or []
        if agree and 2 <= wy - hy <= 3 and not ey_.count(wy) > ey_.count(hy):  # F840: Hardcover's own editions name Wikidata's year more often ('Lies Sleeping' 2018, not 2016)
            return hy, 'year_hc_ol', f"Hardcover and Open Library agree on {hy}, before Wikidata's {wy} ({wq})"
        return wy, 'year_wikidata', f"Wikidata {wq}: first publication {wy}"
    if agree:
        if str(cur or '').strip() != str(hy) and (y1211 := lone1211(hy, eds, max_year)):
            return None, 'unclear840', f"{main840(eds)[1][y1211]} of Hardcover's editions and the recording say {y1211}; {hy} is one lone entry (Open Library repeats it)"
        return hy, 'year_hc_ol', f"Hardcover's {hy} confirmed by Open Library"
    if hc_weak and 'edition / franchise label' in hc_weak and hy and oy and oy < hy <= hi and hy == m0 and min(main840(eds)[1]) == hy < max(main840(eds)[1]):
        # F1050 ('Dark Lord: Star Wars Legends', 11 editions of 2005, 2006, 2025; Open Library's 1998 is another book of this name): the label names a reprint, but the
        # entry carries the first editions too - its own year is the earliest one AND the clear main one. A reprint's entry (2011, 2012: one edition each) stays weak
        return hy, 'year_hc_ed840', f"Hardcover's editions begin in {hy}, most are of that year; Open Library's {oy} is another book"
    if hc_weak and hy and oy and MIN_YEAR <= oy < hy:  # F697
        return oy, 'year_ol697', f"Open Library's {oy} before Hardcover's {hy} of a weak match ({hc_weak})"
    if hc_weak and not hy and oy and MIN_YEAR <= oy <= hi:  # F698 (Path of Destruction: the weak match has no year at all)
        return oy, 'year_ol697', f"Open Library's {oy}; the weak Hardcover match ({hc_weak}) has no year"
    if not hc_weak and ol is None and hy and str(cur or '').strip() == str(hy + 1) and __import__('first_kinds').no_edition1595(hy, hy + 1, eds):  # review: Open Library is silent this time - the year it proved before stays
        return None, 'unclear840', f"no edition is of Hardcover's {hy}, Open Library has not answered"
    if not hc_weak and (y1595 := __import__('first_kinds').no_edition1595(hy, oy, eds)) and y1595 <= hi: return y1595, 'year_hc_ed840', f"no edition is of Hardcover's {hy}; Open Library and Hardcover's first editions say {y1595}"
    if hy and not hc_weak:
        FK = __import__('first_kinds')
        y2070, y2071 = FK.main_edition2070(hy, oy, eds), FK.next_year2071(hy, oy, eds); up_ = y2070 or y2071
        if up_ and up_ <= hi and str(cur or '').strip() != str(up_) and (eds or {}).get('tr') is None: return None, 'unclear840', f"Hardcover's editions say {up_}, not {hy} - who translated it is not known"
        if y2070 and y2070 <= hi and FK.no_witness2070(hy, y2070, eds, max_year): return None, 'unclear840', f"Open Library and most of Hardcover's editions say {y2070}, one is of {hy}: the author's own edition? No recording and no copyright page tells"
        if y2070 and y2070 <= hi: return y2070, 'year_hc_ed840', f"Open Library and most of Hardcover's editions say {y2070}; {hy} are a few early entries"
        if ol is None and str(cur or '').strip().isdigit() and FK.main_edition2070(hy, int(cur), eds): return None, 'unclear840', f"most of Hardcover's editions are of {cur}, Open Library has not answered"  # like F1595: silence takes nothing back
        if y2071 and y2071 <= hi: return y2071, 'year_hc_ed840', f"nearly all of Hardcover's editions are of {y2071}; {hy} are a few early entries"
    return None, None, 'no Wikidata year' + (f"; Open Library {oy} vs Hardcover {hy}" if hy and oy else '')


# ---------------------------------------------------------------- cache + live requests

def load(data_dir):
    _CACHE_FILE[0] = os.path.join(data_dir, 'year_cache.json')
    try:
        with open(_CACHE_FILE[0], encoding='utf-8') as f: d = json.load(f)
    except (OSError, ValueError): d = {}
    with _CLOCK: CACHE.clear(); _SIG815.clear(); _SIG_FULL840[0] = False; CACHE.update(d if isinstance(d, dict) else {})
    return CACHE


def save():
    """Merge with the file on disk (another process may have added books) and write atomically."""
    if not _CACHE_FILE[0] or not _DIRTY[0]: return
    with _CLOCK:
        try:
            with open(_CACHE_FILE[0], encoding='utf-8') as f: disk = json.load(f)
        except (OSError, ValueError): disk = {}
        merged = disk if isinstance(disk, dict) else {}
        for k, v in CACHE.items():
            o = merged.get(k)
            if not isinstance(o, dict) or max(o.get('wd_ts') or 0, o.get('ol_ts') or 0) <= max(v.get('wd_ts') or 0, v.get('ol_ts') or 0): merged[k] = v
        tmp = _CACHE_FILE[0] + '.tmp'
        try:
            with open(tmp, 'w', encoding='utf-8') as f: json.dump(merged, f, ensure_ascii=False, separators=(',', ':'))
            os.replace(tmp, _CACHE_FILE[0]); _DIRTY[0] = False
        except OSError as e: logging.warning(f"year_cache.json not written: {e}")


def sig(titles, authors):
    # the book's own (ABS) title + surnames: the per-book step (also Audible's title in the query) and the library pass share the answer
    t0 = fold(next((t for t in titles or [] if t), ''))
    # F700: a companion title's answers from before F700 (asked with the cut title: the novel's year) are asked again
    return t0 + ' | ' + ' '.join(surnames(authors)) + (' | c700' if RE_COMPANION700.search(t0) else '') + (
        ' | a718' if RE_ABBR718_FOLD.search(t0) else '')  # F718: asked again with the period variant


def _fresh(e, field):
    ts = e.get(field + '_ts')
    if not ts: return False
    days = POS_DAYS if (e.get(field) not in (None, [], {})) else NEG_DAYS
    return time.time() - ts < days * 86400


def budget_left():
    return max(0, LOOKUPS_PER_RUN - _STATE.get('live', 0))


def _get(url, params, accept, free=False):
    """One live request (recorder / replay included). None = no answer (network, HTTP error, budget, stopped)."""
    with _LOCK:
        if _STATE['stopped'] or free and _STATE.get('free_stop') or not free and _STATE['live'] >= LOOKUPS_PER_RUN: return None  # free (F809): belongs to a counted lookup / a batch of 50
        wait = (max(GAP, 3) if free else GAP) - (time.monotonic() - _STATE['last'])
        if wait > 0: time.sleep(wait)
        if not free: _STATE['live'] += 1
        host = url.split('/')[2]
        try:
            r = requests.get(url, params=params, headers={'User-Agent': UA, 'Accept': accept}, timeout=40)
            why = None if r.status_code == 200 else f"HTTP {r.status_code}"
            out = None
            if not why:
                try: out = r.json()
                except ValueError: why = 'no JSON answer'
        except requests.RequestException as e:
            why, r = type(e).__name__, None
        finally: _STATE['last'] = time.monotonic()
        if not why:
            _STATE['fails'] = 0; return out
        if free: _STATE['free_stop'] = why; logging.info(f"        ℹ️ {host}: no more descriptions in this run ({why})"); return None  # F816: www.wikidata.org limits by itself (429 on 2026-12-22), the year query goes on
        _STATE['fails'] = _STATE.get('fails', 0) + 1
        _STATE.setdefault('errors', []).append(f"{host}: {why}")
        logging.info(f"        ℹ️ Year source {host}: no answer ({why}) - asked again in a later run, nothing changed")
        if (r is not None and r.status_code in (403, 429)) or _STATE['fails'] >= 3:
            # a rate limit / block, or 3 failures in a row: no more year lookups in this run (nothing is notified - optional source)
            _STATE['stopped'] = why; logging.info(f"        ℹ️ Year sources paused for this run ({why})")
        return None


_SIG_FULL840 = [False]  # the index below was built from the whole cache (the first live answer alone filled it before: 2,241 audiobooks never got their e-book's answer)
_SIG815 = {}  # book (sig) -> the cache key that holds its answers (under _CLOCK)


def shared815(s, key):
    """F815 (2026-12-22: 572 of 4,520 books held as audiobook AND e-book had two different years - Wikidata's answer lay only at the e-book, the
    audiobook had never been asked): the same title + author is the same work, one answer serves every copy. Call under _CLOCK."""
    if not (_SIG_FULL840[0] and _SIG815) and CACHE:
        _SIG_FULL840[0] = True
        for k, v in CACHE.items():
            if isinstance(v, dict) and v.get('sig') and 'wd' in v: _SIG815.setdefault(v['sig'], k)
    k = _SIG815.get(s)
    if k and (CACHE.get(k) or {}).get('sig') != s: _SIG815.pop(s, None); k = None  # review: that book has another title now - the next answer takes its place
    v = CACHE.get(k) if k and k != key else None
    return {f: v[f] for f in ('sig', 'wd', 'wd_ts', 'ol', 'ol_ts') if f in v} if isinstance(v, dict) and v.get('sig') == s and isinstance(v.get('wd'), list) else None


def lookup(key, titles, authors, want_ol=False, live=True):
    """_lookup840 without the entries that cannot be this volume: a later volume ('Mushoku Tensei, Vol. 5', 'The Great Cleric: Volume 3') was asked with
    the cut title too, and an entry whose labels are not known yet (F809 fetches them later) is then the series' first book, not this one."""
    e, got = _lookup840(key, titles, authors, want_ol, live)
    return vol840(own_work3172(e)), got


def own_work3172(e):
    """The entry without another work by one of the authors - a copy, the cache keeps the full answer."""
    # F3172 ('The Road to Dune', Frank Herbert, Brian Herbert, Kevin J. Anderson, 2005: Wikidata also has Frank Herbert's short story of 1985 of this name, and the earliest year won): beside an entry of this title with several authors one with a
    # single author is another work. Alone it stays, Wikidata often names only the first author
    if coauthors3172(e) and any(isinstance(w, dict) and w.get('l') and not w.get('x') and (w.get('na') or 0) > 1 and (w.get('y') or w.get('s')) for w in e['wd']): e = dict(e, wd=[w for w in e['wd'] if not isinstance(w, dict) or w.get('na') != 1])
    return e


def moved3172(key, cur, eds=None):
    """F3172: the year that stands there (cur) is only that of the entry own_work3172 leaves out -> the right work's year, else None. Hardcover's clear main year (eds, main840) is cur: it stays, Wikidata may know only the first author of the right entry."""
    if str(main840(eds)[0]) == str(cur or ''): return None
    with _CLOCK: e = dict(CACHE.get(key) or {})
    o = own_work3172(e)
    if len(o.get('wd') or ()) == len(e.get('wd') or ()) or not (y := wd_year(o['wd'])[0]): return None
    out_ = [w for w in e['wd'] if w not in o['wd']]; ys = {str(v) for w in out_ for v in (*(w.get('y') or ()), *(w.get('s') or ()))} - {str(v) for w in o['wd'] if isinstance(w, dict) for v in (*(w.get('y') or ()), *(w.get('s') or ()))}
    return y if str(cur or '') in ys and str(y) != str(cur) else None


def vol840(e):
    """The entry without those candidates - a copy, the cache keeps the full answer."""
    t0 = str(e.get('sig') or '').split(' | ')[0]; m = RE_VOL816.search(t0)
    if e.get('wd') and m and int(m.group(1)) >= 2: e = dict(e, wd=[w for w in e['wd'] if not isinstance(w, dict) or w.get('lb')])
    return e


def _lookup840(key, titles, authors, want_ol=False, live=True):
    """Cached / live answers for the book: (entry, asked_live). entry = {'sig', 'wd': [cands] | [] | None, 'ol': {...} | None, ...};
    a field missing from the entry = no answer yet (not cached, not asked, or the request failed)."""
    s = sig(titles, authors)
    with _CLOCK:
        e = dict(CACHE.get(key) or {})
    if e.get('sig') != s: e = {'sig': s}
    got = False
    if ENABLED and 'wd' not in e and surnames(authors) and any(titles):
        with _CLOCK:
            if (o815_ := shared815(s, key)): e = {**e, **json.loads(json.dumps(o815_))}; CACHE[key] = e; _DIRTY[0] = True; e = dict(e)
    if not (ENABLED and live and surnames(authors) and any(titles)): return e, got
    if not _fresh(e, 'wd'):
        d = _get(WD_URL, {'query': wd_query(titles), 'format': 'json'}, 'application/sparql-results+json')
        if d is not None:
            e['wd'], e['wd_ts'], got = wd_parse(d, authors), int(time.time()), True
            if e['wd'] and not SIMULATED: _facts809(e['wd'], [w['q'] for w in e['wd']][:50]); mark816(e)  # F809 / F816
    if want_ol and not _fresh(e, 'ol'):
        t0 = next((t for t in titles if t), '')
        d = _get(OL_URL, {'title': t0, 'author': (authors or [''])[0], 'fields': 'title,author_name,first_publish_year,edition_count', 'limit': 5},
                 'application/json')
        if d is not None:
            e['ol'], e['ol_ts'], got = ol_parse(d, t0, authors), int(time.time()), True
    if got:  # only answers are kept - a failed request leaves the cache as it was (asked again later)
        with _CLOCK: CACHE[key] = e; _DIRTY[0] = True; _SIG815.setdefault(s, key)
    return e, got


LANG_Q723 = {'Q1860': 'English', 'Q188': 'German'}


def author_lang723(name, live=True):
    """F723 (user 2026-12-19, mixed-language series): the author's writing language from Wikidata - P6886 'writing language', else P1412
    'languages spoken, written or signed' - 'English' / 'German' when exactly one known language is named, '' when none / several / other
    (unknown), None = no answer (not asked, network, budget; asked again later). Cached in year_cache.json under 'author_lang723:<name>'."""
    k = 'author_lang723:' + fold(name)
    with _CLOCK: e = dict(CACHE.get(k) or {})
    if _fresh(e, 'wd'): return e.get('wd') or ''
    if not (ENABLED and live and fold(name)): return None
    n = str(name).strip()
    q = ('SELECT ?a ?sl ?p ?l WHERE { VALUES ?n { ' + ' '.join(f'{_lit(n)}@{l}' for l in ('en', 'de', 'mul')) + ' } '
         '?a rdfs:label ?n ; wdt:P31 wd:Q5 ; wikibase:sitelinks ?sl . '
         '{ ?a wdt:P6886 ?l . BIND("w" AS ?p) } UNION { ?a wdt:P1412 ?l . BIND("s" AS ?p) } } LIMIT 200')
    d = _get(WD_URL, {'query': q, 'format': 'json'}, 'application/sparql-results+json')
    if d is None: return None
    # several people share the name (Stephen King, Kai Meyer): the best-known one (most Wikipedia sitelinks, at least twice the next one's)
    rows, sl = [], {}
    for b in ((d or {}).get('results') or {}).get('bindings') or []:
        g = lambda x: (b.get(x) or {}).get('value') or ''
        try: sl[g('a')] = int(g('sl') or 0)
        except ValueError: sl[g('a')] = 0
        rows.append((g('a'), g('p'), LANG_Q723.get(g('l').rsplit('/', 1)[-1], 'other')))
    top = sorted(sl.items(), key=lambda kv: -kv[1])
    who = top[0][0] if top and (len(top) == 1 or top[0][1] >= 2 * max(top[1][1], 1)) else None
    w = {l_ for a_, p_, l_ in rows if a_ == who and p_ == 'w'}; sp = {l_ for a_, p_, l_ in rows if a_ == who and p_ == 's'}
    langs = w or sp
    r = next(iter(langs)) if who and len(langs) == 1 and next(iter(langs)) in LANG_Q723.values() else ''
    with _CLOCK: CACHE[k] = {'wd': r, 'wd_ts': int(time.time())}; _DIRTY[0] = True
    return r


def cached(key):
    with _CLOCK: return own_work3172(dict(CACHE.get(key) or {}))


# F847 (2026-12-22: 67 e-books whose year does not lie between their neighbour volumes - Murder on the Orient Express 2011, Harry Potter 1 2017,
# Die zwei Tuerme 2026: the reprint's year from the file; Mark of the Fool 3 2023 -> 2026, Arcane Kingdom Online 2 2019 -> 2021: raised by
# Hardcover's only edition). The series is the second witness: Hardcover's own first editions decide only where the neighbours say the same.
def series_year847(cur, prev, nxt, hc_y, eds, before=None):
    """cur = the book's year, prev / nxt = the years of the volumes around it, hc_y / eds = Hardcover's main year and its editions' years, before =
    the year the book had before Hardcover's single edition raised it. -> (year, why) or None. Only when cur lies outside prev..nxt, never a later year."""
    n = lambda v: int(v) if str(v or '').isdigit() and 1400 < int(v) < 2100 else None
    cur, prev, nxt, hc_y, before = n(cur), n(prev), n(nxt), n(hc_y), n(before)
    if not cur or not prev or not nxt or prev > nxt or prev <= cur <= nxt: return None
    e = sorted(x for x in (n(v) for v in eds or []) if x)
    if before and before < cur and prev <= before <= nxt and len(e) < 3 and cur > nxt: return str(before), f"back to {before}: Hardcover's {len(e)} edition(s) of {cur} are later than the next volume ({nxt})"
    if hc_y and e.count(hc_y) >= 2 and sum(1 for x in e if abs(x - hc_y) <= 1) >= 3:  # one lone edition of the main year: unclear
        # the year most of the first editions carry (Hardcover's main year is one early for Second Foundation 1953 and The ABC Murders 1936)
        y = max((hc_y, hc_y + 1, hc_y - 1), key=e.count)
        if cur - y >= 3 and prev <= y <= nxt and e.count(y) >= 2: return str(y), f"most of Hardcover's first editions {y}, between the volumes around it ({prev}-{nxt}); {cur} is a reprint"
    return None


def first_edition_year848(cur, hc_y, eds, ol_y=None):
    """F848 (2026-12-22: Harry Potter 1 2017, A Study in Scarlet 2017, The Secret Garden 2024 - the reprint's year from the file, Wikidata not asked yet or
    without an answer): the year at least 5 AND at least half of Hardcover's editions (the 60 earliest) carry, 3+ years before the book's. Measured on 391
    books with a Wikidata year: 357 the same, 26 one year apart, 8 further (half of them Wikidata's error). Few of many (Fall of Giants 2005: 8 of
    60, Cannery Row 1943) says nothing. -> (year, why) or None. A Wikidata answer still wins later.
    Review: Hardcover's main year one AFTER the editions' = the serial or a pre-release date before the book (The Secret Garden 1910 / 1911, Great Expectations
    1861, Jane Eyre 1847; 4 of 5 right against Wikidata, the fifth - The War of the Worlds 1897 - is its serial): the main year, unless Open Library (ol_y)
    names the editions' (The Lord of the Rings 1954 / 1955). A second strong year = two books or a wrong date in one entry (Livewired 2014 / 2020, The
    Rise of the Dragon 2018 / 2022, Flowers for Algernon 1959 / 1966): unclear."""
    n = lambda v: int(v) if str(v or '').isdigit() and 1400 < int(v) < 2100 else None
    cur, hc_y = n(cur), n(hc_y); e = sorted(x for x in (n(v) for v in eds or []) if x)
    if not cur or not hc_y or not e: return None
    y = max((hc_y, hc_y + 1, hc_y - 1), key=e.count); k = e.count(y)
    if y > hc_y and e.count(hc_y) == 1: return None  # one lone earlier edition: unclear (A Hero's Guide to Deadly Dragons 2007 / 2008)
    if cur - y < 3 or k < 5 or k * 2 < len(e) or sum(1 for x in e if x < y - 1) * 10 > len(e): return None
    if any(abs(x - y) > 1 and e.count(x) >= max(3, 0.3 * len(e)) for x in set(e)): return None
    if y < hc_y and n(ol_y) != y:
        return (str(hc_y), f"Hardcover's main year {hc_y}, {k} of its {len(e)} earliest editions are of {y}; {cur} is a reprint") if cur - hc_y >= 3 else None
    return str(y), f"{k} of Hardcover's {len(e)} earliest editions are of {y}; {cur} is a reprint"
