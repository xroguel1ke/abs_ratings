"""F773 (user 2026-12-21): a photo and a short biography for the authors in ABS - never of another person.

An ABS author object belongs to ONE library, so a person exists up to four times. Identity comes from the BOOKS, never from a name search:
  - 'product'   the Audible author ID of a verified product of our own book (AUTHOR_LINKS, else Audnexus' record of the book's ASIN);
  - 'hardcover' Hardcover's author behind the surely matched book (HC_CACHE id -> contributions, role author, same name) - it carries
                Hardcover's own bio / picture and the Audible author IDs Hardcover knows;
  - 'twin'      the same person in another library already has the text (its author ID is one of the proven ones, or the text names a book we own).
An author ID ABS already holds is NOT taken as proof: ABS' own 'match' looks for a similar NAME ('Harriet Rix' got Harriet Rubin's ID).
Two people with one name (David Mitchell, novelist / comedian) are told apart per library object; one object with both stays empty.
Only empty fields are filled. A filled one is replaced (or emptied, when nothing proven exists) only when the author ID ABS took it from
provably belongs to somebody with ANOTHER name (James C. Hunter's text on James A. Hunter, Peter May's on Peter Dear).
More witnesses since F1670 (user 2026-12-25), all reached through the book as well (author_sources.py):
  - 'wikipedia' the person Wikidata names as the author of our book: free picture, introduction of the Wikipedia article;
  - 'e-book'    the book's own page 'About the author'.
A text of one of them (or Hardcover's) also proves an Audible author page that says the same.
Everything that stays empty is listed with the reason (author_meta_open.json). All writes: write_author (DRY_RUN, journal, abs_undo).
"""
import hashlib, html, io, json, logging, os, re, time, zlib
from collections import Counter, defaultdict
from datetime import datetime, timezone

import author_sources as S
import pulse as PU  # F2621

A = E = None  # abs_ratings / ebook_meta, set by run_task
S.bind(__import__(__name__))
AUDNEXUS_GAP, HC_GAP, WAIT_429 = 1.05, 6.2, 300
RETRY_DAYS = (30, 90)      # an incomplete author is tried again after 30 days, then after 90 more, then when its books change or (F1678) every 180 days
LATER = 180
RULES = 2482               # F1678: what older rules left open is looked at once more under new ones
CACHE_DAYS = 25            # older answers are asked again (only for authors that are due)
MIN_SIDE, MAX_BIO = 200, 1500
SMALL_SIDE, MAX_WIKI = 150, 900  # F1676: better than none: a portrait of 150 x 200; Wikipedia's introductions are long
MANY = 3                   # F1673: audiobooks whose product names one and the same author page
STATE, CACHE, OPEN, BLOCK = 'author_meta_state.json', 'author_meta_cache.json', 'author_meta_open.json', 'author_meta_block.json'
TOTALS = 'author_meta_totals.json'  # F1671: the numbers for the web UI, counted from the lists every run asks anyway
_DAYS = [CACHE_DAYS]       # F1672 'Fill now': empty answers older than a day are asked again
_LAST = {}
PHOTO_WAIT, FAILED = 3, set()  # author objects with a write ABS refused in this run: tried again the next day
REFUSED, NO_ABS = set(), (0.8, 30, 180)   # review: addresses ABS could not load in this run; offered again after so many days (the next day once, then a month, then half a year)
WIKIMEDIA, WM_STOP = 'https://upload.wikimedia.org/', set()   # one refusal there (limit, block) ends its pictures for this run
WM_HOSTS = (WIKIMEDIA, 'https://thumb.wikimedia.org/')   # F1760: the second one is what Commons really names for a picture in 500 px
TAKE_MAX = 25              # F1761: values of ours a stricter rule takes away in one run; more than that is a faulty rule, not so many faulty values
TIDY = 150                 # F1683: so many texts a run

RE_NOT_PERSON = re.compile(
    r"(?i)^(?:various|full cast|a full cast|unknown|anonym\w*|n/?a|none|diverse|verschiedene|multiple|others?|dads)\b|"
    r"\b(?:various|autoren|full cast|publish\w*|verlag|press|studios?|productions?|media group|books? inc|editors?|editions?|magazine|"
    r"translat\w+|narrat\w+|illustrat\w+|great courses|audio(?:books?)?|history hourly|university|society|institute|company|entertainment|llc|gmbh|ltd|retail)\b")


def _dir(): return os.getenv('AUTHOR_META_DIR') or A.SCRIPT_DIR
def _file(n): return os.path.join(_dir(), n)


def key_of(name):
    from abs_series import name_key
    return name_key(name)


def _toks(n):
    from abs_series import fold_accents
    n = re.sub(r'(?i),?\s+(?:ph\.?\s?d|m\.?d|jr|sr|esq)\.?$|^(?:dr|prof|sir|professor)\.?\s+', '', fold_accents(str(n or '')).strip())
    n = re.sub(r'^([^,]+),\s*([^,]+)$', r'\2 \1', re.sub(r'\([^)]*\)', ' ', n)).lower()  # 'Komori, Kiri'
    n = n.replace("'", '').replace('’', '')
    n = re.sub(r'\b([a-z])\.?(?=\s*[a-z]\.)', r'\1 ', n)
    return re.findall(r'[a-z]+', n)


def same_name(a, b):
    """One person's name in two spellings: equal letters, or equal surname + given names that do not contradict ('Ursula Le Guin' =
    'Ursula K. Le Guin', 'T.H. White' = 'Terence Hanbury White'). 'Harriet Rix' / 'Harriet Rubin', 'Simon Clark' / 'Stephen Clark' are not."""
    if not a or not b: return False
    if key_of(a) == key_of(b): return True
    x, y = _toks(a), _toks(b)
    if len(x) > 1 and sorted(x) == sorted(y) and min(map(len, x)) > 1: return True  # 'Baba Okina' = 'Okina Baba'
    if len(x) < 2 or len(y) < 2 or x[-1] != y[-1]: return False
    fit = lambda p, q: p == q or (len(p) == 1 and q.startswith(p)) or (len(q) == 1 and p.startswith(q))
    if not fit(x[0], y[0]): return False
    s, l = sorted((x[1:-1], y[1:-1]), key=len)
    it = iter(l)
    return all(any(fit(p, q) for q in it) for p in s)  # the shorter one's middle names appear in the longer one, in order


# ------------------------------------------------------------------------------------------------------------------ sources
def _gap(host, gap):
    w = _LAST.get(host, 0) + gap - time.monotonic()
    if w > 0: time.sleep(w)
    _LAST[host] = time.monotonic()


def _fresh(e): return isinstance(e, dict) and time.time() - e.get('t', 0) < _DAYS[0] * 86400


def _audnexus(path, region):
    """-> dict, {} (not there) or None (no answer: nothing is concluded, asked again next run)."""
    import requests
    for _ in range(3):
        _gap('audnexus', AUDNEXUS_GAP)
        try: r = requests.get(f'https://api.audnex.us/{path}', params={'region': region}, headers={'User-Agent': A.FIXED_USER_AGENT}, timeout=30)
        except requests.RequestException: return None
        if r.status_code == 429:
            logging.info('   👤 Audnexus limit (HTTP 429): waiting 5 minutes'); time.sleep(WAIT_429); continue
        if r.status_code == 404 or 'REGION_UNAVAILABLE' in r.text[:300]: return {}
        try: return r.json() if r.status_code == 200 else None
        except ValueError: return None
    return None


def aud_author(asin, cache, region='us'):
    k = f'{asin}|{region}'
    if not _fresh(cache['aud'].get(k)):
        j = _audnexus(f'authors/{asin}', region)
        if j is None: return cache['aud'].get(k) or None
        cache['aud'][k] = {'t': int(time.time()), 'asin': asin, 'name': j.get('name') or '', 'description': j.get('description') or '', 'image': j.get('image') or ''}
    return cache['aud'][k]


def author_page(asin, cache, books):
    """F1674 ('Uschi Zietsch', 'Andreas Gruber': the American page of a German author is empty, audible.de has the text): an author page without a text is asked for in the shop of the books' language once more -
    audible.de with German books here, else audible.co.uk. The same author ID, so the same person. -> (record or None, True when a shop did not answer)."""
    r = aud_author(asin, cache)
    if r is None or r['description']: return r, r is None
    g = aud_author(asin, cache, 'de' if any(A.map_language(b.get('lang')) == 'German' for b in books) else 'uk')
    if g is None: return r, True
    if g['name'] and (not r['name'] or same_name(g['name'], r['name'])) and (g['description'] or g['image']): r = {**g, 'image': r['image'] or g['image']}
    return r, False


def book_author_asins(asin, lang, cache):
    """[(name, author ASIN)] of our own book's product (co-authors: AUTHOR_LINKS only knows single-author books)."""
    if not _fresh(cache['book'].get(asin)):
        j = _audnexus(f'books/{asin}', 'de' if A.map_language(lang) == 'German' else 'us')
        if j is None: return []
        cache['book'][asin] = {'t': int(time.time()), 'a': [[a.get('name'), a.get('asin')] for a in j.get('authors') or [] if a.get('asin')]}
    return cache['book'][asin]['a']


HC_Q = ('query($ids:[Int!]){ books(where:{id:{_in:$ids}}, limit:100){ id contributions{ contribution author{ id name bio canonical_id alternate_names '
        'identifiers image{ url } } } } }')


def hc_load(ids, cache, save=lambda: None):
    """The author records behind Hardcover book ids into cache['hc'] {book id: {'t', 'a': [{id, name, alt, bio, image, asins}]}}."""
    ids = sorted({int(i) for i in ids if not _fresh(cache['hc'].get(str(i)))})
    for n in range(0, len(ids), 50):
        if not A.HARDCOVER_ENABLED or A.HC_STATE.get('disabled'): return False
        _gap('hardcover', HC_GAP)
        d = E.hc_ask760(HC_Q, {'ids': ids[n:n + 50]}, wait=WAIT_429)
        if d is None: return False
        for b in d.get('books') or []: cache['hc'][str(b['id'])] = hc_slim(b)
        for i in ids[n:n + 50]: cache['hc'].setdefault(str(i), {'t': int(time.time()), 'a': []})
        if n % 250 == 0: save()
        if n % 500 == 0: logging.info(f"   👤 Hardcover authors: {min(n + 50, len(ids))}/{len(ids)} books")
    return True


def hc_slim(b):
    out = []
    for c in b.get('contributions') or []:
        a = (c or {}).get('author') or {}
        if not a.get('id') or c.get('contribution') not in (None, '', 'Author', 'Co-Author', 'Co-author'): continue
        out.append({'id': a['id'], 'canon': a.get('canonical_id'), 'name': a.get('name') or '', 'alt': [x for x in a.get('alternate_names') or [] if isinstance(x, str)],
                    'bio': a.get('bio') or '', 'image': (a.get('image') or {}).get('url') or '',
                    'asins': [x for x in (a.get('identifiers') or {}).get('audible') or [] if re.fullmatch(r'B0[A-Z0-9]{8}', str(x))]})
    return {'t': int(time.time()), 'a': out}


# --------------------------------------------------------------------------------------------------------------------- text
RE_LINK = re.compile(r"(?i)https?:|\bwww\.|\S+@\S+\.\w|(?<!\w)@\w{3,}|\b[\w-]+\.(?:com|net|org|de|co\.uk|io|blog|info|me|ca|us|at|ch|eu|tv|gg)\b")
RE_PROMO = re.compile(
    r"(?i)\b(?:facebook|instagram|twitter|tiktok|patreon|discord|bluesky|(?<!by )goodreads(?! (?:choice|best|award))|(?<!from the )newsletter|mailing list|book ?bub|follow (?:him|her|them|me|us)|sign up|subscribe|"
    r"join (?:him|her|them|me|us|my|his|the)\b[^.]{0,40}\b(?:list|group|club|community|page)|click (?:here|on|the)|free (?:e-?book|short story|novella|copy)|order (?:now|your|today)|available now|\bemailed at\b|"
    r"pre-?order|buy (?:now|it|the book)|look (?:out )?for\b[^.]{0,60}\b(?:next|new) |connect with|(?:visit|find|check out|check|contact|stalk|reach|learn more|more information|for more)\b[^.]{0,60}"
    r"\b(?:web ?site|online|blog|web ?page|home ?page|social media|page|author)|audiobooks? (?:by|narrated)|photo(?:graph)?(?: credit| by| ©|:)|follow the author|author photo|thanks? (?:you )?for (?:checking|visiting|stopping|looking)|click follow|\btext \w+ to \d+|exclusive content|sale alerts|now available(?! (?:as an?|in) )|via wikimedia commons|turn the page|if you (?:enjoyed|liked|loved)\b|read on for|(?<!people )(?<!readers )keep reading|\bhit follow\b|stay in the loop\b|\bwant (?:early|advance|advanced) access\b|^(?:interested in following|searching for more)\b|want a free|new to my work|\bfor faqs|my (?:amazon )?(?:author )?page|author (?:page|profile)|good places to start|out now|new release|besuchen sie|webseite|"
    r"folgen sie|mehr (?:informationen|über den autor)|weitere informationen)\b|©|\[source\]")
RE_PERSON = re.compile(
    r"(?i)\b(?:author|writer|novelist|storyteller|poet|playwright|journalist|professor|scientist|physicist|historian|biologist|philosopher|psychologist|economist|illustrator|"
    r"biographer|memoirist|essayist|humou?rist|dramatist|screenwriter|actor|actress|comedian|musician|singer|activist|politician|filmmaker|entrepreneur|mathematician|astronomer|engineer|physician|surgeon|anthropologist|archaeologist|curator|editor|born|raised|lives|lived|resides|grew up|graduat\w+|degree|studied|worked|career|pen name|pseudonym|husband|wife|married|writes|wrote|writing|he|she|his|her|they|i|my|"
    r"autorin?|schriftsteller(?:in)?|geboren|lebt|lebte|studier\w+|er|sie|arbeitet\w*)\b")
RE_ABBR = re.compile(r"(?:\b[A-Z]|\b(?:Mr|Mrs|Ms|Dr|Prof|St|Jr|Sr|vs|No|Nr|Vol|ca|geb|bzw|z\.\s?B|u\.\s?a|Ph\.?\s?D|U\.\s?S))\.$")


def sentences(t):
    out = []
    for s in re.split(r"(?<=[.!?…])(?=[\"”’')\]]*\s)", t):
        lead = re.match(r"[\"”’')\]]+(?=\s)", s)  # a closing quote belongs to the sentence before
        if lead and out: out[-1] += lead.group(0); s = s[lead.end():]
        s = s.strip()
        if not s: continue
        if out and RE_ABBR.search(out[-1]): out[-1] += ' ' + s
        else: out.append(s)
    return out


RE_ITEM = re.compile(r'(?:^|\s)(?:[-–•]\s?\d{1,2}\.\s*(?=[»„"“A-ZÄÖÜ]|$)|(?:(?<=[:;,.!?»«"“”)\]–-]\s)|^)\d{1,2}\.\s+(?=[»„“]))')
RE_WORKS = re.compile(r"(?:Here (?:are|is) (?:the |a list of )?[^.:]{3,70}\border\s*:|(?:Ongoing|Completed?|Upcoming|Current|Finished) Series\s*:|(?:Also|(?:Other|More) (?:books|titles|novels|works)) by [^.:]{3,40}:|(?:Weitere (?:Bücher|Titel|Romane|Werke)|Bisher erschienen)\b[^.:]{0,60}:)\s*(?=[A-ZÄÖÜ»„\"“'(-])")


def cut_lists(t):
    """F1763 ('Andreas Gruber': '... verfilmt. Alle Kurzgeschichten in einer 7-bändigen Werkausgabe im Luzifer-Verlag: - 1. »Northern Gothic« - 2. ... ermittelt in: - 1.'; 'Stephen Baxter': 'Here are the Destiny's Children novels in series order: ...'):
    a list of works is no life. The heading and its items go; what follows the last numbered item stays when it is a sentence about the person. 'His novels include A, B and C.' is a sentence and stays."""
    out, tail = [], ''
    for para in t.split('\n'):
        tail = ''; ms = list(RE_ITEM.finditer(para)); a = b = None
        if len(ms) >= 2 or ms and re.search(r':\s*$', para[:ms[0].start()]):
            a = ms[0].start(); b = ms[-1].end(); q = re.match(r'[»„"“][^«“”"]*[«“”"](?:\s*\([^)]*\))?\s*', para[b:]); b = b + q.end() if q else len(para)
            if re.search(r':\s*$', para[:a]): a = max((m.end() for m in re.finditer(r'(?:(?<!\d)[.!?]["”»«“]?|\d{4}\.)\s+(?=\S)', para[:a])), default=0)
        elif m := RE_WORKS.search(para):
            a, b = m.start(), len(para); q = re.search(r'\b(?:He|She|Er|Sie) (?:lives|is|was|has|lebt|ist|war|hat|wohnt)\b[^:]{8,}[.!?]["”]?\s*$', para[m.end():]); tail = ' ' + q[0].strip() if q else ''   # review: what is said about the person behind the list
        if a is not None:
            rest = para[b:].strip(); para = para[:a].rstrip() + (' ' + rest if re.match(r'[A-ZÄÖÜ][^:]{20,}[.!?]', rest) and RE_PERSON.search(rest) else tail)
        out.append(para)
    return '\n'.join(out)


RE_AWARD = re.compile(r'(?i)\b(?:winner|winning|award|prize|shortlisted|longlisted|finalist|best-?sell\w*|gewinner\w*|preis\w*)\b')


def award_line(t, name):
    """F1764 ('WINNER OF 2021 PEN HESSELL-TILTMAN PRIZE REBECCA WRAGG SYKES has been ...'): a line of praise in capitals in front of the name goes, the name gets its small letters back."""
    h = re.match(r"\s*(?:[A-Z][A-Z’'&-]+ |A ){2,8}(?=(?:I['’]m|I am|He|She|My|Hi|Hello|Hey)\b)", t)   # F1883 ('THE LATEST BOOK I'm Neil deGrasse Tyson, ...'): a heading ran into the text
    if h and not any(len(p) > 2 and p.upper() in h[0] for p in name.split()): t = t[h.end():]
    m = re.match(rf'([^a-zäöüß]{{8,160}}?)\b(?i:{re.escape(name)})(?=\W)', t)
    if not m or not RE_AWARD.search(m[1]) or re.search(r'[a-zäöüß]', m[1]): return t
    return name + t[m.end():]


# F1882: Audnexus cuts out everything that looks like an address, also dotted abbreviations ('Ph.D.', 'B.A.', 'D.C.', 'U.S.') and two sentences without a space between them ('alligator.Will'). Its own text still shows where:
# two spaces, a space before a comma, ', ,'. GAP marks the place while the text is cleaned.
GAP = '\x02'
_FUNC = frozenset("at on of for by with from to and or as in than including into like among over about across via is are was visit out called named see through between during und von mit bei für auf im zu".split())
_JOIN = frozenset("and with in of for on to or where who which that when und mit von".split())   # goes on after a name or a noun, whatever stood in between
_OWN = frozenset("a an the his her their my its our der dem den des".split())
RE_STUDY = re.compile(r"\b(?:Universit\w+|College|School|Institute|Polytechnic|Harvard|Yale|Princeton|Oxford|Cambridge|MIT|UCLA|UC|Tech|graduated|degrees?|studied)\b")
RE_ANEW = re.compile(r"(?:He|She|They|I|I['’](?:m|ve|d)|My|His|Her|Now|After|Formerly|Most recently|Find|When|Since|This|There)\b(?!['’]s\b)")
_INWARD = r"(?:depth|house|person|vitro|vivo|situ|part|between|line|joke|game|patient|flight|process|home|store|class)\b"   # review: 'an in depth study', 'an in house editor' is no lost degree
RE_HOLE = re.compile(rf"\b(?:the|a|an) (?:and|or|of|by|with|from|in)(?![\w'’-])(?! {_INWARD})|\b(?:by|of|for|with|from|among|including|an?|the) ,")
RE_GERMAN = re.compile(r"\b(?:und|der|die|das|ist|wurde|mit|ein|eine|von)\b")


def _plain(t): return re.sub(r'(?:, ?)+,', ',', re.sub(r'\s+,', ',', re.sub(r'\s+', ' ', t)))


def _gaps(raw):
    raw = re.sub(r'\s*\(\s*\)', '', html.unescape(html.unescape(str(raw or '')))).replace('\xa0', ' ')
    return raw, [m for m in re.finditer(r'(?<=[^\s.!?:(]) {2,}(?=\S)|(?<=\w) (?=,)|(?<=,) +(?=,)', raw)]


def regap(d, raws):
    """The places where the shop's text lost something, put back into the copy that ABS holds (its double spaces are gone): the two words before and behind agree. -> d as the shop spells it there."""
    out, at = _plain(html.unescape(html.unescape(d or '')).replace('\xa0', ' ')) if raws else d, {}
    for w in {m[0] for r in raws for m in RE_STARRED.finditer(str(r or ''))}: out = re.sub(rf"\b{w.replace('*', '')}\b", w, out)   # F1883
    for r in raws:
        raw, ms = _gaps(r)
        for m in ms:
            a, b = _plain(' '.join(raw[max(0, m.start() - 90):m.start()].split()[-2:])), ' '.join(raw[m.end():m.end() + 90].split()[:3])
            comma = b.startswith(','); j = _plain(f'{a} {b}'); i = out.find(j)
            if len(j) < 12 or i < 0: continue
            at[i + len(a.rstrip(',') if comma else a)] = ', ' if comma and a.endswith(',') else ' '
    for i in sorted(at, reverse=True): out = out[:i] + at[i] + out[i:]
    return out


def mark_commas(t):
    """Before S.brackets, which closes ' ,'."""
    t = re.sub(r'\s*\(\s*\)', '', t); t = re.sub(r',[ \t]+,', f', {GAP},', t); return re.sub(r'(?<=\w)[ \t]+,', f' {GAP},', t)


def mark(t):
    return re.sub(r'(?<=[^\s.!?:(])[ \t]{2,}(?=[^\s,\x02])', f' {GAP}', t)


# review: a sentence that leans on the one that went says something else without it ('he wrote for adults. [...] The result was The Book of Three', 'The rights have been sold in 50 countries')
RE_LEAN = re.compile(r"(?:The (?:result|rights|book|novel|story|series|film|same|latter|former|two|first|second)|This|That|These|Those|It|Its|And|But|So|Both|Such|Then|Also|However|There|Though|As a result|Plus|Das|Dies\w*|Es|Daraus|Dadurch|Damit|Doch|Und|Aber)\b(?![’'])")


def _degree(m): return f"{'a' if m[1] == 'an' else m[1]} degree {m[2]}"


def heal(s, name=''):
    """F1882: one sentence (GAP where something was cut out) -> the sentences that remain of it. Repaired is only what is certain: 'received his in philosophy' was a degree, 'in Washington, , with' is Washington, D.C., 'George Martin'
    is George R.R. Martin in his own text, 'an' before a consonant is 'a'. What is no sentence any more goes."""
    if len(name) > 2: s = re.sub(rf'\bWashington, ?{GAP}, (?={re.escape(name.split()[-1])}\b)', f'Washington, {GAP}I\x03 ', s)   # the end of the sentence went too
    s = re.sub(rf'(?<=[a-z], )Washington, ?{GAP},', 'Washington,', s)   # review: 'Spokane, Washington, [U.S.], ...' is the state
    s = re.sub(rf'\bWashington, ?{GAP},', 'Washington, D.C.,', s)
    if m := re.search(rf'(?<![a-z], )\bWashington, {GAP}(?={RE_ANEW.pattern})', s): return heal(s[:m.start()] + 'Washington, D.C.', name) + heal(s[m.end():].removeprefix('I\x03 '), name)
    parts = name.split(); english = not RE_GERMAN.search(s)
    if len(parts) > 1 and re.search(r'^\w+ (?:[A-Z]\.? ?)+', name): s = re.sub(rf'\b{re.escape(parts[0])} {GAP}{re.escape(parts[-1])}\b', name, s)
    s = re.sub(rf'\b(his|her|an?) {GAP}(?:and|or) {GAP}(?=degrees\b)', lambda m: '' if m[1][0] == 'a' else m[1] + ' ', s)
    if RE_STUDY.search(s) or re.search(rf'\b(?:has|holds|received|earned) an? {GAP}?in [a-z]', s):
        s = re.sub(rf'\b(his|her|my|an?) {GAP}(in|from|at)\b(?!-)(?! {_INWARD})', _degree, s)
        if english: s = re.sub(rf'\b(an?) (in|from)\b(?!-)(?! {_INWARD})', _degree, s); s = re.sub(r'\b(received|earned|awarded|completed) (his|her|my) (in|from)\b', r'\1 \2 degree \3', s)
    s = re.sub(rf'\bam {GAP}(?=in [A-ZÄÖÜ])', '', s); s = re.sub(rf'\bsuch as {GAP}, (?=[A-Z])', 'such as ', s)
    s = re.sub(rf'\b([Aa])n {GAP}(?=[A-Z][a-z]|[a-z])(?![aeiouAEIOU]|h(?:our|on))', rf'\1 {GAP}', s); s = re.sub(rf', {GAP}(?=(?:is|was|has|had)\b)', ' ', s)
    while m := re.search(rf' ?{GAP} ?', s):
        a, b = s[:m.start()].rstrip(), s[m.end():]; w = re.sub(r'^\W+', '', (a.split() or [''])[-1]); lw = w.lower(); nxt = re.match(r"[\w’'-]*", b)[0].lower()
        art, comma, low = lw in _OWN, b.startswith(','), bool(re.match(r'[a-zäöüß]', b)); end = not b or b[0] in '.;('
        if RE_ANEW.match(b) or not art and not a.endswith(',') and any(re.match(rf"{re.escape(p)} (?:currently |now )?(?:is|was|has|had|lives|writes|works|grew)\b", b) for p in {name, *parts} if len(p) > 2):   # the end of one sentence went with it
            whole = a.endswith(',') and len(a.split()) > 5 and not re.match(r'(?:When|If|As|After|While|Since|In|Although|Though|Before|At|On|By|For|With|To)\b', a)
            return (heal(a.rstrip(',') + '.', name) if whole else []) + heal(b, name)
        if art: bad = comma or end or nxt in _FUNC or nxt in _OWN
        elif lw in _FUNC: bad = comma or end or low
        elif a.endswith(','): bad = False
        elif comma: bad = bool(re.search(r'(?:^|[^A-Z\s]\s|[a-z] )[A-Z][a-z’-]+$', a) or re.search(r'\ban? \w+(?:ate|al|ive|ic|ous)$', a))   # 'the worlds of George , Robert Jordan', 'was an immediate , with'
        else: bad = low and nxt not in _JOIN and not nxt.startswith('bestsell')
        if bad: return []
        s = a + ('' if comma else ' ') + b
    return [] if english and RE_HOLE.search(s) else [s]


RE_STARRED = re.compile(r'(?<![\w*])[A-Za-z]{1,3}\*{1,4}[a-z]{1,7}(?:\*[a-z]{1,4})?(?![\w*])')


def clean_bio(text, most=MAX_BIO, name='', shop=False):
    """Plain text: no html, markdown, links, source notes, shop phrases or social-media lines; whole sentences, at most MAX_BIO letters.
    shop: True = Audnexus' text, whose double spaces show what it cut out (F1882); None = the damaged sentences stay (only to compare)."""
    t = str(text or '')
    if m := re.fullmatch(r'\s*\{"type":\s*"/type/text",\s*"value":\s*(".*")\}\s*', t, re.S):  # Open Library's wrapper
        try: t = json.loads(m.group(1))
        except ValueError: pass
    t = __import__('abs_series').unseen2230(html.unescape(html.unescape(t)))   # F2230
    t = re.sub(r'(?i)<br\s*/?>|</p>|</li>', '\n', t); t = re.sub(r'<[^>]+>', ' ', t); t = re.sub(r'(?i)\(\s*wikipedia\s*\)', ' ', t)
    t = re.sub(r'(?m)^\s*\[\d+\]:.*$', ' ', t)                                             # [1]: http://...
    t = re.sub(r'(?i)[\(\[]*\s*\[?\**\s*(?:source|quelle|photo(?:graph)?(?: credit| by)?)\**\s*[:\]][^\n]{0,200}$', ' ', t, flags=re.M)  # ([source][1]) / (Source: ...)
    t = re.sub(r'(?i)[-–—(]*\s*(?:from )?(?:the )?wikipedia[^\n.]{0,40}\)?\s*$', ' ', t.strip())
    t = re.sub(r'!?\[([^\]]*)\]\((?:[^)]*)\)', r'\1', t); t = re.sub(r'\[([^\]]*)\]\[\d+\]', r'\1', t); t = re.sub(r'\[\d+\]', '', t)
    t = re.sub(r'([(;,]\s*)\*\s*(?=(?:(?:um|ca\.|zwischen|vor|nach) )?(?:\d{1,2}\. ?(?:\w+|\d{1,2}\.) ?)?\d{4}\b)', '\\1\x01 ', t)   # F1762: the German sign for 'born', no markdown: 'Mariana Leky (* 12. Februar 1973 in Köln)'
    t = RE_STARRED.sub(lambda m: m[0].replace('*', '\x01'), t)   # F1883 ('How We F*cked It All Up'): one word with a star in it, no markdown
    t = re.sub(r'\*+|__+|(?m:^#+ )', '', t).replace('\x01', '*'); t = S.brackets(cut_lists(mark_commas(t) if shop else t))
    t = re.sub(r'\b(wurde|was born) (?:am|on) (?=in [A-Z])', r'\1 ', t)   # F1764 ('James A. Sullivan wurde am in West Point geboren'): the source lost the day
    t = re.sub(r'(?i)^\s*(?:(?:official |author )?bio(?:graphy)?\s*:|about the author:?(?=\s+[A-Z]))\s*', '', t)
    t = re.sub(r'(?:, and the|(?<=[a-z]),)[ \t]{2,}(?=(?:Visit|Find|Follow|Learn|To (?:find out|learn))\b)', '. ', t)   # review ('He lives in Canada, in Victoria,  To find out more visit'): only the lost word and the advert go
    t = re.sub(r'(?i)\b(at|on|via|visit|see|check out|site|website|blog|here|is)(:?)[ \t]{2,}(?=[A-Z])', r'\1\2 http: . ', t)  # Audnexus cuts addresses out: 'visit him at  John lives'
    t = re.sub(r'(?i)\b(visit|at)[ \t]{2,}(?=[a-z])', r'\1 http: ', t); t = re.sub(r'\(\s+(?=[^()]*\))', '(', t); t = re.sub(r'\(\s+(?=\w)', '', t)
    t = re.sub(r'\((?:[^()]*(?:https?:|www\.|\.com\b)[^()]*)\)', ' ', t)
    if shop: t = mark(t)
    keep = []; n_ = [len(re.findall(rf'\b(?i:{w})\b', t)) for w in ('he|his|him', 'she|her|hers')]; his, hers = n_[0] > 2 * n_[1], n_[1] > 2 * n_[0]
    for para in t.split('\n'):
        cut = lost = False
        for s in sentences(re.sub(r'\s+', ' ', para).strip()):
            cut = bool(RE_LINK.search(re.sub(r'(?i)(?<=#1 on )amazon\.com\b(?!/)|(?<=published by )tor\.com\b(?!/)', '', s)) or RE_PROMO.search(s) or cut and (re.match(r'[a-z]', s) or s.count(')') > s.count('(')))  # review: what followed a cut address goes with it ('and he tweets from.', 'for more!')
            if cut: continue
            if lost and (RE_LEAN.match(s) or re.match(r'He\b', s) and hers or re.match(r'She\b', s) and his): continue   # still about what went
            h = [s] if shop is None else heal(s, name); lost = not h; keep += h
    while len(keep) > 1 and not re.search(r"[.!?…][\"”’')\]]*$", keep[-1]): keep.pop()      # cut off / a dangling label
    while keep and re.search(r":[\"”’')\]]*$|(?:\.\.\.|…)$", keep[-1]): keep.pop()
    while len(keep) > 1 and sum(map(len, keep)) + len(keep) > most: keep.pop()
    t = re.sub(r'\s+([,;!?]|\.(?![.\w]))', r'\1', ' '.join(keep)).strip(); t = re.sub(r'(?:, ?)+,', ',', t)
    if t.startswith('"') and t.count('"') % 2: t = t[1:]
    if len(t) > 2 and t[0] == '"' and t[-1] == '"' and t.count('"') == 2: t = t[1:-1]
    return t.strip()


def shorter(t, n):
    """Whole sentences up to n letters, at least the first one."""
    out = ''
    for s in sentences(t):
        if out and len(out) + len(s) >= n: break
        out = f'{out} {s}'.strip()
    return out


def rough(raw, names):
    """The text lost its beginning (an advert, or the initials Audnexus drops: 'Rowling is the author'): another source's text goes first."""
    c = clean_bio(raw); head = _phrase(S.brackets(raw))[:25]   # review: a pronunciation is no lost beginning
    return not _phrase(c).startswith(head) or any(len(_toks(n)) > 1 and _phrase(c).startswith(_toks(n)[-1] + ' ') for n in names)


RE_ROLE = re.compile(r"(?<=[.!?”\"] )((?:[A-Z][\w.'’-]+ ){1,3}[A-Z][\w'’-]+) \((?:co-?)?(?:editor|illustrator|translator|narrator|consultant|photographer|foreword|introduction)\b[^()]{0,40}\)(?= [a-z])")


def named_start(t, name):
    """'Rowling is the author' -> 'J.K. Rowling is the author'; 'He was born' (the first sentence was an advert) -> 'Jane Doe was born'."""
    t = award_line(t, name); last = name.split()[-1]
    m = RE_ROLE.search(t)
    if m and not same_name(m[1], name) and last.lower() not in m[1].lower(): t = t[:m.start()].rstrip()   # review ('Adam lives in Ogden, Utah. Jeff Kirkham (editor/consultant) served ...'): the next person of the page
    ws = name.split(); caps = r"(?: [A-Z]\.)* ".join(re.escape(w.upper()) for w in ws)
    if len(ws) > 1 and (m := re.match(rf"((?:DR|PROF|SIR|DAME)\.? )?({caps})(?=[\s,’'])(?! AND [A-Z]| and [A-Z]{{2}})( (?:IS|WAS|HAS)\b)?", t)):   # F1883 ('JAMIE HOLMES IS a Future Tense Fellow'): capitals of the print
        t = (m[1] or '').title() + ' '.join(next((w for w in ws if w.upper() == x), x) for x in m[2].split()) + (m[3] or '').lower() + t[m.end():]
    if len(name.split()) > 1 and re.match(re.escape(last) + r"(?:\s+(?:is|was|has|had|lives|grew|became|writes|started)\b|’s|'s)", t): return name + t[len(last):]
    if re.match(r'(?:has|is|was|lives|writes)\s', t): return f'{name} {t}'
    return re.sub(r'^(?:He|She)\s+(?=[a-z])', lambda m: name + ' ', re.sub(r'^(?:His|Her)\s+(?=[a-z])', lambda m: name + ("’" if name.endswith('s') else "’s") + ' ', t))


def bio_fault(t, names):
    """Why a cleaned text is no usable biography ('' = fine)."""
    if len(re.findall(r'[^\W\d_]', t)) < 40: return 'text too short'
    tl = A.text_language(t)
    if tl not in ('English', 'German') and (tl or not re.search(r'(?i)\b(?:the|and|is|was|has|of|she|he|der|die|und|ist)\b', t)): return f'text is {tl or "in an unknown language"}'
    if len(t) > MAX_BIO * 1.4: return 'text is one endless sentence'
    from abs_series import fold_accents
    low = fold_accents(t).lower()
    named = any(w in low for n in names for w in _toks(n) if len(w) > 2)
    if not named and not re.search(r"(?i)\b(?:he|she|i|they|er|sie|ich|author|writer|novelist|humou?rist|physicist|historian|autorin?)\b", t): return 'text names neither the author nor a person'
    if not RE_PERSON.search(t): return 'text describes no person'
    if re.match(r"[^.]{3,60}\b(?:is|tells|follows)\s+(?:a|an|the)\s+(?:\w+\s+){0,3}(?:story|tale|novel|series|book|saga)\b(?!\s+(?:writer|author|illustrator|artist|editor|critic|reviewer)s?\b)", t): return 'text describes a book'
    return ''


def _phrase(t):
    from abs_series import fold_accents
    return ' '.join(re.findall(r'[a-z0-9]+', fold_accents(html.unescape(str(t or ''))).lower().replace("'", '').replace('’', '')))


def names_our_book(text, phrases):
    """The text names a title / series we own by this author (phrases: owned_phrases)."""
    t = f' {_phrase(text)} '
    return next((p for p in phrases if f' {p} ' in t), '')


RE_WRITER = re.compile(r"(?i)\b(?:author|co-?author\w*|writer|writes|wrote|writing|written|novel\w*|books?|fiction|fantasy|litrpg|stor(?:y|ies|yteller|ytelling)|poet|journalist|"
                       r"bestsell\w*|best-selling|publish\w*|autorin?|schriftsteller\w*|roman\w*|bücher\w*|buch)\b")
# F1675 ('Paul Davies is an internationally acclaimed physicist', 'Ian Morris is an archaeologist and historian': refused as namesakes, because 'physicist' is not the word 'physics' of the genre): the profession fits the
# subject of our books. Only these pairs - the veterinarian Frank Verstraete still has nothing to do with quantum physics.
SUBJECTS = [(re.compile(a, re.I), re.compile(b, re.I)) for a, b in (
    (r'\b(?:astro)?physicist|\bcosmologist|\bastronomer|\bastrobiolog', r'\b(?:astro)?physics|\bphysik|cosmolog|astronom|\buniverse|\bquantum|\bouter space|\bextraterrestrial'), (r'\bhistorian|\barch(?:a)?eologist|\bprofessor of (?:\w+ ){0,2}history', r'\bhistory\b|\barch(?:a)?eolog|\bancient\b'),
    (r'\bpsycholog|\bneuroscien|\bpsychiatr', r'\bpsycholog|\bneuroscien|\bbrain\b'), (r'\beconomist|\bprofessor of economics', r'\beconom'), (r'\b(?:micro|evolutionary )?biologist|\bzoologist|\bbotanist|\becologist', r'\bbiolog|\bevolution|\bzoolog|\bbotan|\becolog'),
    (r'\bphilosopher', r'\bphilosoph'), (r'\bmathematician', r'\bmath'))]
_COMMON = frozenset("about after again their there these those which while where would could should being before other through under between because during first second years "
                    "world great history book books novel series story stories author writer writing lives living wrote written published publisher bestselling times york university "
                    "every never everything people human science english american british family children wife husband currently including several".split())


def _content(t): return {w[:7] for w in _phrase(t).split() if len(w) >= 5 and w not in _COMMON}


def supported(text, books, phrases, fiction):
    """A single proof is not enough: Audible linked 'Why Nobody Understands Quantum Physics' to a VETERINARIAN Frank Verstraete. The text must
    name one of our books, share a subject word with their titles / genres, or (novels only) speak of a writer."""
    if names_our_book(text, phrases) or (fiction and RE_WRITER.search(text)): return True
    subj = set().union(*(_content(f"{b['title']} {b.get('series') or ''} {' '.join(b.get('genres') or [])}") for b in books)) if books else set()
    if subj & _content(text): return True
    what = ' '.join(f"{b['title']} {' '.join(b.get('genres') or [])}" for b in books)
    return any(a.search(text or '') and b.search(what) for a, b in SUBJECTS)


def texts_agree(a, b, names, strict=False):
    """Two biographies of one person share distinctive words (Hardcover's Chris Harris is from Birmingham, the page it links to a Canadian)."""
    own = {w[:7] for n in names for w in _toks(n)}
    return len((_content(a) & _content(b)) - own) >= 2 or not strict and min(len(_content(a)), len(_content(b))) < 12


def _words(t): return {w[:9] for w in _phrase(t).split() if len(w) >= 4 and w not in _COMMON}


_SEEN = {'df': None, 'n': 0}  # in how many of the kept biographies a word stands


def count_words(cache):
    texts = {_phrase(r.get('description'))[:4000] for r in cache['aud'].values()} | {_phrase(r.get('bio'))[:4000] for b in cache['hc'].values() for r in b.get('a') or []}
    _SEEN.update(df=Counter(w for t in texts if t for w in _words(t)), n=len(texts))


def same_story(a, b, names):
    """F1670: a proven biography and the text of an unproven page tell the same life: they share three words hardly any other biography has ('warhammer', 'nottingham', 'surveying'); how rare a word is, the kept biographies
    themselves say (in at most 1 of 200). Counted 2026-12-25 on 967 texts: 278 of 504 true pairs, 10 of 60,000 pairs of two authors; 'three uncommon words' without the count joined 4,058 of 40,000. The name fits besides.
    Under 200 kept texts nothing is proven this way. (texts_agree only refuses a contradiction.)"""
    if _SEEN['df'] is None or _SEEN['n'] < 200: return False
    return sum(_SEEN['df'][w] <= max(3, _SEEN['n'] // 200) for w in (_words(a) & _words(b)) - {w[:9] for n in names for w in _toks(n)}) >= 3


def owned_phrases(books, names):
    out, nm = set(), {w for n in names for w in _toks(n)}
    for b in books:
        for p in [b['title'], re.split(r'[:(–]', b['title'] or '')[0]] + [re.sub(r'\s*#[\d.,–-]+$', '', s) for s in re.split(r',\s+', b.get('series') or '')]:
            p = re.sub(r'^(?:the|a|an|der|die|das) ', '', _phrase(p))
            if (len(p.split()) >= 2 and len(p) >= 8 or len(p) >= 7) and not set(p.split()) <= nm: out.add(p)
    return sorted(out, key=len, reverse=True)


RE_DE_NATIVE = re.compile(r"(?i)\b(?:german|austrian|swiss|germany|austria|switzerland|berlin|munich|vienna|hamburg|cologne|deutsch\w*|österreich\w*|schweiz\w*|münchen|wien|köln)\b")
RE_EN_NATIVE = re.compile(r"(?i)^.{0,160}\b(?:british|english|american|irish|scottish|anglo-irish)\b")


def writes_german(books, texts):
    """German books on our shelf AND a biography that places the person in a German-speaking country (Mark Twain in German is no such case)."""
    n = Counter(A.map_language(b.get('lang')) for b in books)
    if not n['German'] or n['German'] < 0.3 * sum(n.values()): return False
    return any(RE_DE_NATIVE.search(t or '') and not (RE_EN_NATIVE.search(t or '') and not RE_DE_NATIVE.search((t or '')[:200])) for t in texts)


# ------------------------------------------------------------------------------------------------------------------ picture
def image_fault(data, covers=(), side=MIN_SIDE):
    """Why a picture is no usable portrait ('' = fine). Sees: unreadable / tiny / banner formats, flat pictures (logo, silhouette, lettering)
    and our own book covers. Does NOT see: another person, a landscape photo, a drawn avatar, the cover of a book we do not own."""
    if not data: return 'picture not loaded'
    if not (data[:3] == b'\xff\xd8\xff' or data[:8] == b'\x89PNG\r\n\x1a\n' or (data[:4] == b'RIFF' and data[8:12] == b'WEBP')): return 'no jpg / png / webp'
    im = E._img750(data)
    if im is None: return 'picture not readable'
    w, h = im.size
    if min(w, h) < side: return f'picture too small ({w}x{h})'
    if not 0.45 <= w / h <= 2.2: return f'banner format ({w}x{h})'
    if flat_picture(im): return 'logo / placeholder (flat picture)'
    if covers:
        x = E.dhash763(data)
        if any(c is not None and bin(x ^ c).count('1') <= 40 for c in covers): return 'one of our book covers'
    return ''


def flat_picture(im):
    """A logo / silhouette / lettering has few grey levels and hard steps; a photo - also one on a white ground - has soft shades everywhere."""
    g = im.convert('L').resize((96, 96)); px = list(g.getdata()); n = Counter(px)
    top = sum(c for _, c in n.most_common(6)) / len(px)  # share of the six commonest grey levels
    return top >= 0.80 or len([1 for c in n.values() if c >= 3]) < 40


def fetch_image(url, cache, covers=(), side=MIN_SIDE):
    """-> cache entry {'why', 'sha', 'w'} of a picture address."""
    k = url if side == MIN_SIDE else f'{url}#{side}'
    e = cache['img'].get(k)
    if e and (_fresh(e) or not e['why']): return e
    import requests
    wm = url.startswith(WM_HOSTS)
    if wm and WM_STOP: return {'why': 'picture not loaded (Wikimedia refused another one in this run)', 'again': 1}
    _gap('wikimedia' if wm else 'img', 2 if wm else 0.35)
    try:
        r = requests.get(url, headers={'User-Agent': 'abs-ratings/1.0 (audiobook metadata tool)'}, timeout=60)
        if wm and r.status_code in (403, 429) or r.status_code >= 500 or r.status_code == 429:
            if wm: WM_STOP.add(1)
            return {'why': f'picture not loaded (HTTP {r.status_code})', 'again': 1}
        data = r.content if r.status_code == 200 else b''
    except requests.RequestException: return {'why': 'picture not loaded', 'again': 1}
    if os.getenv('AUTHOR_META_KEEP') and data:
        os.makedirs(_file('img'), exist_ok=True)
        with open(os.path.join(_file('img'), hashlib.sha1(url.encode()).hexdigest()), 'wb') as f: f.write(data)
    try: import PIL  # noqa: F401
    except ImportError: return {'why': 'picture not checked (Pillow is missing)', 'again': 1}
    im = E._img750(data) if data else None
    cache['img'][k] = {'t': int(time.time()), 'why': image_fault(data, covers, side) or lettered(data), 'sha': hashlib.sha1(data).hexdigest(), **({'px': im.size[0] * im.size[1]} if im is not None else {})}   # px: F2341
    return cache['img'][k]


def lettered(data):
    """F1684: a book cover we do not own, or a logo with words ('JF Brink', 'Harmon Cooper', 'Craig Alanson'): two big lines of lettering in the middle of the picture. Read by the reader of the covers (cover_text.py); counted on the
    1,699 photos of 2026-12-21: 14 hits, all covers or logos - 'Christopher Hitchens' with 'Author: ... Photo Credit: ...' below him is none. Without the reader nothing is said."""
    try:
        import cover_text
        lines = (cover_text.examine(data) or {}).get('x') or []
        n = sum(x[1] >= 85 and abs(x[2] - 500) <= 60 and x[4] >= 33 and len(re.findall(r'[^\W\d_]', x[0])) >= 3 and not re.search(r'(?i)\b(?:photo|foto|author|credit|courtesy|copyright)|©', x[0]) for x in lines)
    except Exception as e: logging.debug(f'   👤 Lettering of a photo not read ({type(e).__name__}: {e})'); return ''
    return 'a book cover or logo (lettering)' if n >= 2 else ''


def nearly_big(why):
    """F1676 (41 of 540 missing photos, 'Frederick Forsyth' 172x315): a small portrait, at least 150 x 200."""
    m = re.fullmatch(r'picture too small \((\d+)x(\d+)\)', why or '')
    return bool(m) and min(int(m[1]), int(m[2])) >= SMALL_SIDE and max(int(m[1]), int(m[2])) >= MIN_SIDE


def foreign_pictures(plans, cache):
    """One picture at two DIFFERENT people is a placeholder of the shop ('Patrick deWitt', 'Okina Baba' and 'Sean Stewart'), also when the other one is not looked at in this run. F1677: two spellings of one person ('Erich M. Remarque' /
    'Erich Maria Remarque') or two names with one author page (Plum Parrot = MC Gallup) are no two people; two people of the same name (David Mitchell) are. -> the refused hashes."""
    sha, by = lambda u: (cache['img'].get(u) or {}).get('sha') if u else None, defaultdict(list)
    for r in cache['aud'].values():
        if s := sha(r.get('image')): by[s].append((r['name'], r['asin'], False))
    for b in cache['hc'].values():
        for r in b.get('a') or []:
            if s := sha(r.get('image')): by[s].append((r['name'], '', False))
    for p, pl in plans:
        if s := sha(pl['image']): by[s] += [(p['names'][0], pl['asin'], p['split'] or bool(p.get('apart')))]
    return {s for s, v in by.items() if any(same_name(a[0], b[0]) and a[2] and b[2] or not same_name(a[0], b[0]) and not (a[1] and a[1] == b[1]) for i, a in enumerate(v) for b in v[i + 1:])}


# ----------------------------------------------------------------------------------------------------------------- identity
def group_people(objs):
    """[{'names', 'objs': [(lib, author)], 'books'}] - one entry per person; a name whose library objects lead to DIFFERENT Hardcover people
    (both with a bio / picture / author ID and no common ID) becomes one entry per object."""
    by = defaultdict(list)
    for o in objs: by[key_of(o['a']['name'])].append(o)
    out = []
    for os_ in by.values():
        sets = [people_ids(o['hc']) for o in os_ if people_ids(o['hc'])]
        split = len(os_) > 1 and any(not (x & y) for i, x in enumerate(sets) for y in sets[i + 1:])
        for grp in ([[o] for o in os_] if split else [os_]):
            out.append({'objs': grp, 'names': list(dict.fromkeys(o['a']['name'] for o in grp)), 'books': [b for o in grp for b in o['books']],
                        'hc': list({r['id']: r for o in grp for r in o['hc']}.values()), 'split': split})
    return out


def people_ids(recs):
    return {f"h{r['canon'] or r['id']}" for r in recs if r['bio'] or r['image'] or r['asins']} | {i for r in recs for i in r['asins']}


def two_people(recs):
    """Hardcover's records behind ONE author object are different people."""
    rs = [people_ids([r]) for r in recs if people_ids([r])]
    return any(not (x & y) for i, x in enumerate(rs) for y in rs[i + 1:])


def hc_records(name, hc_ids, cache):
    """Hardcover's author records with this name behind our books; the exact name first, an alias ('Robert Galbraith' for J.K. Rowling)
    only when no book shows the name itself."""
    recs = {a['id']: a for i in hc_ids for a in (cache['hc'].get(str(i)) or {}).get('a') or []}.values()
    own = [r for r in recs if key_of(r['name']) == key_of(name)] or [r for r in recs if same_name(r['name'], name)]
    return own or [r for r in recs if key_of(name) in {key_of(x) for x in r['alt']}]


def plan_person(p, links, cache, block):
    """-> {'bio', 'bio_src', 'image', 'image_src', 'asin', 'why_bio', 'why_image', 'wrong': [ABS author ids with somebody else's data]}."""
    names, out = p['names'], {'bio': '', 'bio_src': '', 'image': '', 'image_src': '', 'asin': '', 'why_bio': '', 'why_image': '', 'wrong': {}}
    if any(two_people([r for r in o['hc']]) for o in p['objs']):
        out['why_bio'] = out['why_image'] = 'two different people with this name wrote our books'; return out
    phrases = owned_phrases(p['books'], names)
    prod = [] if p['split'] or p.get('apart') else sorted({i for n in names for i in links.get(key_of(n), ())})
    hc_ids = [i for r in p['hc'] for i in r['asins']]
    if not prod:  # F1670: also beside an ID only Hardcover knows ('Chris Harris': Hardcover names a Canadian's page, the product the right one)
        for b in [b for b in p['books'] if b.get('asin')][:2]:
            prod += [i for n, i in book_author_asins(b['asin'], b.get('lang'), cache) if any(same_name(n, x) for x in names) and i not in prod]
    alias = {key_of(x) for r in p['hc'] for x in r['alt'] + [r['name']]}
    held = {o['a']['asin'] for o in p['objs'] if o['a'].get('asin')}
    recs, noted, clash = [], [], False  # (source, record)
    wiki, own = p.get('wiki') or {}, p.get('own') or []; ol = p.get('ol') or {}   # F2482
    named = set(wiki.get('az') or ()) | set(ol.get('az') or ())   # F2484 ('Diane Setterfield'): Wikidata (P4862) and Open Library keep Amazon's author ID of the person our book led to; it is the ID of the Audible page
    if p.get('wiki', {}) is None: out['again'] = 1  # no (complete) answer of Wikidata / Wikipedia
    proofs = [x for x in [h['bio'] for h in p['hc']] + own + [wiki.get('ten'), wiki.get('tde'), ol.get('bio')] if x]
    known = lambda t: bool(t) and (bool(names_our_book(t, phrases)) or any(same_story(t, x, names) for x in proofs))
    sure = lambda t: bool(t) and (' ' in names_our_book(t, phrases) or any(same_story(t, x, names) for x in proofs))  # review: one word ('Kindred', 'Inferno') does not outweigh a witness who says something else
    fiction = not any(b.get('nf') for b in p['books'])
    for i in sorted(set(prod) | set(hc_ids) | held | named, key=lambda i: (-((i in prod) + (i in hc_ids)), i not in prod, i not in held, i)):
        r, silent = author_page(i, cache, p['books'])
        if silent: out['again'] = 1
        if r is None: noted.append('Audnexus gave no answer'); continue
        if not r['name']: noted.append('Audible author page is gone'); continue
        if blocked(block, names, 'asin', i):  # looked at by hand: a namesake ('Robert Jordan' of Online Access)
            noted.append('author ID of a namesake (refused by hand)')
            for o in p['objs']:
                if o['a'].get('asin') == i: out['wrong'][o['a']['id']] = r
            continue
        # a pen name / nickname page: its text begins with our author's full name ('Nobody103, aka Domagoj Kurmaić', 'Rick Yancey' = Richard)
        intro = any(len(_toks(n)) > 1 and f' {_phrase(n)} ' in f" {_phrase(r['description'][:70])} " for n in names)
        fits = any(same_name(r['name'], n) for n in names) or intro or ((i in prod or i in hc_ids) and key_of(r['name']) in alias) or (i in prod or i in hc_ids or i in named) and str(r['name']).replace(' ', '') in {x.replace(' ', '') for x in wiki.get('n') or ()}
        if not fits:
            noted.append(f"author ID belongs to '{r['name']}'")
            for o in p['objs']:  # ABS' name match took somebody else: no book and no pen name (Hardcover) ties this ID to our author
                if o['a'].get('asin') == i and i not in prod and i not in hc_ids and i not in named and key_of(r['name']) not in alias: out['wrong'][o['a']['id']] = r
            continue
        src = 'product+hardcover' if i in prod and i in hc_ids else 'product' if i in prod else 'hardcover-id' if i in hc_ids else ''
        if i in named and src != 'product+hardcover': src = 'author ID at Wikidata'
        if not src:
            if not known(r['description']): noted.append('the author ID in ABS is not confirmed by a book'); continue
            src = 'text names our book' if names_our_book(r['description'], phrases) else 'text agrees with a proven one'
        if src in ('product', 'hardcover-id') and not sure(r['description']):  # F1670: 'Ken Follett', 'Taylor Branch': the page names our book, Hardcover's short text only has other words
            other = next((w for w, t in [('Hardcover', h['bio']) for h in p['hc']] + [('Wikipedia', wiki.get('ten')), ('Wikipedia', wiki.get('tde')), *[('the e-book', t) for t in own]] if t and r['description'] and A.text_language(t) == A.text_language(r['description']) and not texts_agree(r['description'], t, names, w == 'Wikipedia')), '')  # the article is long and gives a text and a picture itself: a short page has to agree with it
            if other:
                noted.append(f'Audible and {other} describe different people'); clash = True; continue
        if src in ('product', 'hardcover-id') and not known(r['description']):
            if prod and hc_ids and (src == 'product' or not any(h['bio'] for h in p['hc'])):  # review ('John Williams': the shop shows a man from Kentucky at 'Stoner', Hardcover names another page): two sources, two pages, and nothing on this one speaks of our books
                noted.append('the product and Hardcover name different author pages (namesake?)'); continue
            if src == 'product' and not r['description'] and r['image'] and key_of(r['name']) in {key_of(n) for n in names} and len(prod) == 1 and len({_phrase(b['title']) for b in p['books'] if b.get('asin')}) >= MANY:
                recs.append((f'product of {MANY}+ books', r)); continue  # F1673 ('James E. Wisher', 14 audiobooks): no text to compare, but the shop itself shows this page at every one of them; a namesake was only ever seen at a single book
            if not supported(r['description'], p['books'], phrases, fiction):
                noted.append('nothing on the Audible author page fits our books (namesake?)' if r['description'] else 'the Audible author page has no text to check it against our books'); continue
            if src == 'product': out['weak'] = 1  # F1679: only the shop's link and 'he writes' speak for it: more_sources() lets Wikidata and the e-book contradict ('John Williams' of 'Stoner' and one from Kentucky)
        recs.append((src, r))
    texts = [(s, r['description']) for s, r in recs if r['description']] + [('hardcover', r['bio']) for r in p['hc'] if r['bio']]
    proven = {r['asin'] for _, r in recs}
    for o in p['objs']:  # the person's text in another library
        d = o['a'].get('description')
        if d and o['a']['id'] not in out['wrong'] and (o['a'].get('asin') in proven or names_our_book(d, phrases)): texts.append(('twin', d))
    texts += [('e-book', t) for t in own]
    if wiki.get('q') and any(_phrase(t).find(_toks(n)[-1]) >= 0 for t in (wiki.get('ten'), wiki.get('tde')) if t for n in names if _toks(n)):  # a pen name has to stand in the article
        texts += [('wikipedia', wiki[k]) for k in ('ten', 'tde') if wiki.get(k) and (k == 'ten' or any(A.map_language(b.get('lang')) == 'German' for b in p['books']))]
    if ol.get('bio'): texts.append(('open library', ol['bio']))
    raws = [r['description'] for _, r in recs if r['description']] + [x for n in names for x in shop_raws({'name': n}, cache)]
    texts = [(s, S.RE_GLUED.sub(r'\1 ', regap(t, raws)) if s == 'twin' and not t.rstrip().endswith(S.WIKI) else t) for s, t in texts]
    shop = lambda s: s not in ('hardcover', 'e-book', 'wikipedia', 'open library')
    german = bool(texts) and writes_german(p['books'], [t for _, t in texts])
    if german:
        for s, r in recs:
            g = aud_author(r['asin'], cache, 'de')
            if g and g['description'] and any(same_name(g['name'], n) for n in names): texts.insert(0, (s + ' (German)', g['description']))
    whole = max((len(clean_bio(t)) for s, t in texts if not shop(s) and not bio_fault(clean_bio(t), names)), default=0)
    hurt = lambda s, t: shop(s) and (h := clean_bio(t, name=names[0], shop=True)) != clean_bio(t, shop=None) and 5 * whole >= 3 * len(h)   # F1882 ('Jamie Holmes'): 'He holds an from Columbia' beside the e-book's 'He holds an MIA from Columbia'; review ('Madeline Miller'): not for a text half as long ('Circe will be published in April 2018')
    texts.sort(key=lambda x: ((A.text_language(x[1]) == 'German') != german, rough(x[1], names), hurt(*x)))  # review: the German edition's page about an English author only when there is no English text
    faults = []
    for s, t in texts:
        note, t = t.rstrip().endswith(S.WIKI) or s == 'wikipedia', t.replace(S.WIKI, '')
        c = named_start(clean_bio(t, name=names[0], shop=shop(s) and not note), names[0]); f = bio_fault(c, names) or blocked(block, names, 'bio', c)
        if note and not f: c = f'{shorter(c, MAX_WIKI)} {S.WIKI}'  # the licence asks for the source, also at the twin
        if f: faults.append(f"{s}: {f}"); continue
        out['bio'], out['bio_src'] = c, s; break
    pics = [(s, r['image'], r['asin']) for s, r in recs if r['image']] + [('hardcover', r['image'], '') for r in p['hc'] if r['image'] and not clash] + ([(f"wikimedia commons: {wiki.get('lic')}", wiki['url'], '')] if wiki.get('url') else [])
    ifaults, covers, small = [], None, []
    for s, u, _ in pics:
        if f := blocked(block, names, 'image', u) or refused_by_abs(cache, u): ifaults.append(f"{s.split(':')[0]}: {f}"); continue
        if covers is None: covers = own_covers(p['books']) if u not in cache['img'] else ()
        e = fetch_image(u, cache, covers)
        if e.get('again'): out['again'] = 1
        if e['why'] == 'no jpg / png / webp' and (j_ := as_jpeg1300(u)): u = j_; e = fetch_image(u, cache, covers)  # F1676 ('Hannah Kaner'): Hardcover's picture service gives the same photo as JPEG
        if e.get('again'): out['again'] = 1
        if e['why']: ifaults.append(f"{s.split(':')[0]}: {e['why']}"); small += [(s, u)] * nearly_big(e['why']); continue
        out['image'], out['image_src'] = u, s; break
    if not out['image']:
        for s, u in small:  # F1676: nothing bigger anywhere
            e = fetch_image(u, cache, own_covers(p['books']), side=SMALL_SIDE)
            if e.get('again'): out['again'] = 1
            if not e['why']: out['image'], out['image_src'] = u, s + ' (small)'; break
    if not out['image'] and wiki.get('why'): ifaults.append(f"wikimedia commons: {wiki['why']}")
    out['asin'] = next((r['asin'] for s, r in recs if r['description'] or r['image']), '')
    base = '; '.join(dict.fromkeys(noted)) or ('' if recs or p['hc'] else 'no proven record (no Audible product, no Hardcover match with this name)')
    if not out['bio']: out['why_bio'] = '; '.join(faults) or base or 'the proven records have no biography'
    if not out['image']: out['why_image'] = '; '.join(ifaults) or base or 'the proven records have no photo'
    return out


def blocked(block, names, kind, value):
    """author_meta_block.json {name: {'image': [address | '*'], 'bio': [text start | '*'], 'asin': [namesake's author ID]}} - looked at by hand and refused."""
    for n in names:
        for x in (block.get(n) or {}).get(kind) or []:
            if x == '*' or value == x or (kind == 'bio' and value.startswith(x)): return 'refused by hand'
    return ''


def own_covers(books):
    """Difference hashes of our covers of this author (at most 6)."""
    out = []
    for b in books[:6]:
        try: r = A.abs_session.get(f"{A.ABS_URL}/api/items/{b['id']}/cover", params={'raw': 1}, timeout=30); out.append(E.dhash763(r.content) if r.status_code == 200 else None)
        except Exception: pass
    return out


# ------------------------------------------------------------------------------------------------------------------- writes
FIELDS = {'author_description': 'description', 'author_asin': 'asin', 'author_image': 'image'}
_norm = lambda t: re.sub(r'\s+', ' ', html.unescape(str(t or ''))).strip()


def undone(aid, field):
    """You undid this field of this author: never written again."""
    return any(f'|author:{aid}|{field}|' in str(x) for x in A._undone_ids())


def refused_by_abs(cache, url):
    e = (cache.get('noabs') or {}).get(url) or {}
    return 'ABS could not load the picture (tried again later)' if e and time.time() - e['t'] < NO_ABS[min(e['n'], len(NO_ABS)) - 1] * 86400 else ''


def as_jpeg1300(url):
    """F1300 (runs 2026-12-23 / 24, Robert Jordan and five more: 'Invalid content type "application/octet-stream"'): photos uploaded to Hardcover are served without their type, ABS refuses them.
    Hardcover's own picture service delivers the same photo as JPEG. -> address, '' for any other host."""
    return f'https://img.hardcover.app/enlarge?url={url}&width=600&type=jpeg' if re.fullmatch(r'https://assets\.hardcover\.app/[\w./-]+', str(url or '')) else ''


_WROTE = {}                # F1881: {(author id, field): the last value in the journal, (author id, field, 'ts'): when}, read once a run


def wrote(aid, field):
    """The last value this tool wrote into this field of this author ('' = none, or taken away)."""
    if 'read' not in _WROTE:
        from abs_series import journal_lines
        _WROTE['read'] = 1
        try:
            for x in journal_lines(A.CHANGES_FILE, '"source": "authors773'):
                try: j = json.loads(x)
                except ValueError: continue
                if j.get('field') in FIELDS and not j.get('dry_run'): i = str(j.get('item'))[7:]; _WROTE[i, j['field']] = j.get('new') or ''; _WROTE[i, j['field'], 'ts'] = j.get('ts') or ''
        except (OSError, AttributeError): pass
    return _WROTE.get((aid, field), '')


HELD = {'author_description': ('description', '_bad_text'), 'author_image': ('imagePath', '_bad_image'), 'author_asin': ('asin',)}


def same2480(field, held, new):
    """F2480 ('Ryan Cahill', 'Ellen Datlow'): what ABS holds can still be our last value in ABS' own spelling. Another text (the shop's page, loaded by ABS over ours) is not: the guard of F1881 refused the good text, the damaged one
    was taken away and the next look was 90 days off. A photo or ID says nothing here (ABS shows only its own path)."""
    if field != 'author_description' or held is True: return True
    a, b = _phrase(held), _phrase(new); return a[:80] == b[:80] or a[-80:] == b[-80:]


def yours(a, cache):
    """Review of F2480: the text in ABS is the owner's: we wrote one here before, and this is neither ours nor a page of the shop (ABS loads one by itself). It stays, also when the author ID beside it is somebody else's."""
    d, last = a.get('description'), wrote(a['id'], 'author_description')
    words = lambda t: _phrase(re.sub(r'<[^>]+>', ' ', html.unescape(t)))
    return bool(d and last) and words(d) not in {words(t) for t in (last, *shop_raws(a, cache))}


def taken(a, field):
    """Second review of F1881: the field is empty in ABS although the last thing in it was ours: you took it away, and no other text or photo comes in its place either. Not so when ABS' own stamp of the author is OLDER than our write
    (a restored backup of ABS): then it was lost, and the value comes back. Every change in ABS, yours too, makes the stamp newer."""
    if any(a.get(k) for k in HELD[field]) or not wrote(a['id'], field): return False
    try: return not float(a['updatedAt']) / 1000 < datetime.fromisoformat(_WROTE[a['id'], field, 'ts']).timestamp() - 120
    except (KeyError, TypeError, ValueError): return True


def restored(a):
    """A text or photo of ours that ABS has lost (see taken): asked for at once, not after the 30 days of a finished author."""
    return any(not a.get(HELD[f][0]) and wrote(a['id'], f) and not taken(a, f) for f in ('author_description', 'author_image'))


def write_author(lib, a, field, new, source, old=None):
    """The ONLY way this step writes to ABS: one field of one author object, journaled (item 'author:<id>'; abs_undo puts 'old' back: the old
    text / ID, or the picture removed / loaded again from 'old'). DRY_RUN: only the planned-changes file. -> True when ABS has the value."""
    if undone(a['id'], field): return False
    if new and taken(a, field): logging.debug(f"   👤 '{a['name']}': {field} was taken away by you - stays empty"); return False
    if new and any(a.get(k) and same2480(field, a[k], new) for k in HELD[field]) and _norm(wrote(a['id'], field)) == _norm(new):   # F1881: never the same value twice in a row: ABS keeps it in its own spelling ('&amp;')
        logging.debug(f"   👤 '{a['name']}': {field} is the value written last time - not written again"); return False
    wm = field == 'author_image' and str(new or '').startswith(WM_HOSTS)
    if wm and WM_STOP and not A.DRY_RUN: FAILED.add(a['id']); return False
    if not A.DRY_RUN:
        A.scan_gate()
        url = f"{A.ABS_URL}/api/authors/{a['id']}"
        try:
            if field == 'author_image' and not new: r = A.abs_session.delete(f'{url}/image', timeout=60)
            elif field == 'author_image':
                for n_ in range(2 if wm else 4):  # first live run: ABS' own download failed to connect now and then ('Unknown error') - the same address worked seconds later
                    if n_: time.sleep(PHOTO_WAIT * n_)
                    r = A.abs_session.post(f'{url}/image', json={'url': new}, timeout=120)
                    if r.status_code == 200 or 'content type' in r.text.lower(): break
                if r.status_code != 200 and 'content type' in r.text.lower() and (as_ := as_jpeg1300(new)): r = A.abs_session.post(f'{url}/image', json={'url': as_}, timeout=120)
            else: r = A.abs_session.patch(url, json={FIELDS[field]: new}, timeout=60)
            got = (r.json() or {}).get('author') or {} if r.status_code == 200 else {}
            err = '' if got else f'HTTP {r.status_code}: {r.text[:150]}'
        except Exception as e:  # a late answer: read back once, so that a taken write is never without journal
            err = type(e).__name__
            try: got = A.abs_session.get(url, timeout=30).json() or {}
            except Exception: got = {}
        ok = bool(got) and bool(got.get('imagePath')) == bool(new) if field == 'author_image' else _norm(got.get(FIELDS[field])) == _norm(new)
        if not ok and field == 'author_image' and new and err.startswith('HTTP'):
            REFUSED.add(new)
            if wm: WM_STOP.add(1)
        if not ok: FAILED.add(a['id']); logging.warning(f"   👤 '{a['name']}': {field} not written ({err or 'ABS kept another value'})"); return False
    A.journal_change(f"author:{a['id']}", '', a['name'], field, old, new, source, {'lib': lib})
    if not A.DRY_RUN: _WROTE[a['id'], field] = new or ''; _WROTE[a['id'], field, 'ts'] = datetime.now(timezone.utc).isoformat()
    return True


# --------------------------------------------------------------------------------------------------------------------- task
def shop_page(a, cache):
    """The text of the author's page when ABS holds just that, else ''."""
    d = _norm(a.get('description'))
    return next((t for r in ('us', 'uk', 'de') if d and (t := (cache['aud'].get(f"{a.get('asin')}|{r}") or {}).get('description')) and d == _norm(t)), '')


def shop_text(a, cache):
    """F1683 (counted 2026-12-25: 535 of 1,744 biographies, 'You can support my writing on PATREON:  And follow m...', 'D&amp;D', 'Visit him online at'): the text is word for word what Audible's author page says - ABS loaded it by itself,
    nobody wrote it - and has remains of the page in it. -> the same text without them, '' = nothing to do. It keeps its beginning and more than half of its letters, else it stays as it is; a text of yours never equals the page."""
    d, names = a.get('description') or '', [a['name']]
    raw = shop_page(a, cache)
    return shop_clean(d, a['name'], [raw]) if raw else ''


def shop_raws(a, cache):
    """The shop's own texts about this author: his page, and pages with his very name."""
    if cache.get('aud') is not _RAWS.get('of') or (len(cache['aud']), len(cache.get('eb') or ())) != _RAWS['n']:
        by = defaultdict(list)
        for e in cache.get('aud', {}).values():
            if e.get('description'): by[key_of(e.get('name'))].append(e['description']); by[e.get('asin')].append(e['description'])
        for e in (cache.get('eb') or {}).values():
            for k, x in (e.get('a') or {}).items(): by[k].append(x)
        _RAWS.update(of=cache.get('aud'), n=(len(cache.get('aud') or ()), len(cache.get('eb') or ())), by=by)
    return list(dict.fromkeys(_RAWS['by'].get(a.get('asin') or '-', []) + _RAWS['by'].get(key_of(a['name']), [])))


_RAWS = {}


def thin(text, name):
    """F1882: so much of the shop's text is damaged that a fifth of it goes: an undamaged text of another proven source is the better one."""
    return len(clean_bio(text, 10 ** 6, name, True)) < 0.8 * len(clean_bio(text, 10 ** 6, shop=None))


def shop_clean(d, name, raws=()):
    if raws and not any(_norm(d) == _norm(r) for r in raws): d = regap(d, raws)   # the page itself still has its spaces
    elif raws: d = html.unescape(next(r for r in raws if _norm(d) == _norm(r)))
    names, a = [name], {'name': name}
    who = '|'.join(re.escape(w) for w in dict.fromkeys([a['name'], a['name'].split()[0], a['name'].split()[-1]]) if len(w) > 2)
    t = re.sub(rf'(:|\bat)\s+(?=(?:{who})\b[^.:]{{0,60}}\b(?:is|was|has|lives|grew|writes|works)\b)', r'\1 http: . ', d) if who else d  # review: 'Donate to my patreon ...: Lewis, also known as MelasDelta, is a full-time ...' - only the advert goes
    if (m := re.search(r'(?:^|[.!?]\s+)([A-Z][^.!?:]*[a-z])\s*$', t)) and len(m[1].split()) >= 5 and m[1].split()[-1].lower() not in ('a', 'an', 'the', 'and', 'or', 'of', 'in', 'at', 'on', 'is', 'was', 'for', 'to', 'with', 'by', 'from', 'here', 'visit'): t = t.rstrip() + '.'  # 'Mark lives in Memphis, Tennessee' only lost its full stop
    c = award_line(clean_bio(t, 10 ** 6, name, True), a['name'])
    return '' if _norm(c) == _norm(d) or re.search(r'\s\d{1,2}\.$', c) or len(c) < 0.5 * len(d) and (len(c) < 100 or len(clean_bio(t, 10 ** 6, shop=None)) < 0.5 * len(d)) or bio_fault(c[:MAX_BIO], names) or rough(d, names) else c


def swap(a, c, raws):
    """F1882: a text of the shop, damaged over a fifth of its length (c: as it would be written now), is asked for anew: another proven source goes first; without one the healed rest is written, a rest that says nothing is no text.
    -> True when a goes to the plan. Only for texts that are the shop's or our own."""
    d = a['description']
    if c and _norm(c) == _norm(d) or undone(a['id'], 'author_description') or not thin(g := regap(d, raws), a['name']): return False
    rest = c or named_start(clean_bio(g, 10 ** 6, a['name'], True), a['name'])
    if len(rest) < 100 or bio_fault(rest[:MAX_BIO], [a['name']]) or _norm(rest) == _norm(d): rest = ''
    a.update(_bad_text=d, _why_text="the shop's text is damaged", _rest=rest, description=None); return True


def tidy(libs, cache, st, busy=()):
    """-> the author ids whose text is asked for anew."""
    out = set()
    for l, as_ in libs.items():
        for a in as_:
            if st['tidied'] >= TIDY: return out  # the rest in the next runs
            if a['id'] in busy: continue
            c = shop_text(a, cache)
            if shop_page(a, cache) and len(out) < TIDY and swap(a, c, shop_raws(a, cache)): out.add(a['id']); continue
            if c and write_author(l, a, 'author_description', c, 'authors773: advertising and remains of the page removed', a['description']):
                st['tidied'] += 1
                if not A.DRY_RUN: a['description'] = c
    return out


def own_writes():
    """F1761: {(author id, 'description' / 'image'): (value, source, value before)} - the last thing this step wrote there, from the journal (F1040: 0.1 s)."""
    from abs_series import journal_lines
    out = {}
    try:
        for x in journal_lines(A.CHANGES_FILE, '"source": "authors773'):
            try: j = json.loads(x)
            except ValueError: continue
            f = FIELDS.get(j.get('field'))
            if f in ('description', 'image') and not j.get('dry_run'): out[str(j.get('item'))[7:], f] = (j.get('new') or '', str(j.get('source') or '')[12:], j.get('old') or '')
    except OSError: pass
    return out


def mend(d, name, raws=()):
    """A text of ours as today's rules write it; raws: the shop's texts it may come from."""
    note = d.rstrip().endswith(S.WIKI); t = d.replace(S.WIKI, '').strip()
    if note: t = re.sub(r'^([^()]{0,120})\((?=\d{1,2}\. (?:Januar|Februar|März|April|Mai|Juni|Juli|August|September|Oktober|November|Dezember) \d{4}\b)', r'\1(* ', t, count=1)   # F1762: written without its star on 2026-12-25
    if not note: t = S.RE_GLUED.sub(r'\1 ', t)   # review of F2483: 'the author ofStarcraft' stands in ABS since 2026-12-25, and the other library would copy it
    c = named_start(clean_bio(t if note else regap(t, raws), 10 ** 6, name, bool(raws) and not note), name)
    return f'{c} {S.WIKI}' if note and c else c


def still_ours(a, url, cache):
    """ABS shows the very picture we gave it - not one you put there: the same file, or (the source has packed it anew) hardly a point of difference."""
    try:
        r = A.abs_session.get(f"{A.ABS_URL}/api/authors/{a['id']}/image", params={'raw': 1}, timeout=30)
        if r.status_code != 200 or not r.content: return False
        if hashlib.sha1(r.content).hexdigest() == (cache['img'].get(url) or {}).get('sha'): return True
        import requests
        if url.startswith(WM_HOSTS) and WM_STOP: return False
        _gap('wikimedia' if url.startswith(WM_HOSTS) else 'img', 2)
        w = requests.get(url, headers={'User-Agent': 'abs-ratings/1.0 (audiobook metadata tool)'}, timeout=60)
        if url.startswith(WM_HOSTS) and w.status_code in (403, 429): WM_STOP.add(1)
        x, y = E.dhash763(r.content), E.dhash763(w.content) if w.status_code == 200 else None
        return x is not None and y is not None and bin(x ^ y).count('1') <= 8
    except Exception as e: logging.debug(f"   👤 '{a['name']}': own photo not compared ({type(e).__name__})"); return False


def revise(libs, cache, block, st, busy):
    """F1761 ('John Williams' of 'Stoner' had got the picture of a man of 1924): what WE wrote follows today's rules. Only a value that is still the one in our journal, never a text or photo of yours; what you undid stays undone.
    A text the rules write differently now is mended in place; a text or photo they refuse is asked for anew (write_person replaces it, or takes it away). No request, but for pictures of Wikimedia whose dates were not kept yet,
    and one look at the photo in ABS before it goes. -> the author ids to plan."""
    own, bad, fresh = own_writes(), {}, set()
    if not own: return set()
    photos = {own[k][0] for k in own if k[1] == 'image' and own[k][0].startswith(WM_HOSTS)}
    if photos: S.again(cache, photos)
    at = defaultdict(list)
    for e in (cache.get('wdp') or {}).values():
        if e.get('url'): at[S.file_of(e['url'])].append(e)
    fault = lambda a, u: next((S.portrait_fault(e) for e in at.get(S.file_of(u), ()) if not e.get('n') or any(same_name(a['name'], x) for x in e['n'])), '')
    for l, as_ in libs.items():
        for a in as_:
            d, (t, src, was) = a.get('description') or '', own.get((a['id'], 'description'), ('', '', ''))
            if d and t and _norm(d) == _norm(t) and a['id'] not in busy and not undone(a['id'], 'author_description'):
                raws = shop_raws(a, cache); raw = shop_clean(was, a['name'], raws) if was and src.startswith('advertising') else ''   # review: from the shop's own text, so that a sentence an older rule cut too much comes back ('Kristin Hannah')
                c = mend(raw or d, a['name'], raws)
                if raws and len(fresh) < TIDY and swap(a, '' if bio_fault(c[:MAX_BIO], [a['name']]) else c, raws): fresh.add(a['id']); continue
                why = bio_fault(c[:MAX_BIO], [a['name']]) or blocked(block, [a['name']], 'bio', c)
                if why: bad.setdefault(a['id'], [a, {}])[1]['description'] = why
                elif _norm(c) != _norm(d) and st['mended'] < TIDY and write_author(l, a, 'author_description', c, 'authors773: own text, cleaned by newer rules', d):
                    st['mended'] += 1
                    if not A.DRY_RUN: a['description'] = c
            u = own.get((a['id'], 'image'), ('',))[0]
            if a.get('imagePath') and u and not undone(a['id'], 'author_image') and (why := blocked(block, [a['name']], 'image', u) or fault(a, u)):
                bad.setdefault(a['id'], [a, {}])[1]['imagePath'] = (u, why)
    n = sum(len(x) for _, x in bad.values())
    if n > TAKE_MAX: logging.warning(f'   👤 The rules refuse {n} texts / photos this step wrote itself - more than {TAKE_MAX}: nothing is taken away, the rule has to be looked at'); return fresh
    out = set(fresh)
    for i, (a, x) in bad.items():
        if 'description' in x: a['_bad_text'], a['_why_text'], a['description'] = a['description'], x['description'], None; out.add(i)
        if 'imagePath' in x and still_ours(a, x['imagePath'][0], cache): a['_bad_image'], a['_why_image'], a['imagePath'] = *x['imagePath'], None; out.add(i)
        if i in out: logging.info(f"   👤 '{a['name']}': {'; '.join(v if isinstance(v, str) else v[1] for v in x.values())} - written by this step, asked for anew"); st['refused'] += 1
    return out


def night():
    import ebook_content
    return ebook_content.night()


def missing(a): return [w for w, k in (('biography', 'description'), ('photo', 'imagePath')) if not a.get(k)]


def kind(why):
    """F1671: the reason in one of a few words for the web UI."""
    w = str(why or '')
    return next((k for k, r in (('hand', r'refused by hand'), ('namesake', r'belongs to|namesake|different (?:people|persons)|not confirmed|several authors'), ('no_record', r'no proven record'), ('no_answer', r'no answer|not loaded|not written'),
                                ('unusable', r'could not load|too small|logo|banner|no jpg|not readable|cover|too short|describes|names neither|text is|licen[cs]e|no single person')) if re.search(r, w)), 'empty')


def totals(libs, state, open_, now):
    """F1671: {'t', 'libs': {id: {n, photo, bio, both}}, 'why': {'photo' / 'biography': {kind: number}}, 'next': day of the next question} -> author_meta_totals.json. Only the libraries this run could list; no request."""
    out, live = {'t': now, 'libs': {}, 'why': {'photo': {}, 'biography': {}}}, {}
    for l, as_ in libs.items():
        r = Counter(n=0, photo=0, bio=0, both=0)
        for a in as_:
            if not a.get('numBooks') or RE_NOT_PERSON.search(a['name']): continue
            m = missing(a); r['n'] += 1; r['photo'] += 'photo' not in m; r['bio'] += 'biography' not in m; r['both'] += not m
            if m: live[a['id']] = m
        out['libs'][l] = dict(r)
    for i, m in live.items():
        why = dict(x.split(': ', 1) for x in ((open_.get(i) or {}).get('why') or '').split(' | ') if ': ' in x)
        for f in m: k = kind(why[f]) if f in why else 'waiting'; out['why'][f][k] = out['why'][f].get(k, 0) + 1
    return out


def due(a, s, now, proven=()):
    """New author, or incomplete and its 30 / 90 day retry has come, or the author got other books since. A complete one is looked at once
    when no product of ours confirms the author ID ABS holds (its owner's name is checked)."""
    if a.get('imagePath') and a.get('description'): return bool(a.get('asin')) and a['asin'] not in proven and not s
    if not s or s.get('name') != a['name']: return True
    if s.get('again') and (s['again'] == 2 or now - s['t'] > 86400): return True  # no answer from a source last time; F2993: 2 = only the share of the last run was used up
    if s.get('done') and now - s['t'] < RETRY_DAYS[0] * 86400: return False
    if s.get('v') != RULES and 'v' in s: return True  # F1678
    if s.get('eb') and night(): return True  # F1682: e-books of the stock are only opened at night
    if s.get('soon') and s.get('n', 1) == 1 and now - s['t'] > 3 * 86400: return True  # F1680: Wikidata had not been asked about its book yet
    n = s.get('n', 1)
    if n > len(RETRY_DAYS): return (a.get('numBooks') or 0) > s.get('books', 0) and now - s['t'] > RETRY_DAYS[-1] * 86400 or 'v' in s and now - s['t'] > (LATER + zlib.crc32(str(a['id']).encode()) % 30) * 86400  # F1678: new authors get their page later; spread over a month
    return now - s['t'] > RETRY_DAYS[n - 1] * 86400


def run_task(mod, lib_ids, dry=False, max_seconds=2400, only=None, now_all=False):
    """Photo + biography for the due authors of these libraries. State per ABS author id, answers cached: a stopped run goes on where it was.
    only (F1105): the keys of the new books of a quick run - only their authors, the others wait for the full run.
    now_all (F1672, the web UI's 'Fill now'): every author who lacks something, whatever its next day is; empty answers older than a day are asked again.
    F2120: the libraries with a step of their own (manga, Graphic Audio) come behind the others: see beside()."""
    global A, E
    import ebook_meta
    A, E = mod, ebook_meta
    if getattr(E, 'A', None) is None: E.A = A
    t0, now, st = time.monotonic(), int(time.time()), Counter()
    _DAYS[0] = 1 if now_all else CACHE_DAYS
    state, block = A.rw_json(_file(STATE)) or {}, A.rw_json(_file(BLOCK)) or {}
    cache = {k: {} for k in ('aud', 'book', 'hc', 'img')}; cache.update(A.rw_json(_file(CACHE)) or {})
    every = {}
    for l in dict.fromkeys(lib_ids):
        try: every[l] = A.abs_session.get(f'{A.ABS_URL}/api/libraries/{l}/authors', timeout=120).json()['authors']
        except Exception as e: logging.warning(f'   👤 Authors of library {l} not listed ({type(e).__name__}) - skipped')
    side = {l: x for l, x in every.items() if kind_of(l)}; libs = {l: x for l, x in every.items() if l not in side}
    count_words(cache); _WROTE.clear(); WM_STOP.clear(); REFUSED.clear(); FAILED.clear(); S.OL_SPENT[0] = 0.0
    links = defaultdict(set)
    for n, s in list(A.AUTHOR_LINKS.items()): links[key_of(n)] |= set(s)
    old_rules = lambda a, s: bool(s) and 'v' not in s and not s.get('done') and bool(missing(a))  # F1678: left open before there were rules with a number
    def waiting(of, among):
        """The due authors of these libraries; a quick run: only the names at its new books in the libraries among."""
        out = {a["id"] for as_ in of.values() for a in as_ if a.get('numBooks') and not RE_NOT_PERSON.search(a['name']) and (
            due(a, state.get(a['id']), now, links.get(key_of(a['name']), ())) or old_rules(a, state.get(a['id'])) or now_all and missing(a) or restored(a))}
        if only is not None and out:
            here = names_at(among, only); out = {a["id"] for as_ in of.values() for a in as_ if a["id"] in out and key_of(a["name"]) in here}
        return out
    todo = waiting(libs, libs)
    st['due'] = len(todo)
    keep = not dry or _dir() != A.SCRIPT_DIR  # a dry run in the live folder leaves no trace
    ids_ = {a['id']: a for as_ in every.values() for a in as_}
    def still_open():
        """The list without authors that are gone, without what has been filled since (15 entries of 2026-12-21 said 'photo: not written' beside a photo)."""
        out = {}
        for k, v in (A.rw_json(_file(OPEN)) or {}).items():
            if k not in ids_: out.update({k: v} if v.get('lib') not in every else {}); continue  # a library ABS did not list says nothing
            if why := ' | '.join(x for x in str(v.get('why') or '').split(' | ') if x.split(':')[0] not in ('photo', 'biography') or x.split(':')[0] in missing(ids_[k])): out[k] = {**v, 'why': why}
        return out
    def count(open_): keep and every and not (len(every) < len(set(lib_ids))) and A.rw_json(_file(TOTALS), totals(every, state, open_, now))  # half a listing would show half the authors
    if only is None: todo |= tidy(libs, cache, st, todo); todo |= revise(libs, cache, block, st, todo)
    save = lambda: keep and (A.rw_json(_file(CACHE), cache), not dry and A.rw_json(_file(STATE), state))
    run = Run(links, cache, block, state, st, now, t0, max_seconds, only is None, save)
    open_, plans = None, []
    if todo:
        keys = {key_of(a['name']) for as_ in libs.values() for a in as_ if a['id'] in todo}
        objs = shelf(libs, keys)
        st['due'] = len(todo)
        logging.info(f"👤 Authors: {len(todo)} new / without photo or biography due ({len(keys)} people)")
        hc_ok = with_hc(objs, run)
        people = [p for p in group_people(objs) if any(o['a']['id'] in todo for o in p['objs'])]
        open_ = {k: v for k, v in still_open().items() if k not in todo}
        plans = look_up(people, todo, open_, run, hc_ok)
    if side:
        if open_ is None: open_ = still_open()
        try: plans = plans + beside(every, side, waiting, open_, run, names_at(every, only) if only is not None else None)
        except Exception as e: logging.warning(f'   👤 Authors of the manga / Graphic Audio libraries not finished ({type(e).__name__}: {e}) - again next run'); st['failed'] += 1
    if not run.busy: count(still_open()); return dict(st)
    for u in REFUSED: e = cache.setdefault('noabs', {}).get(u) or {}; cache['noabs'][u] = {'t': now, 'n': e.get('n', 0) + 1}
    REFUSED.clear()
    if A.HC_USAGE.get('requests'): st['hc_requests'] = A.HC_STATE.get('requests', 0)
    save()
    if keep: A.rw_json(_file(OPEN), open_)
    count(open_)
    logging.info(f"👤 Authors done{' (DRY_RUN)' if A.DRY_RUN else ''}: {json.dumps(dict(st))}")
    run_task.plans = plans  # for reports / tests
    return dict(st)


class Run:
    """What one run of the author task shares between its steps."""
    def __init__(self, links, cache, block, state, st, now, t0, max_seconds, stock, save):
        self.links, self.cache, self.block, self.state, self.st, self.now, self.t0, self.max_seconds, self.stock, self.save, self.busy = links, cache, block, state, st, now, t0, max_seconds, stock, save, False


def names_at(libs, only):
    """The keys of the authors at these books."""
    return {key_of(n) for l in libs for it in E.items(l) if f"{l}_{it['id']}" in only for n in re.split(r',\s+', it['media']['metadata'].get('authorName') or '')}


def shelf(libs, keys):
    """[{'lib', 'a', 'books'}] - the author objects with these names and their books."""
    objs, books = [], defaultdict(list)
    for l in libs:
        ga = kind_of(l) == 'ga'
        for it in E.items(l):
            m = it['media']['metadata']
            for n in re.split(r',\s+', m.get('authorName') or ''):
                if key_of(n) in keys:
                    books[l, key_of(n)].append({'id': it['id'], 'title': m.get('title') or '', 'series': m.get('seriesName') or '', 'asin': m.get('asin') if l in A.LIBRARY_IDS or ga else '',
                                                'key': f"{l}_{it['id']}", 'added': it.get('addedAt') or 0, 'size': it.get('size') or 0, 'au': re.split(r',\s+', m.get('authorName') or ''),
                                                'epub': l not in A.LIBRARY_IDS and not ga and not it.get('isMissing') and str((it.get('media') or {}).get('ebookFormat') or 'epub').lower() == 'epub',
                                                'lang': m.get('language'), 'genres': m.get('genres') or [], 'nf': not A.library_fiction756(l), 'hc': A.hc_facts(f"{l}_{it['id']}").get('id')})
    for l, as_ in libs.items():
        for a in as_:
            if key_of(a['name']) in keys and a.get('numBooks'): objs.append({'lib': l, 'a': a, 'books': books[l, key_of(a['name'])]})
    return objs


def pick(o): return spread([b['hc'] for b in o['books'] if b['hc']], 4)


def with_hc(objs, run):
    """Hardcover's records to every object. -> False when it did not answer"""
    ok = hc_load([i for o in objs for i in pick(o)], run.cache, run.save); run.save(); run.busy = True
    for o in objs: o['hc'] = hc_records(o['a']['name'], pick(o), run.cache)
    return ok


def look_up(people, todo, open_, run, hc_ok):
    """Plans and writes these people. -> [(person, plan)]"""
    cache, st, plans = run.cache, run.st, []; run.busy = True
    for n, p in enumerate(PU.each(people, 'Authors', 'people looked up'), 1):
        if time.monotonic() - run.t0 > run.max_seconds: logging.info(f'👤 Authors: time budget used - {len(people) - n + 1} people follow next run'); st['left'] += len(people) - n + 1; break
        try: pl = plan_person(p, run.links, cache, run.block)
        except Exception as e: logging.warning(f"   👤 '{p['names'][0]}': failed ({type(e).__name__}: {e}) - again next run"); st['failed'] += 1; continue
        plans.append((p, pl))
        if n % 50 == 0: run.save(); logging.info(f'   👤 {n}/{len(people)} people looked up')
    more_sources(plans, todo, run.links, cache, run.block, st, run.stock, run.save); run.save()
    for p, pl in PU.each(plans, 'Authors, the last sources', 'people'): last_resort2341(p, pl, run)
    shared = foreign_pictures(plans, cache)
    for p, pl in plans:
        if pl['image'] and (cache['img'].get(pl['image']) or {}).get('sha') in shared: pl.update(image='', why_image='the same picture belongs to several authors')
        for f, (v, w) in {'author_image': ('image', 'why_image'), 'author_description': ('bio', 'why_bio')}.items():
            if f in p.get('no', ()): pl.update({v: '', w: 'refused by hand (taken away in another library)'})  # F2122
        if pl['image'] and pl['image'] in p.get('bar', ()): pl.update(image='', why_image='replaced by hand in another library')
        write_person(p, pl, todo, run.state, open_, st, run.now, hc_ok, cache)
    return plans


# ------------------------------------------------------------------------------------- F2120: the manga and Graphic Audio libraries
def kind_of(lib):
    """'manga' / 'ga' for a library with a step of its own, '' for the four others."""
    if lib in A.LIBRARY_IDS or lib in A.EBOOK_LIBRARY_IDS: return ''
    return 'manga' if lib in getattr(A, 'MANGA_LIBRARY_IDS', ()) else 'ga' if lib in getattr(A, 'GRAPHIC_AUDIO_LIBRARY_IDS', ()) else ''


GENERIC_ = {'', 'audiobook', 'audiobooks', 'fiction', 'general', 'literature fiction', 'literature and fiction', 'novel', 'novels', 'dramatized', 'full cast', 'audio drama'}


def second_witness(o, main, run):
    """Review of F2121: one name and 'he writes' are not enough for a photo. The author ID of our own product (Audible, by Audnexus) is the one proven there; another ID = another person. The shop names no ID (GraphicAudio's parts: 'Drew Hayes'):
    a genre both have. No answer = not in this run."""
    name, ids = o['a']['name'], set()
    his = set(run.links.get(key_of(name), ())) | {i for x in main for h in x['hc'] for i in h['asins']} | {i for x in main if (i := wrote(x['a']['id'], 'author_asin'))}
    for b in [b for b in o['books'] if b.get('asin')][:2]:
        run.busy |= not _fresh(run.cache['book'].get(b['asin']))   # the answer is kept, else it would be asked for in every run
        ids |= {i for n, i in book_author_asins(b['asin'], b.get('lang'), run.cache) if same_name(n, name)}
        if b['asin'] not in run.cache['book']: return False
        if ids & his: return True
    kinds = lambda bs: {_phrase(g) for b in bs for g in b.get('genres') or []} - GENERIC_
    return not ids and bool(kinds(o['books']) & kinds([b for x in main for b in x['books']]))


def same_person(o, others, run):
    """F2121: which of the author objects with the same name in other libraries are the author of o's books. A shared title or series proves it. Without one: a name that belongs to ONE person there, whose text speaks of a writer
    and who has a second witness (Graphic Audio: second_witness), or names one of our volumes (manga: whoever draws has another trade than a novelist of that name). Two people of one name there, or a name of one word: only the shared work counts."""
    all_ = others; others = [x for x in all_ if not two_people(x.setdefault('hc', hc_records(x['a']['name'], pick(x), run.cache)))]
    series = lambda x: {p for b in x['books'] for s in re.split(r',\s+', b.get('series') or '') if len(p := '=' + _phrase(re.sub(r'\s*#[\d.,–-]+$', '', s))) > 4}
    mine = owned_phrases(o['books'], [o['a']['name']]); own = set(mine) | series(o)
    shared = [x for x in others if own & (set(owned_phrases(x['books'], [x['a']['name']])) | series(x))]
    def clash(xs):
        s = [people_ids(x["hc"]) for x in xs if people_ids(x["hc"])]; return any(not (p & q) for i, p in enumerate(s) for q in s[i + 1:])
    main = [x for x in others if not kind_of(x['lib'])]
    if clash(others) or len(others) < len(all_): return [] if clash(shared) else shared   # review: an object with the books of two people is no 'one person of that name' either
    if shared: return list({id(x): x for x in shared + main}.values())
    if len(_toks(o['a']['name'])) < 2: return []
    texts = [x['a'].get('description') or '' for x in main]
    if any(names_our_book(t, mine) if kind_of(o['lib']) == 'manga' else supported(t, o['books'], mine, not any(b.get('nf') for b in o['books'] + [b for x in main for b in x['books']])) for t in texts if t): return main if kind_of(o['lib']) == 'manga' or second_witness(o, main, run) else []
    return []


def proven_page(a, run):
    """The author ID ABS holds there is the one of a verified product of ours, or we wrote it."""
    i = a.get('asin'); return i if i and (i in run.links.get(key_of(a['name']), ()) or wrote(a['id'], 'author_asin') == i) and not blocked(run.block, [a['name']], 'asin', i) else ''


def kept_text(o, x, run):
    """The proven text of x as today's rules write it (a text the next run would write differently is none), else ''."""
    a, d = x['a'], x['a'].get('description') or ''; name = o['a']['name']
    if not d or not (_norm(wrote(a['id'], 'author_description')) == _norm(d) or proven_page(a, run) or names_our_book(d, owned_phrases(x['books'] + o['books'], [name]))): return ''
    raws = shop_raws({'name': name, 'asin': o['a'].get('asin') or proven_page(a, run)}, run.cache); c = mend(raws and shop_page(a, run.cache) and shop_clean(d, name, raws) or d, name, raws)
    c = c if c and _norm(mend(c, name, raws)) == _norm(c) else ''
    return '' if not c or bio_fault(c[:MAX_BIO], [name]) or blocked(run.block, [name], 'bio', c) else c


def kept_photo(o, x, run):
    """The address of the proven photo of x (ABS loads pictures from the web only), else ''."""
    a = x['a']; u = wrote(a['id'], 'author_image')
    if not a.get('imagePath'): return ''
    if u and not still_ours(a, u, run.cache): o.setdefault('bar', set()).add(u); return ''   # review: you put another one there: ours is not good enough here either (yours has no address to load it from)
    if not u:
        u = next((e['image'] for r in ('us', 'uk', 'de') if (e := run.cache['aud'].get(f'{proven_page(a, run)}|{r}')) and e.get('image')), '')
        if not u or (run.cache['img'].get(u) or {'why': '?'})['why']: return ''   # never looked at, or refused: the ordinary way
    return '' if blocked(run.block, [o['a']['name']], 'image', u) or refused_by_abs(run.cache, u) else u


def beside(every, side, waiting, open_, run, here=None):
    """F2120 - F2122 (owner 2026-12-26: 'authors of Manga and Graphic Audio, too'): these libraries never change what the four others get: their books are no witness there, their objects are looked at last.
    F2121 first what another library already has of the same person is taken over, no source is asked (in every run: what is found there later comes here by itself); F2122 what was taken away there by hand does not come here either.
    The rest goes the ordinary way when it is due, with the books of the same person in all libraries. here: the names of a quick run."""
    st, cache = run.st, run.cache; own, n = Counter(), Counter()
    todo = waiting(side, every)
    if run.stock:
        todo |= tidy(side, cache, own, todo); todo |= revise(side, cache, run.block, own, todo)   # their own count: a faulty value here never stops the work on the others
        for k, v in own.items(): st[k] += v
        todo |= larger2341(side, todo, run)
    lack = [(l, a) for l, as_ in side.items() for a in as_ if a.get('numBooks') and not RE_NOT_PERSON.search(a['name']) and (a['id'] in todo or missing(a)) and (here is None or key_of(a['name']) in here)]
    if not lack: return []
    names = Counter(key_of(a['name']) for as_ in every.values() for a in as_ if a.get('numBooks'))
    lack = [(l, a) for l, a in lack if a['id'] in todo or names[key_of(a['name'])] > 1]   # nobody else has this name and nothing is due
    if not lack: return []
    objs = shelf(every, {key_of(a['name']) for _, a in lack}); of = {o["a"]["id"]: o for o in objs}; same = {}
    for _, a in lack:
        o = of[a['id']]; xs = same[a['id']] = same_person(o, [x for x in objs if x is not o and key_of(x['a']['name']) == key_of(a['name'])], run); o['no'] = {f for f in ('author_image', 'author_description') for x in xs if taken(x['a'], f) or undone(x['a']['id'], f)}
        if any(k in a for k in ('_bad_text', '_bad_image', '_rest')): continue   # asked for anew: the ordinary way
        got = {}
        for f, k, w, val in (('author_description', 'description', 'bio', kept_text), ('author_image', 'imagePath', 'photo', kept_photo)):
            if a.get(k) or f in o['no'] or undone(a['id'], f) or taken(a, f) or not (x := next(((v, x) for x in xs if (v := val(o, x, run))), None)): continue
            if write_author(o['lib'], a, f, x[0], 'authors773: the same author in another library', None): got[k] = x[0]; st[w] += 1; n[w] += 1
            if k in got and not a.get('asin') and (i := proven_page(x[1]['a'], run)) and 'asin' not in got and write_author(o['lib'], a, 'author_asin', i, 'authors773', None): got['asin'] = i; st['asin'] += 1
        if got and not [m for m in missing({**a, **got})]:
            todo.discard(a['id']); st['complete'] += 1; open_.pop(a['id'], None)
            run.state[a['id']] = {'t': run.now, 'v': RULES, 'name': a['name'], 'n': 1, 'books': a.get('numBooks') or 0, 'done': 1}
        elif got and a['id'] in open_: open_[a['id']] = {**open_[a['id']], 'why': ' | '.join(x for x in open_[a['id']]['why'].split(' | ') if x.split(':')[0] in missing({**a, **got}))}
        if not A.DRY_RUN: a.update(got)
        else: o['a'] = {**a, **got}   # a test run plans only what is left
    run.busy |= bool(n or REFUSED)
    if n: logging.info(f"   👤 Manga / Graphic Audio: {n['bio']} biographies and {n['photo']} photos taken over from the other libraries, no source asked")
    todo = {i for i in todo if i in same}; st['due'] += len(todo)
    if not todo: return []
    logging.info(f'👤 Authors of the manga / Graphic Audio libraries: {len(todo)} due')
    for i in todo:
        for b in of[i]['books']: b['same'] = 1   # author_sources.works_of: the entry of the manga series stands for these books
    group = [o for i in todo for o in (of[i], *same[i])]
    hc_ok = with_hc(list({id(o): o for o in group}.values()), run); people = []
    for i in sorted(todo, key=lambda i: of[i]['a']['name']):
        os_ = [of[i], *same[i]]; open_.pop(i, None)
        people.append({'objs': os_, 'names': list(dict.fromkeys(o['a']['name'] for o in os_)), 'books': [b for o in os_ for b in o['books']], 'hc': list({r['id']: r for o in os_ for r in o['hc']}.values()), 'split': False, 'apart': any(all(x is not y for y in os_) and key_of(x['a']['name']) == key_of(of[i]['a']['name']) for x in objs), 'no': of[i]['no'], 'bar': of[i].get('bar', ())})
    return look_up(people, todo, open_, run, hc_ok)


def more_sources(plans, todo, links, cache, block, st, stock, save=lambda: None):
    """F1680 / F1682: people who still lack something after Audible and Hardcover: Wikidata's author of our books, then (only for a biography) the e-book's own page; then planned once more with these witnesses."""
    lacks = lambda p, pl: {w for o in p['objs'] if o['a']['id'] in todo for w in (('photo', 'biography') if o['a']['id'] in pl['wrong'] else missing(o['a']))} - ({'photo'} if pl['image'] else set()) - ({'biography'} if pl['bio'] else set())
    witness = lambda p, pl: 'photo' in lacks(p, pl) and bool(re.search(r'not confirmed by a book|fits our books|name different author pages', pl['why_image'] or ''))   # F1885 ('Graham McNeill'): the shop has a page with a photo, only nothing proves it is his: the e-book's page can
    rest = [(i, p, pl) for i, (p, pl) in enumerate(plans) if (lacks(p, pl) or pl.get('weak')) and not any(two_people(o['hc']) for o in p['objs'])]
    if not rest: return
    for r in cache.values():  # answers nobody has used for a year
        for k in [k for k, e in r.items() if isinstance(e, dict) and time.time() - e.get('t', time.time()) > 400 * 86400]: del r[k]
    asked = S.YS.ENABLED and not S.YS.SIMULATED
    if asked: S.load([p for _, p, _ in rest], cache, stock)
    left = S.ebooks([p for _, p, pl in rest if 'biography' in lacks(p, pl) or witness(p, pl)], cache, S.STOCK if stock else 5, save)
    for i, p, pl in PU.each(rest, 'Authors, further sources: compared', 'people'):
        p['wiki'], p['own'] = S.person(p, cache) if asked else {}, S.own_pages(p, cache); p['ol'] = S.ol2482(p, cache) if asked else {}
        try: new = plan_person(p, links, cache, block)
        except Exception as e: logging.warning(f"   👤 '{p['names'][0]}': failed ({type(e).__name__}: {e}) - again next run"); st['failed'] += 1; pl['again'] = 1; continue
        if asked and not S.works_of(p['books']) and not any(b['id'] in cache.get('wdb', ()) for b in p['books']): new['soon'] = 1
        if l_ := p.pop('later', None): new['again'] = l_   # F2482: Open Library is asked for so many people a run, F2993: 2 = the rest goes on in the next one
        if new.get('weak') and p['wiki'] is None:  # review: only the shop's link speaks for the page and the witness has not answered: nothing is written before it has
            for f, w in (('bio', 'biography'), ('image', 'photo')):
                if new[f + '_src'].startswith('product'): new.update({f: '', f + '_src': '', 'why_' + f: 'Wikidata gave no answer, the Audible author page alone is not enough'})
            new['asin'] = ''
        if ('biography' in lacks(p, new) or witness(p, new)) and S.unread(p, cache): new['eb'] = 1
        plans[i] = (p, new)
    logging.info(f"   👤 Second look: {len(rest)} people ({sum(bool(p.get('wiki')) for _, p, _ in rest)} with a Wikidata entry, {sum(bool(p.get('own')) for _, p, _ in rest)} with a page in their e-book" + (f'; {left} e-books wait for the night)' if left else ')'))


def write_person(p, pl, todo, state, open_, st, now, hc_ok=True, cache=None):
    for o in p['objs']:
        a = o['a']
        if a['id'] not in todo: continue
        wrong, miss, done = a['id'] in pl['wrong'], [], {}
        has_bio, has_img = bool(a.get('description')) and (not wrong or yours(a, cache or {})), bool(a.get('imagePath')) and not wrong
        if wrong: logging.info(f"   👤 '{a['name']}': the author ID in ABS belongs to '{pl['wrong'][a['id']]['name']}'")
        old_img = a.get('_bad_image') or (pl['wrong'][a['id']]['image'] or None) if wrong and a.get('imagePath') or a.get('_bad_image') else None  # undo loads the old picture again from the web
        if '_rest' in a and (not hc_ok or pl.get('again') and not a['_rest']) and not pl['bio']:   # second review: a source gave no answer: the damaged text stays until it has
            a['description'], has_bio = a['_bad_text'], True; FAILED.add(a['id']); miss.append('biography: a source gave no answer, the damaged text stays for now')
        if not has_bio:
            if pl['bio'] and _norm(pl['bio']) == _norm(a.get('_bad_text')): done['description'] = a['_bad_text']   # review: the same text again - it stays, or every run would write it
            elif pl['bio'] and write_author(o['lib'], a, 'author_description', pl['bio'], f"authors773: {pl['bio_src']}", a.get('_bad_text') or a.get('description')): st['bio'] += 1; done['description'] = pl['bio']
            elif not pl['bio'] and a.get('_rest'):   # F1882: no other text: what is left of the shop's one
                if write_author(o['lib'], a, 'author_description', a['_rest'], 'authors773: own text, cleaned by newer rules', a['_bad_text']): st['mended'] += 1; done['description'] = a['_rest']
                else: done['description'] = a['_bad_text']
            else:
                miss.append(f"biography: {'refused by hand (taken away in ABS)' if taken(a, 'author_description') else pl['why_bio'] or 'not written'}")
                if wrong and a.get('description') and write_author(o['lib'], a, 'author_description', None, 'authors773: text of another person', a['description']): st['cleared'] += 1
                elif a.get('_bad_text') and write_author(o['lib'], a, 'author_description', None, f"authors773: own text taken away: {a['_why_text']}", a['_bad_text']): st['cleared'] += 1
        if not has_img:
            if a.get('_small2341') and not bigger2341(pl, a['_bad_image'], (cache or {}).get('img') or {}): done['imagePath'] = a['_bad_image']   # F2341: no larger one: ours stays
            elif pl['image'] and pl['image'] == a.get('_bad_image'): done['imagePath'] = pl['image']
            elif pl['image'] and write_author(o['lib'], a, 'author_image', pl['image'], f"authors773: {pl['image_src']}", old_img): st['photo'] += 1; done['imagePath'] = pl['image']
            else:
                miss.append(f"photo: {'refused by hand (taken away in ABS)' if taken(a, 'author_image') else pl['why_image'] or 'not written'}")
                if old_img and write_author(o['lib'], a, 'author_image', None, f"authors773: own photo taken away: {a['_why_image']}" if a.get('_bad_image') else 'authors773: photo of another person', old_img): st['cleared'] += 1
        if (pl['asin'] and not a.get('asin') or wrong) and write_author(o['lib'], a, 'author_asin', pl['asin'] or None, 'authors773', a.get('asin')): st['asin'] += 1
        old = state.get(a['id']) or {}
        n_ = old.get('n', 0) + (0 if (old.get('eb') or old.get('again')) and old.get('name') == a['name'] and now - old.get('t', 0) < RETRY_DAYS[0] * 86400 else 1)  # F1682: a night for the e-books is no new question to the shops; review of F2482: nor is a day a source did not answer or Open Library's turn had not come (258 people, 40 a run: seven days would have used up the looks after 30 and 90 days)
        state[a['id']] = {'t': now, 'v': RULES, 'name': a['name'], 'n': n_, **{k: 1 for k in ('eb', 'soon') if miss and pl.get(k)}, 'books': a.get('numBooks') or 0,
                          **({'done': 1} if not miss else {}), **({'again': 2 if pl.get('again') == 2 and hc_ok and a['id'] not in FAILED else 1} if miss and (pl.get('again') or not hc_ok or a['id'] in FAILED) else {})}
        if miss: open_[a['id']] = {'name': a['name'], 'lib': o['lib'], 'why': ' | '.join(miss)}; st['open'] += 1
        else: st['complete'] += 1
        if not A.DRY_RUN: a.update(done)  # for totals()


# --------------------------------------------------------------------- F2341 (2026-12-26, owner: a small photo is better than none): AniList's staff picture as the last resort of a manga author
ANILIST2341 = 'https://s4.anilist.co/file/anilistcdn/staff/large/'
# AniList proves the person (he made the series we have), but shows drawings (Sui Ishida, Koyoharu Gotouge) and a mask (Gege Akutami) beside photos, and nothing in its answer tells them apart: only a picture somebody has LOOKED AT. The name of the
# file changes with the picture, so another one is not covered by the look at this one. A new author's picture is named in the list of the open authors until it stands here.
SEEN2341 = {'n96868-R5aBOYlTExZR.jpg': 'Kentaro Miura', 'n96901-f40brDFeIlzf.png': 'Akira Toriyama'}
NO_PHOTO2341 = {'n125415-B1o6NtIImcCK.png', 'n110753-MBFVFP7mwF3b.jpg', 'n119973-pzMtyCVGBWNt.jpg'}   # looked at: a mask, two drawings


def staff2341(name, books, cache):
    """The address of AniList's picture of the one person of this name who made a series of these books, '' = none; kept 30 days (cache 'al'), None = no answer."""
    import manga_meta as MM
    k = key_of(name); e = cache.setdefault('al', {}).get(k)
    if e and time.time() - e['t'] < 30 * 86400: return e['url']
    ours = {MM.fold(re.sub(r'\s*#[\d.,–-]+$', '', s)) for b in books for s in re.split(r',\s+', b.get('series') or '')} - {''}
    try: d = MM.ask('graphql.anilist.co', 'https://graphql.anilist.co', json={'query': 'query($n:String){Page(perPage:10){staff(search:$n){id name{full} image{large} staffMedia(perPage:25,type:MANGA,sort:POPULARITY_DESC){nodes{title{romaji english}}}}}}', 'variables': {'n': name}})
    except MM.Away: return None
    st = ((d.get('data') or {}).get('Page') or {}).get('staff')
    if not isinstance(st, list): return None
    made = lambda s: {MM.fold(t) for m in (s.get('staffMedia') or {}).get('nodes') or [] for t in ((m or {}).get('title') or {}).values() if t}
    hit = [s for s in st if MM.person((s.get('name') or {}).get('full')) == MM.person(name) and any(o == t or o.startswith(t + ' ') or t.startswith(o + ' ') for o in ours for t in made(s) if len(t) > 3 and len(o) > 3)]
    u = str((hit[0].get('image') or {}).get('large') or '') if len(hit) == 1 else ''
    cache['al'][k] = {'t': int(time.time()), 'url': u if u.startswith(ANILIST2341) else ''}
    return cache['al'][k]['url']


def last_resort2341(p, pl, run):
    """A manga author without any other photo gets AniList's, when it has been looked at. Changes pl."""
    if pl['image'] or p['split'] or not any(kind_of(o['lib']) == 'manga' for o in p['objs']) or any(two_people(o.get('hc') or []) for o in p['objs']): return
    n = p['names'][0]; u = staff2341(n, p['books'], run.cache); run.busy = True
    if u is None: pl['again'] = 1; return
    f = u.rsplit('/', 1)[-1]
    if not u or f in NO_PHOTO2341: return
    if f not in SEEN2341: pl['why_image'] = f"{pl['why_image']}; AniList has a picture nobody has looked at yet: {u}"; return
    if key_of(SEEN2341[f]) != key_of(n) or blocked(run.block, p['names'], 'image', u) or refused_by_abs(run.cache, u): return
    e = fetch_image(u, run.cache)
    if e.get('again'): pl['again'] = 1
    if not e['why']: pl.update(image=u, image_src='anilist (last resort)')


def larger2341(side, busy, run):
    """The manga authors to look at once more: no photo and AniList not asked yet; or AniList's photo of ours, 90 days after the last look (a larger one from elsewhere takes its place, bigger2341). -> their ids"""
    out, last = set(), None
    for l, as_ in side.items():
        for a in as_ if kind_of(l) == 'manga' else ():
            t = run.now - (run.state.get(a['id']) or {}).get('t', 0)
            if not a.get('numBooks') or a['id'] in busy or RE_NOT_PERSON.search(a['name']) or undone(a['id'], 'author_image'): continue
            if not a.get('imagePath'): out |= {a['id']} if key_of(a['name']) not in run.cache.get('al', {}) and t > 86400 / 2 and not taken(a, 'author_image') else set(); continue
            u = wrote(a['id'], 'author_image')
            if u.startswith(ANILIST2341) and t > RETRY_DAYS[1] * 86400 and still_ours(a, u, run.cache): a['_bad_image'], a['_small2341'], a['_why_image'], a['imagePath'] = u, 1, 'a larger one', None; out.add(a['id'])
    return out


def bigger2341(pl, old, img):
    """The planned photo comes from another source and has more points than AniList's old one (230 x 345)."""
    u = pl['image']; return bool(u) and u != old and not u.startswith(ANILIST2341) and (img.get(u) or {}).get('px', 10 ** 9) > (img.get(old) or {}).get('px', 230 * 345)


def spread(ids, n):
    """At most n different ids, spread over the list (not only the first series)."""
    ids = list(dict.fromkeys(ids))
    return ids if len(ids) <= n else [ids[i * (len(ids) - 1) // (n - 1)] for i in range(n)]
