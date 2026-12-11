"""Plausibility rules for book metadata (user 2026-12-11, 'Müll-Namen'): generic signs, not known patterns - each finding is a
'look at this', not a sure error. ONE implementation for the hourly import check (tests/private/import_check/imp3.py) and the
offline corpus test (tools/corpus_eval.py). No dependencies (stdlib only).

check(title, subtitle, authors, series, genres, year, lib_genres=None) -> [(rule, suffix, pattern)]
  rule    = the finding name ('plaus: ...', imp3's group heading)
  suffix  = text imp3 appends after its '<ts> <title>' label (kept byte-identical to the old inline checks)
  pattern = normalised shape for clustering (corpus_eval): e.g. the subtitle word, the bracket text shape
series = [(name, sequence)]; lib_genres = Counter of genre -> number of library books (None: rare-genre rule off)."""
import datetime as _dt, re, unicodedata

GERMAN_W = re.compile(r"(?i)[äöüß]|\b(?:und|für|der|die|das|krimis?|romane?|geschichten?|hörspiele?|abenteuer|literatur|klassiker|mittelalter|historische[nr]?|jugend|kinder|liebe|spannung|ratgeber|sachbuch|biografie)\b")
SUB_JUNK_W = re.compile(r"(?i)\b(?:roman|romane|autor|autorin|serie|series|classics|edition|ausgabe|bestseller|prime|netflix|hörspiel|book\s+club|winner|prize|award|novel|thriller|saga|reihe|folge|band\s*\d|book\s*\d|vol\.?\s*\d|teil\s*\d|unabridged|ungekürzt|narrated|gelesen|sprecher|now\s+a|verfilmung|soon\s+a|pick)\b|\|")
SERIES_ODD = re.compile(r"(?i)\b(?:comics?|classics|library|edition|collection|collected|omnibus|box(?:ed)?\s*set|graphic|manga|readers|bookworms|reading\s+order|chronological|publication\s+order)\b")
VOLUME_W = re.compile(r'(?i)\b(?:book|band|teil|vol\.?|volume|folge|#)\s*\d')
# words kept in a shape (everything else -> '…'): kind / format / marketing words
KIND_W = set('''a an the der die das ein eine einer des und and of von vom zum zur
book books band teil vol volume folge part episode chapter kapitel buch bücher
series serie reihe saga romane roman novel novella novels collection sammlung edition ausgabe classics classic klassiker
unabridged ungekürzt abridged gekürzt dramatized dramatised hörspiel hörspiele hörbuch audiobook audio original full cast
mystery thriller krimi krimis fantasy romance litrpg gamelit progression cultivation adventure abenteuer
prize award winner pick club bestseller netflix prime verfilmung now soon major motion picture tv
autor autorin author authors sprecher gelesen narrated by read with jenna gma reese's oprah's
'''.split())


def norm(s):
    s = unicodedata.normalize('NFKD', s or '').encode('ascii', 'ignore').decode().lower()
    return re.sub(r'[^a-z0-9]+', ' ', s).strip()


def shape(text, keep=()):
    """'(Die Gereon-Rath-Romane 1)' -> '(die …-romane #)': digits -> #, kind words kept, other words -> … (runs merged)."""
    out = []
    for tok in re.findall(r"[\w'’.-]+|[^\w\s]", text or ''):
        lo = tok.lower().strip('.')
        if any(ch.isdigit() for ch in lo) and re.fullmatch(r'[\d.,/-]+|[ivxlc]+', lo.strip('#')) or re.fullmatch(r'\d+(?:st|nd|rd|th|\.)?', lo): w = '#'
        elif lo in KIND_W or lo in keep: w = lo
        elif '-' in lo and lo.rsplit('-', 1)[-1] in KIND_W: w = '…-' + lo.rsplit('-', 1)[-1]
        elif not re.search(r'\w', tok): w = tok
        else: w = '…'
        if w == '…' and out and out[-1] == '…': continue
        out.append(w)
    return ' '.join(out).replace('( ', '(').replace(' )', ')').replace('[ ', '[').replace(' ]', ']')


def _pos(hay, needle):
    i = hay.find(needle)
    return 'whole' if hay == needle else 'start' if i == 0 else 'end' if i + len(needle) == len(hay) else 'middle'


def check(title, subtitle, authors, series, genres, year, lib_genres=None, today=None):
    t = title or ''; sub_ = (subtitle or '').strip(); auth = list(authors or []); ser = [(s, q) for s, q in (series or [])]; g = list(genres or [])
    res = []
    if re.search(r'[()\[\]|]', t):
        br = re.findall(r'\([^)]*\)?|\[[^\]]*\]?|\|.*', t)
        res.append(('plaus: bracket or | in title', '', ' + '.join(shape(b) for b in br) or 'unbalanced'))
    if (m := VOLUME_W.search(t)):
        w = re.sub(r'\s*\d.*', '', m.group(0).lower()).rstrip('.')
        res.append(('plaus: volume word in title', '', f"{w} # ({_pos(t.lower(), m.group(0).lower())})"))
    if t and (t.isupper() and len(t) > 4 or t.islower()): res.append(('plaus: title case odd', '', 'upper' if t.isupper() else 'lower'))
    hit = [a_ for a_ in auth if norm(a_) and len(norm(a_)) > 5 and norm(a_) in norm(t)]
    if hit: res.append(('plaus: author name in title', f" | {auth}", _pos(norm(t), norm(hit[0]))))
    if sub_ and (m := SUB_JUNK_W.search(sub_)):
        res.append(('plaus: subtitle looks like a shop line', f" / {sub_[:80]}", re.sub(r'\s*\d+', ' #', m.group(0).lower()).strip()))
    if sub_ and any(norm(s_) and (norm(s_) in norm(sub_) or norm(sub_) in norm(s_)) for s_, _ in ser):
        s0 = next(s_ for s_, _ in ser if norm(s_) and (norm(s_) in norm(sub_) or norm(sub_) in norm(s_)))
        pat = 'whole' if norm(s0) == norm(sub_) else shape(re.sub(re.escape(s0), ' SERIES ', sub_, flags=re.I), keep=('series',))
        res.append(('plaus: subtitle names the series', f" / {sub_[:80]} | {ser}", pat))
    if sub_ and norm(sub_) == norm(t): res.append(('plaus: subtitle = title', '', ''))
    eng_ = [x for x in g if GERMAN_W.search(x)]
    if eng_: res.append(('plaus: German genre', f" | {eng_}", eng_[0]))
    if lib_genres is not None:
        rare_ = [x for x in g if lib_genres[x] <= 2 and x != 'Audiobook']
        if rare_: res.append(('plaus: genre almost no other book has', f" | {rare_}", rare_[0]))
    if g == ['Audiobook'] or (g and set(g) <= {'Audiobook', 'Fiction'}): res.append(('plaus: only placeholder genre', f" | {g}", ', '.join(g)))
    odd = [SERIES_ODD.search(s_) for s_, _ in ser]
    if any(odd): res.append(('plaus: series name looks like a publisher line', f" | {ser}", next(m for m in odd if m).group(0).lower()))
    if any(norm(s_) == norm(t) for s_, q_ in ser if not q_): res.append(('plaus: series = title, no number', f" | {ser}", ''))
    y_ = str(year or '')
    today = today or _dt.date.today()
    if y_ and (not y_.isdigit() or int(y_) > today.year + 1 or int(y_) < 1000): res.append(('plaus: odd year', f" | {y_}", y_))
    return res
