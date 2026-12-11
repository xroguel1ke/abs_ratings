"""Plausibility rules for book metadata (user 2026-12-11, 'Müll-Namen'): generic signs, not known patterns - each finding is a
'look at this', not a sure error. ONE implementation for the hourly import check (tests/private/import_check/imp3.py) and the
offline corpus test (tools/corpus_eval.py). No dependencies (stdlib only).

check(title, subtitle, authors, series, genres, year, lib_genres=None) -> [(rule, suffix, pattern)]
  rule    = the finding name ('plaus: ...', imp3's group heading)
  suffix  = text imp3 appends after its '<ts> <title>' label (kept byte-identical to the old inline checks)
  pattern = normalised shape for clustering (corpus_eval): e.g. the subtitle word, the bracket text shape
series = [(name, sequence)]; lib_genres = Counter of genre -> number of library books (None: rare-genre rule off); known_genres = genre
names that are real category names (never 'rare'; optional)."""
import datetime as _dt, re, unicodedata

GERMAN_W = re.compile(r"(?i)[äöüß]|\b(?:und|für|der|die|das|krimis?|romane?|geschichten?|hörspiele?|abenteuer|literatur|klassiker|mittelalter|historische[nr]?|jugend|kinder|liebe|spannung|ratgeber|sachbuch|biografie)\b")
# F642 (corpus test 2026-12-11): word forms that are content in English ('the Roman Empire', 'How to Pick and Use ...', 'the Prime
# Minister', "Football's Most Elusive Prize", 'Autor werden leicht gemacht') only count in their shop form
SUB_JUNK_W = re.compile(r"(?i)\b(?:roman|romane|vom\s+autor|von\s+der\s+autorin|serie|series|classics|edition|ausgabe|bestseller\w*|prime\s+video|amazon\s+prime|netflix|hörspiel|book\s+club|winner|prize\s+(?:winner|for)|award|novel|thriller|saga|reihe|folge|band\s*\d|book\s*\d|vol\.?\s*\d|teil\s*\d|unabridged|ungekürzt|narrated\s+by|gelesen\s+von|sprecher|now\s+a|verfilmung|soon\s+a|(?:club|jenna|gma)\s+pick)\b|\|")
# F642: a genre tagline ('A Historical Regency Romance Novel', 'A Psychological Thriller', 'Ein epischer Mittelalter-Horror-Roman') or 'A Novel
# of Abigail Adams' is the kept form (abs_ratings drops only 'A Novel' / 'Roman' alone) - marketing words in it still count
TAGLINE_OK = re.compile(r"(?i)^(?:an?|ein|eine|einen)\s+(?:[^|()\[\]\d]{1,80}?\s+|\w+-)[\w-]*(?:novel|novella|thriller|roman|krimi)\.?$"
                        r"|^an?\s+(?:[\w'’-]+\s+){0,4}?novel\s+(?:of|about|in|with|for|from|set|based|inspired|featuring)\s")
TAGLINE_MARKET = re.compile(r"(?i)\b(?:unputdownable|addictive|brand\s+new|gripping|nail-biting|heart-pounding|page-?turn\w*|bestsell\w*|must-read|twisty|spiegel)\b")
GERMAN_CTX = re.compile(r"(?i)[äöüß]|\b(?:und|für|der|die|das|ein|eine|einer|mit|von|zum|zur|im|ist)\b")
OCCASION_W = {'holiday', 'christmas', 'short', 'novella', 'prequel', 'bonus', 'standalone', 'collection', 'boxset', 'box', 'set', 'omnibus'}
# F643 (corpus test 2026-12-11, 302 hits): only imprint / format words and a bracketed edition note ('Slow Horses (German Edition)').
# Not 'library' / 'collection' / 'collected' / 'readers' / a reading order: real series names in the library and on Audible ("Mr.
# Lemoncello's Library", 'Christian Biographies for Young Readers', 'Pern Novels [chronological order]', 'Ascend Online [publication
# order]'); 'classics' only on an unnumbered series ("BBC Children's Classics"; 'Jan Tenner Classics' #10 is a real numbered series)
SERIES_ODD = re.compile(r"(?i)\b(?:comics?|omnibus|box(?:ed)?\s*set|graphic\s+novels?|manga|bookworms)\b|[(\[][^()\[\]]*\bedition\s*[)\]]")
SERIES_ODD_UNNUMBERED = re.compile(r"(?i)\bclassics\b")
VOLUME_W = re.compile(r'(?i)\b(?:book|band|teil|vol\.?|volume|folge|#)\s*\d')
# F642: Audible's own split / pack / date / frequency brackets are no junk: '(Part 1 of 2)', '(2 of 3)', '(1770-1827)', '(4 in 1)',
# '(Books 1-3)', '(174 Hz)'
BRACKET_OK = re.compile(r'(?i)^[(\[]\s*(?:(?:(?:part|teil)\s+)?\d+\s+(?:of|von)\s+\d+|\d{3,4}\s*[-–/]\s*\d{2,4}|\d+\s*(?:-?in-?|in)\s*\d+|(?:books?|bände|band|teile?|folgen?)\s+\d+\s*[-–]\s*\d+|[\d.,]+\s*hz)\s*[)\]]$')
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


def _tagline_ok(sub_, m):
    """F642: the shop word sits in a kept genre tagline, or 'roman' is the English word (no German around it)."""
    w = m.group(0).lower()
    if w in ('roman', 'romane') and not GERMAN_CTX.search(sub_) and sub_.strip().lower() not in ('roman', 'romane'): return True
    return w in ('novel', 'thriller', 'roman') and bool(TAGLINE_OK.match(sub_)) and not TAGLINE_MARKET.search(sub_) and '|' not in sub_


def _more_than_series(sub_, s_):
    """F642: the subtitle names the series inside real content ('The Finale to ...' stays flagged; 'The Essential Companion to "The First 90
    Days"', 'Stories from Joe Pickett Country', 'A Short Story Prequel to The Whistler' are content): 2+ other content words."""
    rest = norm(sub_).replace(norm(s_), ' ') if norm(s_) in norm(sub_) else ''
    cw = [x for x in rest.split() if len(x) >= 4 and not x.isdigit() and x not in KIND_W and x not in OCCASION_W]
    return len(cw) >= 2


def _volume_ok(t, m, ser):
    """F642: a volume word that is the series' own form - an episode prefix ('Bibi Blocksberg, Folge 2: Hexerei in der Schule'), 'Volume 2 of
    2', or the title is only the own series name + its own number ('That Time I Got Reincarnated as a Slime, Vol. 9' on #9)."""
    rest = t[m.end():]
    if re.match(r'\s*:\s+\S', rest) and not re.search(r'[()\[\]]', t[:m.start()]): return True
    if re.match(r'(?i)\s+(?:of|von)\s+\d', rest): return True
    num = re.sub(r'\D', '', m.group(0))
    head = norm(re.sub(r'[,:\s-]+$', '', t[:m.start()]))
    return bool(head) and not rest.strip(' .') and any(norm(s_) and (norm(s_).startswith(head) or head.startswith(norm(s_)))
                                                        and str(q_ or '').split('.')[0] == num for s_, q_ in ser)


def _author_junk(t, a_):
    """F642: an own author in the title is the title in most shop titles ("Allen Carr's Easy Way", 'The Letters of J. R. R. Tolkien', 'David
    Sedaris: Live', a memoir named after its author); only the folder / tag forms count: 'Author - Title', 'Title - Author', 'Title by
    Author', 'Title (Author)'."""
    a = re.escape(a_.strip())
    return bool(re.match(rf'(?i)^\s*{a}\s+[-–]\s+\S', t) or re.search(rf'(?i)\S\s+(?:[-–]|by|von)\s+{a}\s*$', t) or re.search(rf'(?i)[(\[]\s*{a}\s*[)\]]\s*$', t))


def check(title, subtitle, authors, series, genres, year, lib_genres=None, today=None, known_genres=None):
    t = title or ''; sub_ = (subtitle or '').strip(); auth = list(authors or []); ser = [(s, q) for s, q in (series or [])]; g = list(genres or [])
    res = []
    if re.search(r'[()\[\]|]', t):
        br = re.findall(r'\([^)]*\)?|\[[^\]]*\]?|\|.*', t)
        # F642: a bracket the book's series name carries too ('Pimsleur Chinese (Mandarin)') or an Audible split / pack bracket is fine
        br = [b for b in br if not BRACKET_OK.match(b) and not any(norm(b) and norm(b) in norm(s_) for s_, _ in ser)] if br else br
        if br or not re.findall(r'\([^)]*\)|\[[^\]]*\]', t):
            res.append(('plaus: bracket or | in title', '', ' + '.join(shape(b) for b in br) or 'unbalanced'))
    if (m := VOLUME_W.search(t)) and not _volume_ok(t, m, ser):
        w = re.sub(r'\s*\d.*', '', m.group(0).lower()).rstrip('.')
        res.append(('plaus: volume word in title', '', f"{w} # ({_pos(t.lower(), m.group(0).lower())})"))
    if t and (t.isupper() and len(t) > 4 or t.islower()): res.append(('plaus: title case odd', '', 'upper' if t.isupper() else 'lower'))
    hit = [a_ for a_ in auth if norm(a_) and len(norm(a_)) > 5 and norm(a_) in norm(t) and _author_junk(t, a_)]
    if hit: res.append(('plaus: author name in title', f" | {auth}", _pos(norm(t), norm(hit[0]))))
    if sub_ and (m := SUB_JUNK_W.search(sub_)) and not _tagline_ok(sub_, m):
        res.append(('plaus: subtitle looks like a shop line', f" / {sub_[:80]}", re.sub(r'\s*\d+', ' #', m.group(0).lower()).strip()))
    if sub_ and any(norm(s_) and (norm(s_) in norm(sub_) or norm(sub_) in norm(s_)) and not _more_than_series(sub_, s_) for s_, _ in ser):
        s0 = next(s_ for s_, _ in ser if norm(s_) and (norm(s_) in norm(sub_) or norm(sub_) in norm(s_)))
        pat = 'whole' if norm(s0) == norm(sub_) else shape(re.sub(re.escape(s0), ' SERIES ', sub_, flags=re.I), keep=('series',))
        res.append(('plaus: subtitle names the series', f" / {sub_[:80]} | {ser}", pat))
    if sub_ and norm(sub_) == norm(t): res.append(('plaus: subtitle = title', '', ''))
    eng_ = [x for x in g if GERMAN_W.search(x)]
    if eng_: res.append(('plaus: German genre', f" | {eng_}", eng_[0]))
    if lib_genres is not None:
        # known_genres (F643): real category names (corpus test: every English Audible ladder step of the corpus) - 'Geology' on a geology
        # book is rare in a fiction library but no junk name; untranslated German names stay suspicious (not passed as known)
        rare_ = [x for x in g if lib_genres[x] <= 2 and x != 'Audiobook' and x not in (known_genres or ())]
        if rare_: res.append(('plaus: genre almost no other book has', f" | {rare_}", rare_[0]))
    if g == ['Audiobook'] or (g and set(g) <= {'Audiobook', 'Fiction'}): res.append(('plaus: only placeholder genre', f" | {g}", ', '.join(g)))
    odd = [SERIES_ODD.search(s_) or (None if q_ else SERIES_ODD_UNNUMBERED.search(s_)) for s_, q_ in ser]
    if any(odd): res.append(('plaus: series name looks like a publisher line', f" | {ser}", next(m for m in odd if m).group(0).lower()))
    if any(norm(s_) == norm(t) for s_, q_ in ser if not q_): res.append(('plaus: series = title, no number', f" | {ser}", ''))
    y_ = str(year or '')
    today = today or _dt.date.today()
    if y_ and (not y_.isdigit() or int(y_) > today.year + 1 or int(y_) < 1000): res.append(('plaus: odd year', f" | {y_}", y_))
    return res
