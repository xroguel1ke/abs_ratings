"""F957 (2026-12-23, 16 audiobooks without a narrator, no source names one): the import chain listens to the first and last 150 s of such a book and writes its transcript
to spoken_narrators.json {ABS item id: {abs_id, path, title, date, language, intro, credits, heard}}. run() writes a heard name only when it is proven as a narrator's:
  1. the credit is this book's own: 'read by ...' behind its title or 'this book' with nothing unknown in between (plain()), no advertisement, nobody else reading
     along ('and a full cast', 'and others', a name the recogniser did not mark) (credits())
  2. the name is one of the narrators of the library or of Audible's stored answers (pick()); a small hearing mistake counts when exactly one of them fits and stands on a
     book of the same series / author - otherwise Audible's catalogue is asked once by narrator (ask(), MAX_ASK names per run, the answer is kept for good) whether somebody
     really has the heard name; without a common book a mistake counts only in a name of three parts or beside a proven fellow reader
'<Name> liest <Titel> von <Autor>' at the start counts, too, but the name only from a catalogue record (reads()).
F1200 (tests/test_f1200_spoken_proof.py): a credit also counts when the title is misheard but the closing announcement frames it (framed()); a recording of the Library of Congress is looked up in the catalogue
of its talking books, a German one nobody else knows in the German National Library (catalogue()): the spelling of a record of this very book, one request per book, answer kept.
F1720 - F1723 (tests/test_f1720_spoken_names.py): 'confirmed' names need no catalogue; a heard name ends where the next sentence begins; 'read by the author' / 'written and read by' = the author, also with guests; a corrected transcript is judged again.
Anything else: nothing is written, the book stays without narrator. What was written stands in spoken957.json: guard() keeps the other passes from changing it (only Audible's
own list may), FILLED_NARR and mark() keep it from proving Audible's recording. Journal source: SOURCE."""
import collections, difflib, json, logging, os, re, threading, time, unicodedata
import zlib
import xml.etree.ElementTree as ET
from xml.parsers import expat

FILE, STATE_FILE, SOURCE = 'spoken_narrators.json', 'spoken957.json', 'spoken_narrator957'
MAX_ASK = 3
# F1200: public catalogues without registration (SRU, MARC 21): name -> (address, record schema). Hosts: net_guard.OPTIONAL
CATALOGUES = {'nls': ('http://lx2.loc.gov:210/NLSBPH', 'marcxml'), 'dnb': ('https://services.dnb.de/sru/dnb', 'MARC21-xml')}
MAX_CAT, CAT_AGAIN, CAT_GAP = 3, 180 * 86400, 2  # questions per run; a question without a proof is asked again after half a year; seconds between two
CAT_BYTES, CAT_SECONDS, BAD_AGAIN = 4_000_000, 40, 3 * 86400  # the largest answer (unpacked), the whole time for one question, the pause for a question without a readable answer
BAD = {}  # {question: when} - no readable answer: the others have their turn first
CAT = {}  # {'nls|title|author': {'t': when, 'r': [{'n': [narrators], 'm': minutes or 0, 'w': record}]}} - the recordings of this very book in the catalogue
SET = {}  # {library_item: {'t': title, 'n': [narrators], 'm': minutes of the audio}} - what this rule wrote
ASKED = {}  # {heard name (key): {'q': as heard, 'p': [[narrator, [authors]]]}} - Audible's answers, for good
GONE = set()  # books whose file has another length than the one that was heard, seen by the book step of this run (mark())
ASKS = [0]  # questions of this run, spoken_check.py goes on counting
_READ = {}  # {path: (print, content)} of the chain's file

RE_CREDIT = re.compile(r'(?i)\b(?:(?:read|red|narrated|performed)(?:\s+(?:for|to)\s+you)?\s+by|(?:gelesen|gesprochen|vorgetragen)\s+vo[nm])\s+')
RE_AUTHOR = re.compile(r"(?i)(?:the\s+|der\s+|dem\s+)?(?:author|autor(?:in)?)\b(?!\s*(?:of|von|des|der)\b|['’]s)")
RE_JOIN = re.compile(r'(?i)\s*(?:,\s*(?:and|und|&)?|and\b|und\b|&|\+)\s*')
RE_MORE = re.compile(r"[A-ZÄÖÜ][\w.'’-]*\s+[A-ZÄÖÜ]")
RE_LIST = re.compile(r"(?:[A-ZÄÖÜ][\w.'’-]*\s+){1,3}[A-ZÄÖÜ][\w'’-]*(?:,\s*(?:[A-ZÄÖÜ][\w.'’-]*\s+){1,3}[A-ZÄÖÜ][\w'’-]*)*,?\s+(?:and|und|&)\s+[A-ZÄÖÜ][\w.'’-]*\s+[A-ZÄÖÜ]")
RE_AD = re.compile(r"(?i)\b(?:available|coming\s+(?:soon|next)|also\s+(?:by|from|read|listen)|look\s+for|other\s+(?:titles|books|audio ?books|great)|next\s+(?:book|volume|title|instal\w+|audio ?book)"
                   r"|if\s+you(?:['’]ve)?\s+(?:have\s+)?(?:enjoyed|liked)|you\s+(?:may|might|can)\s+also|preview|excerpt|sneak\s+peek|check\s+out|don['’]?t\s+miss|be\s+sure|sequel|continues\s+(?:in|with)"
                   r"|listen\s+to|auch\s+(?:als|bei|von)|ebenfalls|weitere\w*|demnächst|erschein\w+|erschienen|erhältlich|im\s+handel|[lh]\w*probe|(?:lesen|hören)\s+sie|nächste\w*\s+(?:band|teil|buch|folge)|fortsetzung|empfehl\w+)\b")
RE_OPENING = re.compile(r'(?i)\b(?:this\s+(?:(?:un)?abridged\s+)?(?:audio ?)?(?:book|program(?:me)?|recording|reading)|diese[rs]?\s+(?:hörbuch|buch|lesung|aufnahme))\b')
# in front of the title in its sentence: nothing, or one of these ('Children of Dune', 'from the author of Carrie', 'I am Legend' are other books)
RE_LEAD = re.compile(r"(?i)(?:^|\b(?:presents?|presenting|concludes?|präsentier(?:t|en)|(?:end|production|recording|reading|presentation|performance|conclusion|edition)\s+of|(?:ende|lesung|hörbuchs?)\s+(?:von|des|der)|heard"
                     r"|listen(?:ing|ed)\s+to|(?:this|that)(?:\s+is|['’]s|\s+was|\s+has\s+been)|(?:sie\s+)?hör(?:en|ten)(?:\s+sie)?|das\s+(?:war|ist)))\W*(?:the|das|die|der)?\W*$")
# between the title and the credit stands nothing but this (plain())
RE_FILL = re.compile(r"(?i)[\s.,;:–—-]+|(?:and|und|is|was|wird|wurde|has\s+been|this|the|an?|eine?|novel(?:la)?|roman|thriller|audio ?book|book|recording|reading|program(?:me)?|(?:un)?abridged|lesung|hörbuch|(?:un)?gekürzte?"
                     r"|bearbeitet|adapted|abridged|directed|produced|dramati[sz]ed)\b")
RE_WRITER = re.compile(r"(?i)(?:(?:written|geschrieben)\s+)?(?:by|von)\s+([^.,;:!?]+)")
RE_CREW = re.compile(r"(?i)(?:text\s+|cover\s+)?(?:(?:illustrated|translated|adapted|edited|abridged|directed|produced|published|dramati[sz]ed|illustriert|übersetzt|bearbeitet)(?:\s+(?:and|und)\s+\w+)?\s+(?:by|von)\s+[^.,;:!?]+|copyright\b[^.]*)")
RE_VOLUME = re.compile(r"(?i)\b(?:book|volume|vol|band|teil|part|number|episode)\b\.?\s+\w+")
RE_SAYS = re.compile(r"(?i)(?:^\s*(?:is|was|has\s+been|wird|wurde)|\bit(?:['’]s|\s+is|\s+was|\s+has\s+been))\s*$")
# behind the names: somebody else reads, too, or the name goes on ('Grace Hall Miller')
RE_CAST = re.compile(r"(?i)[\s,.]*(?:(?:(?:and|und|with|mit)(?!\s+(?:produ|post|direct|publish|record|edit|is\b|was\b|musi))|&|as|als|sowie|plus|featuring|feat|among|unter|u\.\s*a\b|et\s+al)(?!\w)|(?:a\s+)?full\s+cast\b|others\b|andere\w*\b|(?:also\s+)?(?:read|narrated|performed|gelesen|gesprochen)\s+(?:by|von)\b)")
RE_ON = re.compile(r"-\w|\s+(?-i:[A-ZÄÖÜ])")
RE_CREWNAME = re.compile(r"(?i)(?:executive|senior\s+produ\w+|co-?produ\w+|regie|musik|produ\w+|direct\w*|record\w*|copyright|redaktion|ton|music|übersetz\w*|translat\w*|audible|audio\w*|penguin|random|hörbuch\w*|der|die|das|in|for|the|this|chapter|kapitel|erste\w*|part|teil)\b")
RE_SELF = re.compile(r'(?i)\bthis\s+is\s+the\s+author,?\s+')
RE_IAM = re.compile(r"(?:^|[.!?,:]\s+)(?i:this\s+is|i['’]?m|i\s+am|my\s+name\s+is|hier\s+ist|ich\s+bin)\s+((?:[A-ZÀ-ÖØ-Þ][\w.'’-]*\s+){1,3}[A-ZÀ-ÖØ-Þ][\w'’-]*),?\s+(?i:(?:and\s+)?(?:i['’](?:m|ll\s+be)\s+)?reading|(?:und\s+)?(?:ich\s+)?lese)\s+")  # F2787
RE_BYE = re.compile(r"(?i)\bthis\s+is\s+((?:\w+\.?\s+){0,3}\w+)\.\s+(?:i|we)\s+hope\s+you(?:['’]ve|\s+have)?\s+enjoyed\b")
# F1200: the closing announcement up to the title; the formula of the Library of Congress behind the names; a recording of the library at all
RE_END = re.compile(r"(?i)\b(?:(?:the\s+)?end\s+of|here\s+ends|(?:this|that)\s+concludes|ende\s+(?:von|des|der))\s+")
RE_STUDIO = re.compile(r"(?i)[\s,.]*in\s+the\s+studios?\s+of\b.{0,120}?\bfor\s+the\s+library\s+of\s+congress\b")
RE_LOC = re.compile(r"(?i)\bfor\s+the\s+library\s+of\s+congress\b|\blibrary\s+of\s+congress\s+annotation\b")
# a recording for the blind: its reader is often in no shop, and a misheard name there is easily somebody else's ('Patrick Hogan')
RE_TALKING = re.compile(r"(?i)\blibrary\s+of\s+congress\b|\btalking\s+books?\b|\bnational\s+institute\s+(?:for|of)\s+(?:the\s+)?blinds?\b|\bfor\s+the\s+blind\b|\b(?:RNIB|CNIB)\b|\bcassette\s+(?:player|in\s+this\s+book)\b|\bblindenhör\w+")
# '<Name> liest <Titel> von <Autor>' at the start (reads())
RE_READS = re.compile(r"(?:^|[.!?:]\s+)\W*((?:[^\W\d_a-zäöüß][\w'’-]*\.?\s+){1,3}[^\W\d_a-zäöüß][\w'’-]*)\s+(?:liest|reads)[:,]?\s+")
RE_SPELLED = re.compile(r"\b(?:[A-Z]-)+[A-Z]\b\.?")
RE_COAUTHOR = re.compile(r"\s*(?:and|&)\s+(?!(?:The|A|An)\b)(?:[A-Z][\w'’-]*\s*){2,3}(?=[.,]|$)")
RE_JR = re.compile(r'(?i)[\s,]+(?:jr|sr|ii|iii|iv)\.?\s*$')
RE_ROMAN = re.compile(r"\b((?i:part|book|volume|vol\.?|band|teil|buch),?\s+)(I(?=\s*(?:[,.:;)]|$))|II|III|IV|V|VI|VII|VIII|IX|X)\b(?!['’])")
# F1720: a credit for a piece of the book only ('with an introduction written and read by Jim Butcher')
RE_FRAME = re.compile(r"(?i)\b(?:introduc\w+|foreword|afterword|preface|prologue?|epilogue?|appendix|interview|essay|acknowledge?ments?|vorwort|nachwort|einleitung)\b")
RE_PIECE = re.compile(RE_FRAME.pattern + r"|\b(?:stor(?:y|ies)|poems?|notes?|geschichten?)\b")
# F1721: words that stand behind a name only because the recogniser left the full stop out ('Read by George Hagen Colonel Kurt Steiner gunned down', 'Kate Redding Preface Writing the final volume')
RE_NEXT = re.compile(r"(?i)(?:preface|prologue?|introduction|foreword|epigraph|chapter|part|vorwort|einleitung|kapitel|colonel|captain|lieutenant|sergeant|inspector|professor|mrs?|ms|track|disc|side|this|these|the|when|what|there|it|diese[rs]?|als)\.?")
RE_HEADING = re.compile(r"(?i)(?:mrs?|ms|preface|prologue?|introduction|foreword|epigraph|chapter|vorwort|einleitung|kapitel)\.?")  # nobody is called that; 'Mary Ann Side.' may be a name
RE_SMALL = re.compile(r"(?:In|For|With|At|On|And|Und|Mit|Für|Im)")
# a piece named directly in front of the credit ('the letters read by'), not 'This book contains four parts and is read by'
RE_PIECE_AT = re.compile(r"(?i)\b(?:letters?|chapters?|parts?|sections?|passages?|excerpts?|quot(?:es?|ations?)|footnotes?|songs?|lyrics|dedication|briefe?|kapitel|teile?|widmung|gedichte?|lieder)\b\W*(?:(?!and\b|und\b)\w+\W+)?$")
RE_TAIL = re.compile(r"\s+(?:[A-ZÀ-ÖØ-Þ][\w'’-]*\.?\s+){0,2}[A-ZÀ-ÖØ-Þ][\w'’-]*\s*(?:[.,;:!?]|$)")  # 'George Hagan| Smith.', 'David Ford| Kate Hill.': the name goes on, or a second reader
RE_GO = re.compile(r"\s*(?:[.,;:!?]|$|(?i:in|for|with|at|on|and|und|mit|für|im|produced|directed|recorded|copyright)\b)")
RE_NAME = re.compile(r"((?:(?:(?:[A-Z]\.\s?)+|(?:Dr|St|Prof)\.\s+|[A-ZÀ-ÖØ-Þ][\w'’-]*\s+)(?:(?:de|del|den|der|di|du|la|le|ten|ter|van|von|zu)\s+)*){1,3}[A-ZÀ-ÖØ-Þ][\w'’-]*(?:\s[JS]r\b)?)")
# F1722: 'written and read by <X>': X is the author, however the recogniser spells him
RE_JOINT = re.compile(r"(?i)\b(?:written|geschrieben)\s+(?:and|und)\s+$")
# F1722: the author reads, others only join him ('read by the author with guests Brad Bird ...', 'written and read by Sarah Vowell with Conan O'Brien as Robert Todd Lincoln')
RE_GUESTS = re.compile(r"[\s,]*(?i:with|featuring|mit)\s+(?:(?i:(?:(?:his|her|their|very|special)\s+)*guests?(?:\s+(?:stars?|appearances?|voices?))?|gästen)\b|(?:[A-ZÄÖÜ][\w.'’-]*\s+){1,4}(?:as|als)\s)")
ROMAN = {r: str(i) for i, r in enumerate('I II III IV V VI VII VIII IX X'.split(), 1)}
RE_PART = re.compile(r"(?i)\b(?:part|book|volume|vol\.?|band|teil|buch)\s+\w+\W*$")
FILL_TITLE = set('part parts books teil teile through to a an of in this novel unabridged recording production reading audiobook light story series roman hörbuch'.split())
NUMBER = {w: str(i % 12 + 1) for i, w in enumerate('one two three four five six seven eight nine ten eleven twelve eins zwei drei vier funf sechs sieben acht neun zehn elf zwolf'.split())}
STOP = {'the', 'and', 'der', 'die', 'das', 'und', 'von', 'des', 'for', 'with', 'ein', 'eine', 'vol', 'volume', 'book', 'band'}


def ratio(a, b): return difflib.SequenceMatcher(None, a, b, autojunk=False).ratio()


def sound(A, w, crisp=False):
    """How a word of a name sounds, roughly: its consonants without their spelling ('Redding' / 'Reading', 'Talbach' / 'Thalbach', 'Named' / 'Németh'). crisp: b / p, d / t, g / k, v / w / f stay apart."""
    s = re.sub(r'[^a-z]', '', A.fold_accents_s(w).lower())
    s = re.sub(r'(?<!s)c(?=[eiy])', 's', s)  # 'Faciliman' / 'Suleyman'
    for a, b in (('sch', '$'), ('sh', '$'), ('ph', 'f'), ('th', 't'), ('ck', 'k'), ('ch', 'k'), ('x', 'ks')): s = s.replace(a, b)
    s = s.translate(str.maketrans('cqz', 'kks') if crisp else str.maketrans('cqgdbvwz', 'kkktpffs')); s = ('0' if s[:1] in tuple('aeiou') else '') + re.sub(r'[aeiouyjh]', '', s)
    return re.sub(r'(.)\1+', r'\1', s)


def parts(A, n): return [x for w in re.split(r'[\s-]+', A.fold_accents_s(n or '').lower()) if (x := re.sub(r'[^a-z]', '', w))]


def misheard(A, heard, name):
    """The same name with one part misheard: every other part to the letter; that part has five letters or more, sounds the same and is one letter off - of three parts
    or more a rough likeness is enough. The end of a first name decides ('Christian' / 'Christina')."""
    from abs_series import one_slip909
    a, b = parts(A, heard), parts(A, name); off = [i for i, (x, y) in enumerate(zip(a, b)) if x != y]
    if len(a) != len(b) or len(a) < 2 or len(off) != 1: return False
    x, y = a[off[0]], b[off[0]]
    if min(len(x), len(y)) < 5 or x[0] != y[0] or sound(A, x) != sound(A, y) or off[0] == 0 and x[-1] != y[-1]: return False
    return one_slip909(x, y) or len(a) >= 3 and ratio(x, y) >= 0.5


def arabic(s): return RE_ROMAN.sub(lambda m: m[1] + ROMAN[m[2]], str(s or ''))  # 'Part II' -> 'Part 2'


def words(A, s): return [NUMBER.get(x, x) for w in str(s or '').split() if (x := re.sub(r'[^a-z0-9]', '', A.fold_accents_s(w).lower()))]


def title_forms(A, title, series):
    """The title and its last part without the series ('Merle. Das Gläserne Wort' -> 'Das Gläserne Wort')."""
    title = arabic(title); out, own = [words(A, title)], {''.join(words(A, s)) for s in series}
    p = [x for x in re.split(r'[.:–—]\s+|\s+-\s+', str(title or '')) if x.strip()]
    if len(p) > 1 and len(w := words(A, p[-1])) >= 2 and not {'vol', 'volume', 'book', 'band', 'teil', 'part'} & {w[0]} and ''.join(w) not in own: out.append(w)
    if '-' in str(title or '') and (w := words(A, re.sub(r'(?<=\w)-(?=\w)', ' ', title))) not in out and any(x.isdigit() for x in w): out.append(w)  # F2788: 'The Three Body Problem', 'Catch 22': a word that is a number stands alone there
    return [w for w in out if w]


def find_title(A, forms, text):
    """[(start, end)] where the recogniser wrote this title ('Das Glesene Wort', 'White Goldweilder'). Every longer word has to be there, a number exactly."""
    tok = [(m.start(), m.start() + len(re.sub(r'\W+$', '', m[0])), w) for m in re.finditer(r'\S+', text) if (w := ''.join(words(A, m[0])))]; out = []
    for f in forms:
        hits = []; t = ''.join(f); st = sound(A, t); big = [w for w in f if len(w) >= 4 and w not in STOP]; dig = sorted(w for w in f if w.isdigit())
        for i in range(len(tok)):
            best = (0, None)
            for n in {max(1, len(f) - 1), len(f), len(f) + 1}:
                g = tok[i:i + n]; s = ''.join(x[2] for x in g)
                if len(g) < n or sorted(x[2] for x in g if x[2].isdigit()) != dig: continue
                r = ratio(s, t)
                if len(t) < 5: ok = s == t and text[g[0][0]].isupper()
                else: ok = r >= 0.9 or r >= 0.75 and big and all(any(ratio(w, x[2]) >= 0.75 for x in g) for w in big)
                if not ok and n != len(f) and len(st) >= 5 and sound(A, s) == st: ok, r = True, max(r, 0.75)  # F1200: misheard across the words ('The Back to War' = 'The Bacta War')
                if ok and r > best[0]: best = (r, (g[0][0], g[-1][1]))
            if best[1]: hits.append(best)
        own = []
        for _, x in sorted(hits, key=lambda h: (-h[0], h[1])):  # the best of those that overlap: 'Second Foundation' only holds 'Foundation'
            if not any(x[0] < b and a < x[1] for a, b in own): own.append(x)
        out += own
    return out


def own_title(A, forms, text, others):
    """find_title() without the places that name another book of this author here to the letter ('Grey Sister' beside 'Red Sister', 'Eragon - Der Auftrag des Ältesten' beside 'Eragon')."""
    said = lambda s, e: ''.join(words(A, arabic(text[s:e])))
    return [(s, e) for s, e in find_title(A, forms, text) if not others or (w := said(s, e)) not in others and not any(len(o) > len(w) and o.startswith(w) and any(said(s, x.end()) == o for x in re.finditer(r'\S+', text[:e + 120]) if x.end() > e) for o in others)]


def plain(A, gap, authors, volumes):
    """Between the title and the credit stands only what belongs to this book: a subtitle before the author, the author, other roles, 'this audiobook is'.
    Anything unknown ('and The Shining', 'Chapter one', 'introduction', 'not') makes the credit doubtful. volumes: 'Book Two' may stand there."""
    au = [p for a in authors for p in parts(A, a)]; wrote = comma = False; gap = re.sub(r'\b([A-Z])\.', r'\1', gap)
    if not volumes and RE_VOLUME.search(gap): return False
    def writer(m):
        w = parts(A, m[1]); w = w[:-1] if w and w[-1] in ('and', 'und', 'is', 'was') else w; w = [x for x in w if len(authors) < 2 or x not in ('and', 'und')]
        like = [any(ratio(p, x) >= 0.6 for p in au) for x in w]
        return any(like) and not {'and', 'und', 'the', 'der', 'die', 'das'} & set(w) and (len(w) <= len(au) or all(k or len(x) == 1 for k, x in zip(like, w)))
    while gap:
        if not wrote and (m := RE_WRITER.match(gap)):
            if not writer(m): return False
            wrote = True
        elif not (m := RE_CREW.match(gap)):  # the subtitle: only behind a comma and in front of the author
            m = re.match(r"(?!(?:and|und)\b)[^.!?]*?[\s,](?=(?:(?:written|geschrieben)\s+)?(?:by|von)\s)", gap) if comma and not wrote else None
            if not (m and (n := RE_WRITER.match(gap[m.end():])) and writer(n)) and not (m := RE_FILL.match(gap)): return False
        comma = bool(re.fullmatch(r'[\s,;:–—-]*[,;:–—-][\s,;:–—-]*', m[0])); gap = gap[m.end():]
    return True


def own_credit(A, text, m, rest, forms, authors, series, intro, others=(), joint=None):
    """The credit at m (rest = the text behind its names) speaks of this book: its title - or 'this book' in a text that names the title - stands before it, nothing else in between.
    joint: where 'written and read by <the author>' begins; the subtitle may stand in front of it ('..., the stories behind the lines on our maps. Written and read by')."""
    at = m.start() if joint is None else joint; found = own_title(A, forms, text, others)
    if not found or RE_AD.search(text[max(0, at - 400):at]) or RE_AD.search(re.match(r'[^.]{0,80}', text[m.end():])[0]): return False
    au = {p for a in authors for p in parts(A, a)}
    def lead(s):
        before = re.split(r'[.!?:]\s+', text[max(0, s - 150):s])[-1]; p = [x for x in before.split(',') if x.strip()]
        if len(p) > 1 and RE_LEAD.search(', '.join(p[:-1]) + ' ') and (w := [y for y in words(A, p[-1]) if y not in ('a', 'an', 'the')]) and any(len(w) == len(v) >= 2 and all(ratio(a, b) >= 0.75 for a, b in zip(w, v)) for v in (words(A, x) for x in series)): return True  # F1280: 'X presents, A Sanderson Curiosity, <title>'
        return bool(RE_LEAD.search(before)) or all(any(ratio(p, w) >= 0.8 for p in au) for w in parts(A, re.sub(r"['’]s\b", '', before)))  # 'Stephen King's Carrie'
    if joint is not None and intro and any(at - 160 <= e <= at and lead(s) and re.fullmatch(r"[,:;–—-]\s+(?!(?:and|und|with|mit)\b)[^.!?]{3,120}[.,]?\s*", text[e:at]) and not RE_FRAME.search(text[e:at]) and not RE_VOLUME.search(text[e:at]) for s, e in found): return True
    own = {''.join(words(A, x)) for x in series}; volumes = bool(own) and all(''.join(f) not in own for f in forms)  # 'Overlord, Volume 4' is not 'Overlord'
    if any(at - 300 <= e <= at and lead(s) and not (e - s < 5 and re.match(r'\s+(?:is|was|has)\b', text[e:])) and plain(A, text[e:at], authors, volumes) for s, e in found): return True  # 'It was read by'
    o = [x.end() for x in RE_OPENING.finditer(text, max(0, at - 160), at)]
    # 'This book contains 12 chapters. It's 6,058 minutes long, and it's read by ...': no other name or title in it
    if o and RE_SAYS.search(gap := text[o[-1]:at]) and not re.search(r'[^\s.!?]\s+[A-ZÄÖÜ]', gap): return True
    after = len(text) - len(rest); after += len(re.match(r'[\s.,]*', rest)[0])
    return intro and not text[:at].strip(' .,') and any(s == after for s, _ in found)  # 'Read by X. The One Tree, by ...'


def settled(A, text, title, series):
    """F1200: one way of writing for what an announcement says: 'Part II' = 'part two', 'and the studios of' = 'in the studios of', no series name between a title and its number
    ('The Book of Lost Tales, the history of Middle Earth, part two')."""
    text = re.sub(r'(?i)\b(?:and|at) the studios of\b', 'in the studios of', arabic(' '.join(text.split())))
    if RE_PART.search(arabic(title)):
        for w in (words(A, s) for s in series):
            for s, e in sorted(find_title(A, [w], text), reverse=True) if len(w) >= 3 else ():
                if text[:s].endswith(', ') and re.match(r',\s*(?:part|book|volume|vol|band|teil)\b', text[e:], re.I): text = text[:s - 2] + text[e:]
    return text


def by_author(A, text, authors):
    """'by <the author>' at the start of text -> the end of the name, None = somebody else. Initials do not count ('Stephen Donaldson')."""
    if not (m := re.match(r'(?i)[\s,]*(?:(?:written|geschrieben)\s+)?(?:by|von)\s+((?-i:(?:[A-Z]\.?\s*)(?![a-zäöü]))*)', text)): return None
    tok = [x for x in re.finditer(r"[^\s,;:!?]+", text[m.end():m.end() + 120]) if not re.fullmatch(r'[A-Z]\.?', x[0])]
    for a in authors:
        p = [x for x in parts(A, a) if len(x) > 1]; t = tok[:len(p)]
        if p and len(t) == len(p) and all(len(y := parts(A, x[0])) == 1 and ratio(q, y[0]) >= 0.6 for q, x in zip(p, t)) and not any(re.search(r'[.]$', x[0]) for x in t[:-1]): return m.end() + t[-1].end() - (t[-1][0][-1] == '.')
    return None


def announced(A, intro, forms, authors, others=()):
    """The recording opens as this book: its title - first in its sentence or behind 'Book 4,' - and its author."""
    for s, e in own_title(A, forms, intro[:1500], others):
        before = re.split(r'[.!?:]\s+', intro[max(0, s - 150):s])[-1]
        if (RE_LEAD.search(before) or RE_PART.search(re.sub(r"(?i)(?:the|das|die|der)?\W*$", '', before))) and by_author(A, intro[e:], authors) is not None: return True
    return False


def framed(A, text, m, rest, names, forms, authors, series, opened, mates, others):
    """F1200: the credit at m stands in the closing announcement ('That is the end of <title> by <author>, and read by ...') though its title is misheard or shortened ('the one', 'Star Wars, X-Wing
    books four through six'). The author has to be named there, nothing unknown may follow him, no advertisement; the title holds no word foreign to this book and its series, and one more thing speaks
    for it: the recording opened with title and author, the Library of Congress' own formula stands behind the names, or these narrators read another volume of the series here (mates).
    A foreign title passes only with the opening AND the formula, the title of another book of the author here (others) never without the formula ('Defiance of the Fall' in volume 15)."""
    at = m.start(); ends = list(RE_END.finditer(text, max(0, at - 300), at))
    if not ends or RE_AD.search(text[max(0, at - 400):at]) or RE_AD.search(re.match(r'[^.]{0,80}', text[m.end():])[0]): return False
    gap = text[ends[-1].end():at]; b = next((x for x in re.finditer(r'(?i)[\s,]+(?:by|von)\s', gap)), None)
    if not b or re.search(r'[.!?]\s', gap[:b.start()]) or (n := by_author(A, gap[b.start():], authors)) is None: return False
    loc = bool(RE_STUDIO.match(rest)); tail = RE_SPELLED.sub('', gap[b.start() + n:])
    if loc: tail = RE_COAUTHOR.sub('', tail, count=1)  # a compilation: 'by Michael A. Stackpole and Aaron Allston'
    if not plain(A, tail.strip(), authors, True): return False
    own = {w for f in forms for w in f} | {w for s in series for w in words(A, s)}; said = [w for w in words(A, gap[:b.start()]) if w not in STOP and w not in FILL_TITLE]
    like = [w in own or not w.isdigit() and any(ratio(w, o) >= 0.75 for o in own if len(o) > 3) for w in said]
    if loc and opened: return True
    if not loc and ''.join(words(A, gap[:b.start()])) in others: return False
    # numbers of volumes ('books four through six') are no foreign word beside the name of the series
    return any(like) and all(k or loc and w.isdigit() for k, w in zip(like, said)) and (opened or loc or bool(names) and all(h and A.name_key(h) in mates for h in names))


def nearly(A, a, b):
    """F1720: two spellings of one spoken name ('George Hagen' / 'George Hagan', 'Martin Schlieder' / 'Martin Schliederer')."""
    return A.name_key(a) == A.name_key(b) or same_reader(A, a, b) or misheard(A, a, b) or ratio(''.join(parts(A, a)), ''.join(parts(A, b))) >= 0.8


def confirmed_raw(e): return () if e.get('known_like') or not isinstance(e.get('confirmed'), list) else e['confirmed']


def confirmed(A, e):
    """F1720: the names of the optional field 'confirmed' - a larger speech model, or the source the recording itself names, has confirmed their spelling.
    'known_like' {heard name: [narrators of the library with nearly this name]} = the list is not complete (heard 'Kate Redding', it is Kate Reading): nobody counts as confirmed, the usual proof decides."""
    if e.get('known_like'): return []
    c = e.get('confirmed'); return list(dict.fromkeys(' '.join(n.split()) for n in (c if isinstance(c, list) else ()) if isinstance(n, str) and valid_name(A, ' '.join(n.split()))))


def hearings(A, e, texts):
    """The names marked in the transcript, each one up to its end -> ([names, the confirmed ones first, then the longest], {name: what was marked in its place or None}, {key of a heard name: confirmed spelling}).
    F1721: a marked name that runs on into the next sentence ends in front of a word no name goes on with (RE_NEXT), or where another hearing of it ends with a full stop ('Hagen Steiner was' / 'read by George Hagan.')."""
    raw = list(dict.fromkeys(' '.join(h.split()) for h in e['heard'] if isinstance(h, str) and h.strip())); out, ends, conf = [], {}, {}
    closed = lambda h: any(re.search(re.escape(h) + r'(?:[.,;:!?]|$)', t) for t in texts)
    for h in raw:
        w = h.split(); n = next((i for i in range(2, len(w)) if RE_NEXT.fullmatch(w[i].strip(',;:')) and (i < len(w) - 1 or RE_HEADING.fullmatch(w[i]) or not closed(h))), None)
        if n is None and len(w) > 2 and not closed(h): n = next((len(o) for x in raw if 2 <= len(o := x.split()) < len(w) and closed(x) and nearly(A, ' '.join(w[:len(o)]), x)), None)
        s = ' '.join(w[:n]) if n else h; out.append(s)
        if n: ends.setdefault(s.lower(), []).append(h.lower())
    for c in confirmed(A, e):  # as the text has it behind a credit, at the start of the list or of one of its members
        for t in texts:
            for m in RE_CREDIT.finditer(t):
                tail = re.split(r'(?<=[^\W\d_]{3})[.!?]\s', t[m.end():m.end() + 300])[0]; tok = [(x.start(), x.end()) for x in re.finditer(r'[^\s,;:!?]+', tail)]; k = len(c.split()); best = (0, '')
                for i, (s, _) in enumerate(tok):
                    if i and not re.search(r'(?i)(?:,|\band|\bund|&)\s*$', tail[:s]): continue
                    for n in (k, k - 1, k + 1):
                        g = tail[s:tok[i + n - 1][1]].rstrip('.') if n > 0 and i + n <= len(tok) else ''
                        if g and ',' not in g and g[:1].isupper() and nearly(A, g, c): best = max(best, (ratio(''.join(parts(A, g)), ''.join(parts(A, c))), g))
                if best[1]: conf[A.name_key(best[1])] = c; ends[best[1].lower()] = None; out.append(best[1])
    return sorted(set(out), key=lambda h: (A.name_key(h) not in conf, -len(h), h)), ends, conf


def unmarked(A, texts):
    """F1721: the names behind a credit where the chain marked none: two to four words, up to a punctuation mark, a word of RE_GO or one of RE_NEXT."""
    out = []
    for t in texts:
        for m in RE_CREDIT.finditer(t):
            if not (x := RE_NAME.match(t, m.end())): continue
            w = x[1].split(); stop = re.match(r'\s*(?:[.,;:!?]|$)', t[x.end():])
            n = next((i for i in range(2, len(w)) if RE_SMALL.fullmatch(w[i]) or RE_NEXT.fullmatch(w[i]) and (i < len(w) - 1 or RE_HEADING.fullmatch(w[i]) or not stop)), None)
            if n is None and not RE_GO.match(t[x.end():]) and not re.match(RE_NEXT.pattern + r'(?!\w)', t[x.end():].strip()): continue  # where it ends cannot be told
            s = ' '.join(w[:n]) if n else x[1]
            if person(A, s) and not RE_AUTHOR.match(s) and not RE_NEXT.fullmatch(w[0]): out.append(s)
    return out


# review: he reads with somebody, or something about the book ('reading a review of ...', 'reading along with you ...', 'reading the credits of ...')
RE_BESIDE2787 = re.compile(r'(?i)\b(?:with|mit|along|alongside|together|zusammen|reviews?|rezension(?:en)?|biogra\w+|credits?|summary|zusammenfassung|author\s+of|autor(?:in)?\s+(?:von|des|der))\b')


def i_am2787(A, e, title, authors, series, others=()):
    """F2787 ('For Books in Motion, this is Gene Engene, reading from Jack London's classic tale of the Northland, The Call of the Wild'): the reader introduces himself -> (heard name, part of the transcript) or None. The bar of the other credits: this very title in the same sentence, not farther than 120
    characters, and the book's author in front of or behind it; no advertisement, no piece of the book; at the start of the recording or in its credits."""
    forms = title_forms(A, title, series); oth = set(others or ()) - {''.join(f) for f in forms}
    for f, end in (('intro', 600), ('credits', None)):
        text = settled(A, e[f], title, series)[:end]; found = own_title(A, forms, text, oth) if RE_IAM.search(text) else ()
        for m in RE_IAM.finditer(text):
            for s, x in found:
                gap = text[m.end():s]
                if not m.end() <= s <= m.end() + 120 or re.search(r'[.!?]\s', re.sub(r'\b[A-Z]\.', '', gap)) or RE_AD.search(text[max(0, m.start() - 100):m.start()]) or RE_AD.search(gap) or RE_PIECE.search(gap) or RE_PIECE_AT.search(gap) or RE_BESIDE2787.search(gap): continue
                w = [p for t in re.sub(r"['’]s\b", '', gap).split() for p in parts(A, t)]; near = lambda a: (p := [q for q in parts(A, a) if len(q) > 1]) and all(any(ratio(q, y) >= 0.8 for y in w) for q in p)
                if person(A, m[1]) and (any(near(a) for a in authors) or by_author(A, text[x:], authors) is not None): return m[1], f
    return None


def by_author3385(A, heard, authors, twice=True):
    """F3385 ('The Three-Body Problem', read by 'Bruno Rubecek' / 'Bruno Rubiczek'): nobody has the name as it was heard, but the reader has read other books of the same author: Audible is asked for the author's products with the heard first name, first its American, then its British shop.
    Every hearing has to be this one reader (same_reader: first name to the letter, the last one as it sounds), and he the only one.    'The only one' needs both shops and no full page (more may follow); a name that was heard only once has to be this one to the letter. -> {'q', 'p': [[Audible's spelling, [author]]]}, 'p' empty = nobody; None = no answer"""
    first = parts(A, heard[0])[:1]; got = {}
    if not first or len(first[0]) < 3 or any(parts(A, h)[:1] != first for h in heard): return {'q': heard[0], 'p': []}
    for store in ('www.audible.com', 'www.audible.co.uk'):
        host = A.AUDIBLE_API_HOSTS[store]; A.throttle('audible_api', host)
        try:
            r = A.requests.get(f"https://{host}/1.0/catalog/products", params={'author': authors[0], 'narrator': heard[0].split()[0], 'num_results': 50, 'response_groups': 'product_attrs,contributors'},
                               headers={'User-Agent': A.FIXED_USER_AGENT, 'Accept': 'application/json'}, timeout=15)
            prods = r.json().get('products') if r.status_code == 200 else None
        except (A.requests.RequestException, ValueError, AttributeError): return None
        if not isinstance(prods, list): return None
        L = lambda p, k: [x['name'] for x in p.get(k) or [] if isinstance(x, dict) and isinstance(x.get('name'), str)]
        if len(prods) >= 50: return {'q': heard[0], 'p': []}
        for p in prods:
            if isinstance(p, dict) and any(A.name_key(a) == A.name_key(authors[0]) for a in L(p, 'authors')): got.update({A.name_key(n): n for n in L(p, 'narrators') if valid_name(A, n) and all(same_reader(A, h, n) if twice else A.name_key(h) == A.name_key(n) for h in heard)})
    return {'q': heard[0], 'p': [[n, [authors[0]]] for n in got.values()] if len(got) == 1 else []}


def edition2787(A, name, title, authors, series, text, minutes, heard=()):
    """F2787: who is 'Gene Agony'? Audible's edition of this very title and author, asked for with the heard first name: exactly one, read by one person with that first name to the letter, of the house the recording names - or (F3389) one of the hearings sounds like him: the British edition has another house than the recording ('Hodder' / 'Brilliance Audio') - and as long as the file (2 %). -> {'n': spelling, 'w': ASIN}, {} = none, None = no answer"""
    for store in ('www.audible.com', 'www.audible.co.uk'):  # F3389: David Sibley's 'The Story of Russia', Simon Russell Beale's 'The Honourable Schoolboy' and William Dufris' 'Danse Macabre' are sold in the British shop only
        if (r := _edition3389(A, store, name, title, authors, series, text, minutes, heard)) != {}: return r if r is None else r or {}
    return {}


def _edition3389(A, store, name, title, authors, series, text, minutes, heard):
    host = A.AUDIBLE_API_HOSTS[store]; A.throttle('audible_api', host); first = parts(A, name)[0]
    try:
        r = A.requests.get(f"https://{host}/1.0/catalog/products", params={'title': title, 'author': authors[0], 'narrator': name.split()[0], 'num_results': 50, 'response_groups': 'product_attrs,contributors,product_desc'},
                           headers={'User-Agent': A.FIXED_USER_AGENT, 'Accept': 'application/json'}, timeout=15)
        prods = r.json().get('products') if r.status_code == 200 else None
    except (A.requests.RequestException, ValueError, AttributeError): return None
    if not isinstance(prods, list): return None
    said, forms, out = ''.join(words(A, text)), {''.join(f) for f in title_forms(A, title, series)}, {}; L = lambda p, k: [x['name'] for x in p.get(k) or [] if isinstance(x, dict) and isinstance(x.get('name'), str)]
    for p in prods:
        if not isinstance(p, dict): continue
        ns, house, rt = L(p, 'narrators'), ''.join(words(A, p.get('publisher_name'))), p.get('runtime_length_min') or 0
        if len(ns) == 1 and valid_name(A, ns[0]) and parts(A, ns[0])[0] == first and len(first) >= 3 and (len(house) >= 6 and house in said or any(same_reader(A, h, ns[0]) for h in heard)) and minutes and abs(rt - minutes) <= max(2, 0.02 * minutes) \
                and ''.join(words(A, arabic(p.get('title')))) in forms and any(A.name_key(a) == A.name_key(b) for a in L(p, 'authors') for b in authors): out[A.name_key(ns[0])] = {'n': ns[0], 'w': str(p.get('asin') or ''), 'm': rt}
    return next(iter(out.values())) if len(out) == 1 else False if out else {}  # False: two that fit, no other shop decides between them


def near2788(A, heard, author):
    """A name like the author's, only misheard: the whole of it, and his surname as the last or the first word that was heard ('Liu Cixin'). 'Sarah Morgan' is not 'Sarah J. Maas'."""
    h, a = [w for w in parts(A, heard) if len(w) > 1], [w for w in parts(A, author) if len(w) > 1]
    return bool(h and a) and any(ratio(''.join(x), ''.join(a)) >= 0.6 and ratio(x[-1], a[-1]) >= 0.6 for x in (h, h[1:] + h[:1]))


def twice2788(A, e, title, authors, series, others=()):
    """F2788 ('The Three-Body Problem': 'by Sir Xin Liu, narrated by Bruno Rubecek' at the start, '... Bruno Rubiczek' at the end, the book shows Daniel York Loh): the author's name is misheard beyond by_author(), but opening AND
    closing say title, 'by <a name like the author's>' and one reader, nothing in between. -> the hearings of the reader (one or two) or []. A name wholly unlike the author's is another book's; an author understood rightly is credits()' own business."""
    forms = title_forms(A, title, series); foreign = set(others or ()) - {''.join(f) for f in forms}; got = []; plain_ = lambda n: ''.join(parts(A, n))
    for f in ('intro', 'credits'):
        text = settled(A, e[f], title, series); ends = [x for _, x in own_title(A, forms, text, foreign)]; hit = None
        for m in RE_CREDIT.finditer(text):
            n = RE_NAME.match(text[m.end():]); behind = text[m.end() + (n.end() if n else 0):]
            if not n or RE_JOIN.match(behind) and (RE_MORE.match(behind[RE_JOIN.match(behind).end():]) or RE_CAST.match(behind)) or RE_AD.search(text[max(0, m.start() - 400):m.start()]) or RE_AD.search(re.match(r'[^.]{0,80}', behind)[0]): continue
            by = next((b for x in ends if x <= m.start() and (b := re.fullmatch(r"[\s,]*(?:(?:written|geschrieben)\s+)?(?:by|von)\s+((?:[A-ZÀ-ÖØ-Þ][\w.'’-]*[\s,]*){1,4})[.,]?\s*", text[x:m.start()]))), None)
            if by and by_author(A, 'by ' + by[1], authors) is None and any(near2788(A, by[1], a) for a in authors): hit = n[1].strip(); break
        if not hit: return []
        got.append(hit)
    return list(dict.fromkeys(got)) if ratio(*map(plain_, got)) >= 0.7 else []


def credits(A, e, title, authors, series, mates=(), others=(), guests=None, own=True):
    """The narrator lists the transcript names for this very book: [[heard name or None for the author]]; None = doubtful (a name of a list is missing).
    guests (a list): F1722, takes the author's name when he reads the book with guests; without it such a credit is doubtful as every other cast. own: F1721, names the chain did not mark count, too, when it marked no credit of this book."""
    forms = title_forms(A, title, series); out, late = [], []
    others = set(others or ()) - {''.join(f) for f in forms}
    said = {f: settled(A, e[f], title, series) for f in ('intro', 'credits')}; heard, ends, conf = hearings(A, e, said.values()); foreign = [o for o in others if len(o) >= 6]; opened = announced(A, said['intro'], forms, authors, others)
    for f, text in said.items():
        for m in RE_CREDIT.finditer(text):
            rest, names, joined, ended = text[m.end():], [], '', False
            while True:
                h = next((h for h in heard if rest.lower().startswith(h.lower()) and not rest[len(h):len(h) + 1].isalnum()), None); a = None if h else RE_AUTHOR.match(rest)
                if not h and not a: break
                ended = bool(h) and h.lower() in ends and (ends[h.lower()] is None or rest.lower().startswith(tuple(ends[h.lower()]))) and not (RE_TAIL.match(rest[len(h):]) and not RE_NEXT.fullmatch(rest[len(h):].split()[0].strip(',;:!?')))
                names.append(h); rest = rest[len(h) if h else a.end():]; joined = ''
                if not (j := RE_JOIN.match(rest)): break
                joined, rest = j[0], rest[j.end():]
            behind = rest if not joined else joined + rest
            if not names: continue
            joint = x.start() if (x := RE_JOINT.search(text, max(0, m.start() - 30), m.start())) and len(names) == 1 and len(authors) == 1 and (names[0] is None or ratio(''.join(parts(A, names[0])), ''.join(parts(A, authors[0]))) >= 0.6) else None
            if joint is not None: names = [None]
            before = text[max(0, m.start() - 400):m.start()]; put = out
            if not own_credit(A, text, m, rest, forms, authors, series, f == 'intro', others, joint) and not (f == 'credits' and framed(A, text, m, behind, names, forms, authors, series, opened, mates, others)):
                # F1720: a confirmed name needs no title the recogniser understood, but it must not be the reader of something else: an advertisement, a piece of the book, another book of this author
                if not all(h and A.name_key(h) in conf for h in names) or RE_AD.search(before) or RE_AD.search(re.match(r'[^.]{0,80}', behind)[0]) or RE_PIECE.search(re.split(r'[.!?]\s', before)[-1]) or RE_PIECE_AT.search(before) or any(o in ''.join(words(A, arabic(before))) for o in foreign): continue
                put = late
            if joined and not (joined.strip() == ',' and RE_CREWNAME.match(rest)) and (RE_LIST.match(rest) or RE_MORE.match(rest)): return None  # F3389: 'performed by Richard Higgins, Executive Producers Kristin Lang and Mike Charsuk'
            if guests is not None and len(names) == 1 and not joined and RE_GUESTS.match(rest) and (a := next((a for a in authors if names[0] and A.name_key(a) == A.name_key(names[0])), authors[0] if names[0] is None and len(authors) == 1 else None)): guests.append(a)  # F1722
            elif RE_CAST.match(joined + rest) or not joined and not ended and RE_ON.match(rest) and not RE_CREWNAME.match(rest.strip()) and not re.match(RE_HEADING.pattern + r'(?!\w)(?!\W+(?i:(?:written\s+and\s+)?(?:read|narrated|performed|gelesen|gesprochen))\b)', rest.strip()): return None  # 'and a full cast', 'and others', 'as Billy'; F3349 'read by Mark Rolston Prologue 102 years after': only the full stop is missing; 'Prologue read by C D' is another reader
            if names not in put: put.append(names)
    out = out or late
    if not out and len(authors) == 1 and (a := parts(A, authors[0])) and len(a) >= 2:
        # 'The Coming Wave': 'This is the author, Mustafa ...' behind the title and 'This is ... We hope you have enjoyed' at the end: he reads all of it himself
        text = said['intro']; m = RE_SELF.search(text); bye = RE_BYE.search(said['credits'])
        if m and m.start() < 400 and bye and parts(A, (text[m.end():].split() or [''])[0]) == a[:1] and len(sound(A, a[-1])) >= 3 and sound(A, a[-1]) in sound(A, bye[1].split()[-1]) \
                and any(x <= m.start() for _, x in find_title(A, forms, text)): out.append([None])
    if not out and own and (n := [x for x in unmarked(A, said.values()) if x not in heard]): out = credits(A, {**e, 'heard': [*e['heard'], *n]}, title, authors, series, mates, others, guests, False) or []
    if not out and own and (n := i_am2787(A, e, title, authors, series, others)): out = [[None if any(A.name_key(n[0]) == A.name_key(a) for a in authors) else n[0]]]  # F2787
    if not out and own: out = [[n] for n in twice2788(A, e, title, authors, series, others)]  # F2788
    return out


def reads(A, e, title, authors, series, others=()):
    """'Gerhard Dongus liest Der Richter und sein Henker von Friedrich Dürrenmatt' at the start of the recording -> 'Gerhard Dongus' or None. The whole title directly behind the verb ('liest aus' is an
    excerpt), its author behind it, no advertisement around it. The name is only what was heard: run() takes it from a catalogue record of this book or not at all."""
    text = settled(A, e['intro'], title, series); forms = title_forms(A, title, series); found = own_title(A, forms, text[:600], set(others or ()) - {''.join(f) for f in forms})
    for m in RE_READS.finditer(text[:300]):
        end = next((x for s, x in found if s == m.end()), None); n = None if end is None else by_author(A, text[end:], authors)
        if n is not None and not RE_AD.search(text[:m.end()]) and not RE_AD.search(re.match(r'[^.]{0,80}', text[end + n:])[0]) and not RE_CAST.match(text[end + n:]): return ' '.join(m[1].split())
    return None


def person(A, n, publisher=None):
    from abs_series import narr_label651
    return isinstance(n, str) and 2 <= len(parts(A, n)) <= 5 and not re.search(r'\d', n) and A.name_key(n) not in A.NARR_PLACEHOLDERS and not (publisher and narr_label651(n, publisher))


def known(A, E, rows):
    """The proven narrators: of the library's audiobooks (rows) and of Audible's stored answers. -> {key: {'n': Counter of spellings, 'aud': bool, 's': series, 'a': authors, 'p': publishers}}"""
    from abs_series import is_role_credit, narr_role650, role_base, umbrella_series692
    out = {}; k_ = A.name_key; L = lambda v: [x for x in v or [] if isinstance(x, str)] if isinstance(v, (list, tuple)) else []
    def add(n, aud, s, a, p):
        n = ' '.join(narr_role650(role_base(n) if is_role_credit(n) else n).split())
        if not person(A, n) or not (k := k_(n)): return
        r = out.setdefault(k, {'n': collections.Counter(), 'aud': False, 's': set(), 'a': set(), 'p': set()})
        r['n'][n] += 1; r['aud'] |= aud; r['s'] |= s; r['a'] |= a; r['p'] |= p
    ser = {}
    for k, m, series in rows:
        ser[k] = s = {E.series_key732(n) for n in series if not umbrella_series692(n)} - {''}
        for n in str(m.get('narratorName') or '').split(', '): add(n, False, s, {k_(a) for a in E.author_list732(m.get('authorName'))}, {E.fold(m.get('publisher'))} - {''})
    for k, x in list((A.SOURCE_STATE or {}).items()):
        a = x.get('aud') if isinstance(x, dict) else None
        if not isinstance(a, dict): continue
        for n in L(a.get('narrators_raw')): add(n, True, ser.get(k, set()), {k_(role_base(b)) for b in L(a.get('authors_raw'))} - {''}, set())
    return out


def pick(A, heard, book, pool, asked=None, beside=(), strict=False):
    """The proven narrator behind a heard name -> spelling, '' = nobody, None = Audible has to be asked first. book: {'s', 'a', 'p'} keys; asked: its answer for this name;
    beside: the answers for the other names of the same list (Nina Petri's products name Katharina Thalbach). strict (a recording for the blind): that somebody has the name
    proves nothing, he has to stand on a book of the same series / author - or the better speech model
    (strict = 'model') heard, to the letter, a narrator of Audible's stored answers for this library ('David Thorpe'; the first model had written 'David Ford' and 'David Fulton' for him)."""
    from abs_series import best_spelling790
    pool = dict(pool); k = A.name_key(heard); stored = k in pool and pool[k]['aud']
    for n, au in [*((asked or {}).get('p') or ()), *beside]:
        if not person(A, n): continue
        r = pool.get(A.name_key(n)) or {'n': collections.Counter(), 's': set(), 'a': set(), 'p': set()}
        pool[A.name_key(n)] = {**r, 'n': r['n'] + collections.Counter([n]), 'aud': True, 'a': r['a'] | {A.name_key(x) for x in au}}
    fits = [x for x in pool if x != k and misheard(A, heard, next(iter(pool[x]['n'])))]; spell = lambda x: best_spelling790(dict(pool[x]['n']))
    if strict:
        same = [k] if k in pool else fits; near = next((n for f in 'sa' if (n := [x for x in same if pool[x][f] & book[f]])), [])
        if not near and stored and strict == 'model': near = [k]
        return spell(near[0]) if len(near) == 1 else None if asked is None else ''
    # one book's file tag alone ('Kate Redding') proves nothing beside a narrator of many books who sounds like that
    if k in pool and (pool[k]['aud'] or not any(sum(pool[x]['n'].values()) >= 10 * sum(pool[k]['n'].values()) for x in fits)): return spell(k)
    read_with = {A.name_key(n) for n, _ in beside}
    for f in 'sap':
        if len(near := [x for x in fits if pool[x][f] & book[f]]) == 1 and (f != 'p' or asked is not None): return spell(near[0])
        if near: fits = near
    return None if asked is None else spell(fits[0]) if len(fits) == 1 and (len(parts(A, heard)) > 2 or fits[0] in read_with) else ''  # 'David Miller' of an old tape is not the 'David Müller' of the library


def ask(A, name, language, beside=(), store=None):
    """One question to Audible's catalogue: products with this narrator. -> {'q', 'p': [[narrator, [authors]]]}; None = no answer (never a 'no')"""
    host = A.AUDIBLE_API_HOSTS[store or 'www.audible.de' if store or A.map_language(str(language or '')) == 'German' else 'www.audible.com']; A.throttle('audible_api', host)
    try:
        r = A.requests.get(f"https://{host}/1.0/catalog/products", params={'narrator': name, 'num_results': 20, 'response_groups': 'product_attrs,contributors'},
                           headers={'User-Agent': A.FIXED_USER_AGENT, 'Accept': 'application/json'}, timeout=15)
        prods = r.json().get('products') if r.status_code == 200 else None
    except (A.requests.RequestException, ValueError, AttributeError): return None
    if not isinstance(prods, list): return None
    out = {}; N = lambda v: [x['name'] for x in v or [] if isinstance(x, dict) and isinstance(x.get('name'), str)]
    for p in prods:
        for n in N(p.get('narrators')) if isinstance(p, dict) else ():
            if any(A.name_key(n) == A.name_key(h) or misheard(A, h, n) for h in (name, *beside)): out.setdefault(n, set()).update(N(p.get('authors')))
    return {'q': name, 'p': [[n, sorted(a)] for n, a in sorted(out.items())]}


def record_name(s):
    """'Ramsdell, Doug,' -> 'Doug Ramsdell'"""
    a, _, b = (s or '').strip(' ,.;/').partition(','); return ' '.join(f'{b} {a}'.split())


def valid_name(A, n):
    """What a catalogue calls a reader and may be written: two to five words of Latin letters, nothing else in it (the Library of Congress answers over plain http)."""
    return person(A, n) and len(n) <= 60 and bool(re.fullmatch(r"[^\W\d_](?:[^\W\d_]|[ .'’-])*", n)) and all(unicodedata.name(c, '').startswith('LATIN') for c in n if c.isalpha()) and n not in (n.upper(), n.lower())


def parsed(raw):
    """The XML tree; None = none, or one with a document type (entities): no answer of these interfaces has one."""
    def no(*a): raise ValueError('document type')
    try:
        p = expat.ParserCreate(); p.StartDoctypeDeclHandler = no; p.Parse(raw, True); return ET.fromstring(raw)
    except (ET.ParseError, expat.ExpatError, ValueError, LookupError, RecursionError, MemoryError): return None


def catalogue_records(A, raw, title, series, authors):
    """The recordings of this very book in an SRU answer (MARC 21) that name their narrators -> [{'n', 'm', 'w'}]; None = no answer."""
    if (root := parsed(raw)) is None: return None
    tag = lambda x: x.tag.rpartition('}')[2]; out = []
    number = next((x.text or '' for x in root if tag(x) == 'numberOfRecords'), ''); marc = [x for x in root.iter() if tag(x) == 'record' and any(tag(y) == 'leader' for y in x)]
    # an error of the interface is no answer: a message ('temporarily unavailable'), records announced that are not there
    if tag(root) != 'searchRetrieveResponse' or not number.strip().isdecimal() or any(tag(x) == 'diagnostics' for x in root) or int(number) and not marc: return None
    clean = lambda s: re.sub('[\x80-\x9f]', '', ' '.join(unicodedata.normalize('NFC', s or '').split()))
    norm = lambda s: re.sub(r'^(?:the|an?|der|die|das|ein|eine)(?=.)', '', ''.join(words(A, arabic(s)))) if words(A, s)[:1] and words(A, s)[0] in ('the', 'a', 'an', 'der', 'die', 'das', 'ein', 'eine') else ''.join(words(A, arabic(s)))
    want = {norm(' '.join(f)) for f in title_forms(A, title, series)}
    for rec in marc:
        lead = next(y.text or '' for y in rec if tag(y) == 'leader'); F = [(y.get('tag'), [(z.get('code'), clean(z.text)) for z in y]) for y in rec if tag(y) == 'datafield']
        if lead[6:7] != 'i': continue  # no spoken recording
        sub = lambda sf, codes: ' '.join(v for c, v in sf if c in codes); titles, people, compiled = set(), [], False
        for t, sf in F:
            if t == '245': titles |= {norm(sub(sf, c)) for c in ('anp', 'p', *(('an', 'ap') if {'n', 'p'} <= {c for c, _ in sf} else ()))}  # 'Star Wars.' alone is not 'Star Wars. X-Wing, Books 4-6'
            elif t in ('246', '740'): titles.add(norm(sub(sf, 'anp')))
            elif t == '505': titles |= {norm(re.sub(r'[\s.-]+$', '', v)) for c, v in sf if c == 't'}; compiled |= 'compilation' in sub(sf, 'g').lower()
            if t in ('100', '700') and not any(c == 't' for c, _ in sf): people.append((record_name(sub(sf, 'a')), sub(sf, 'e4').lower()))
        last = lambda n: ([x for x in parts(A, RE_JR.sub('', n)) if len(x) > 1] or [''])[-1]
        if not want & titles or not any(last(n) == last(a) and parts(A, n)[:1] and parts(A, n)[0][0] == parts(A, a)[0][0] for n, _ in people for a in authors if parts(A, a)): continue
        by = next((v for t, sf in F if t == '245' for c, v in sf if c == 'c'), ''); by = re.search(r'(?i)\b(?:gelesen|gesprochen)\s+von:?\s+(.*?)(?:\.\s|$)', by)  # older German records: the role stands in the text only
        names = [n if valid_name(A, n) else '' for n, role in people if (re.search(r'narrator|erzähler|sprecher|\bnrt\b', role) or by and n and re.search(rf'(?<!\w){re.escape(n)}(?!\w)', by[1]))]
        # a reader who is not written down as a person, too: '' = one more, nameless ('Gelesen von Nina Petri und Katharina Thalbach', only the first one listed)
        if by and (left := re.sub('|'.join(re.escape(n) for n in names if n) or r'(?!)', ' ', by[1])) and (RE_MORE.search(left) or re.search(r'(?i)\bu(?:\.\s*a\b|\.?\s*$)|\.\.\.|\band(?:ere[nr]?|\.)', left)): names.append('')
        mins = next((int(x[0:2]) * 60 + int(x[2:4]) for t, sf in F if t == '306' for c, x in sf if c == 'a' and re.fullmatch(r'\d{6}', x)), 0)
        number = next((re.sub(r'\s*\(.*', '', v) for t, sf in F if t == '084' for c, v in sf if c == 'a' and re.match(r'(?:RC|DB|TB|FD)', v)), '') or next((y.text for y in rec if tag(y) == 'controlfield' and y.get('tag') == '001'), '') or ''
        if names: out.append({'n': list(dict.fromkeys(names)), 'm': 0 if compiled else mins, 'w': clean(number)[:40]})
    return out


def fetch(A, url, params):
    """The answer of a catalogue -> bytes; None = none. In a thread of its own: a server that sends drop by drop or unpacks to gigabytes holds no run up. No redirect is followed."""
    out = []
    def go():
        try:
            with A.requests.get(url, params=params, headers={'User-Agent': 'audiobook-metadata/1.0'}, timeout=(6, 20), stream=True, allow_redirects=False) as r:
                if r.status_code != 200: return
                raw, end = bytearray(), time.monotonic() + CAT_SECONDS
                for c in r.iter_content(65536):
                    raw += c
                    if len(raw) > CAT_BYTES or time.monotonic() > end: return
                out.append(bytes(raw))
        except Exception as x: logging.debug(f"catalogue: {type(x).__name__}")
    t = threading.Thread(target=go, daemon=True); t.start(); t.join(CAT_SECONDS); return out[0] if out else None


def catalogue(A, src, title, authors, series, heard):
    """One question to a catalogue: the recordings of this title by this author; the German one is asked with the heard first names, too (a classic has hundreds of editions). None = no answer."""
    if src not in CATALOGUES or not authors: return None
    url, schema = CATALOGUES[src]; f = title_forms(A, title, series); p = [x for x in re.split(r'[.:–—]\s+|\s+-\s+', str(title)) if x.strip()]
    t = p[-1] if len(f) > 1 else str(title); w = lambda s: ' '.join(re.findall(r"[^\W_]+", s))
    t = w(re.sub(r'(?i)^(?:the|an?)\s+', '', re.sub(r"(?i)[\s,:-]+(?:part|book|volume|vol\.?)\s+\w+\W*$", '', t) or t) if src == 'nls' else t); a = w(RE_JR.sub('', authors[0])).split()[-1:]
    if not t or not a: return None
    q = f'"{t}" and "{a[0]}"' if src == 'nls' else ' and '.join([f'tit="{t}"', *(f'per="{x}"' for x in dict.fromkeys([a[0], *(w(h).split()[0] for h in heard if h and w(h))]))])
    A.MIN_INTERVAL.setdefault('catalogue', CAT_GAP); A.throttle('catalogue', src)
    raw = fetch(A, url, {'version': '1.1', 'operation': 'searchRetrieve', 'maximumRecords': 50, 'recordSchema': schema, 'query': q})
    return None if raw is None else catalogue_records(A, raw, title, series, authors)


def same_reader(A, heard, name):
    """The heard name and the narrator a record of this very book names: the first names to the letter, the last one as it sounds or nearly written so ('Brian Khan' / 'Brian Conn', 'Hogan' / 'Horgan').
    Hard and soft consonants are the same sound only in names that also look alike ('Beck' is not 'Page')."""
    a, b = ([x for x in parts(A, n) if len(x) > 1] for n in (heard, name))
    if len(a) != len(b) or len(a) < 2 or a[:-1] != b[:-1]: return False
    x, y = a[-1], b[-1]; return x == y or len(sound(A, x)) >= 2 and sound(A, x) == sound(A, y) and (ratio(x, y) >= 0.5 or sound(A, x, True) == sound(A, y, True)) or min(len(x), len(y)) >= 5 and x[0] == y[0] and ratio(x, y) >= 0.8


def recorded(A, records, names, minutes):
    """One recording of the catalogue has exactly these readers -> ({heard key: spelling}, record). Its length must not speak against it; two spellings = none."""
    out = {}
    for r in records:
        if None in names or len(r['n']) != len(names) or r['m'] and minutes and abs(r['m'] - minutes) > 0.05 * minutes: continue
        got = [[n for n in r['n'] if same_reader(A, h, n)] for h in names]
        if all(len(g) == 1 for g in got) and len({g[0] for g in got}) == len(names): out.setdefault(tuple(g[0] for g in got), r['w'])
    return ({A.name_key(h): n for h, n in zip(names, next(iter(out)))}, next(iter(out.values()))) if len(out) == 1 else ({}, '')


def candidates1650(A, key):
    """The ASINs the search found for this book and did not take ('weak evidence': no narrator to compare), open on the review list, the length among the evidence."""
    q = A.rw_json(A.REVIEW_FILE, track=False)
    return list(dict.fromkeys(str(x.get('candidate')) for x in (q if isinstance(q, list) else ()) if isinstance(x, dict) and x.get('key') == key and x.get('kind') == 'asin' and x.get('status', 'open') == 'open'
                              and 'runtime' in (x.get('evidence') or ()) and re.fullmatch(r'[A-Z0-9]{10}', str(x.get('candidate') or ''))))[-2:]


def audible1650(A, asins, title, authors, series, lang, minutes):
    """F1650 ('Die Verwandlung', 'Gelesen von Martin Schliederer': neither the library nor Audible's narrator search nor the German National Library has the name as it was heard, but the search had found an edition of the same
    author and length, B0B1QKF5ZX, and left it open for want of a narrator): Audible's record of that edition is one more record of this very book, as in catalogue(). Title, author, language and length (2 min) have to fit;
    whether its reader is the one who was heard decides recorded(). -> [{'n', 'm', 'w'}]; None = Audible gave no answer (nothing, or too many questions), and no other edition fits, either"""
    import proven_editions as PE
    out, silent = [], False; w = lambda x: ''.join(words(A, arabic(x)))
    for a in asins:
        try: d = A.get_audible_data(a, lang)
        except A.RateLimitException: silent = True; break
        if not isinstance(d, dict) or not d.get('title_raw') or str(d.get('asin') or a).upper() != a: silent = True; continue  # a product that is gone must not hide the other one
        rt, l_ = d.get('runtime_sec') or 0, (d.get('meta_raw') or {}).get('language'); have = w(d['title_raw'])
        if not any(len(f) and ''.join(f) in have for f in title_forms(A, title, series)) or not A.match_author(authors, ', '.join(d.get('authors_raw') or [])) or A.volume_conflict(title, d['title_raw'], d.get('subtitle_raw')): continue
        if not l_ or lang and A.map_language(l_) != A.map_language(lang) or not rt or not minutes or abs(rt / 60 - minutes) > 2: continue
        if len(ns := PE.names(A, d)) == len([n for n in d.get('narrators_raw') or [] if str(n or '').strip()]) and ns: out.append({'n': ns, 'm': round(rt / 60), 'w': a})
    return out or (None if silent else out)


def narrators(A, lists, authors, book, pool, proven=None, strict=False):
    """The narrators behind the lists of one transcript -> (names or None, [heard names Audible has to be asked about])."""
    beside = lambda L, h: [p for x in L if x and x != h for p in (ASKED.get(A.name_key(x)) or {}).get('p') or ()]
    got = [[(h, authors[0] if h is None and len(authors) == 1 else '' if h is None else (proven or {}).get(A.name_key(h)) or next((a for a in authors if A.name_key(a) == A.name_key(h)), None)
             or pick(A, h, book, pool, ASKED.get(A.name_key(h)), beside(L, h), strict)) for h in L] for L in lists]
    sure = [L for L in got if all(n for _, n in L)]; keys = lambda L: {A.name_key(n) for _, n in L}
    # the same list once more, a name written otherwise by the recogniser: the proven one counts
    alike = lambda L, S: len(L) == len(S) and all(n and m and A.name_key(n) == A.name_key(m) or h and g and ratio(''.join(parts(A, h)), ''.join(parts(A, g))) >= 0.7 for (h, n), (g, m) in zip(L, S))
    todo = [L for L in got if L not in sure and not any(alike(L, S) for S in sure)]
    # F1721: Audible's catalogue alone knows the one hearing ('George Hagen'): it may know the other one ('George Hagan') as well, and then neither is proven
    only = lambda S: any(h and n and A.name_key(h) not in (proven or {}) and A.name_key(n) not in pool and all(A.name_key(n) != A.name_key(a) for a in authors) for h, n in S)
    if not todo and (more := [h for L in got if L not in sure and any(n is None for _, n in L) and all(n != '' for _, n in L) and any(alike(L, S) and only(S) for S in sure) for h, n in L if n is None]): return None, more
    if todo:  # F1721: two hearings of one person ('George Hagen', 'George Hagan'): nobody knows the one, the other one is still asked about
        live = [L for L in todo if all(n != '' for _, n in L)]
        return None, [h for L in live for h, n in L if n is None] if all(L in live or any(alike(L, S) for S in live) for L in todo) else []
    best = max(sure, key=len, default=None)
    if not best or not all(keys(L) <= keys(best) for L in sure): return None, []
    return list({A.name_key(n): n for _, n in best}.values()), []


def read(A):
    """The chain's file; missing, half written or odd entries = simply not there."""
    p = os.path.join(A.SCRIPT_DIR, FILE)
    try:
        s = os.stat(p); s = (s.st_mtime_ns, s.st_size, s.st_ino)
        if (_READ.get(p) or [None])[0] == s: return dict(_READ[p][1])  # F1280: 20 MB once the chain has heard every book, asked for once per book by chapter_lang1251
        with open(p, encoding='utf-8') as f: d = json.load(f)
    except (OSError, ValueError, RecursionError): return {}
    ok = lambda i, e: isinstance(e, dict) and all(isinstance(e.get(f), str) for f in ('path', 'intro', 'credits')) and e['path'] and isinstance(e.get('heard'), list) and e.get('abs_id', i) == i
    _READ[p] = s, {i: e for i, e in d.items() if ok(i, e)} if isinstance(d, dict) else {}; return dict(_READ[p][1])


def load(A):
    SET.clear(); ASKED.clear(); CAT.clear(); BAD.clear(); d = A.rw_json(os.path.join(A.SCRIPT_DIR, STATE_FILE), track=False); d = d if isinstance(d, dict) else {}; S = lambda L: isinstance(L, list) and all(isinstance(x, str) for x in L)
    f = lambda x: x.items() if isinstance(x, dict) else ()
    SET.update({k: e for k, e in f(d.get('set')) if isinstance(e, dict) and isinstance(e.get('t'), str) and S(e.get('n')) and isinstance(e.get('m', 0), (int, float)) and S(e.get('o', [])) and S(e.get('x', []))})
    ASKED.update({k: e for k, e in f(d.get('asked')) if isinstance(e, dict) and isinstance(e.get('p'), list) and all(isinstance(x, list) and len(x) == 2 and isinstance(x[0], str) and S(x[1]) for x in e['p'])})
    CAT.update({k: e for k, e in f(d.get('cat')) if isinstance(e, dict) and isinstance(e.get('t'), (int, float)) and isinstance(e.get('r'), list)
                and all(isinstance(x, dict) and S(x.get('n')) and isinstance(x.get('m'), (int, float)) and isinstance(x.get('w'), str) for x in e['r'])})
    BAD.update({k: t for k, t in f(d.get('bad')) if isinstance(t, (int, float))}); A.FILLED_NARR.update(k for k, e in SET.items() if not e.get('b'))


class Heard(list):
    """The narrators this rule wrote, marked for the book step (mark()): no proof there that Audible's product is this recording (same_recording)."""


def ours(A, key, meta, title=None, dur=None):
    """The entry still holds what this rule wrote: this narrator, this book (its title may have been cleaned), an audio file of the same length."""
    e = SET.get(key); k = lambda L: {A.name_key(x) for x in L or [] if isinstance(x, str)} - {''}
    if not e or not dur and key in GONE or k(meta.get('narrators')) != k(e['n']) or not A._related846(meta.get('title') or title, e['t']): return False
    now = dur / 60 if dur else (A.SOURCE_STATE.get(key) or {}).get('file_min'); return not (e.get('m') and isinstance(now, (int, float)) and abs(now - e['m']) > 2)


def mark(A, key, meta, dur=None):
    """The start of the book step. dur: the length of the file now (the one kept in source_state.json is of the book's last pass, the chain may have replaced the file since) - an ASIN (F1280) is refuted only for the file that was heard, and while the book shows its reader."""
    e = SET.get(key); (GONE.add if e and dur and e.get('m') and abs(dur / 60 - e['m']) > 2 else GONE.discard)(key)  # guard() lets the reader of the new file in at once
    if e and (e.get('x') or e.get('o')) and not ours(A, key, meta, dur=dur): SET[key] = {f: v for f, v in e.items() if f not in 'xo'}
    if ours(A, key, meta, dur=dur) and not e.get('b'): meta['narrators'] = Heard(meta['narrators'])  # F1722 'b': the names were there, only the author came in front of them


def refuted(key):
    """F1280: the ASINs whose edition somebody else reads than this file: never written, searched or rated again for this book."""
    return set((SET.get(key) or {}).get('x') or ())


def replaced(item):
    """F1280: the recording itself named another narrator than the book had; its folder still carries the old one ('10 - White Wolf {Sean Barrett}')."""
    return bool(SET) and any(e.get('o') and k.partition('_')[2] == (item or {}).get('id') for k, e in list(SET.items()))


def guard(A, key, up, old, title, source):
    """A narrator from the recording itself stays: only another spelling of it, or people Audible's record of this book names (the steps that write those have checked the
    recording), may replace it. An entry with another book, another file or another narrator now is not ours any more. -> updates"""
    from abs_series import narr_role650, role_base
    k = lambda L: {A.name_key(x) for x in L or [] if isinstance(x, str)} - {''}; e = SET[key]
    if str(up.get('asin') or '').strip().upper() in refuted(key) and not (up.get('title') and not A._related846(up['title'], e['t'])): up = {f: v for f, v in up.items() if f != 'asin'}
    if 'narrators' not in up or not ours(A, key, old, title): return up
    if e.get('g') and not (up.get('title') and not A._related846(up['title'], e['t'])) and k((up['narrators'] or [])[:1]) != k([e['g']]): return {f: v for f, v in up.items() if f != 'narrators'}  # F1722: Audible lists the guests only; the main reader stays, and first
    if k(up['narrators']) == k(SET[key]['n']): return up
    if up.get('title') and not A._related846(up['title'], SET[key]['t']): return up  # the entry gets the metadata of another book
    if e.get('o') and k(up['narrators']) and k(up['narrators']) <= k(e['o']): return {f: v for f, v in up.items() if f != 'narrators'}  # F1280: the recording has refuted them
    aud = (A.SOURCE_STATE.get(key) or {}).get('aud') or {}; aud = {} if str(aud.get('asin') or '').upper() in refuted(key) else aud; names = k(narr_role650(role_base(x)) for x in aud.get('narrators_raw') or [] if isinstance(x, str)) | {'fullcast'}
    if source in ('audible_meta', 'main_fields924') and up['narrators'] and k(up['narrators']) <= names: return up
    return {f: v for f, v in up.items() if f != 'narrators'}


def other_file(e, dur):
    """The transcript was taken from another file than the one there now (the chain replaces files in place, the entry and its folder stay): its length in seconds."""
    d = e.get('duration'); return isinstance(d, (int, float)) and d > 0 and bool(dur) and abs(d - dur) > 120


def said_print(e):
    """F1723: the transcript as a print: the chain corrects one now and then ('... read by David Thorpe')."""
    return f"{zlib.crc32(chr(1).join([e['intro'], e['credits'], *map(str, e['heard']), 'c', *map(str, confirmed_raw(e))]).encode('utf-8', 'replace')):08x}"


def corrected(A, books, T, MF, Q):
    """F1723: the books whose narrator this rule wrote from a transcript that reads otherwise now -> {key}. They are judged once more like a book without a narrator; a book that has none is judged in every run anyway,
    one with a narrator of another origin by spoken_check.mark(). An entry from before F1723 takes the present transcript as its own.
    A name Audible's edition has as well, one you gave or confirmed, or a file Audible's sample was found in: it is proven otherwise and stays."""
    import proven_editions as PE, spoken_check as SC
    again, noted = set(), False; key = lambda L: {A.name_key(n) for n in L if isinstance(n, str)} - {''}
    for l_, it, m in books:
        k = f"{l_}_{it['id']}"; s, e = SET.get(k), T.get(it['id'])
        if not s or not e or it.get('path') != e['path'] or other_file(e, (it.get('media') or {}).get('duration')) or s.get('p') == (p := said_print(e)): continue
        if not s.get('p') or s.get('b') or key(str(m.get('narratorName') or '').split(', ')) != key(', '.join(s['n']).split(', ')): s['p'] = p; noted = True
        elif SC.fixed(A, MF, Q, k, it, m, asin := str(m.get('asin') or '').strip().upper()) or asin and asin not in refuted(k) and str((aud := (A.SOURCE_STATE.get(k) or {}).get('aud') or {}).get('asin') or '').upper() == asin and key(PE.names(A, aud)) == key(s['n']): s['p'] = p; noted = True
        else: again.add(k)
    return again, noted


def drop_old(A, E, MF, Q, k, it, m):
    """A name this rule wrote for a file that is gone (another length now): the reader of the new one is unknown. It is cleared, the chain listens to the new file (it takes the books without a
    narrator) and the name is proven anew. What somebody else wrote since stays. -> True = cleared"""
    e, dur = SET.get(k), (it.get('media') or {}).get('duration') or 0; key = lambda L: {A.name_key(n) for n in L or [] if isinstance(n, str)} - {''}
    if not e or not e.get('m') or not dur or abs(dur / 60 - e['m']) <= 2 or key(str(m.get('narratorName') or '').split(', ')) != key(', '.join(e['n']).split(', ')) or MF.held_(A, Q, k, it, 'narrators'): return False
    f_ = E.full(it['id']); em = f_['media']['metadata']
    if key(em.get('narrators')) != key(e['n']) or abs((f_['media'].get('duration') or dur) / 60 - e['m']) <= 2 or MF.held_(A, Q, k, it, 'narrators', f_['media'].get('tags')): return False
    del SET[k]; ok = A.abs_update(it['id'], k, em.get('title'), {'narrators': []}, em, SOURCE)
    if not ok or A.DRY_RUN: SET[k] = e
    if ok: logging.info(f"   🎙️ '{em.get('title')}': another file now ({e['m']} -> {round(dur / 60)} min), the narrator {', '.join(e['n'])} heard in the old one is cleared")
    return bool(ok)


def save(A, gone=()):
    """Answers are knowledge: kept in a dry run too. What another process wrote meanwhile stays."""
    mine = dict(SET), dict(ASKED), dict(CAT), dict(BAD); load(A); SET.update(mine[0]); ASKED.update(mine[1]); CAT.update(mine[2]); BAD.update(mine[3])
    for k in gone: SET.pop(k, None)
    for q in [q for q, t in BAD.items() if q in CAT and CAT[q]['t'] >= t or not 0 <= time.time() - t < BAD_AGAIN]: del BAD[q]
    A.rw_json(os.path.join(A.SCRIPT_DIR, STATE_FILE), {'set': SET, 'asked': ASKED, 'cat': CAT, 'bad': BAD})


def run(A, only=()):
    """Every run, before the embed. only: the books of a quick run ('<lib>_<item>'). -> number of books written"""
    ASKS[0] = 0
    if A.recorder.RECORD_DIR or A.recorder.REPLAY_DIR: return 0
    ids = {k.partition('_')[2] for k in only or ()}
    own_ = {k.partition('_')[2] for k in SET}  # F1723
    todo = {i_: e for i_, e in read(A).items() if (not only or i_ in ids) and (e['heard'] or i_ in own_ or RE_CREDIT.search(e['intro'] + ' ' + e['credits']) or RE_SELF.search(e['intro']) or RE_READS.search(e['intro']) or RE_IAM.search(e['intro'] + ' ' + e['credits']))}
    if not todo: return 0
    import ebook_meta as E
    import main_fields as MF
    Q = __import__('abs_series'); E.A = A; A.journal_last('', 'title'); done = asked = looked = 0; mute = set(); stop = not A.USE_AUDIBLE_API or 'audible' in A.SOURCE_DOWN; changed = False; gone = set()
    books = [(l_, it, (it.get('media') or {}).get('metadata') or {}) for l_ in A.LIBRARY_IDS for it in E.items(l_)]
    for l_, it, m in books:
        if it['id'] not in todo or f"{l_}_{it['id']}" not in SET: continue
        try:
            if drop_old(A, E, MF, Q, f"{l_}_{it['id']}", it, m): done += 1; gone |= {f"{l_}_{it['id']}"} - set(SET)
        except Exception as x: logging.warning(f"   🎙️ '{m.get('title')}': narrator of the old file not cleared ({type(x).__name__}: {x})")
    if gone: save(A, gone)
    again, noted = corrected(A, books, todo, MF, Q)
    if noted: save(A)
    if not again and not any(it['id'] in todo and not m.get('narratorName') and it.get('path') == todo[it['id']]['path'] and not other_file(todo[it['id']], (it.get('media') or {}).get('duration')) for _, it, m in books): return done
    ser = lambda l_, m: [n for n, _ in A.split_series_name(m.get('seriesName') or '', E.lib_series_names732(l_)) if n]
    pool = known(A, E, [(f"{l_}_{it['id']}", m, ser(l_, m)) for l_, it, m in books])
    titles = {}  # {author: titles of his audiobooks here}, the book's own title is taken out in credits()
    for _, _, m in books: titles.setdefault(A.name_key((E.author_list732(m.get('authorName')) or [''])[0]), set()).update(''.join(f) for f in title_forms(A, m.get('title'), ()))
    for l_, it, m in books:
        e, k, t = todo.get(it['id']), f"{l_}_{it['id']}", m.get('title')
        if not e or (m.get('narratorName') or m.get('narrators')) and k not in again or it.get('path') != e['path'] or other_file(e, (it.get('media') or {}).get('duration')) or MF.held_(A, Q, k, it, 'narrators'): continue
        was = SET.get(k) if k in again else None
        def judged():  # F1723: nothing better in the corrected transcript: the narrator stays, the transcript counts as read
            nonlocal changed
            if was and not A.DRY_RUN: was['p'] = said_print(e); changed = True
        try:
            authors = E.author_list732(m.get('authorName')); series = ser(l_, m); g = []; conf = {}
            here = {E.series_key732(n) for n in series if not Q.umbrella_series692(n)} - {''}
            others = titles.get(A.name_key(authors[0])) if authors else (); lists = credits(A, e, t, authors, series, {n for n, r in pool.items() if r['s'] & here}, others, g); lone = None
            if lists is not None and (lone := reads(A, e, t, authors, series, others)):
                if not lists: lists = [[lone]]
                elif not all(len(L) == 1 and L[0] and A.name_key(L[0]) == A.name_key(lone) for L in lists): judged(); continue  # two different readers
                else: lone = None
            if not lists: judged(); continue
            conf = hearings(A, e, [settled(A, e[f], t, series) for f in ('intro', 'credits')])[2]
            if lone and (c := next((c for c in confirmed(A, e) if nearly(A, lone, c)), None)): conf[A.name_key(lone)] = c
            if any(h != A.name_key(c) and pool.get(h, {}).get('aud') and A.name_key(c) not in pool for h, c in conf.items()):  # 'John Lee', a known narrator, was heard; 'Joan Lee' nobody knows: one of the two is wrong
                judged(); logging.info(f"   🎙️ '{t}': the recording names a known narrator, the confirmed spelling {', '.join(conf.values())} is another one nobody knows - nothing written"); continue
            book = {'s': {E.series_key732(n) for n in series if not Q.umbrella_series692(n)} - {''}, 'a': {A.name_key(a) for a in authors}, 'p': {E.fold(m.get('publisher'))} - {''}}
            if not all(h is None or person(A, h, m.get('publisher')) for L in lists for h in L): judged(); continue
            if was and not conf and all(h and any(same_reader(A, h, n) or misheard(A, h, n) for n in was['n']) for L in lists for h in L): judged(); continue  # the same reader once more
            lang_ = A.map_language(str(e.get('language') or m.get('language') or '')); proven, where = conf, ''; first = max(lists, key=len); mins = ((it.get('media') or {}).get('duration') or 0) / 60
            def look(src):  # -> the recordings of this book in the catalogue; None = no answer yet
                nonlocal looked, changed
                q = '|'.join([src if src != 'audible' else 'audible ' + ' '.join(cands), t, authors[0] if authors else '', *(h or '' for h in first)]); c = CAT.get(q)
                if c and (recorded(A, c['r'], first, mins)[0] or 0 <= time.time() - c['t'] < CAT_AGAIN): return c['r']
                if src in mute or looked >= MAX_CAT or 0 <= time.time() - BAD.get(q, 0) < BAD_AGAIN: return None
                looked += 1; got = catalogue(A, src, t, authors, series, first) if src != 'audible' else audible1650(A, cands, t, authors, series, lang_, mins)
                if got is None: mute.add(src); BAD[q] = int(time.time()); changed = True; logging.info(f"   🎙️ '{t}': the {'library catalogue' if src != 'audible' else 'record of the edition found'} ({src}) gave no readable answer - asked again in some days"); return None
                CAT[q] = {'t': int(time.time()), 'r': got}; BAD.pop(q, None); changed = True; return got
            if None not in first and authors and not all(A.name_key(h) in conf for h in first) and RE_LOC.search(e['intro'] + ' ' + e['credits']):  # F1200: first of all, Audible may know another 'Patrick Hogan'
                if (got := look('nls')) is None: continue
                proven, where = recorded(A, got, first, mins)
                if got and not proven: judged(); logging.info(f"   🎙️ '{t}': the recording names {', '.join(first)}, the Library of Congress has it from {', '.join(n or '?' for n in got[0]['n'])} - nothing written"); continue
            strict = RE_TALKING.search(e['intro'] + ' ' + e['credits']) and ('model' if e.get('model') else 'old') or False; names, open_ = narrators(A, lists, authors, book, pool, proven, strict) if proven or not lone else (None, [])  # lone: only from a catalogue
            while open_ and not stop and asked < (__import__('spoken_check').OWN_ASK if only else MAX_ASK):  # F3403
                h = open_[0]; asked += 1; ASKS[0] += 1; a = ask(A, h, e.get('language') or m.get('language'), [x for L in lists if h in L for x in L if x and x != h])
                if a is None: stop = True; logging.info(f"   🎙️ '{t}': Audible gave no answer about the narrator '{h}' - next run"); break
                ASKED[A.name_key(h)] = a; changed = True; names, open_ = narrators(A, lists, authors, book, pool, proven, strict)
            if not names and not open_ and proven in ({}, conf) and authors and None not in first and not stop and (cands := candidates1650(A, k)):  # F1650; no answer: the next source all the same
                if (got := look('audible')): rec, where = recorded(A, got, first, mins); proven = {**rec, **conf} if rec else {}; names = narrators(A, lists, authors, book, pool, proven, strict)[0] if rec else None
            if not names and not open_ and proven in ({}, conf) and authors and None not in first and A.map_language(str(e.get('language') or m.get('language') or '')) == 'German':
                if (got := look('dnb')) is None: logging.info(f"   🎙️ '{t}': the recording names {', '.join(first)}, the German National Library is asked in a later run"); continue
                rec, where = recorded(A, got, first, mins); proven = {**rec, **conf} if rec else {}; names = narrators(A, lists, authors, book, pool, proven, strict)[0] if rec else None
            if not names:
                if not open_ and not stop: judged()
                logging.info(f"   🎙️ '{t}': the recording names {', '.join(h or 'the author' for L in lists for h in L)} - " + ('Audible is asked in a later run' if open_ else 'no known narrator, nothing written')); continue
            if A.listing_value('narrators', names) in A._UNDONE_VAL.get((k, 'narrators'), ()): judged(); continue
            if was and (names == was['n'] or not conf and {A.name_key(n) for n in names} == {A.name_key(n) for n in was['n']}): judged(); continue
            f_ = E.full(it['id']); em = f_['media']['metadata']
            if (em.get('narrators') and not (was and {A.name_key(n) for n in em['narrators']} == {A.name_key(n) for n in was['n']})) or em.get('title') != t or f_.get('path', it['path']) != e['path'] or MF.held_(A, Q, k, it, 'narrators', f_['media'].get('tags')): continue
            wr = {}
            GONE.discard(k)
            if was: SET.pop(k)  # its guard would keep the old name
            ok = A.abs_update(it['id'], k, t, {'narrators': names}, em, SOURCE, written=wr)
            if was and (not ok or not wr or A.DRY_RUN): SET[k] = was
            if ok and (wr or not was):
                done += 1; logging.info(f"   🎙️ '{t}': narrator {', '.join(was['n']) + ' -> ' if was else ''}{', '.join(names)} (named in the recording{f', spelled as in the record {where}' if where else ', spelling confirmed' if conf else ''}{', corrected transcript' if was else ''})")
                if not A.DRY_RUN: SET[k] = {**{f: v for f, v in (was or {}).items() if f in 'xo'}, 't': t, 'n': wr.get('narrators') or names, 'm': round(((it.get('media') or {}).get('duration') or 0) / 60), 'p': said_print(e), **({'g': g[0]} if g else {})}; A.FILLED_NARR.add(k); changed = True
        except Exception as x: logging.warning(f"   🎙️ '{t}': narrator from the recording failed ({type(x).__name__}: {x})")
    if changed: save(A)
    return done
