"""F1000-F1006 (2026-12-23, 'The Guns of Navarone/Force 10 from Navarone': title, author and record of the file were right, its TEXT and cover were 'Air Force One Is
Down' - 120 x 'Air Force One', 0 x 'Navarone'; nobody noticed): does the text of an e-book belong to the book?

F1000 read(): one pass over the EPUB - the pages in reading order: running HTML titles, the lines of the first pages, headings, ISBNs, all words. Limits against zip bombs.
F1001 judge(): evidence for this book (title, ISBN, distinctive words of the title, author, names of the description) and for ANOTHER one (the beginning or the running
      HTML title names another title). Only 'nothing of this book' AND 'another book' together = 'wrong'. The rest is 'right' or 'unclear' (counted, no action).
F1002 another volume of the same series: its names occur, so the title page decides, compared with the titles of the other volumes in the library.
F1003 omnibus with a part missing, F1004 file that cannot be read: review list only.
F1005 state ebook_content.json: each file is read once and again only when its size or time changed. F1006 when: new files in their first run, the stock at night.
F1107 the years of the imprint are read in the same pass (year_imprint.py) and kept as 'yr'.
F1152 the volume in the chapter headings ('VOLUME 14: CHAPTER 1'). F1154 nearly all pages headed with another work of the author, our title nowhere: Hardcover's shelf of the author decides. F1153 fan translations: ebook_fan.json -> review.json, kind 'ebook_fan_edition'.
F1290 several(): a single volume whose file holds several complete books ('The Eagle Has Landed' was 'The Liam Devlin Novels') = 'wrong' when it is certain, a review entry when only very probable.
F1630-F1635 proof(): what is 'unclear' is looked at once more: the number and title the author gives at the end, the imprint, the file's record with the author, the length of the audiobook, the cover of a picture book; the rest gets a 'kind' and never an order.
F1636 rival(), F1637 stranger(): a 'right' becomes 'unclear' when the file shows itself as another volume or book, names another author or is in another language.
F2220 lengths(): the words against the unabridged audiobook, a note; F2221 an order only for a collection whose file holds one story, F2500 or for a single book far below the same reader's other books of this author.
      Old books: look_again() reads the file once more at night (full run or the web UI's job 'texts') and makes years and verdict anew; more than 8 orders a day are only noted (brake.order).
Nothing is deleted or changed here: 'wrong' becomes an order of the kind 'ebook_wrong_file' and an entry of the review list, both gone with the next file."""
import base64, bisect, difflib, functools, hashlib, io, json, os, re, time, html, logging, posixpath, unicodedata, urllib.parse, zipfile, zlib
from collections import Counter
import brake, year_imprint as YI

FILE = 'ebook_content.json'
DOUBT_FILE, DOUBT3261 = 'ebook_doubt.json', 20000   # F3261 ('Arabian Nights: Volume 1', a drama's title, held another translation): a whole book that names somebody else and never our author, not proven: the chain hears of it (kind 'ebook_doubtful_file'), nothing is ordered
FAN_FILE = 'ebook_fan.json'   # F1153: {key: order for the chain, with 'p' = [size, time] of the file it was seen in}
VERSION = 3            # of the judgement: books that were not 'right' are read again under a new one
JUDGE = 11              # 11: F3333. 9: F2950, for F2870 and F2890. A new rule in judge() or verdict() needs a new number, else it reaches new books only. Of judge() alone: the books with a digest ('wrong', new 'unclear' ones) are judged again from it, no file is read (F1133)
MODE = os.getenv('EBOOK_TEXT_CHECK', 'auto').strip().lower()  # auto = new files at once, the stock 02:00-05:00; all = the stock now; new = only new files; off
PER_NIGHT = int(os.getenv('EBOOK_TEXT_PER_NIGHT', '1500') or 0)
SEVERAL = 1            # F1290 / F1154: version of the rules that need the file itself: a book judged before them is read once more at night, newest books first, and judged anew by all rules
SEVERAL_NIGHT = 8000   # so many of these a night, beside PER_NIGHT (the window ends it: about 1.1 s a file)
WORDS = 1              # F1850: the pass that counts the words ('nw', F1632) of the books that were 'right' before: last of all, within PER_NIGHT, never an order
USUAL, SHORT2220, LONG2220, SURE2221 = 9400, 0.6, 1.6, 0.5   # F2220: words an hour of audiobook (4,889 pairs of the stock: middle 9,414, 96 % within 7,667 - 11,724); noted below 60 % and above 160 %, an order (with other proof) only below 50 %
RUN_SEC, MAX_FAILS = 1800, 5       # a run over the library reads at most 30 minutes; so many files in a row that ABS did not deliver end the pass
STOCK_ORDERS, RULE = 8, 'ebook_text_check|file'   # F1290: more wrong files than that among the old books in 24 hours: brake.order() - the others are only noted
FINDINGS, FINDINGS_DAYS = 'ebook_text_findings.txt', 14   # in the reports folder: what the pass over the old books found
KINDS = {'long': 'several volumes in one file?', 'short': 'only a part, or another version?', 'version': 'an older or newer version of the book?', 'other': 'signs of another volume', 'author': 'another book of this title?', 'language': 'an edition in another language?', 'open': 'it says too little'}   # F1633
PACE2500, ALONE2500 = 0.65, 'only a part of this book'   # F2500: a single book, under 65 % of what the same reader's other books of this author have
LENGTHS = {'short': 'probably only a part of the book?', 'long': 'more in the file than the audiobook?'}   # F2220
ANSWERS = 'ebook_length_answers.json'   # F2223: {id of the e-book: {'nw': words, 'why': text}}: looked at by a person, neither note nor order for this text
MAX_TRIES = 3          # that many different files with a wrong text in one folder: no further order, the owner looks
NEW_H, NEW_MAX, NEW_SEC = 48, 40, 60   # a file is new for 48 h (still on the cache disk); at most 40 files / 60 s of an import run
MAX_DOC, MAX_TEXT, MAX_DOCS, MAX_SEC = 6_000_000, 40_000_000, 4000, 25   # bytes of one page / of all pages, pages, seconds per file
WHOLE, BLOCK, MAX_FILE = 6_000_000, 262_144, 400_000_000   # bigger files are read in ranges (pictures stay on the disk)

RE_TAG = re.compile(r'<[^<>]*>')   # [^<>]: a page of a million '<' stays linear
RE_BLOCK = re.compile(r'(?i)</?(?:p|div|h[1-6]|li|br|td|tr|title|head|body|html|section|header|blockquote|center|hr|dt|dd|table|ul|ol|nav)\b[^<>]*>')
RE_WORD = re.compile(r"[^\W\d_]+(?:['’][^\W\d_]{2,})?")
RE_ALSO = re.compile(r"(?i)^\W*(?:(?:also|other|more|further|previous(?:ly)?|recent|novels?|books?|titles?|works?|stories|fiction|non-?fiction)\b.{0,40}\b(?:by|from|in (?:the|this) \w*\s*series|available)\b|"
                     r"(?:the )?(?:complete )?(?:series|books|novels|reading order)(?: in order)?\W*$|by the same author|by [\w. ]+:$|.{0,50}\bby (?:this|the same) author|coming soon|praise for|"
                     r"(?:weitere|andere|bisher|außerdem|ebenfalls|bereits)\b.{0,60}\b(?:von|erschienen|lieferbar|titel|werke|romane|bücher)\b|von .{3,50} (?:sind|ist)\b.{0,60}\berschienen|(?:die )?(?:romane|bücher|werke) (?:von|der)\b)")
RE_CREDIT = re.compile(r"(?i)\b(?:cover|jacket|art(?:work)?|artist|maps?|cartograph\w*|illustrat\w*|photo\w*|design\w*|translat\w*|übersetz\w*|aus dem \w+|introduc\w*|foreword|afterword|preface|vorwort|nachwort|edit(?:ed|or|ors|ing)|"
                       r"herausgegeben|excerpts?|extract|preview|sneak peek|leseprobe|umschlag\w*|lektorat|narrat\w*|publish\w*|quote[ds]?)\b")   # a person beside these words did not write the book
RE_AD = re.compile(r"(?i)\b(?:excerpt|extract|preview|sneak peek|leseprobe|read on|coming soon|available (?:now|at|from|in|on)|pre-?order|next (?:book|volume|in)|don['’]t miss|nächste[rn]? band|erscheint|original\s?titel|titel der \w*\s?original\w*|original title)\b")
RE_ISBN = re.compile(r'(?<![\d-])(97[89][-\s]?(?:\d[-\s]?){9}\d|(?:\d[-\s]?){9}[\dXx])(?![\d-])')


def key(t):
    """Letters and digits only, no accents, no leading article: 'The Guns of Navarone' = 'guns-of-navarone'."""
    t = unicodedata.normalize('NFKD', str(t or '').replace('ß', 'ss').replace('&', ' and ')).lower()
    t = re.sub(r'^\W*(?:the|an?|der|die|das|ein|eine)\s+', '', ''.join(c for c in t if not unicodedata.combining(c)))
    return re.sub(r'[\W_]+', '', re.sub(r'\bvol\b\.?', 'volume', t))


def has(k, w):
    """k in w, but 'volume 1' is not in 'volume 18'."""
    i = w.find(k)
    while i >= 0:
        j = i + len(k)
        if not (k[-1].isdigit() and w[j:j + 1].isdigit()) and not (k[0].isdigit() and i and w[i - 1].isdigit()): return True
        i = w.find(k, i + 1)
    return False


def fold(w): return ''.join(c for c in unicodedata.normalize('NFKD', w.replace('ß', 'ss').replace('’', "'")) if not unicodedata.combining(c)).lower()


LEAST2500 = 5 * 3600   # review: 'Blockade Billy' (2.7 h) has a second story in the recording that nobody mentions: 66 % of the reader's pace, and nothing is missing in the e-book. In a long novel a bonus story does not weigh 40 %
RE_BONUS2500 = re.compile(r'(?i)\bbonus\b|\balso (?:includes|contains|features)\b|\b(?:includes|including|plus|features|contains)\s+(?:(?:the|an?|two|three|exclusive|original|full|complete)\s+)*(?:[\w-]+\s+){0,2}(?:short stor(?:y|ies)|novellas?|novelettes?|prequel)\b|\benthält (?:auch|außerdem|zusätzlich)\b|\bkurzgeschichten?\b')


def alone2500(e): return str((e or {}).get('part') or '').startswith(ALONE2500)


def _isbn13(x):
    x = re.sub(r'[-\s]', '', str(x or '')).upper()
    if re.fullmatch(r'97[89]\d{10}', x): return x if sum(int(c) * (3 if i % 2 else 1) for i, c in enumerate(x)) % 10 == 0 else ''
    if not re.fullmatch(r'\d{9}[\dX]', x) or sum((10 - i) * (10 if c == 'X' else int(c)) for i, c in enumerate(x)) % 11: return ''
    x = '978' + x[:9]; return x + str(-sum(int(c) * (3 if i % 2 else 1) for i, c in enumerate(x)) % 10)


# ---------------------------------------------------------------- F1153: a fan translation instead of the official English edition
RE_FAN = re.compile(r"(?i)\bbaka[-\s]?tsuki\b|\bfan[-\s]?translat(?:ion|ions|ed|or|ors)\b|\btranslat(?:ed|ion)\s+(?:is\s+|was\s+)?(?:made\s+)?by\s+(?:the\s+)?fans\b|\bnanodesu\b|\bskythewood\b|\bcclaw\s+translations\b|\byoraikun\b|\bfrozen[-\s]?lazuli\b|\bdefiring\b")
RE_FAN_ROLE = re.compile(r"(?i)\btranslat\w*|\bcredits?\b|\bedit(?:ed|or|ors|ing)\b|\bproject\b|\bepub\b|\bpdf\b|\bcompiled\b|https?:|www\.|\.(?:org|com|net)\b|\bversion\b|\bscan\w*|\btypeset\w*|\brelease\b")
RE_FAN_CREDIT = re.compile(r'(?i)^\W*e-?pub\s*(?:formatting|conversion|made|created|compiled)?\s*(?:by)?\s*:\s*[\w.@-]{3,40}\W*$')   # 'ePUB Formatting: sheep2000' beside 'Translation: ...': no publisher writes that
RE_WEB_BOOK = re.compile(r'(?i)\bepub\s?press\b|\bepubpress\b')
_HOUSES = r"(?:j-novel\s+(?:club|pulp|heart)|yen\s+(?:press|on|audio)|seven\s+seas|cross\s+infinite|vertical|kodansha|viz\s+media|one\s+peace|ghost\s+ship|airship|tentai|hanashi|sol\s+press|haikasoru|square\s+enix|digital\s+manga|tokyopop|del\s+rey|dark\s+horse)"
RE_OFFICIAL = re.compile(rf"(?i)(?:english\s+(?:translation|edition|language)\b.{{0,60}}(?:©|\(c\)|copyright|\d{{4}}|\bby\b).{{0,60}}|(?:translation|edition)\s*(?:©|\(c\)|copyright).{{0,60}}|imprint\s+of\s+.{{0,20}}|(?:©|\(c\)|copyright)\s*\d{{4}}\s*(?:by\s+)?){_HOUSES}\b|\b{_HOUSES}\b.{{0,60}}\b(?:trademarks?\b|may be purchased|(?:press and )?purchase enquiries|supports the right to free expression)")
FAN_PAGES = 5                 # credits stand on the first and last pages
RE_LN_HOUSE = re.compile(r"(?i)^\W*(?:j-novel|yen (?:press|on|audio)\b|seven seas|cross infinite|vertical\b|kodansha|one peace|airship\b|ghost ship\b|tentai|hanashi|sol press|haikasoru|kadokawa)")   # not Del Rey, Dark Horse: mostly other books


def fan_sign(L, opf=''):
    """F1153: what the first and last pages (lines) and the OPF say about a fan translation -> ('fan' | 'phrase' | 'web', the line) or None. 'fan' = a group's name; 'phrase' = only
    the words 'fan translation' (a novel may speak of one) or private credits and 'web' = put together from web pages: signs only for a translated series. 'Please buy the edition published by Yen Press' stands in fan books, but an imprint of a licensed publisher ('English translation © 2016 by Yen Press') outweighs a mention ('she began at Baka-Tsuki')."""
    if any(RE_OFFICIAL.search(' '.join(L[i:i + 3])) for i in range(len(L))): return None
    for i, x in enumerate(L):
        if len(x) <= 400 and (m := RE_FAN.search(x)) and _speaks(m, x) and (RE_FAN_ROLE.search(x) or len(x) <= 80 and (RE_FAN_ROLE.search(' '.join(L[max(0, i - 2):i + 3])))): return _kind(m), _around(x, m)
    if x := next((x for i, x in enumerate(L) if RE_FAN_CREDIT.match(x) and re.search(r'(?i)\btranslat(?:ion|or|ed by)\s*:', ' '.join(L[max(0, i - 4):i + 5]))), None): return 'phrase', x
    meta = re.sub(r'\s+', ' ', html.unescape(RE_TAG.sub(' ', re.sub(r'(?is)<dc:description\b.*?</dc:description\s*>', ' ', opf or '')) + ' ' + ' '.join(re.findall(r'content\s*=\s*["\']([^"\']{1,200})', opf or ''))))
    if m := RE_FAN.search(meta): return _kind(m), 'record in the file: ' + _around(meta, m)
    for x, w in [*((x, '') for x in L if len(x) <= 400), (meta, 'record in the file: ')]:
        if m := RE_WEB_BOOK.search(x): return 'web', w + _around(x, m)
    return None


RE_FAN_SAYS = re.compile(r'(?i)\b(?:this|these|following)\b.{0,60}\bfan')
def _speaks(m, x): return _kind(m) == 'fan' or len(x) <= 60 or bool(RE_FAN_SAYS.search(x[:200]))   # an author's thanks to 'the fan translators of the community' is no credit
def _kind(m): return 'phrase' if re.search(r'(?i)\bfans?\b', m[0]) else 'fan'
def _around(x, m): return x[max(0, m.start() - 60):m.end() + 60].strip()


class Unreadable(Exception): pass


class Remote(io.RawIOBase):
    """A big file read in blocks through ABS (HTTP ranges): directory + pages, not 200 MB of pictures."""
    def __init__(self, get, size): self.get, self.size, self.pos, self.kept = get, size, 0, {}
    def seekable(self): return True
    def readable(self): return True
    def tell(self): return self.pos
    def seek(self, o, w=0): self.pos = max(0, o if w == 0 else o + (self.pos if w == 1 else self.size)); return self.pos
    def read(self, n=-1):
        end = self.size if n is None or n < 0 else min(self.size, self.pos + n); out = b''
        while self.pos < end:
            b = self.pos // BLOCK
            if b not in self.kept:
                if len(self.kept) > 40: self.kept.pop(next(iter(self.kept)))
                self.kept[b] = self.get(b * BLOCK, min(self.size, (b + 1) * BLOCK) - 1)
            part = self.kept[b][self.pos - b * BLOCK:end - b * BLOCK]
            if not part: break
            out += part; self.pos += len(part)
        return out


def lines_of(raw):
    low, out, at, gone = raw.lower(), [], 0, set()
    for m in re.finditer(r'<(style|script|svg|head)\b|<!--', low):   # cut out; an end that is missing once is never searched again
        if m.start() < at or (end := '</' + m[1] if m[1] else '-->') in gone: continue
        if (j := low.find(end, m.end())) < 0: gone.add(end); continue
        out.append(raw[at:m.start()]); at = (low.find('>', j) + 1) or len(raw)
    raw = html.unescape(RE_TAG.sub('', RE_BLOCK.sub('\n', re.sub(r'\s+', ' ', ' '.join([*out, raw[at:]])))))
    return [x for x in (re.sub(r'\s+', ' ', x).strip() for x in raw.split('\n')) if x]


def _imprint(d, i, n, L):
    """F1107: hands a page to the year reader -> the seconds it took. A fault or 3 s in all end only the reading of the years, never the check of the text."""
    t = time.time()
    if d.get('imp_off'): return 0
    try: YI.collect(d['imp'], i, n, L)
    except Exception as x: d['imp'], d['imp_off'] = [], True; logging.debug(f"   📕 imprint not read ({type(x).__name__}: {x})")
    t = time.time() - t; d['imp_t'] = d.get('imp_t', 0) + t
    if d['imp_t'] > 3: d['imp_off'] = True
    return t


RE_TOC_NCX = re.compile(r'(?is)<(?:\w{1,20}:)?navPoint\b|(</(?:\w{1,20}:)?navPoint)|<(?:\w{1,20}:)?text\b[^<>]{0,300}>(.{0,600}?)</(?:\w{1,20}:)?text|<(?:\w{1,20}:)?content\b[^<>]{0,300}?\bsrc\s*=\s*["\']([^"\'<>]{0,600})')
RE_TOC_NAV = re.compile(r'(?is)<ol\b|(</ol)|<(?:a|span)\b([^<>]{0,900})>(.{0,900}?)</(?:a|span)\s*>')
RE_ANCHOR = re.compile(r'(?i)\b(?:id|name)\s*=\s*["\']([^"\'<>]{1,200})["\']')
LANG_WORDS = {'en': (' the ', ' and '), 'de': (' und ', ' der '), 'fr': (' les ', ' une '), 'es': (' los ', ' una '), 'it': (' della ', ' che '), 'nl': (' het ', ' een ')}


def toc_of(page, info, nav):
    """F1290: the table of contents (toc.ncx or the nav page, the one with more entries) -> [[depth, label, page, anchor]]."""
    clean = lambda t: re.sub(r'\s+', ' ', html.unescape(RE_TAG.sub(' ', t))).strip()[:160]; best = []
    def where(base, href): h, _, a = html.unescape(href).partition('#'); return posixpath.normpath(posixpath.join(posixpath.dirname(base), urllib.parse.unquote(h))) if h else base, urllib.parse.unquote(a)
    for n in [n for n in info if n.lower().endswith('.ncx')][:2] + [nav] * (nav in info):
        try: t = page(n, 3_000_000)
        except Exception: continue
        out, dep, new = [], 0, False
        if n.lower().endswith('.ncx'):
            for m in RE_TOC_NCX.finditer(t):
                if m[1]: dep -= 1
                elif m[2] is not None:
                    if dep > 0 and new: out.append([dep, clean(m[2]), '', '']); new = False
                elif m[3] is not None:
                    if dep > 0 and out and not out[-1][2]: out[-1][2:] = where(n, m[3])
                else: dep += 1; new = True
        else:
            i = next((m.start() for m in re.finditer(r'(?i)<nav\b[^<>]{0,500}>', t) if re.search(r'(?i)type\s*=\s*["\']toc', m[0])), 0); j = t.find('</nav', i)
            for m in RE_TOC_NAV.finditer(t, i, j if j > 0 else len(t)):
                if m[1]: dep -= 1
                elif m[3] is None: dep += 1
                elif dep > 0 and (x := clean(m[3])): h = re.search(r'(?i)\bhref\s*=\s*["\']([^"\'<>]*)', m[2]); out.append([dep, x, *(where(n, h[1]) if h else ('', ''))])
        if len(out) > len(best): best = out[:MAX_DOCS]
    for a, b in zip(best[-2::-1], best[:0:-1]):   # an entry without a page of its own begins where its first child does
        if not a[2]: a[2:] = b[2:]
    return best


def read(f):
    """F1000: file (path or file object) -> what the text says, or Unreadable(reason)."""
    t0 = time.time()
    try: z = zipfile.ZipFile(f)
    except Exception as e: raise Unreadable(f'the file is damaged or no EPUB ({type(e).__name__})')
    with z:
        info = {i.filename: i for i in z.infolist()}
        def page(n, cap=MAX_DOC):
            with z.open(info[n]) as h: return h.read(cap).decode('utf-8', 'replace')
        enc = page('META-INF/encryption.xml', 500_000) if 'META-INF/encryption.xml' in info else ''
        try:
            on = next((n for x in re.findall(r'(?i)\bfull-path\s*=\s*["\']([^"\'<>]{1,500})', page('META-INF/container.xml', 200_000) if 'META-INF/container.xml' in info else '') if (n := posixpath.normpath(html.unescape(x))) in info and n.lower().endswith('.opf')), None) or next(n for n in info if n.lower().endswith('.opf')); opf = page(on, 3_000_000)   # F1630: the one the file itself names: 'Der Richter und sein Henker' holds a second one of an advertisement (10 words)
        except StopIteration: raise Unreadable('the file is damaged: its table of contents is missing')
        except Exception as e: raise Unreadable(f'the file is damaged: its table of contents cannot be read ({type(e).__name__})')
        at = lambda tag: {k.lower(): html.unescape(v) for k, _, v in re.findall(r'([\w:-]{1,40})\s*=\s*(["\'])(.*?)\2', tag, re.S)}
        its = [*map(at, re.findall(r'<(?:\w{1,20}:)?item\b[^<>]{0,5000}>', opf))]; path_ = lambda a: posixpath.normpath(posixpath.join(posixpath.dirname(on), urllib.parse.unquote(a.get('href') or '')))
        man = {a.get('id'): path_(a) for a in its}
        pages = [n for n in (man.get(at(t).get('idref')) for t in re.findall(r'<(?:\w{1,20}:)?itemref\b[^<>]{0,5000}>', opf)) if n in info] or [n for n in info if re.search(r'(?i)\.x?html?$', n)]
        if not pages: raise Unreadable('no text pages in the file')
        d = dict(titles=Counter(), start=[], heads=[], isbn=set(), firsts=set(), words=Counter(), caps=Counter(), n=0, docs=len(pages), pics=sum(bool(re.search(r'(?i)\.(?:jpe?g|png|gif|webp)$', n)) for n in info), key='', cut=False, imp=[], inside={},
                 opf=re.sub(r'\s+', ' ', html.unescape(RE_TAG.sub('', html.unescape(m[1])))).strip()[:300] if (m := re.search(r'(?is)<dc:title\b[^<>]*>(.{0,2000}?)</dc:title', opf)) else '',
                 ids=[re.sub(r'(?i)^\s*(?:urn:)?\s*isbn\s*[:\s]\s*', '', html.unescape(v)).strip()[:30] for v in re.findall(r'(?is)<dc:(?:identifier|source)\b[^<>]*>([^<>]{9,60})</dc:', opf)[:20]],   # F2530
                 opf_d=[y.strip()[:200] for y in re.split(r'(?<=[.!?])\s+|\n', html.unescape(RE_TAG.sub(' ', html.unescape(' '.join(re.findall(r'(?is)<dc:description\b[^<>]*>(.{0,6000}?)</dc:description', opf)[:1]))))) if labels(y)][:5],   # F3212: the sentences of its description that count a volume
                 opf_au=[x for v in re.findall(r'(?is)<dc:creator\b[^<>]*>([^<>]{0,300})</dc:creator', opf)[:20] if (x := re.sub(r'\s+', ' ', html.unescape(html.unescape(v))).strip())])
        got, bad, keys, front = 0, 0, [], 0; edge, page_heads = [], []; many_ = len(set(pages))
        said, prints = [], []   # F1630
        toc = toc_of(page, info, next((path_(a) for a in its if 'nav' in (a.get('properties') or '').split()), '')); size, where, marks, anch = 0, {}, {'pg': [], 'h': []}, {}   # F1290: what stands where, counted in letters of text
        for t_ in toc: anch.setdefault(t_[2], set()).add(t_[3])
        for i, n in enumerate(dict.fromkeys(pages)):
            if i >= MAX_DOCS or got > MAX_TEXT or time.time() - t0 > MAX_SEC: d['cut'] = True; break
            try: raw = page(n)
            except Exception: bad += 1; continue  # encrypted / damaged page
            got += len(raw)
            if '\x00' in raw[:200] or raw[:400].count('\ufffd') > 40: bad += 1; continue   # encrypted: no text
            if m := re.search(r'(?is)<title\b[^<>]*>(.{0,600}?)</title', raw[:20000]): d['titles'][re.sub(r'\s+', ' ', html.unescape(RE_TAG.sub('', m[1]))).strip()[:200]] += 1
            L = lines_of(raw); t0 += _imprint(d, i, len(pages), L)   # F1107: its time is not the text's
            hs = [(m.start() / len(raw), x[:200]) for m in re.finditer(r'(?is)<h[1-4]\b[^<>]*>(.{0,600}?)</h[1-4]', raw) if (x := re.sub(r'\s+', ' ', html.unescape(RE_TAG.sub(' ', m[1]))).strip())]; d['heads'] += [x for _, x in hs[:40]]
            if i < FAN_PAGES or i >= many_ - FAN_PAGES: edge += [x[:600] for x in L[:300]]   # F1153
            for x in dict.fromkeys(L[:4]):   # F1152
                if (q := heading_volume(x)) is not None: d['inside'].setdefault(q, set()).add(key(x)[:80])
            if i < FAN_PAGES or i >= many_ - FAN_PAGES: page_heads.append(raw[:min(5000, (raw[:5000].lower().find('</head') + 1 or 5001) - 1)])   # 'EpubPress' stands in the page's own record
            for x in L if not said or len(said) < 200 else ():
                if len(x) <= 400 and (m := RE_END_OF.match(x) or RE_THANKS.search(x) or RE_THIS_IS.search(x)): said.append((size, 'end' if m.re is RE_END_OF else 'thanks' if m.re is RE_THANKS else 'is', x[:300] if m.re is RE_THIS_IS else m[1][:200]))
            if len(L) <= 120 and any(len(x) <= 300 and RE_PRINT.search(x) for x in L): prints.append([x[:200] for x in L[:60]]); del prints[6:-6]
            text = ' '.join(L); low = text.lower(); where[n] = (size, {m[1]: m.start() / len(raw) for m in RE_ANCHOR.finditer(raw)} if anch.get(n, set()) - {''} else {}, len(text))   # F1290
            c_ = {q: sum(map(low.count, w)) for q, w in LANG_WORDS.items()} if len(low) > 1500 else {}; q_ = max(c_, key=c_.get, default='')
            marks['pg'].append([size, len(text), q_ if c_.get(q_, 0) >= 5 else '', [x[:120] for x in L[:15 if len(text) < SHORT else 4]]]); marks['h'] += [[size + int(a * len(text)), x[:120]] for a, x in hs]; size += len(text) + 1
            d['firsts'] |= {key(' '.join(L[a:a + n])[:300]) for a in range(4) for n in (1, 2, 3)} - {''}
            if front < 30000 and i < 40:  # the first pages; a list 'Also by ...' names other books
                pg, skip = [], 0
                for x in L:
                    if RE_ALSO.match(x[:160]): skip = 40
                    if skip: skip -= 1; continue
                    pg.append(x[:300]); front += len(x)
                    if front > 30000: break
                if pg: d['start'].append(pg)
            if i < 40 or i >= len(pages) - 6:
                for m in re.finditer(r'(?i)isbn', text): d['isbn'] |= {y for x in RE_ISBN.findall(text[m.start():m.start() + 60]) if (y := _isbn13(x))}
            for w in RE_WORD.findall(text):
                d['n'] += 1; f_ = fold(w); d['words'][f_] += 1
                if w[0].isupper(): d['caps'][f_] += 1
            keys.append(key(text))
        for x in d['heads']:
            if (q := heading_volume(x)) is not None: d['inside'].setdefault(q, set()).add(key(x)[:80])
        d['map'] = {**marks, 'toc': [[a, x, where[n][0] + int(where[n][1].get(c, 0) * where[n][2])] for a, x, n, c in toc if n in where], 'len': size}
        d['says'] = [[k, x] for p, k, x in said if p >= 0.9 * size or k == 'is' and p <= 0.05 * size or k == 'end'][-40:]; d['prints'] = prints[:3] + prints[3:][-4:]; d['edge'] = [x for x in edge if len(x) <= 80][:40] + [x for x in edge if len(x) <= 200][-60:]
        d['inside'] = {q: len(v) for q, v in d['inside'].items()}; d['fan'] = fan_sign(edge, opf + ' '.join(page_heads))
        d['key'] = '|'.join(keys); d['heads'] = d['heads'][:600]; d['sec'] = round(time.time() - t0, 2)
        if d['n'] < 1500 and d['pics'] >= 20 and not bad:   # F1634: a picture book: its cover, for the lettering
            c = next((x for x in [*(path_(a) for a in its if 'cover-image' in (a.get('properties') or '').split()), man.get(next((a.get('content') for a in map(at, re.findall(r'<(?:\w{1,20}:)?meta\b[^<>]{0,2000}>', opf)) if a.get('name') == 'cover'), None))] if x in info and re.search(r'(?i)\.(?:jpe?g|png|webp)$', x)), None)
            if c and info[c].file_size <= 20_000_000:
                with z.open(info[c]) as h: d['cover'] = h.read()
        if bad and bad >= len(pages) / 2: raise Unreadable('copy-protected or damaged: ' + (f'{bad} of {len(pages)} pages cannot be read' + (' (encrypted)' if 'EncryptedData' in enc else '')))
        return d


# ---------------------------------------------------------------- F1001 / F1002: the judgement
NUM_WORDS = {w: i + 1 for i, w in enumerate('one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen nineteen twenty'.split())}
NUM_WORDS |= {w: i + 1 for i, w in enumerate('eins zwei drei vier fünf sechs sieben acht neun zehn'.split())} | {w: i + 1 for i, w in enumerate('first second third fourth fifth sixth seventh eighth ninth tenth'.split())}
NUM_WORDS |= {w: i + 1 for i, w in enumerate('i ii iii iv v vi vii viii ix x xi xii xiii xiv xv xvi xvii xviii xix xx'.split())}
_N = r'(\d{1,3}(?:\.\d+)?|' + '|'.join(sorted(NUM_WORDS, key=len, reverse=True)) + r')'
_L = r'(?:volumes?|vol\.?|books?|bk\.?|band|bd\.?|buch|no\.?|#|part|teil)'
RE_VOL = re.compile(rf'(?i)[\s,:;(\[–—-]+{_L}?\s*#?\s*{_N}(?:\.\s*band)?\s*[)\]:.–—-]*\s*$')
RE_LABEL = re.compile(rf'(?i)^\W*{_L}\s*{_N}\s*[:.–—-]+\s*')
RE_HEAD_VOL = re.compile(rf"(?i)^\W*(?:volume|vol\.?|book|bk\.?|band|bd\.?|buch)\s*#?\s*{_N}\s*[:.,|–—-]+\s*(?:(?:chapters?|kapitel|ch\.?|part|teil|arc)\W{{0,3}}(?:{_N}|[a-z]+[- ]?[a-z]*)\b|(?:prologue?|epilogue?|prolog|epilog|interlude|afterword|nachwort|side story|intermission)\b)")


# F1630: what the book says about itself at its end ('END OF VOLUME 2', 'Thank you so much for reading A Traitor in Skyhold, Book 3 of Mage Errant!') or beginning ('Dies ist der dritte Teil von ...'), and its imprint, wherever it stands
_ORD = {w + e: i + 1 for i, w in enumerate('erst zweit dritt viert fünft sechst siebt acht neunt zehnt'.split()) for e in ('e', 'er', 'es')} | {w: i + 1 for i, w in enumerate('first second third fourth fifth sixth seventh eighth ninth tenth'.split())}
RE_END_OF = re.compile(rf'(?i)^\W*(?:this is )?(?:the\s+)?ende?\s+(?:of|von)\s+(?:volume|vol\.?|book|band|buch)\s*#?\s*{_N}\W*$')
RE_THANKS = re.compile(r"(?i)\b(?:thank(?:s| you)\b[^.!?]{0,40}?\bfor (?:\w+ ){0,2}?(?:reading|finishing|buying|purchasing|picking up)|proud to (?:deliver|present)|hope(?:d)? (?:that )?you(?:['’]ve| have)? enjoyed(?: reading)?)\s+(\S.{2,200})")
RE_THIS_IS = re.compile(rf"(?i)^\W*(?:this is the|(?:dies(?:es)?|das) ist (?:der|das))\s+({'|'.join(sorted(_ORD, key=len, reverse=True))})\s+(?:volume|book|part|band|buch|teil)\s+(?:of|in|von|des|der)\b")
RE_PRINT = re.compile(r'(?i)©|\(c\)|\bcopyright\b')


def heading_volume(x):
    """F1152: 'VOLUME 14: CHAPTER 1', 'Book Six - Prologue' -> the number of the volume, else None."""
    m = RE_HEAD_VOL.match(x) if len(x) <= 160 else None; return number(m[1]) if m else None


RE_GENERIC = re.compile(r"(?i)^\W*(?:unknown|unbekannt|untitled|no title|cover|title ?page|titel(?:seite|ei)?|copyright.*|impressum|contents?|inhalt.*|table of contents|toc|nav|index|(?:chapter|kapitel|part|teil|section|prologue?|epilogue?|prolog|"
                        r"epilog|book|volume|dedication|introduction|foreword|preface|afterword|start|about the author|begin reading|text|main|body|microsoft word.*|[\w-]*\d[\w-]*|new|document|ebook|e-book|calibre.*|converted.*|www\..*|.*\.(?:x?html?|docx?|rtf|txt|pdf|indd|epub|com|net|org)))\W*(?:\w{0,5}\W*)$")
RE_OF = re.compile(r"(?i)\b(?:a |the )?(?:sequel|prequel|companion|author|creator|follow-?up|translator|writer|autor(?:in)?|fortsetzung|nachfolger|successor|foreword|introduction|world|universe)\s+(?:to|of|von|zu)\b.*")
RE_OMNIBUS = re.compile(r"(?i)\b(?:omnibus|box(?:ed)?[ -]?set|collections?|collected|complete|trilogy|trilogie|tetralogy|quartet|duology|gesamtausgabe|sammelband|sammlung|anthology|(?:books?|volumes?|vol\.?|parts?|b[aä]nde?|teile?)\s*#?\d+\s*(?:-|–|to|bis|and|&|und)\s*\d+|\d in 1|novels|stories|tales|chronicles|saga|works|werke)\b")
RE_RECORDING = re.compile(r'(?i)\s*\([^()]*(?:\bcast\b|\bnarrated\b|\bread by\b|\bgelesen\b)[^()]*\)\s*$')   # F1031: 'Harry Potter (Full-Cast Editions)' #1 'Sorcerer's Stone' = 'Harry Potter' #1 'Philosopher's Stone'
STOP = set('the and for with from that this von und der die das des dem den ein eine einer eines mit aus auf für zum zur book volume novel roman series part teil band buch story stories tale tales mrs miss mister lord lady sir'.split())


# F2221: an entry that says itself it is a collection, a description that calls the book one story ('Graveyard Shift, and Other Stories from Night Shift': the e-book is the one story); F2220: drawn books
RE_STORIES = re.compile(r'(?i)\b(?:and|und|&)\s+(?:\w+\s+){0,2}?(?:other|andere|weitere|more)\s+(?:\w+\s+){0,2}?(?:stories|tales|mysteries|novellas|cases|geschichten|erzählungen|novellen|fälle)\b')
RE_END2730 = re.compile(r'(?i)(?<=\S)[\s,:]+(?:and|und|&)\s+(?:other|andere|weitere)\s+.*$')   # F2730: this end stands in the title of one edition and still in the subtitle of the other
RE_ONE_STORY = re.compile(r"(?i)\b(?:is|as|this|ist|als|diese)\s+(?:an?\s+|the\s+|eine?\s+|die\s+)?(?:[\w’'-]+\s+){0,3}?(?:short story|novella|novelette|kurzgeschichte|erzählung|novelle)\b")
RE_DRAWN = re.compile(r'(?i)\b(?:comics?|manga|manhwa|graphic novels?|picture books?|bilderb\w+)\b')


def whole(x): return not re.search(r'(?i)\b(?:abridged|gekürzt\w*|dramati[sz]\w*|h[öo]rspiel|graphic ?audio)\b', re.sub(r'(?i)\b(?:un|not )(?:abridged|gekürzt\w*)', '', f"{x['t']} {x.get('sub') or ''}"))


def collection(b):
    """F2221: the entry says itself that it is a collection of stories, and its description does not call it one story."""
    return bool(RE_STORIES.search(f"{b['t']} {b.get('sub') or ''}")) and not RE_ONE_STORY.search(b.get('d') or '')


class Library:
    """What the descriptions and titles of the whole library say: which words are everyday words, which titles are other books."""
    def __init__(self, books):
        """books: [{'id', 't', 'sub', 'ser': [(name, number)], 'au': [names], 'd': plain description, 'lang', 'isbn', 'tw': twin description}] (audiobooks too)."""
        self.more = {}; self.low, by, self.titles, self.last, self.series = Counter(), ({}, {}), {}, {}, {}
        for b in books:
            who = surnames(b['au']); w0 = next(iter(sorted(who)), '')
            seen = {(w[0].isupper(), fold(w)) for w in RE_WORD.findall(f"{b.get('d') or ''} . {b.get('t') or ''}")}
            for up, w in seen:
                if up: by[b.get('lang') == 'German'].setdefault(w, set()).add(w0)
                else: self.low[w] += 1
            for i, x in enumerate(title_parts(b['t'])):
                if len(k := key(x)) >= (8 if i else 4) and not split_only_label(x): self.titles.setdefault(k, []).append(b)
            for a in who: self.last.setdefault(a, []).append(b)
            for n, _ in b['ser']: self.series.setdefault(key(n), []).append(b)
        self.people = {tuple(x[-2:]) for b in books for a in b['au'] if len(x := [fold(w) for w in RE_WORD.findall(a)]) >= 2}
        self.cap = [{w: len(a) for w, a in x.items()} for x in by]; self.who = by

    def writers2951(self, w, au):
        """F2951: how many writers beside ours have this word, written large, in a title or description here. `cap` counts our own misprinted title, too."""
        return max(len(x.get(w, set()) - surnames(au)) for x in self.who)

    def rare(self, w, german=False):
        """A German noun is written like a name: there only a word that no second author's description has."""
        return len(w) >= 3 and w not in STOP and self.low[w] <= 2 and self.cap[0].get(w, 0) <= 12 and self.cap[1].get(w, 0) <= (1 if german else 12)

    def names(self, text, no=(), german=False):
        """The distinctive names of a description."""
        W = [(w[0].isupper(), fold(w)) for w in RE_WORD.findall(text or '')]; F = [f for _, f in W]
        no = {*no, *(f for p in zip(F, F[1:]) if p in self.people for f in p)}   # 'By Justina Ireland and Daniel José Older': other writers, not persons of the story
        return {f for up, f in W if up and f not in no and self.rare(f, german)}

    @functools.cached_property
    def labels(self):
        """F1540: first halves of titles with two or more different second ones ('Star Wars: Kenobi', 'Star Wars: Knight Errant'): the name of a series, no book - unless a book has just this title."""
        by, whole = {}, set()
        for x in [*(y for v in self.last.values() for y in v), *(y for v in self.more.values() for y in v)]:
            P = title_parts(x['t']); whole.add(key(P[0]))
            if len(P) > 2: by.setdefault(key(P[1]), set()).add(key(' '.join(P[2:])))
        return {k for k, v in by.items() if len(v) > 1} - whole

    def listed(self, b):
        """F1540: books of our author the library does not have: {surname: [book]} from the kept lists (Check.library)."""
        return [x for a in surnames(b['au']) for x in self.more.get(a, ())]

    def heard(self, b):
        """F1632: {id: hours} of the audiobooks of this very volume (title or number in the series, one author, one language), whole recordings only."""
        k = key(plain_title(b['t'])); at = lambda x: {(key(n), number(q)) for n, q in x['ser'] if number(q) is not None}; pos = at(b)
        return {x['id']: x['dur'] / 3600 for a in surnames(b['au']) for x in self.last.get(a, ()) if x.get('dur', 0) > 600 and (not x['lang'] or not b['lang'] or x['lang'] == b['lang']) and omnibus(x) == omnibus(b)
                and (key(plain_title(x['t'])) == k or pos & at(x)) and whole(x)}

    def hours(self, b): return sorted(self.heard(b).values())

    def others(self, b):
        """The other books this file could be: same author or same series."""
        out = {}
        for x in [y for a in surnames(b['au']) for y in self.last.get(a, ())] + [y for n, _ in b['ser'] for y in self.series.get(key(n), ())]:
            if x['id'] != b['id']: out[x['id']] = x
        return list(out.values())


def surnames(au): return {w[-1] for a in au or [] if (w := [fold(x) for x in RE_WORD.findall(a.split(',')[0] if a.count(',') == 1 else a) if x.lower() not in ('jr', 'sr', 'ii', 'iii', 'phd', 'md')])}


def plain_title(t): return re.sub(r'\s*[(\[][^)\]]*[)\]]\s*$', '', str(t or '')).strip() or str(t or '')


def title_parts(t):
    t = plain_title(t); p = re.split(r'\s*[:/;]\s*|\s+[–—-]\s+|(?<=[^\W\d_]{4})\.\s+', t); return [t, *p] if len(p) > 1 else [t]


def split_number(t):
    """'By the Grace of the Gods: Volume 18' -> ('By the Grace of the Gods', 18.0); no volume number at the end -> (title, None)."""
    m = RE_VOL.search(t := plain_title(t))
    return (t[:m.start()].strip(), number(m[1])) if m and len(key(t[:m.start()])) >= 3 and (m[1][0].isdigit() or len(m[1]) > 1 or re.search(rf'(?i){_L}', m[0])) else (t, None)


def number(x):
    x = str(x or '').strip().lower()
    try: return float(x) if x[:1].isdigit() else float(NUM_WORDS[x])
    except (KeyError, ValueError): return None


_WAYS2890 = ((r'our', 'or'), (r'grey', 'gray'), (r'is(e|ing|ed|ation)', r'iz\1'), (r'tre\b', 'ter'), (r'll', 'l'), (r'ence\b', 'ense'), (r'ae', 'e'), (r'ogue\b', 'og'), (r'mould', 'mold'), (r'el+ery\b', 'elry'),
             (r'pyjama', 'pajama'), (r'cosy', 'cozy'), (r'plough', 'plow'), (r'\btyre', 'tire'), (r'cheque', 'check'), (r'sceptic', 'skeptic'), (r'programme', 'program'), (r'lys(e|ed|ing)\b', r'lyz\1'), (r'dgement', 'dgment'), (r'draught', 'draft'), (r'moustache', 'mustache'), (r'sulph', 'sulf'), (r'oe', 'e'), (r'\baxe\b', 'ax'), (r'\benquir', 'inquir'), (r'artefact', 'artifact'), (r'ageing', 'aging'), (r'storey', 'story'), (r'whiskey', 'whisky'), (r'doughnut', 'donut'), (r'\bmum', 'mom'),   # F2952 ('The Boy in the Striped Pyjamas')
             (r's\b', ''))   # last: 'Backwards' / 'Backward', 'Kingdoms' / 'Kingdom': another edition or another book, never a misprint


def misprint2890(t, p):
    """F2890 ('Down Among the Deadman' - 'Down Among the Dead Men'): is t the title p with one or two wrong letters? Not a British / American spelling, an accent, a blank, a number, or another word of four letters or more ('Fire' / 'Fair' in a short title)."""
    um = str.maketrans({'ä': 'ae', 'ö': 'oe', 'ü': 'ue', 'Ä': 'Ae', 'Ö': 'Oe', 'Ü': 'Ue'}); a, b = (' '.join(fold(x) for x in RE_WORD.findall(unicodedata.normalize('NFC', str(y or '')).translate(um))) for y in (t, p)); j = lambda x: x.replace(' ', '')
    if len(j(a)) < 12 or len(j(b)) < 12 or j(a) == j(b) or re.findall(r'\d+', str(t)) != re.findall(r'\d+', str(p)): return False
    n = lambda x: j(functools.reduce(lambda s, r: re.sub(r[0], r[1], s), _WAYS2890, x))
    if n(a) == n(b): return False
    return sum(max(i2 - i1, j2 - j1) for op, i1, i2, j1, j2 in difflib.SequenceMatcher(None, j(a), j(b), autojunk=False).get_opcodes() if op != 'equal') <= 2


def file_title2890(d, b, lib=None):
    """F2890: the title the file has in its record AND on its pages (heading of three pages or more, or a line of the first ones), when ours is a misprint of it that stands nowhere at its beginning -> that title or ''. Hardcover is no witness: its record of such a file is made from the file's name.
    Review ('The Winter Wife' / 'The Winter Life', 'The Daughter of Time' / 'The Daughters of Time'): each word of ours that the file's title has not must be none at all: not in the text of the file, in no description here as a common word, written large with one other writer at most (F2951: 'Deadman Wonderland', a comic one description names, kept 'Down Among the Deadman' as it was)."""
    p = re.sub(r'\s*[(\[][^()\[\]]*[)\]]\s*$', '', str(d.get('opf') or '')).strip(); k = key(p)
    if not p or p.isupper() or p.islower() or not misprint2890(b['t'], p) or not d.get('words'): return ''
    odd = {fold(w) for w in RE_WORD.findall(b['t'])} - {fold(w) for w in RE_WORD.findall(p)}
    if not odd or any(d['words'].get(w) or lib and (lib.low[w] or lib.writers2951(w, b['au']) > 1) for w in odd): return ''
    if sum(c for y, c in d['titles'].items() if key(y) == k) < 3 and not any(key(y) == k for pg in d['start'][:12] for y in pg if len(y) <= 160): return ''
    return '' if any(key(b['t']) in key(str(y)) for y in [*d['titles'], *(d.get('heads') or []), *(y for pg in d['start'][:12] for y in pg)]) else p


def article3544(d, b):
    """F3544: the article the file prints in front of our title on a line of its own in its first short pages -> 'the' / 'a' / 'an', '' = printed without one, None = not there, or both ways. A witness of its own: the publisher set that page, the record of the file comes from the shops
    ('Seventh Realm Part 1' in the record, 'The Seventh Realm' on the title page)."""
    W = lambda t: re.findall(r"[^\W_]+", __import__('abs_series').fold_accents(str(t or '')).lower().replace('&', ' and ').replace("\u2019", "'").replace("'", '')); ART = ('the', 'a', 'an')
    t = W(re.split(r':\s|\s[(\[]', str(b.get('t') or ''))[0]); t = t[1:] if t[:1] and t[0] in ART else t; w = t[:-2] if len(t) > 3 and t[-2] in ('part', 'book', 'volume', 'vol') else t
    if len(''.join(w)) < 5: return None
    got = set()
    for pg in (d.get('start') or ())[:9]:
        L = [y for x in pg if (y := W(x))]
        if sum(len(''.join(y)) for y in L) > 2500: continue
        for i in range(len(L)):
            v = []
            for y in L[i:i + 6]:  # 'THE' / 'DANGEROUS' / 'GIFT'
                v = v + y; a = v[0] if v[0] in ART else ''; r = v[1:] if a else v
                if r in (t, w): got.add(a or (L[i - 1][0] if i and len(L[i - 1]) == 1 and L[i - 1][0] in ART else ''))
                if len(v) > len(t) + 1: break
    return got.pop() if len(got) == 1 else None


def brand2870(x):
    """F2870 ('Batman: Inferno', the file is 'Batman: Arkham Knight - The Riddler's Gambit'): the name of a franchise or its hero in front of a colon is no title: hundreds of books begin so."""
    try: return bool(x) and (__import__('final_check').brand2850(x) or __import__('abs_ratings').franchise_head677(x))
    except Exception: return False


def other_of_brand2870(d, b):
    """F2870: our title is '<franchise>: X'. The pages are headed '<franchise>: Y', the copyright page says the same, X stands on no page title, line of the beginning, heading or record, and Y has no word of X -> '<franchise>: Y' or ''. Two witnesses of the file itself.
    Not for a collection, an episode or a number ('Star Wars: Episode IV') and not for a file in another language: that may be the same book under another name."""
    h, _, x = plain_title(b['t']).partition(':'); W = lambda t: {w for y in RE_WORD.findall(t) if len(w := fold(y)) >= 4 and w not in STOP}; mine = W(x); k = key(x)
    if not brand2870(h.strip()) or not mine or len(k) < 5 or omnibus(b) or re.search(r'(?i)\bepisode\b|\d', x) or stranger(d, b): return ''
    if any(has(k, w) for _, w, _ in places(d)) or any(k in key(str(y)) for y in [d.get('opf') or '', *(d.get('heads') or [])]) or any(mine <= W(y) for pg in d['start'][:12] for y in pg if len(y) <= 160): return ''
    near = lambda a, c: any(difflib.SequenceMatcher(None, v, w, autojunk=False).ratio() >= 0.75 for v in a for w in c)  # 'Colour' / 'Color': our title is only spelled otherwise
    known = W(' '.join([str(b.get('folder') or ''), str(b.get('sub') or ''), *(str(n) for n, _ in b.get('ser') or ())])) - W(h)  # the folder is called like the file: our title is wrong, not the file
    say = {}
    for y, c in d['titles'].items():
        if (q := re.split(r'\s*:\s*', y, maxsplit=1))[1:] and key(q[0]) == key(h) and W(q[1]) and not near(W(q[1]), mine) and not near(W(q[1]), known): say[key(y)] = (say.get(key(y), (0, ''))[0] + c / max(1, d['docs']), y)
    c, y = max(say.values(), default=(0, ''))
    return y if c >= 0.5 and any(any(RE_RIGHTS.search(z) for z in pg) and any(key(z).startswith(key(y)) for z in pg if len(z) <= 160) for pg in d['start'][:12]) else ''


def variants(b, sib=()):
    """The forms a title page may carry: whole title, title with subtitle, the parts at ':' and '/', the chain's folder name."""
    t, out = plain_title(b['t']), []
    for x in [t, f"{t} {b.get('sub') or ''}", *(x for x in title_parts(t)[1:] if not brand2870(x)), b.get('folder') or '']:
        k = key(x)
        if len(k) >= 4 and not split_only_label(x) and k not in out: out.append(k)
    ser = {key(n) for n, _ in b['ser']} | {key(split_number(n)[0]) for n, _ in b['ser']}
    full = key(t)
    return [k for k in out if k == full or k not in ser and not any(k in s for s in sib)]   # 'Merle' of 'Merle. Das Gläserne Wort' is the name of the series


def same_title(b, o):
    """F1031: another title of the same book: one author, and without the words of the series, articles and genitive s the same words in the same order and the same numbers
    ('The Early Cases of Hercule Poirot' = 'Poirot's Early Cases', which stand in the library as two volumes). Not 'Of Dawn and Darkness' (The Elder Empire: Sea #2) =
    'Of Darkness and Dawn' (Shadow #2), nor a collection = one of its parts ('Nova Terra: Titan and Greymane', series The Titan #1-2)."""
    if not surnames(b['au']) & surnames(o['au']) or omnibus(b) != omnibus(o): return False
    ser = {fold(w) for x in (b, o) for n, _ in x['ser'] for w in RE_WORD.findall(n)}
    core = lambda t: [w for x in RE_WORD.findall(plain_title(t)) if len(w := fold(x)) >= 3 and w not in STOP | ser]
    nums = lambda t: set(re.findall(r'\d+', str(t))) | {str(NUM_WORDS[w]) for x in RE_WORD.findall(str(t)) if (w := fold(x)) in NUM_WORDS}
    a = core(b['t']); return len(a) >= 2 and a == core(o['t']) and nums(b['t']) == nums(o['t'])


def split_only_label(x): return bool(re.fullmatch(rf'(?i)\W*{_L}?\W*{_N}\W*', str(x or '')))


def places(d):
    """Where a book names itself: [(kind, key, text)] - running HTML titles (with their share of the pages), 1 - 5 lines in a row of the first pages, headings."""
    if 'places' in d: return d['places']
    out = [(('title', c / max(1, d['docs'])), key(x), x) for t, c in d['titles'].most_common(40) if (x := RE_OF.sub('', t).strip()) and not RE_GENERIC.match(x)]
    for p, pg in enumerate(d['start'][:25]):
        L = [RE_OF.sub('', x).strip() for x in pg[:400]]
        for i in range(len(L) - 1):
            if L[i] != pg[i].strip() and len(pg[i]) - len(L[i]) < 50: L[i + 1] = ''   # 'A Sequel to Alistair MacLean's / Force 10 from Navarone'
            if len(pg[i]) < 90 and RE_AD.search(pg[i]): L[i] = L[i + 1] = ''   # 'An excerpt from / The Iron Tide', 'Originaltitel: / ...': another book or its original
        for i in range(len(L)):
            if len(L[i]) > 200 or not L[i]: continue
            for n in range(1, 6):
                if i + n > len(L) or len(x := ' '.join(L[i:i + n])) > 240 or n > 1 and not L[i + n - 1]: break
                out.append((('line', p, i, n), key(x), x))
                if n == 1 and (y := RE_LABEL.sub('', x)) != x and len(key(y)) >= 5: out.append((('line', p, i, n), key(y), y))   # 'Book Three: The Fallen City'
    d['places'] = out
    return out


def named(k, d, longer=(), lists=(), strict=False):
    """How the beginning names the title with this key: 'title' (running HTML title), 'line' (a line of its own or at the head of one), 'page' (HTML title of single
    pages: also an excerpt of the next volume), ''. longer: keys of other books that contain this one ('Foundation' in 'Foundation and Empire').
    strict: only as a part of its own ('Star Wars: Brotherhood'), not inside a longer title ('Evolution' in 'Human Evolution')."""
    share, line = 0, ''
    for kind, w, x in places(d):
        if not has(k, w) or any(y in w for y in longer) or kind[1] in lists and kind[0] == 'line': continue
        if strict and kind[0] == 'title' and not w.startswith(k) and not (len(k) >= 12 and w.endswith(k)) and not any(key(y).startswith(k) for y in re.split(r'\s*[:,/(|]\s*|\s+[–—-]\s+', x)): continue
        if kind[0] == 'title': share += kind[1] if w == k or len(k) >= 8 or w.startswith(k) and len(k) >= 5 else 0
        elif w == k or len(k) >= 5 and w.startswith(k) and len(w) <= len(k) + 40 or len(k) >= 12 and len(w) <= len(k) + 60: line = 'line'
    return 'title' if share >= 0.4 else line or ('page' if share else '')


def volume_numbers(d, names, lists=()):
    """{number: how} that the beginning puts beside the name of the series: 'The Great Cleric: Volume 7', 'Book Five of the Fatemarked Epic', 'Settlement Stone 3'."""
    out = {}
    keys = [k for k in {key(n) for n in names} if len(k) >= 4]
    for kind, w, x in places(d):
        if kind[0] == 'line' and (kind[1] in lists or kind[3] > 3) or not any(k in w for k in keys): continue
        for n in names:
            if not (toks := RE_WORD.findall(n) or [n]): continue
            nm = r'\W+'.join(map(re.escape, [t for t in re.findall(r"[^\W_]+", n)]))
            for m in re.finditer(rf'(?i)(?<!\w){nm}\W{{0,6}}(?:(?:series|saga|trilogy|epic|cycle|reihe|serie)\W+)?({_L}\W{{0,3}})?{_N}(?![\w.]*\w)', x):
                if m[1] or m[2][0].isdigit() or len(m[2]) > 1: out.setdefault(number(m[2]), 'label' if m[1] else 'bare')
            for m in re.finditer(rf'(?i)\b{_L}\W{{0,3}}{_N}\W+(?:(?:of|in|der|des|von)\W+)?(?:(?:the|a|an|der|die|das)\W+)?{nm}(?!\w)', x): out.setdefault(number(m[1]), 'label')
    out.pop(None, None)
    return out


def inside_numbers(d, b, lists=()):
    """F1152 -> (number the file gives itself in its chapter headings or as 'Book Six' beside the series name, how) when it is one alone (chapter headings: at least 80 % of them, an excerpt
    of the next volume may follow; 'Book One' ... 'Book Four' in one novel are its parts), else (None, '')."""
    ch = d.get('inside')
    if ch is None:   # a digest from before F1152
        got = {}
        for x in [*d['heads'], *(y for p in d['start'] for y in p)]:
            if (q := heading_volume(x)) is not None: got.setdefault(q, set()).add(key(x)[:80])
        ch = {q: len(v) for q, v in got.items()}
    ch = {float(q): n for q, n in ch.items()}
    if ch:
        q = max(ch, key=ch.get)
        if len(ch) > 1 and 1.0 in ch and 1.0 not in {n for _, n in b['ser']}: return None, ''   # 'Book One: Chapter 1' ... 'Book Two: Chapter 1': the parts of one novel, however long the first is
        return (q, f'{ch[q]} chapter headings') if ch[q] >= 2 and ch[q] >= 0.8 * sum(ch.values()) else (None, '')
    # only the name of the series, the label and the book's own title / author may stand on the line: 'Previously in Blade's Rest (Book 1)', 'An excerpt from Nightfall, Volume IV in The Kingfall Histories' name others
    names = {n for n, _ in b['ser']}; own = {fold(w) for t in (b['t'], b.get('sub') or '', *b['au'], *names) for w in RE_WORD.findall(t)} | set('a an the by of in and book volume vol novel series saga litrpg band buch von der die das roman'.split())
    beside = set()
    for kind, w, x in places(d):
        if kind[0] == 'line' and (kind[1] in lists or kind[3] > 3) or len(x) > 160: continue
        q = [q for q, how in volume_numbers({'places': [(('title', 1), w, x)]}, names).items() if how == 'label']
        if len(q) == 1 and all(fold(y) in own or number(y) == q[0] for y in re.findall(r"[^\W_]+(?:['’][^\W\d_]{2,})?", x)): beside.add(q[0])
    return (beside.pop(), 'beside the name of the series') if len(beside) == 1 else (None, '')


def running(d, test):
    """The share of the pages whose HTML title passes. Below 0.4 it may be a left-over: the publisher's '86—EIGHTY-SIX, Vol. 5' on 4 of the 33 pages of volume 7 (F1133)."""
    return sum(kind[1] for kind, w, x in places(d) if kind[0] == 'title' and test(w, x))


def list_pages(d, keys):
    """Pages of the beginning that list several titles of the author (no title page): three or more other books on lines of their own."""
    hit = {}
    for kind, w, _ in places(d):
        if kind[0] == 'line' and kind[3] == 1 and w in keys: hit.setdefault(kind[1], set()).add(w)
    return {p for p, v in hit.items() if len(v) >= 3}


def foreign(b):
    """-> a test: is this text a title that is none of this book's (nor its series, nor its author)?"""
    au = surnames(b['au']); mine = {key(b['t']), *variants(b), *(key(n) for n, _ in b['ser']), *(key(a) for a in b['au'])}
    def ok(x):
        k = key(x)
        return (len(k) >= 5 and not RE_GENERIC.match(x) and len(RE_WORD.findall(x)) <= 14 and not any(k in m or m in k for m in mine if len(m) >= 4) and '_' not in x
                and not {fold(w) for w in RE_WORD.findall(x)} <= au | {fold(w) for a in b['au'] for w in RE_WORD.findall(a)} | STOP | {'by', 'a', 'of'})
    return ok


def other_title(d, b, lists):
    """The title the file gives itself when it is none of ours: the running HTML title, or the lines beside 'by ...' / the author / '© year' of the first pages. -> text or ''."""
    au, ok = surnames(b['au']), foreign(b)
    for kind, w, x in places(d):
        if kind[0] == 'title' and kind[1] >= 0.5 and d['docs'] >= 3 and len(x.split()) >= 2 and ok(x): return x
    for p, pg in enumerate(d['start'][:8]):
        if p in lists: continue
        for i, x in enumerate(pg[:40]):
            if m := re.match(r"(?i)^(.{4,90}?)\W*(?:copyright\W*)?(?:©|\(c\))\W*(?:\d{4}\W*)?(?:by\b)?", x):
                if not re.search(r'(?i)copyright|rights|published|text|edition', m[1]) and not RE_CREDIT.search(m[1]) and ok(m[1]): return m[1].strip()
            if i and i < 25 and (re.fullmatch(r'(?i)\W*(?:by|von)\b.{3,60}', x) or {fold(w) for w in RE_WORD.findall(x)} & au and len(x.split()) <= 5):
                if RE_CREDIT.search(pg[i - 1]) and len(pg[i - 1]) < 90: continue   # 'Translated / by Hugo Brandt'
                y = re.sub(r'(?i)\s*\b(?:by|a novel|roman)\W*$', '', ' '.join(pg[max(0, i - 2):i])).strip()
                for c in (y, pg[i - 1]):
                    if len(c) <= 140 and len(RE_WORD.findall(c)) >= 1 and ok(c) and c[-1:] not in '.,;?!…': return c.strip()
    return ''


def alike(a, b):
    a, b = (x.translate(str.maketrans('wji', 'vyy')) for x in (a, b))   # 'Dostojewski' = 'Dostoyevsky'
    if re.fullmatch(r'(?:s?on|sen|tone?|mann?|yng|er)', max(a, b, key=len)[min(len(a), len(b)):]) and max(a, b, key=len).startswith(min(a, b, key=len)): return False   # F3210: Harris / Harrison, John / Johnson, Hoff / Hoffmann are other people
    return a[:1] == b[:1] and min(len(a), len(b)) >= 4 and abs(len(a) - len(b)) <= 3 and difflib.SequenceMatcher(None, a, b).ratio() >= 0.8


def author_seen(d, b):
    """How often our authors' surnames are in the text; spelt otherwise at the beginning ('Dostoyevsky', 'Stower' for Stover, 'Mueller') counts as once."""
    au = surnames(b['au']); n = sum(d['words'][a] for a in au)
    if n: return n
    return int(any(alike(a, w) for w in {fold(w) for pg in d['start'][:12] for x in pg[:60] if len(x) <= 120 for w in RE_WORD.findall(x) if w[0].isupper()} for a in au))


def other_author(d, b):
    """The person the copyright line / 'by ...' names when none of our authors occurs in the whole text. -> name or ''. Not the one of the cover, the translation, a foreword, an excerpt."""
    if not surnames(b['au']) or author_seen(d, b): return ''
    P = r"((?:[A-ZÄÖÜ][\w.'’-]*\.?\s+){1,3}[A-ZÄÖÜ][\w'’-]+)"
    for pg in d['start'][:12]:
        for i, x in enumerate(pg[:60]):
            if RE_CREDIT.search(re.sub(r'(?i)all rights.*|first published.*|published.*', '', x)) or i and len(pg[i - 1]) < 90 and RE_CREDIT.search(pg[i - 1]): continue
            if (m := re.search(rf"(?:©|\([cC]\)|[Cc]opyright|COPYRIGHT)[^A-Za-zÄÖÜ]*(?:(?:[Bb]y|(?:January|February|March|April|May|June|July|August|September|October|November|December))\W*[\d, ]*)*{P}", x) or re.fullmatch(rf"\W*(?:by|By|BY)\s+{P}\W*", x)) \
                    and not re.search(r'(?i)press|publish|books|verlag|gmbh|ltd|inc\b|llc|media|group|house|copyright|rights|cover|edition|design', y := re.sub(r'\.\s+(?:All|Published|First|This)\b.*', '', m[1])): return y.strip()
    return ''


def page_of(d, b, who):
    """The title page of a book by this other person: a short page near the beginning, the name on a line of its own below a title that is not ours. -> title or ''."""
    w_, ok = {fold(w) for w in RE_WORD.findall(who)}, foreign(b)
    for pg in d['start'][:6]:
        if len(pg) > 10: continue
        for i, x in enumerate(pg):
            if not i or {fold(w) for w in RE_WORD.findall(re.sub(r'(?i)^\W*(?:by|von)\b', '', x))} != w_ or any(RE_CREDIT.search(y) for y in pg[:i]): continue
            for y in pg[max(0, i - 3):i]:
                if len(y) <= 90 and y[-1:] not in '.,;?!…' and not re.fullmatch(r'(?i)\W*an? .*\b(?:novel(?:la)?|roman|mystery|story|tale|thriller|adventure|romance)\W*|.*\b(?:press|books?|publish\w*|verlag|presents|edition)\W*', y) and not re.match(r'(?i)\W*(?:to|for|with|thanks?|dedicat\w*|für|by|von|copyright|©)\b', y) and ok(y): return y.strip()
    return ''


def library_title(d, b, lib, lists, mine):
    """The file names itself like another book of the library and that book's author stands at the beginning. -> that book or None."""
    au = surnames(b['au']); front = {fold(w) for pg in d['start'][:12] for x in pg[:80] for w in RE_WORD.findall(x)}
    for kind, w, x in places(d):
        if len(w) < (4 if kind[0] == 'title' else 6) or w not in lib.titles or any(w in m or m in w for m in mine if len(m) >= 4) or kind[0] == 'title' and kind[1] < 0.4 or kind[0] == 'line' and (kind[1] in lists or kind[1] > 8 or kind[2] > 60): continue
        for o in lib.titles[w]:
            if (oa := surnames(o['au'])) and (oa & au or not any(alike(x, y) for x in oa for y in au)) and (oa & front or kind[0] == 'title' and any(d['words'][a] for a in oa)) and o['id'] != b['id'] and (kind[0] == 'title' or _title_page(w, d, o, lists)): return o
    return None


# ---------------------------------------------------------------- F1290: a single volume whose file holds several complete books
SHORT, FRONT = 2500, 8000            # letters: a title page is a short page; what stands within FRONT of a book's beginning is its front matter
BOOK, SMALL = 100_000, 40_000        # letters of a complete book (17,000 words); below that to SMALL (children's books, novellas) only the review list
RE_NO_BOOK = re.compile(r"(?i)\b(?:excerpts?|extract|preview|sneak peek|teaser|leseprobe|auszug|bonus\w*|commentar(?:y|ies)|kommentar\w*|notes?|anmerkungen|appendi(?:x|ces)|anhang|glossar\w*|index|bibliograph\w*|introduct\w*|einleitung|einführung|foreword|preface|vorwort|"
                        r"afterword|nachwort|acknowledg\w*|danksagung|guide|companion|criticism|essays?|biograph\w*|about the|über (?:den|die)|(?:also|books|novels|titles) by|praise|maps?|dramatis personae|characters|timeline|chronology|interview|discussion|short stor(?:y|ies)|side stor(?:y|ies)|kurzgeschichten?)\b")
RE_ADDED = re.compile(r"(?i)^\W*(?:an? )?(?:excerpt|extract|preview|sneak peek|teaser|leseprobe|auszug|bonus|commentary|kommentar)\b")
# F1495: a sample under another name than 'excerpt' ('Turn the page for Touch the Ember'): without a copyright or contents page of its own what follows is a question at most (between two novels of a collection 'Coming Soon' is the end of the first one)
RE_SAMPLE = re.compile(r"(?i)^\W*(?:(?:an? |the )?(?:\w+ )?(?:sample|sampler)\b|(?:turn the page|keep reading|read on|continue reading|coming soon|next in)\b|(?:the )?(?:first|opening) (?:\w+ )?chapters?\b|(?:chapter|kapitel) \w+ (?:of|from|aus|von)\b|vorschau\b|blick ins buch|lesen sie|weiterlesen|(?:die )?ersten kapitel)")
RE_SINGLE = re.compile(r'(?i)^\W*(?:novel|book|roman) (?:by|von)\b')   # 'Touch the Ember / Novel by / Jack Hargrove': a title page, no list
RE_BACK = re.compile(r"(?i)^\W*(?:(?:an? )?(?:excerpt|extract|preview|sneak peek|teaser|leseprobe|bonus)\b|appendi|anhang|glossar|index\b|bibliograph|notes\b|anmerkungen|about the auth|über d(?:en|ie) autor|acknowledg|danksagung|afterword|nachwort|(?:also|books|other \w+) by|copyright|impressum)")
RE_KIND = {'title page': re.compile(r'(?i)^\W*(?:half[ -]?)?title(?: ?page)?\W*$|^\W*titel(?:seite|ei|blatt)?\W*$'), 'contents': re.compile(r'(?i)^\W*(?:(?:table of )?contents|inhalt(?:sverzeichnis)?)\W*$'), 'copyright': re.compile(r'(?i)^\W*(?:copyright\b|impressum\b|©)'),
           'cover': re.compile(r'(?i)^\W*(?:cover|umschlag)(?: ?page)?\W*$'), 'dedication': re.compile(r'(?i)^\W*(?:dedication|widmung)\W*$')}
_N1290 = r'(\d{1,3}|' + '|'.join(sorted(NUM_WORDS, key=len, reverse=True)) + r')'
RE_CHAPTER = re.compile(rf'(?i)^\W*(?:(?:chapter|kapitel|chapitre|cap[ií]tulo|ch\.)\W{{0,3}}{_N1290}(?!\w)|{_N1290}\W*$|(\d{{1,3}})\s*[.:–—-]\s+\S)')
RE_TOGETHER = re.compile(r"(?i)\b(?:bundle|duets?|dilogie|doppelband|bände|romane|compendium|treasury|(?:pent|hex|hept)alog(?:y|ie)|(?:\d+|two|three|four|five|zwei|drei|vier|fünf)(?: (?:books|novels|bücher))?[ -]?in[ -]?(?:\d+|one|einem?|eins)|novellas|novellen)\b")   # a title that says 'several books' and is no word of RE_OMNIBUS
RE_GENRE = re.compile(r'(?i)^\W*(?:an?|eine?)\b.*\b(?:litrpg|gamelit|fantasy|adventure|epic|romance|thriller|mystery|memoir|saga|isekai|introduction|roman|krimi|abenteuer)\W*$')   # F1540: 'Dungeon Heart: A LitRPG Adventure' (30 of the kept titles): a second half that names the kind, no title
RE_BONUS = re.compile(r'(?i)\b(?:bonus|gratis|free|extra)\b')
RE_TRANSLATED = re.compile(r'(?i)\W*\b(?:(?:newly )?translated|(?:a |the )?(?:new )?translation (?:by|of)|übersetzt|aus dem \w+en)\b.*$')
_EDITIONS = set('original uncut complete version translation modern english deutsch german abridged annotated restored preferred facsimile bilingual simplified extended updated full'.split())
_LABELS = set('book books volume vol part band buch teil novel novels roman edition revised unabridged illustrated deluxe anniversary text ein eine by von'.split())


# F1490: the heading of a list of the author's books, beside RE_ALSO
RE_LIST = re.compile(r"(?i)^\W*(?:(?:also|other|more|further|previous|weitere|andere)\b(?: [\w'’]+){0,4} (?:titles?|books?|novels?|works?|series|titel|bücher|romane|werke)\W*$|also (?:in|by)\b|(?:all |the )?(?:books|novels|works|titles) (?:of|in|by)\b|"
                     r"vo[nm] (?:dem|der)?selben autor(?:in)?\b|von .{3,50}\b(?:erschienen|erhältlich|lieferbar)\b|(?:auch|außerdem|bereits|ebenfalls)\b.{0,40}\b(?:von|erschienen|erhältlich|lieferbar)\b)")
RE_RIGHTS = re.compile(r'(?i)©|\(c\)|\bcopyright\b|\ball rights reserved\b|\balle rechte\b|\bisbn\b|\b(?:first )?published (?:by|in|as)\b')   # F1491: the lines of a copyright page name no author and no title
_TENS = {w: i * 10 for i, w in enumerate('twenty thirty forty fifty sixty seventy eighty ninety'.split(), 2)}
RE_TENS = re.compile(rf"(?i)^\W*((?:chapter|ch\.)\W{{0,3}})?({'|'.join(_TENS)})(?:[\s-]+({'|'.join(list(NUM_WORDS)[:9])}))?(?!\w)(\W*$)?")


def chapter_number(x):
    """'Chapter 3', 'Three', '3', 'III', '3. The Bridge', F1492: 'Chapter Thirty-Two The King's Traitor' -> its number; anything else None."""
    if len(x) <= 120 and (m := RE_TENS.match(x)) and (m[1] or m[4] is not None): return float(_TENS[m[2].lower()] + NUM_WORDS.get((m[3] or '').lower(), 0))
    m = RE_CHAPTER.match(x) if len(x) <= 120 else None; return number(m[1] or m[2] or m[3]) if m else None


def chapter_starts(mp):
    """[(position, number)] of the chapters: labels of the table of contents, headings, the first lines of the pages (not those of a contents page)."""
    out = {(p, q) for _, x, p in mp['toc'] if (q := chapter_number(x)) is not None} | {(p, q) for p, x in mp['h'] if (q := chapter_number(x)) is not None}
    return sorted(out | {(p, q) for p, _, _, L in mp['pg'] if L and not RE_KIND['contents'].match(L[0]) for x in L[:3] if (q := chapter_number(x)) is not None})


def begins_again(ch, a, z):
    """The chapters between two places count from 1 (or 0) on: True; they go on from an earlier number: False; not numbered: None."""
    q = [n for p, n in ch if a <= p < z]
    return None if len({*q}) < 3 else q[0] <= 1


def may_hold_several(d):
    """Whatever the book is called: do long runs of chapters begin at 1 more than once? Then its digest is kept while title and series still settle."""
    if not (mp := d.get('map')): return False
    ch = chapter_starts(mp); at = []
    for p, q in ch:
        if q == 1 and (not at or p - at[-1] >= SMALL): at.append(p)
    return len(at) > 1


def several(d, b, lib):
    """F1290 -> None, or {'sure', 'titles'}: the file of a single volume holds this book AND at least one other complete one. Both are named by the table of contents, a heading or a title page, both are of a book's length,
    the other one is written in the same language, its chapters do not go on from ours, and it shows itself as a book of its own:
    sure = its chapters begin again at 1 and it has a title page with the author, two pieces of front matter (title page, contents, copyright ...), is called like our series with another number, or stands beside ours in the file's
    record; not numbered: title page + one more piece. F1540: sure only when the other one is KNOWN to be a book (a title of the author or series in the library or the kept lists, another number of our series, named beside ours in the record), or
    both have a title page with the author and numbered chapters from 1 in the table of contents. F1490-F1493: a list of the author's books is no beginning, nor is a chapter called like a book; the text before the middle of our own chapters is ours; only the table of contents
    or a title page of its own makes the other one sure. A novel in parts has none of that ('Book Two: Muad'Dib'), an excerpt or a bonus novella not the length. Else, with one of these signs = very probable."""
    mp = d.get('map'); t = plain_title(b['t'])
    if not mp or mp['len'] < 2 * SMALL or omnibus({**b, 'sub': ''}) or RE_TOGETHER.search(b['t']): return None
    ser = {key(n) for n, _ in b['ser']}; pos = {(key(n), number(q)) for n, q in b['ser']}; nums = {q for _, q in pos if q is not None}; au = surnames(b['au'])
    junk = STOP | _LABELS | {fold(w) for x in [*b['au'], *(n for n, _ in b['ser'])] for w in RE_WORD.findall(x)}
    def core(x):
        W = [fold(w) for w in re.findall(r"[^\W_]+(?:['’][^\W\d_]+)?", x)]; W = [w[:-2] if w.endswith("'s") else w for w in W if w not in ('the', 'a', 'an')]
        return tuple(w for w in W if w not in junk and number(w) is None) or tuple(w for w in W if w not in junk)
    mine = {*variants(b)}; cores = {c for x in [t, *title_parts(t)[1:]] if key(x) in mine and (c := core(x))}; root, num = split_number(t); serial = num is not None and (key(root) in ser or num in nums)
    if serial: cores = set()
    known, vols, side = {}, set(), set()   # side: stories between the volumes; known: with the ids of the books of that title; keys of the author's / series' other books; the ones with another whole number of our series
    for o in [*lib.others(b), *lib.listed(b)]:
        if omnibus(o) or same_title(b, o): continue
        at = {(key(n), number(q)) for n, q in o['ser']}
        if pos & {x for x in at if x[1] is not None}: continue
        if any(n == n2 and q is not None and q2 is not None and q2.is_integer() and not q.is_integer() for n, q in at for n2, q2 in pos): side |= {key(x) for x in title_parts(o['t'])} - mine - ser; continue   # F1541: 'The Man Who Sought Infinity' (#4.5) stands behind #5, 'Warring Insanity', as its bonus story; not beside a half volume (#2.1 and #2.2 of a German edition)
        k = {key(x) for i, x in enumerate(title_parts(o['t'])) if len(key(x)) >= (8 if i else 5) and not split_only_label(x) and not (i and RE_GENRE.search(x))} - mine - ser - lib.labels
        for x in k: known.setdefault(x, set()).add(o['id'])
        if any(n == n2 and None not in (q, q2) and q != q2 and q.is_integer() for n, q in at for n2, q2 in pos): vols |= k
    in_title = {core(x) for x in re.split(r'(?i)\s*[,;&+]\s*|\s+(?:and|und|with|mit|plus)\s+', f"{t}, {b.get('sub') or ''}")}
    rk = key(d.get('opf') or '')

    @functools.lru_cache(None)
    def ident(x):
        """'ours', the core words of another title, or None (chapter, part, front matter, no title)."""
        x = RE_TRANSLATED.sub('', x) if x else x   # 'Meditations (translated by George Long)': the same book once more
        if not x or len(x) > 120 or RE_NO_BOOK.search(x) or RE_AD.search(x) or RE_RIGHTS.search(x): return None
        if key(x) in mine: return 'ours'
        if any(q.match(x) for q in RE_KIND.values()): return None   # the label 'Title'
        if chapter_number(x) is not None or split_only_label(x): return None
        r, n = split_number(re.sub(r'(?i)\s*\bby\b.*$', '', x) or x)
        if serial and n is not None and key(r) in ser | {key(root)}: return 'ours' if n == num or n in nums else (key(r), n)
        c = core(x)
        if not c or RE_GENERIC.match(x) or len(c) > 12 or len(key(x)) < 4: return None
        if c in cores: return (*c, n) if None not in (n, num) and n != num else 'ours'
        if any(set(o) < set(c) and set(c) - set(o) <= _EDITIONS for o in cores): return 'ours'   # 'Frankenstein: The Original 1818 Version'
        return None if c in in_title and key(x) not in vols else c

    def other(x): return known.get(key(RE_LABEL.sub('', x)), set())

    @functools.lru_cache(None)
    def is_list(L, n):
        """F1490: a page that lists books, no beginning of one ('ALSO BY JOHN GRISHAM / A Time to Kill / The Firm ...', 'BOOKS BY JEFF WHEELER / The Kingfountain Series / The Queen's Poisoner ...'): by its heading; a short one also by the titles
        of two different books on lines of their own."""
        if any(len(x) <= 80 and x[-1:] not in '.,;!?' and (RE_ALSO.match(x) or RE_LIST.match(x)) and not RE_SINGLE.match(x) and ident(x) != 'ours' and not other(x) for x in L[:3]): return True
        if n >= SHORT: return False
        T = [{'ours'} if ident(x) == 'ours' else other(x) for x in L if len(x) <= 120 and split_number(x)[1] is None]; T = [x for x in T if x]
        return any(not x & y for x in T for y in T)

    @functools.lru_cache(None)
    def names_at(L):
        """The titles beside a line that is our author's name alone: [[(text, who, stands above the name)]], one list for each such line."""
        if any(RE_NO_BOOK.search(x) or re.fullmatch(r'(?i)\W*(?:part|teil)\W+\w+\W*', x) or RE_ALSO.match(x) and not RE_SINGLE.match(x) for x in L[:8]): return []
        name = lambda x: 0 < len(W := {fold(w) for w in RE_WORD.findall(re.sub(r'(?i)^\W*(?:by|von)\b', '', x))}) <= 5 and W & au and not RE_CREDIT.search(x) and not RE_RIGHTS.search(x) and x[-1:] not in ',;:?!…'; out = []   # not 'Copyright © 2022 by Jack Hargrove / All rights reserved.'
        for i in [i for i, x in enumerate(L[:12]) if name(x)]:
            near = [(' '.join(L[a:z]), True) for a in range(max(0, i - 4), i) for z in range(a + 1, i + 1)] + [(' '.join(L[i + 1:z]), False) for z in range(i + 2, min(i + 5, len(L) + 1))]
            out.append([(x, y, up) for x, up in near if len(x) <= 120 and x[-1:] not in ',;' and (y := ident(x))])
        return out

    def title_page_at(L, want):
        """The page names this title (None = any other one) and, on a line of its own, our author -> the title."""
        for ids in names_at(tuple(L)):
            if want is None: who = None if any(y == 'ours' for _, y, _ in ids) else next((y for x, y, up in reversed(ids) if up and len(x) >= 4), None) or next((y for _, y, _ in ids), None)
            else: who = want if any(y == want for _, y, _ in ids) else None
            if who: return min((x for x, y, _ in ids if y == who), key=len)   # without 'A Liam Devlin Novel'
        return ''

    # the places where a title stands: [position, label, who, depth or None, index in the table of contents]
    toc, pg = mp['toc'], mp['pg']; seen = [[p, x, w, dep, i] for i, (dep, x, p) in enumerate(toc) if (w := ident(x))]
    lists = [(p, p + min(n, SHORT)) for p, n, _, L in pg if L and is_list(tuple(L), n)]; listed = lambda p: (i := bisect.bisect_right(lists, (p, float('inf')))) > 0 and p <= lists[i - 1][1]
    on = Counter(q for q, w in {(bisect.bisect_right(lists, (y[0], float('inf'))), y[2]) for y in seen if listed(y[0])}); seen = [y for y in seen if not listed(y[0]) or on[bisect.bisect_right(lists, (y[0], float('inf')))] < 2]   # a table of contents made from the lines of the list
    for p, n, _, L in pg:
        if listed(p): continue
        for x in (*L[:3], ' '.join(L[:2]), ' '.join(L[:3])) if not L or chapter_number(L[0]) is None else L[:1]:   # F1492: 'CHAPTER TWENTY / The Thief's Daughter': a chapter called like the book
            if (w := ident(x)) and (w == 'ours' or key(RE_LABEL.sub('', x)) in known): seen.append([p, x, w, None, None])
        if n < SHORT and (x := title_page_at(L, None)): seen.append([p, x, ident(x), None, None])
    under = {(q, x) for (p, y), (q, x) in zip(mp['h'], mp['h'][1:]) if q - p < 200 and chapter_number(y) is not None}   # F1492: 'Chapter 3' / 'Confessional': a chapter called like another book cuts no novel in two
    seen += [[p, x, w, None, None] for p, x in mp['h'] if not listed(p) and (p, x) not in under and (w := ident(x)) and (w == 'ours' or key(RE_LABEL.sub('', x)) in known)]
    kind_at = sorted((q, k) for x, q in [*((x, q) for _, x, q in toc), *((L[0], q) for q, _, _, L in pg if L)] for k, r in RE_KIND.items() if r.match(x)); short = [(q, L) for q, n, _, L in pg if n < SHORT and not listed(q) and any({fold(w) for w in RE_WORD.findall(x)} & au for x in L)]
    span = lambda of, a, z: of[bisect.bisect_left(of, (a,)):bisect.bisect_left(of, (z,))]
    def signs(p, x, who):
        s = {k for _, k in span(kind_at, p, p + FRONT)}
        if any(title_page_at(L, who) for _, L in span(short, p - SHORT, p + FRONT)[:12]): s.add('author')
        if key(RE_LABEL.sub('', x)) in vols or who and isinstance(who[-1], float): s.add('volume')
        elif key(RE_LABEL.sub('', x)) in known: s.add('known')
        if len(k := key(RE_LABEL.sub('', x))) >= 6 and k in rk and any(m in rk.replace(k, '|') for m in mine): s.add('record')
        return s
    cand = []; ads = sorted((q,) for x, q in [*((x, q) for _, x, q in toc), *((x, q) for q, x in mp['h']), *((L[0], q) for q, _, _, L in pg if L)] if RE_ADDED.match(x))
    for p, x, who, dep, i in sorted(seen, key=lambda y: (y[0], y[3] is None)):
        if who != 'ours' and span(ads, p - FRONT, p + 1): continue   # the title page behind 'Excerpt from ...'
        s = signs(p, x, who) if who != 'ours' else set()
        if who != 'ours' and not s & {'author', 'volume', 'known', 'record'} and len(s) < 2: continue
        if cand and cand[-1]['who'] == who: cand[-1]['signs'] |= s; cand[-1]['x'] = min(cand[-1]['x'], x, key=len); cand[-1]['toc'] |= dep is not None; cand[-1].update({'i': i, 'dep': dep} if cand[-1]['i'] is None and i is not None and p - cand[-1]['p'] < FRONT else {}); continue   # cover, half title, title page of one book
        cand.append({'p': p, 'x': x, 'who': who, 'dep': dep, 'i': i, 'signs': s, 'toc': dep is not None})
    if not any(c['who'] != 'ours' for c in cand): return None
    ch = chapter_starts(mp); own_ch = sorted((p, q) for _, x, p in toc if (q := chapter_number(x)) is not None)
    for i, c in enumerate(cand):   # where each one ends: its branch of the table of contents, else the next title or back matter
        if c['i'] is not None and c['i'] + 1 < len(toc) and toc[c['i'] + 1][0] > c['dep']: z = next((q for dep, _, q in toc[c['i'] + 1:] if dep <= c['dep']), mp['len'])
        else: z = min([y['p'] for y in cand[i + 1:] if y['who'] != c['who']][:1] + [q for _, x, q in toc if q > c['p'] + FRONT and RE_BACK.match(x)][:1] + [mp['len']])
        if c['i'] is not None and not any(title_page_at(L, c['who']) for _, L in span(short, c['p'] - SHORT, c['p'] + FRONT)[:12]): z = min([z, *(q for dep, x, q in toc[c['i'] + 1:] if c['p'] + FRONT < q < z and dep <= c['dep'] and not RE_LABEL.match(x) and ident(x) and next((n for p, n in ch if p >= q), 0) == 1)])   # F1541: the next story of a collection, counted from 1 again ('Everything's Eventual'); not the named parts of a novel with a title page of its own, nor its 'Cast of Characters' before chapter 1
        c['z'] = z; c['n'] = z - c['p']
    first = next(c for c in cand if c['who'] != 'ours')
    ours = max((c for c in cand if c['who'] == 'ours'), key=lambda c: c['n'], default=None); named_ = ours is not None; ours = ours or {'p': 0, 'z': first['p'], 'n': first['p'], 'x': t}   # it begins the file without an entry of its own
    branch = next((w for (dep, x, p), (dep2, *_) in zip(toc, toc[1:]) if dep2 > dep and ours['p'] <= p < ours['p'] + FRONT and (w := ident(x))), 'ours')
    if branch != 'ours': return None   # the first book under this title page has another name: a collection with a title of its own
    def lang(c): q = Counter(); [q.update({l_: n}) for p, n, l_, _ in pg if l_ and c['p'] <= p < c['z']]; return max(q, key=q.get, default='')
    if ours['n'] < max(SMALL, 0.25 * max(c['n'] for c in cand if c['who'] != 'ours')): return None   # 'The Lord of the Rings' in one volume: only foreword and prologue stand under its own title
    ads_ = [key(x) for q in d['start'][:12] for x in q if len(x) <= 200 and RE_BONUS.search(x)]
    first_again = begins_again(ch, ours['p'], ours['z']); found, sure = {}, False
    samples = sorted((q,) for x, q in [*((x, q) for _, x, q in toc), *((x, q) for q, x in mp['h']), *((L[0], q) for q, _, _, L in pg if L)] if RE_SAMPLE.match(x) and not other(x) and ident(x) != 'ours'); start = next((q for p, q in ch if ours['p'] <= p < ours['z']), 0)
    for c in cand:
        if c['who'] == 'ours' or ours['p'] <= c['p'] < ours['z'] - SHORT or c['p'] <= ours['p'] < c['z'] - SHORT: continue   # a part within ours, or ours within it (SHORT: in a file of one page a book the headings are placed a little before the table of contents)
        if c['n'] < SMALL or not (c['n'] >= 0.6 * ours['n'] or c['n'] >= 240_000 and c['n'] >= 0.25 * ours['n']) or '' != lang(c) != lang(ours) != '': continue
        again = begins_again(ch, c['p'], c['z']); s = c['signs']; part = bool(RE_LABEL.match(c['x'])) or any(split_only_label(x) for q, _, _, L in pg if c['p'] <= q < c['p'] + SHORT for x in L[:3] if re.match(rf'(?i)\W*{_L}\W*\w', x)); kinds = len(s - {'author', 'volume', 'known', 'record'}); named = c['toc'] or 'author' in s; own = named and ('author' in s or kinds > 1)
        if key(RE_LABEL.sub('', c['x'])) in side: continue
        if again is False: continue   # its chapters go on from ours: a part of one novel
        if first_again is False and c['p'] < ours['p'] and max([q for p, q in ch if c['p'] <= p < c['z']][-3:], default=0) <= start: continue   # F1492: 'ours' begins with chapter 20: the 19 before it are no other book; behind 12 chapters ours begins with 2 (its first one has no heading): it does not go on from them
        if any(key(RE_LABEL.sub('', c['x'])) in x for x in ads_): continue   # 'With the bonus novel The Lamp Lighter' on the first pages
        # a known volume of the series without a title page may be a part of this novel, too ('Quicksilver' holds 'King of the Vagabonds', also sold by itself): a question, no order
        # F1493: a line or heading alone never orders: the front matter behind it is the file's own
        yes = own or named and ('record' in s or isinstance(c['who'][-1], float)) and not part if again and first_again else kinds > 0 and ('author' in s or kinds > 1 and bool(s & {'volume', 'known', 'record'})) and named
        # F1540 (2026-12-25: 23 false orders of 24, each by a new kind of line: 'All rights reserved.', 'An Hachette UK company', 'This book is for', a Pottermore advert ...): what the line looks like proves nothing
        book = bool(s & {'volume', 'known', 'record'}); two = 'author' in s and any(title_page_at(L, 'ours') for _, L in span(short, ours['p'] - SHORT, ours['p'] + FRONT)[:12]); pages_ = bool(two and again and first_again)
        if book and not yes and not (own or again and first_again and not part): continue
        if not book and not ((pages_ or two and kinds > 0 or again and first_again and c['toc'] and kinds > 1) and len(c['x']) <= 80 and not re.search(r'\.\s|\.\W*$', c['x'])): continue   # an unknown title: a question only when both parts look like books (chapters without numbers: by both title pages)
        sure |= bool(yes) and bool(book and (again and first_again or two or 'record' in s) or pages_ and all(begins_again(own_ch, y['p'], y['z']) for y in (c, ours))) and min(c['n'], ours['n']) >= BOOK and (bool(s & {'copyright', 'contents'}) or not span(samples, c['p'] - FRONT, c['p'] + 1)); found.setdefault(c['who'], (c['p'], c['x']))
    if not found: return None
    return {'sure': sure and named_ and not omnibus(b) and not RE_TOGETHER.search(b.get('sub') or ''), 'titles': [x[:80] for _, x in sorted([(ours['p'], t), *found.values()])][:12]}


RE_PERSON3333 = re.compile(r"(?:[A-ZÄÖÜ][\w.'’-]*\.?\s+){1,3}[A-ZÄÖÜ][\w'’.-]+")
RE_FIRM3333 = re.compile(r'(?i)\b(?:press|publish\w*|books?|verlag|gmbh|ltd|limited|inc|llc|media|group|house|holdings?|estate|trust|company|corp\w*|entertainment|comics|studios?|productions?|edition|copyright|rights|heirs|erben)\b')
RE_ALIAS3333 = re.compile(r'(?i)\b(?:pseudonym|pen ?name|writing as|writes as|written as|also known as|a\.?k\.?a)\b')


def sole3333(d, b):
    """F3333 ('Deadworld: Volume 1' by Gary Reed held 'Deadworld' by Bryan Smith and stayed 'unclear': our description names too few persons for the rule of F1002). All together: our author is nowhere in the text, the title page
    names OUR title and exactly one other person, and the copyright line names that same person and nobody else. -> name or ''. A copyright line alone proves nothing ('Sparring Partners': Belfry Holdings), nor does an editor,
    a translator, a second person on the page, or a file that speaks of a pen name."""
    x = other_author(d, b) if d['n'] >= 5000 else ''; w = key(x); au = surnames(b['au'])
    if len(RE_WORD.findall(x)) < 2 or RE_FIRM3333.search(x) or any(written3210(a, x) or alike(a, fold(y)) for a in au for y in RE_WORD.findall(x)): return ''
    t = plain_title(b['t']); T = [k for k in dict.fromkeys([*variants(b), key(split_number(t)[0]), key(re.sub(rf'(?i)\W*\b{_L}\W{{0,3}}{_N}\W*$', '', t))]) if len(k) >= 4]
    P = [pg for pg in d['start'][:12] if by_line({'start': [pg]}, x, T)]
    if not P: return ''
    own = False
    for pg in [*(p[:60] for p in d['start'][:12]), *(d.get('prints') or [])]:
        front = any(w in key(y) or re.search(r'(?i)©|copyright', y) for y in pg)   # in the first chapter 'also known as' says nothing about the author
        for y in pg:
            if front and RE_ALIAS3333.search(y) or w in key(y) and re.search(r'(?i)\b(?:edit(?:ed|or|ors)|herausgegeben|translat\w*|übersetz\w*|aus dem \w+)\b', y): return ''
            if not (m := re.search(r'(?i)©|\(c\)|copyright', y)) or RE_CREDIT.search(re.sub(r'(?i)all rights.*|first published.*|published.*', '', y)): continue
            for z in re.split(r'(?i)\s+(?:and|und)\s+|[&,;/]|\.\s+(?=(?:All|Published|First|This)\b)', re.sub(r'(?i)©|\(c\)|\bcopyright\b|\bby\b|\d+', ' ', y[m.start():])):
                z = z.strip(' .:-–—'); own = own or key(z) == w
                if key(z) != w and RE_PERSON3333.fullmatch(z) and not RE_FIRM3333.search(z) and not re.match(r'(?i)(?:all|no|first|this|published|printed)\b', z): return ''
    if not own: return ''
    for pg in P:   # nobody else on the title page
        at = {i for i, y in enumerate(pg) if w in key(y)}
        for i, y in enumerate(pg[:60]):
            if i in at and not re.search(r'(?i)©|copyright', y) and key(re.sub(r'(?i)^\W*(?:by|von)\b', '', y)) != w and not any(key(y) in (k + 'by' + w, k + 'von' + w, k + w) for k in T): return ''
            if i in at or RE_CREDIT.search(y): continue
            if re.match(r'(?i)\W*(?:and|und|with|mit)\b|\W*&', y) or (m := re.match(r'(?i)\W*(?:by|von)\s+(.+)', y)) and RE_PERSON3333.match(m[1]): return ''
            if at & {i - 1, i + 1} and RE_PERSON3333.fullmatch(y.strip()) and not RE_FIRM3333.search(y) and not any(key(y) in k or k in key(y) for k in T): return ''
    return x


def judge(d, b, lib):
    """judge_() and F3333: ev 'pen' = the one other person who wrote this file by its own title page and copyright line; Check.verdict() looks whether that is a pen name before it is an order."""
    r = judge_(d, b, lib); h, n = map(int, str(r['ev'].get('names') or '0/0').split('/'))
    if r['v'] != 'wrong' and not r.get('many') and not r['ev'].get('several') and not r['ev'].get('isbn') and not (h >= 3 and h >= 0.2 * n or h >= 2 and h >= 0.34 * n) and (x := sole3333(d, b)): r = {**r, 'ev': {**r['ev'], 'pen': x}}   # the persons of our description: it is ours
    return r


def judge_(d, b, lib):
    """judge_text() and F1290: a file that holds this book and others besides is the wrong one for a single volume (its ISBN, years and record are the collection's); only very probably = 'unclear' + 'many'."""
    r = judge_text(d, b, lib); s = several(d, b, lib); told = r['v'] == 'right'
    if not s and r['v'] == 'unclear': r = proof(d, b, lib, r)
    who_ = others3210(d.get('opf_au') or [], b['au'], d.get('opf') or '') if not s else []   # F3210: an ISBN proves nothing then, it came from this file
    if not s and r['v'] == 'right' and (not r['ev'].get('isbn') or who_) and d['n'] >= 5000 and (x := stranger(d, b)):
        by_ = next((y for y in who_ if any(d['words'][z] for z in surnames([y]))), '')
        nm_ = lib.names(' '.join(filter(None, (b.get('d'), b.get('sub'), b.get('tw')))), {fold(w) for y in [*b['au'], *who_] for w in RE_WORD.findall(y)}, b.get('lang') == 'German'); hit_ = sum(d['caps'][w] >= (1 if d['n'] < 20000 else 2) for w in nm_)
        if len(who_) != 1 or hit_ >= 3 and hit_ >= 0.2 * len(nm_) or hit_ >= 2 and hit_ >= 0.34 * len(nm_): by_ = ''   # the persons of our description are in the text, or several contributors of an anthology: never an order
        return {'v': 'unclear', 'why': f"{r['why']}, but {x}", 'ev': {**r['ev'], 'isbn': False, **({'by': by_} if by_ and x[:3] == 'our' else {})}, 'kind': 'author' if x[:3] == 'our' else 'language'}
    if not s and r['v'] == 'right' and not re.match(r'volume \d+ in|counts itself as (?:part|volume [\d.]+ \()|picture book', r['why']) and (o := rival(d, b, lib, r['why'])): return {'v': 'unclear', 'why': f"{r['why']}, but the file shows itself as '{o[:90]}'", 'ev': {**r['ev'], 'other': o}, 'kind': 'other'}
    if not s and r['v'] == 'right' and r['why'].startswith(WEAK) and (x := proof(d, b, lib, {**r, 'v': 'unclear'}))['v'] != 'right' and (x['v'] == 'wrong' or x.get('hard') or x.get('kind') == 'other'): return x   # its end, title page, imprint, ISBN or the persons say another volume: the record alone does not stand against that
    if not s and told and r['v'] == 'right' and (z := length(d, b, lib))[0] in ('long', 'short') and not omnibus(b):   # F1632: 'Assassin' (Darkblade 1): 126,665 words, the audiobook has 26.6 h: the author's old version. What only the names of the series
        if r['why'].startswith(WEAK) and (x := proof(d, b, lib, {**r, 'v': 'unclear'}))['v'] == 'unclear': return x   # or a word prove does not stand against that; a title, number or ISBN of its own does, with a note
        return {**r, 'size': f"{z[1]:,} words, the audiobook has {'/'.join(f'{h:.1f}' for h in z[2][:3])} h: {KINDS[z[0]]}"}
    if not s: return r
    ev = {**r['ev'], 'several': s['titles'], 'isbn': False}; ev.pop('work', None); why = f"file holds {len(s['titles'])} books: {'; '.join(s['titles'])}"
    if s['sure']: return {'v': 'wrong', 'why': why, 'ev': ev}
    return r if r['v'] == 'wrong' else {'v': 'unclear', 'why': why, 'ev': ev, 'many': True}


def judge_text(d, b, lib):
    """F1001 / F1002 -> {'v': right / wrong / unclear, 'why', 'ev': what was counted}. The order: a title, number or ISBN of its own at the beginning; another volume; the
    names; only then another book. In doubt 'unclear'."""
    others = lib.others(b); full = key(plain_title(b['t'])); root, num = split_number(b['t']); aw = {fold(w) for a in b['au'] for w in RE_WORD.findall(a)}
    ser = {key(n) for n, _ in b['ser']}; at = lambda x: {(key(RE_RECORDING.sub('', n)), number(q)) for n, q in x['ser']}; pos = {x for x in at(b) if x[1] is not None}
    if num is not None and not (key(root) in ser or any(q == num for _, q in pos)): root, num = b['t'], None   # 'Catch-22', 'Fahrenheit 451'
    sib, names_ = {}, ser | {key(n) for o in others for n, _ in o['ser']}   # 'Space Team', 'Thrawn': a volume called like its series - on a title page that is the series
    for o in others:
        if pos & at(o) or omnibus(o): continue   # the same volume under another title; a collection it may be part of
        for i, x in enumerate(title_parts(o['t'])):   # 'Merle. Das Gläserne Wort': the title page has only the second half
            k = key(x)
            if i and brand2870(x): continue
            if len(k) >= (8 if i else 5) and k not in full and not any(k in n for n in names_) and not split_only_label(x): sib.setdefault(k, o)
    mine = variants(b, [k for k, o in sib.items() if k == key(plain_title(o['t']))])
    mine = [*mine, *(k for o in others if same_title(b, o) and (k := key(plain_title(o['t']))) not in mine)]; sib = {k: o for k, o in sib.items() if k not in mine}
    # F1133: the chain replaces the file of a 'wrong' book by itself, so it has to be practically certain: two independent proofs of the OTHER book (running title / real title page / the names of
    # our description missing / another author) and nothing for ours. What speaks for ours (its title in the file's own record, which a tool may have written, or in the text) needs the missing names as one of the two
    ro = d.get('opf') or ''; rk = key(ro); own_rec, rec_t = record(d, b, mine, sib); rec = own_rec == 'ours' or any(len(k) >= 5 and has(k, rk) for k in mine)
    sure = lambda ours, title, page, names, author=False: (title or page) and names if ours else title + page + names + author >= 2
    lists = list_pages(d, set(sib) | set(mine)); ger = b.get('lang') == 'German'
    nm = lib.names(' '.join(filter(None, (b.get('d'), b.get('sub'), b.get('tw')))), aw, ger)
    need = 1 if d['n'] < 20000 else 2
    hit = {w for w in nm if d['caps'][w] >= need}
    tw = {f for w in RE_WORD.findall(b['t']) if len(f := fold(w)) >= 4 and f not in STOP | aw and lib.low[f] <= 2}   # words of the title that are no everyday words
    th = {w for w in tw if d['words'][w] >= need}
    look = lambda k: named(k, d, [s for s in sib if k in s], lists)
    own = max(map(look, mine), key=['', 'page', 'line', 'title'].index, default='')
    isbn = bool((i := _isbn13(b.get('isbn'))) and i in d['isbn'])
    phrase = max((count(d, k) for k in mine if len(k) >= 8 and (k != full or len(b['t'].split()) > 1)), default=0)
    author = author_seen(d, b)
    ev = {'words': d['n'], 'title': own, 'isbn': isbn, 'phrase': phrase, 'title words': f'{len(th)}/{len(tw)}', 'names': f'{len(hit)}/{len(nm)}', 'e.g.': sorted(hit, key=lambda w: -d['caps'][w])[:4] or sorted(nm)[:4], 'author': author}
    res = lambda v, why: {'v': v, 'why': why, 'ev': ev}
    omni = omnibus(b)
    many = len(hit) >= 3 and len(hit) >= (0.5 if ger else 0.2) * len(nm) or len(hit) >= 2 and len(hit) >= (0.5 if ger else 0.34) * len(nm) or len(nm) == 1 and hit and sum(d['caps'][w] for w in hit) >= 10
    # 'Yugoslavia' in a thriller, 'Orange' in any book says nothing: few of the names and seldom, or a single one while the title's own word ('Navarone') is missing
    seldom = sum(d['caps'][w] for w in hit) / max(1, d['n']); few = len(hit) / max(1, len(nm))
    none = not hit or few <= 0.3 and seldom <= 1 / 5000 or seldom <= 1 / 1000 and (few <= 0.1 or len(hit) == 1 and len(nm) >= 4 and tw and not th)
    miss = not hit or few <= 0.2 and seldom <= 1 / 5000   # 'Keith' three times in a thriller of 100,000 words: the names of the description are missing all the same (the record of the Navarone file was ours)
    if d['n'] < 1500: return res('right', 'title / ISBN') if own or isbn else res('unclear', 'little text')
    if isbn: return res('right', 'its ISBN')
    # another author, nothing of this book but perhaps words of its title ('Fight Club 3' -> 'Hard Justice: The Asylum Fight Club Book 3')
    # - the name on the copyright line may be the author's real one: without names of the description only the other one's title page proves it
    if d['n'] >= 5000 and not hit and (x := other_author(d, b)):
        ev['other'] = x
        if own in ('title', 'line'):
            if len(nm) >= 6 and by_line(d, x, mine): return res('wrong', f"another book of this title, by {x}; our author and all {len(nm)} names of the description are nowhere in it")   # 'Aftermath', its record said Chuck Wendig
            if len(nm) >= 6 and not th: return res('unclear', f"the same title, but by {x}, and none of {len(nm)} names of the description")   # another book of this name, or a pen name
        elif not own and not phrase and sure(rec, False, bool(t := page_of(d, b, x)), len(nm) >= 4, True):
            t = f" '{t[:80]}'" if (t := t or other_title(d, b, lists)) else ''
            return res('wrong', f"the text is{t} by {x}; author and title of this book are nowhere in it" + (f", nor is one of the {len(nm)} names of its description" if nm else ''))
    # F1152 ('Adamantite' #14: 'VOLUME 14: CHAPTER 1' on every chapter, yet 'wrong' because of a senator's line about the Coalition Army): the file counts itself
    ins, how = inside_numbers(d, b, lists) if not omni else (None, ''); ours_ = {q for _, q in pos} | ({num} if num is not None else set())
    if ins is not None: ev['inside'] = ins
    if ins is not None and ins in ours_ and 'chapter' in how and (author or hit or th or phrase or own): return res('right', f'volume {ins:g} in its {how}')
    not_ours = f"the file counts itself as volume {ins:g} ({how}), not {min(ours_):g}" if ins is not None and ours_ and ins not in ours_ else ''   # its counting may be another one than the library's: never 'wrong' by that alone
    # F1002: a title that is only series + number: the number beside the name decides
    if num is not None and num.is_integer():
        found = volume_numbers(d, {root, *(n for n, _ in b['ser'])}, lists); ev['volumes'] = sorted(found)
        if num in found or found and {q for _, q in pos} & set(found): return res('right', 'volume number at the beginning')
        if len(found) == 1 and not omni and 'label' in found.values() and not look(full):
            q = next(iter(found)); nms = {root, *(n for n, _ in b['ser'])}; one = lambda kind, w, x: q in volume_numbers({'places': [(kind, w, x)]}, nms)
            ours = rec or phrase or num in volume_numbers({'places': [(('title', 1), rk, ro)]}, nms) or any(count(d, f'volume{num:g}of{key(n)}') for n in nms)
            if not sure(bool(ours), running(d, lambda w, x: one(('title', 1), w, x)) >= 0.4, title_page(d, b['au'], lists, lambda w, x: one(('line', 0, 0, 1), w, x)), len(nm) >= 4 and not hit):
                return res('unclear', f'volume {q:g} at the beginning, but that alone proves nothing')
            return res('wrong', f"the file names itself '{root}' volume {next(iter(found)):g}, not {num:g}")
        if found: return res('unclear', 'other volume numbers at the beginning')
        if key(root) in ser or any(key(split_number(o['t'])[0]) == key(root) for o in others): own = look(full)   # the name of the series alone proves no volume
    if not many and (x := other_of_brand2870(d, b)):  # F2870
        ev['other'] = x; return res('wrong', f"the file names itself '{x[:80]}' (title of its pages and its copyright page); '{plain_title(b['t']).partition(':')[2].strip()[:60]}' stands nowhere at its beginning")
    if own in ('title', 'line'): return res('right', f'title at the beginning ({own})')
    if not omni:
        for k, o in sorted(sib.items(), key=lambda x: -len(x[0])):
            r = named(k, d, [s for s in sib if k in s and s != k], lists, True)
            page = title_page(d, o['au'], lists, lambda w, x: w == k)
            if r in ('', 'page') or r == 'line' and not page: continue   # 'Warmaster Slaydo, to an aide': a rank, not The Warmaster
            n1, n2 = (lib.names(x.get('d'), aw, ger) for x in (b, o)); sh = lambda s: sum(d['caps'][w] >= need for w in s) / max(1, len(s))
            if r == 'line' and o.get('lang') != b.get('lang'): return res('unclear', f"names '{o['t']}' - perhaps its original title")
            ev['other'] = o['t']; ev['own names'] = f'{sh(n1 - n2):.2f} of {len(n1 - n2)} / other {sh(n2 - n1):.2f} of {len(n2 - n1)}'
            if n1 and len(n1 & n2) >= 0.7 * max(len(n1), len(n2)): return res('unclear', f"names itself '{o['t']}', but both descriptions are alike")
            if not any(a == n and q not in (None, c) for a, c in pos for n, q in at(o)) and (len(n1 - n2) < 2 or sh(n1 - n2) > 0.34 or len(nm) >= 4 and len(hit) >= 0.5 * len(nm)):
                return res('unclear', f"names itself '{o['t']}' - perhaps another title of this book")   # not two numbers of one series: only missing names prove another book
            if len(n1 - n2) >= 3 and len(n2 - n1) >= 3 and sh(n1 - n2) >= 0.5 and sh(n2 - n1) <= 0.34: return res('unclear', f"names itself '{o['t']}', but the names are this book's")
            if not sure(bool(rec or own or phrase or th), r == 'title', page, len(n1 - n2) >= 3 and sh(n1 - n2) <= 0.34 or len(nm) >= 4 and not hit): return res('unclear', f"names itself '{o['t']}', but that alone proves nothing")
            return res('wrong', f"the file names itself '{o['t']}' ({'title of its pages' if r == 'title' else 'title page'})")
    if not_ours and not own: return res('unclear', not_ours)   # F1152; under its own title 'Book Six' is a part of the novel ('The Two Towers' holds Books Three and Four of 'The Lord of the Rings')
    if own: return res('right', 'title at the beginning (page)')
    if ins is not None and ins in ours_ and (author or hit or th or phrase): return res('right', f'volume {ins:g} {how}')
    # the persons of a series are in all its volumes: without a name of this one's description it may be any of them (no order, but counted)
    vol = [o for o in others if ser & {key(n) for n, _ in o['ser']}] if not omni else []
    if vol and (many or th or phrase) and not hit - set().union(*(lib.names(o.get('d'), aw, ger) for o in vol)):
        if own_rec == 'ours': return res('right', 'its own record and the names of the series')
        return res('unclear', f"its own record names '{rec_t[:80]}', the text only the names of the series" if own_rec else 'names no title, only the names of the series: perhaps another volume')
    if many: return res('right', 'names of the description')
    if th and (len(nm) < 4 or hit or sum(d['words'][w] for w in th) > d['n'] / 20000): return res('right', 'word of the title in the text')
    if phrase: return res('right', 'title in the text')
    # the author is in the text and no description says what the book is about: an other title of the same book is possible (translation, UK / US title) - no verdict
    known = len(nm) >= 4 or not author and len(nm) >= 2 and bool(other_author(d, b))   # a working title in the HTML ('final layout') alone proves nothing
    if none and (known or not author) and (o := library_title(d, b, lib, lists, [*mine, *ser])):
        ev['other'] = o['t']
        k = {key(x) for x in title_parts(o['t'])}
        if not sure(bool(rec or phrase), running(d, lambda w, x: w in k) >= 0.4, title_page(d, o['au'], lists, lambda w, x: w in k), known and miss, not author): return res('unclear', f"names '{o['t']}', but that alone proves nothing")
        return res('wrong', f"the file names itself '{o['t']}' by {', '.join(o['au'])}; no word of the title and none of the names of the description in it")
    if none and known and (x := other_title(d, b, lists)):
        ev['other'] = x
        k = key(x); who = [*b['au'], *filter(None, [other_author(d, b)])]
        if not sure(bool(rec or phrase), running(d, lambda w, _: has(k, w)) >= 0.4, title_page(d, who, lists, lambda w, _: w == k), miss, not author):
            # F1154: our title is nowhere in the text, nearly every page is headed with the other one: Check.verdict asks whether that is another work of the author
            if author and tw and not phrase and not omni and not RE_OMNIBUS.search(x) and running(d, lambda w, _: w == k) >= 0.8 and k not in lib.series: ev['work'] = x
            return res('unclear', f"names '{x[:80]}', but that alone proves nothing")
        return res('wrong', f"the file names itself '{x[:80]}'; no word of the title and {len(hit)} of {len(nm)} names of the description in it")
    return res('unclear', 'too little evidence')

# ---------------------------------------------------------------- F1630 - F1635: what the text alone leaves open
NORMAL, LONG, SHORT_ = (7300, 13500), 16500, 6500   # F1632: words of the book itself an hour of its audiobook. Measured on 1,055 e-books that are 'right': middle 9,600, 98 % within 7,700 - 13,300


def rival(d, b, lib, why=''):
    """F1635 / F1636: another book has the better claim: the running title, a title page with the author, an ISBN or the file's own record names ANOTHER volume of the series or book of the author (or our series with another number), and nothing of that kind names ours
    -> what it names, or ''. A line in a list, the names of the series or a word prove little then. Never an order. A record of ours proves nothing here (a tool may have written it), one of another book does.
    A title that is part of the other one ('Merchant Crab' in '[Traveling] Merchant Crab', 'Legion' in 'Legion: Skin Deep') or of the name of the series ('The Dark Tower VI Song of Susannah') is the other one's; of a page that names both alone on lines neither is sure."""
    if omnibus(b): return ''
    ser = {key(n) for n, _ in b['ser']}; pos = {(key(n), number(q)) for n, q in b['ser'] if number(q) is not None}; t = plain_title(b['t']); full = key(t); root, num = split_number(t); au = surnames(b['au'])
    ours = {q for _, q in pos} | ({num} if num is not None else set()); ours |= {float(int(q)) for q in ours}; names = {n for n, _ in b['ser'] if len(key(n)) >= 4} | ({root} if num is not None or full in ser else set()); twice = len(labels(t)) == 2
    O = {}
    for o in [*lib.others(b), *(x for x in lib.listed(b) if x['ser'])]:
        at = {(key(n), number(q)) for n, q in o['ser']}
        if omnibus(o) or same_title(b, o) or pos & at or o.get('lang') and b.get('lang') and o['lang'] != b['lang']: continue   # the original title of a translation
        for i, x in enumerate(title_parts(o['t'])):
            if i and brand2870(x): continue
            if len(k := key(x)) >= (8 if i else 3) and k != full and k not in ser and not split_only_label(x) and not (i and (RE_GENRE.search(x) or has(k, full))): O.setdefault(k, o['t'])
    mine = [k for k in dict.fromkeys([full, *variants(b, list(O)), *(key(plain_title(o['t'])) for o in lib.others(b) if same_title(b, o))]) if len(k) >= 3]; O = {k: v for k, v in O.items() if k not in mine}; soft_ = lambda k: k in ser or any(k in n for n in ser)

    first = {full for full in ser if 1.0 not in ours and any(key(plain_title(o['t'])) == full or key((y := split_number(o['t']))[0]) == full and y[1] == 1 for o in lib.others(b))}   # volume 1 called like the series: its name alone, when nothing but a list or the names speaks for ours

    after = any(key((y := split_number(o['t']))[0]) == full and y[1] is not None for o in lib.others(b))   # the other volumes are called like ours with a number: '<our title> Book 2: A LitRPG' is not ours

    behind = re.compile(full + r'(?:(?:volume|book|band)(\d{1,2}(?!\d)|' + '|'.join(list(NUM_WORDS)[:20]) + r')|0?(\d{1,2})(?!\d))')

    says = {q: '|'.join([rf'0?{q:g}', *(y for y, i in NUM_WORDS.items() if i == q)]) for q in {float(i) for i in range(100)}}

    @functools.lru_cache(None)
    def whose(x):
        """'ours', 'ours?' (called like the series), 'first' (the name of the series alone, which is a volume too), the other title or ''."""
        x = re.split(r'(?i)\W*(?:copyright\b|©|\(c\))', x)[0]; w = key(x)
        if not w or len(x) > 160 or RE_AD.search(x): return ''
        P = {key(y) for z in (x, re.sub(r'\s*[(\[][^()\[\]]*[)\]]', '', x)) for y in title_parts(z)}; bare = lambda k: functools.reduce(lambda y, n: y.replace(n, '|'), [n for n in ser if len(n) >= 8 and k in n], w); w2 = key(re.sub(r'\s*[(\[][^()\[\]]*[)\]]', '', x))   # 'High Druid of Shannara: Straken' does not name 'The Druid of Shannara'
        fits = lambda k, w: k in P or len(k) >= 5 and w.startswith(k) and has(k, w) or len(k) >= 8 and has(k, w) or len(w) >= 10 and w not in first and w not in mine and k.startswith(w) and not re.match(r'(?:volume|book|band|teil|part)?\d', k[len(w):])
        a = [k for k in mine if fits(k, w)]; o = [k for k in O if fits(k, bare(k))]; best = max(o, key=len, default='')
        def counts():
            if not ours or twice: return ''
            if (m := behind.match(w) if after or w[len(full):].isdigit() else None) and number(m[1] or m[2]) not in ours: return x[:80]   # 'Amelia the Level Zero Hero 2', the series is called 'Amelia'
            if q := {q for q, how in volume_numbers({'places': [(('title', 1), w, x)]}, names).items() if how == 'label' or re.search(rf'(?i)\w\s*[#(]?\s*(?:{says.get(q, q)})(?!\w)', x)}: return 'ours' if q & ours else x[:80]   # not a page number: 'THE STORY BEHIND "FOUNDATION". 2'
            return ''
        n = counts() if num is not None or after else ''   # 'Forge of Destiny 3' is no 'Forge of Destiny'
        if n: return n
        if a := [k for k in a if not any(k in y for y in o)]:
            if best and ((w.endswith(best) or w2.endswith(best)) and best in P and len(P) > 1 and not soft_(best) and not any(w.endswith(k) for k in a) or w.startswith(best) and not any(w.startswith(k) or k in P for k in a)): return O[best]   # 'Life Reset: EvP' is EvP; 'Night of the Hunter: Companions Codex, I' is no 'The Companions'
            if any(not soft_(k) for k in a): return 'ours'
        if best: return O[best]
        if n := counts(): return n
        return 'first' if w in first or P & first and len(P) > 1 and RE_GENRE.search(title_parts(x)[-1]) else 'ours?' if a else ''
    A, B, maybe, one = set(), {}, set(), set()
    def add(kind, y): (A.add(kind) if y == 'ours' else maybe.add(kind) if y == 'ours?' else one.add(kind) if y == 'first' else B.setdefault(kind, y) if y else None)
    run = Counter()
    for x, c in d['titles'].items(): run[whose(x)] += c / max(1, d['docs'])
    for y, c in run.items():
        if y and c >= 0.4: add('title of its pages', y)
    aw = {fold(w) for a in b['au'] for w in RE_WORD.findall(a)} | {'by', 'von', 'and', 'und', 'novel', 'a'}
    def name(x): W = {fold(w) for w in RE_WORD.findall(x)}; return len(W) <= 9 and bool(au & W) and len(W - aw) <= 1 and x[-1:] not in '.,;:?!…' and not re.search('[“”‘"„»«]', x) and not RE_CREDIT.search(x)   # not 'Stay Informed With Ross Buzzell'
    lists = list_pages(d, set(O) | set(mine)) | {p for p, pg in enumerate(d['start']) if any(len(x) <= 80 and x[-1:] not in '.,;!?' and (RE_LIST.match(x) or RE_ALSO.match(x)) and not RE_SINGLE.match(x) and key(x) not in ser and key(x) not in mine for x in pg[:3])}; seen = 0   # 'ALSO IN SERIES / Mage Tank / Mage Tank 2' stands in volume 1
    for p, pg in enumerate(d['start'][:12]):
        if seen > 90: break
        seen += len(pg); got = set()
        if p in lists: continue
        for i in [i for i, x in enumerate(pg[:60]) if name(x)]:
            for a_, n in {(a_, n) for n in range(1, 5) for a_ in range(max(0, i - 3 - n), i + 4) if a_ + n <= i and i - a_ - n <= 3 or a_ > i and a_ + n <= min(len(pg), i + 5)}:
                if len(x := ' '.join(pg[a_:a_ + n]).strip()) <= 120 and x and x[0] not in '—–-“‘"„»«' and not RE_ALSO.match(x) and (y := whose(x)): got.add(y)
        o = sorted(got - {'ours', 'ours?', 'first'}, key=len)
        if 'ours' in got:
            if o or 'first' in got: lists.add(p)
            else: A.add('title page')
        elif o and 'ours?' in got and set(o) <= set(O.values()): pass
        elif o: B.setdefault('title page', o[0])
        elif got: (one if 'first' in got else maybe).add('title page')
    for k, x in d.get('says') or []:   # the author's closing words
        if k == 'thanks' and (y := whose(x := re.split(r'(?<=\w)[.!?,;](?=\s)|\s(?:and|to|as|und)\s', x[:160])[0])) and y != 'first' and (y[:4] == 'ours' or y not in O.values() or any(key(x).startswith(k) for k, v in O.items() if v == y)): add('closing words', y)
    if ours and num is None and (q := inside_numbers(d, b, lists)) and 'chapter' in q[1] and q[0] not in ours: B['chapters'] = f'volume {q[0]:g} ({q[1]})'
    if (i := _isbn13(b.get('isbn'))) and i in d['isbn'] and not any((j := _isbn13(o.get('isbn'))) and j != i and j in d['isbn'] for o in lib.others(b)): A.add('ISBN')
    elif len(d['isbn']) <= 2 and (o := next((o['t'] for o in lib.others(b) if o['t'] in O.values() and (j := _isbn13(o.get('isbn'))) and j != i and j in d['isbn']), None)): B['ISBN'] = o
    ro = d.get('opf') or ''; rec = '' if RE_NO_RECORD.search(ro) else whose(ro)
    if B and not A and not (rec[:4] == 'ours' and (B.keys() <= {'ISBN', 'closing words'} or 'title of its pages' in maybe and not any(full in key(x) for x in B.values()))): return next(iter(B.values()))
    if rec and rec[:4] != 'ours' and rec != 'first' and len(A) <= len(B) + bool(B): return rec
    if A == {'ISBN'} and one and rec == 'first': A = set()
    # nothing stronger than a line for ours: where does it stand?
    if not A and why.startswith(('title at the beginning', 'volume number', 'its ISBN', *WEAK)):
        listed = not why.startswith(('title at', 'volume num')) or not any(kind[0] == 'title' and kind[1] >= 0.4 or kind[0] == 'line' and kind[2] <= 8 and kind[1] not in lists and kind[3] <= 3 and len(key(y := re.split(r'©|(?i:\bcopyright\b)', x)[0])) <= len(full) + 40 and (y != x or x[-1:] not in '.,;' or {fold(z) for z in RE_WORD.findall(x)} & au) for kind, w, x in places(d) if whose(x)[:4] == 'ours')
        if listed and rec != 'ours' and (one or rec == 'first'): return f"{next(n for n, _ in b['ser'] if key(n) in first)[:70]}' (volume 1)"
        if listed and rec[:4] != 'ours' and why.startswith(('title at', 'volume num')): return 'something else: ours stands only in a list'
    return ''


LANGUAGES = {'en': 'English', 'de': 'German', 'fr': 'French', 'es': 'Spanish', 'it': 'Italian', 'nl': 'Dutch'}


def stranger(d, b):
    """F1637: what only looks like ours: the text is in another language than the book, or our author is nowhere in it and its copyright line or its record names somebody else (another book of the same title). -> text or ''."""
    au = surnames(b['au']); own = {fold(w) for w in RE_WORD.findall(f"{b['t']} {d.get('opf') or ''}")}; q = Counter()
    for _, n, l_, _ in (d.get('map') or {}).get('pg') or []: q.update({l_: n} if l_ else {})
    if q and b.get('lang') in LANGUAGES.values() and (l_ := max(q, key=q.get)) and q[l_] >= 0.8 * sum(q.values()) and LANGUAGES[l_] != b['lang']: return f"the text is {LANGUAGES[l_]}, the book {b['lang']}"
    who = [x for x in [other_author(d, b), *(d.get('opf_au') or [])] if ((w := {fold(y) for y in RE_WORD.findall(x)}) and len(w) >= 2 or re.fullmatch(r'\W*\w{5,30}\W*', x) and not RE_NO_RECORD.search(x.strip('<> '))) and not w <= own]   # 'Son of Shadows' or '<unknown>' in the place of the author names nobody
    if not au or not who or author_seen(d, b) or any(written3210(a, x) or alike(a, fold(y)) for a in au for x in who for y in RE_WORD.findall(x)): return ''   # 'LeGuin' = 'Le Guin'
    return f"our author is nowhere in it, it names {who[0][:60]}"


WEAK = ('its own record', 'names of the description', 'word of the title', 'title in the text')


def own_words(d):
    """F1632: the words of the book itself: without the excerpts, the bonus book ('Silver' brings the whole 'Treasure Island') and the notes behind it, as far as its table of contents names them."""
    mp = d.get('map') or {}; size = mp.get('len') or 0
    p = min((p for _, x, p in mp.get('toc') or [] if p >= 0.4 * size and (RE_BACK.match(x) or RE_ADDED.search(x) or RE_SAMPLE.match(x) or re.search(r'(?i)\b(?:excerpt|leseprobe|bonus)\b', x))), default=size)
    return int(d['n'] * p / size) if size else d['n']


def length(d, b, lib):
    """F1632 -> (None no audiobook of this volume known / 'fits' / 'long' / 'short' / 'odd', words, [hours])."""
    H = lib.hours(b); n = own_words(d)
    if not H: return None, n, H
    R = [n / h for h in H]
    return 'fits' if any(NORMAL[0] <= x <= NORMAL[1] for x in R) else 'long' if min(R) > LONG else 'short' if max(d['n'] / h for h in H) < SHORT_ else 'odd', n, H


def labels(x):
    """'Part 1, Volume 3' -> {'part': 1, 'volume': 3}: a series counted twice."""
    return {'part' if re.match(r'(?i)part|teil', m[1]) else 'volume': number(m[2]) for m in re.finditer(rf'(?i)\b({_L})\W{{0,3}}{_N}(?!\w)', x)}


def proof(d, b, lib, r):
    """F1630: an 'unclear' of judge_text() looked at once more. Nothing here makes a file 'wrong' but three voices of its own for another volume (F3212). 'right' by ONE of
    - the number the file gives itself: in its chapter heads, at its end, in the author's closing words, twice counted ('Part 1 ... Volume 2'), with the record of the file or the author beside it,
    - its own title in the author's closing words ('Thank you for reading ...') or beside the author on its imprint ('Throne of glass / by Sarah J. Maas. - 1st U.S. ed.'),
    - the file's own record (title, and number if it has one) together with the author in the text, when nothing speaks for another volume and the audiobook of this volume is as long; volume 1 called like its series only with that length,
    - a picture book: the lettering of its cover.
    What speaks for another volume (number, title, the names of its description, the length) keeps it 'unclear', with 'kind' = 'long' (several volumes?), 'short' (part, or another version), 'version', 'other' or 'open'."""
    why = r['why']; ev = r['ev']; au = surnames(b['au']); ser = {key(n) for n, _ in b['ser']}; t = plain_title(b['t']); full = key(t); root, num = split_number(t); names = {n for n, _ in b['ser']} | ({root} if num is not None else set())
    ours = {number(q) for _, q in b['ser']} | {num}; ours.discard(None); one = not any(full == key(n) for n in names) or None
    says, edge, prints = d.get('says') or [], d.get('edge') or [], d.get('prints') or []; aw = {fold(w) for a in b['au'] for w in RE_WORD.findall(a)}
    sib = {}   # the titles of the other volumes and of the author's other books
    for o in lib.others(b):
        if omnibus(o) or ours & {number(q) for n, q in o['ser'] if key(n) in ser} or same_title(b, o) or (y := split_number(o['t']))[1] in ours and key(y[0]) in ser: continue   # 'The Wandering Inn: Volume 2' of the web edition
        for i, x in enumerate(title_parts(o['t'])):
            if len(k := key(x)) >= (8 if i else 4) and k != full and k not in ser and not split_only_label(x): sib.setdefault(k, o)
    mine = [k for k in dict.fromkeys([full, *variants(b, [k for k, o in sib.items() if k == key(plain_title(o['t']))])]) if k and k not in ser and k not in sib]
    says_own = lambda x: next((k for k in mine if len(k) >= 6 and key(x).startswith(k) and not any(y != k and y.startswith(k) and key(x).startswith(y) for y in sib)), '')
    def told(x): return {q for q, how in volume_numbers({'places': [(('title', 1), key(x), x)]}, names).items() if how == 'label' or num is not None}
    def res(v, w, kind=None, hard=False): return {'v': v, 'why': w, 'ev': ev, **({'kind': kind} if kind else {}), **({'hard': True} if hard else {})}
    size, n, H = length(d, b, lib); hrs = f"{n:,} words, the audiobook has {'/'.join(f'{h:.1f}' for h in H[:3])} h"; ev['length'] = size
    if omnibus({**b, 'sub': ''}) or r.get('many') or ev.get('work'): return res('unclear', why, 'open')
    # which numbers the file gives itself
    ins, how = inside_numbers(d, b, list_pages(d, set(sib) | set(mine))); ends = {number(RE_END_OF.match(f'end of book {x}')[1]) for k, x in says if k == 'end'}
    thanks = [x for k, x in says if k == 'thanks']; closing = set().union(*(told(x[:160]) for x in thanks)) if thanks else set()
    this = {float(_ORD[m[1].lower()]) for k, x in says if k == 'is' and (m := RE_THIS_IS.match(x)) and {fold(w) for w in RE_WORD.findall(x[m.end():])} & {fold(w) for n_ in names for w in RE_WORD.findall(n_)} - STOP}
    nums = ({ins} if ins is not None else set()) | (ends if len(ends) == 1 else set()) | closing | this; twice = labels(t); two = len(twice) == 2
    if two and (T := [labels(x) for x in [*edge, *(x for pg in d['start'][:3] for x in pg[:12]), *thanks] if len(x) <= 240 and any(k in key(x) for k in ser) and len(labels(x)) == 2]):
        if all(x == twice for x in T): return res('right', f"counts itself as {', '.join(f'{k} {v:g}' for k, v in twice.items())}")
        return res('unclear', 'counts itself as another part or volume', 'other', True)
    if len(ends) > 1 and ours & ends and size == 'long': return res('unclear', f"file holds volumes {min(ends):g} to {max(ends):g} ({hrs})", 'long')   # proven by the marks at their ends
    # the file's own record
    ro = d.get('opf') or ''; rk = [key(x) for x in (ro, re.sub(r'\s*[(\[][^()\[\]]*[)\]]', '', ro), ' '.join(d.get('opf_au') or [])) if x and not RE_NO_RECORD.search(x)]
    W = lambda x: [fold(w) for w in RE_WORD.findall(x)]; rw = W(ro); core = [w for w in W(t) if w not in STOP and w not in NUM_WORDS]; sw = {w for n_ in names for w in W(n_)}
    rn = {float(x) for x in re.findall(r'(?<![\d.])\d{1,2}(?:\.\d)?(?![\d.])', ro)}; tn = {float(x) for x in re.findall(r'(?<![\d.])\d{1,2}(?:\.\d)?(?![\d.])', t)}
    rec = bool(rk) and full not in ser and (any(k == full or len(full) >= 5 and has(full, k) or k in mine and len(k) >= 5 for k in rk) or any(len(m) >= 6 and has(m, k) for m in mine for k in rk)
                                            or num is None and set(core) - sw - {'volume'} != set() and set(core) <= set(rw) and tn <= rn)
    if num is not None: rec = bool(rk) and (rec or bool(told(ro) & ours) or bool(set(core) - sw) and set(core) <= set(rw) and tn <= rn and bool(tn)) and not (told(ro) and not told(ro) & ours)
    elif set(core) - sw and set(core) <= set(rw) and tn and tn <= rn: rec = True   # 'Volume 3 Secundus' = '3 Secundus: The Lord of the Rust Mountains'
    if any(len(k) >= 6 and k not in full and has(k, x) and not any(k in m for m in mine if has(m, x)) for k in sib for x in rk): rec = False   # it names another volume
    bare = full in ser and 1.0 in ours or num == 1 and key(root) in ser   # volume 1 called like its series
    first = bare and any(k == key(root if num is not None else t) or k.startswith(key(root if num is not None else t)) and RE_GENRE.search(re.split(r'\s*[:–—-]\s+', ro)[-1]) for k in rk[:2]) and not told(ro) - {1.0}
    # the author in the text: on the copyright line, alone on a line, 'about the author', 'this is Asato Asato'
    def by(x): w = set(W(x)); return bool(w & au) and (RE_PRINT.search(x) and not re.search(r'(?i)\b(?:cover|illustrat\w*|excerpt|foreword|translat\w*|preview|photo\w*)\b', x) or len(w) <= 5 and len(w - aw) <= 1 or bool(re.search(r"(?i)about the author|über den autor|über die autorin|\bthis is \w|\bI am \w|\b(?:by|von)\b.{3,40}$", x)) and len(x) <= 240)
    front = [x for pg in d['start'][:8] for x in pg[:60]]; who = any(by(x) for pg in prints for x in pg) or any(by(x) for x in [*edge, *front] if len(x) <= 240)
    # what speaks for another volume or book; 'The Wandering Inn: Volume 2' is ours when that is our number
    x = ev.get('other') or ''; against = f"names '{x[:60]}'" if x and key(x) not in mine and not (ours and split_number(x)[1] in ours and key(split_number(x)[0]) in ser) else ''
    ger = b.get('lang') == 'German'; need = 1 if d['n'] < 20000 else 2; share = lambda s: sum(d['caps'][w] >= need for w in s) / max(1, len(s)); soft = ''; nm = lib.names(b.get('d'), aw, ger)
    lists = list_pages(d, set(sib) | set(mine)); lines = {}
    for kind, w, x in places(d):
        if kind[0] == 'title' and kind[1] < 0.2 or kind[0] == 'line' and (kind[1] in lists or kind[1] > 7): continue
        if w in sib and len(w) >= 5: lines.setdefault(w, x)
        if kind[0] == 'line' and kind[3] <= 2 and len(x) <= 120 and not re.search(r'(?i)previous|last time|recap|story so far|chapter|kapitel|excerpt|leseprobe', x) and (q := {q for q, h in volume_numbers({'places': [(('title', 1), w, x)]}, {n for n, _ in b['ser']}).items() if h == 'label'}) and ours and not q & ours: against = against or f"'{x[:60]}' at the beginning"
    before = {number(q) for k in lines for n, q in sib[k]['ser'] if key(n) in ser} | {number(m[1]) for _, x, _ in ((d.get('map') or {}).get('toc') or [])[:12] if lines and (m := RE_LABEL.match(x)) and key(x[m.end():]) in sib}   # a summary of ALL the volumes before this one speaks for it ('Band 1: Der Drachenbeinthron' ... 'Band 3: Die Nornenkönigin' in volume 4)
    if lines and not (len(before) > 1 and ours and before == {float(q) for q in range(1, int(min(ours)))}): against = f"names '{next(iter(lines.values()))[:60]}'"
    vol = [(o, lib.names(o.get('d'), aw, ger)) for o in {o['id']: o for o in sib.values() if ser & {key(n) for n, _ in o['ser']}}.values()]; all_ = Counter(w for _, n2 in vol for w in n2)
    for o, n2 in vol:
        a, z = {w for w in n2 - nm if all_[w] < 2}, nm - n2   # a name of several descriptions is one of the whole series
        if len(a) >= 3 and share(a) >= 0.5 and share(a) > share(z) + 0.2: soft = soft or f"the names of '{o['t'][:60]}'"
    if len(nm) >= 6 and not any(d['caps'][w] for w in nm): soft = soft or 'none of the names of the description'
    if len(d['isbn']) <= 2 and (_isbn13(b.get('isbn')) or '-') not in d['isbn'] and (o := next((o for o, _ in vol if (i := _isbn13(o.get('isbn'))) and i in d['isbn']), None)): against = against or f"the ISBN of '{o['t'][:60]}'"
    hard = bool(ours and nums - ours)   # enough to take a 'right' by the names alone away; a line in front may advertise the next volume ('MURTAGH' in 'Eragon')
    if (q_ := record_volume3212(d, b)) is not None and nums == {q_}: return res('wrong', f"title and description of its record and its own count say volume {q_:g}, not {min(ours):g}: '{ro[:80]}'")   # F3212
    if hard: against = against or f"counts itself as volume {min(nums - ours):g}, not {min(ours):g}"
    if (x := next((x for x in thanks if not says_own(x) and any(len(k) >= 6 and key(x).startswith(k) and k not in full and not any(k in n for n in ser) for k in sib)), None)): hard = True; against = against or f"its author closes '{x[:60]}'"
    for pg in d['start'][:3]:   # 'Darkblade Protector / Hero of Darkness (Book 3)': the title page counts it in another series
        for i, x in enumerate(pg[:8]):
            if key(x) in mine or any(len(m) >= 6 and has(m, key(x)) and len(key(x)) <= len(m) + 20 for m in mine) or rec and key(x) == key(ro):
                q = {v for y in pg[i + 1:i + 3] if len(y) <= 80 and not RE_AD.search(y) for k, v in labels(y).items() if k == 'volume'}
                if ours and q and not q & ours: return res('unclear', f"its title page: '{' / '.join(pg[i:i + 3])[:100]}', here #{min(ours):g}" + (f'; {hrs}' if size in ('short', 'long') else '') + ': perhaps another version of the book', 'version', True)
    if size in ('long', 'short'): return res('unclear', f"{hrs}: " + ('several volumes in one file?' if size == 'long' else 'only a part, or another version?'), size)
    if ours and nums and nums <= ours and not against and (rec or first or who or how.startswith('beside') or this): return res('right', f'counts itself as volume {min(nums):g}' + (f' ({how})' if ins is not None else ' at its end' if ends or closing else ''))
    if (x := next((x for x in thanks if says_own(x) and not (told(x) and ours and not told(x) & ours)), None)) and not against: return res('right', f"its author closes: '{x[:80]}'")
    flat = lambda x: key(re.sub(r'(?i)\bvs\b\.?', 'versus', x)); T_ = {flat(t)} | {k for k in mine if len(k) >= 6}
    for pg in prints:   # the library's catalogue entry on the imprint, or the title above / below the author on it
        for i, x in enumerate(pg):
            if (m := re.match(r'(.{3,120}?)\s+/\s+(?:by|von)?\s*(.{3,80})', x)) and flat(m[1]) in T_ and set(W(m[2])) & au and not against: return res('right', f"its imprint: '{x[:80]}'")
            if len(full) >= 6 and full not in ser and key(x) == full and any(by(y) for y in pg[max(0, i - 2):i + 3] if y != x) and not against and not any(key(y) in sib for y in pg): return res('right', f"title and author on its imprint: '{x[:60]}'")
    if d['n'] < 1500: return letters(d, b, res, rec or full in rk, au, names, ours, ro)
    against = against or soft   # the persons of another volume: numbers, closing words and imprint above weigh more
    phrase = len(RE_WORD.findall(t)) >= 4 and full and count(d, full) >= 3
    if not against and (rec and (who or phrase) and (size == 'fits' or size is None and any(d['caps'][w] >= need for w in nm)) or first and (who or phrase) and size == 'fits'):
        return res('right', f"its own record '{ro[:60]}'" + (' and the author in the text' if who else ', the title in the text') + (f'; {hrs}' if size else ''))
    return res('unclear', f'{why}; {against}' if against and against not in why else why, 'other' if against else 'open', hard)


def letters(d, b, res, rec, au, names, ours, ro):
    """F1634: a picture book has no text. The lettering of the cover IN THE FILE (Check.verdict has it read) or the label of its table of contents says title and volume: both numbers must be ours; no number at all = volume 1,
    or any volume the file's record names with its author."""
    root, num = split_number(plain_title(b['t'])); k = key(root); want = num if num is not None else min(ours, default=1.0); got = set(); seen = False; near = False
    if len(k) < 4: return res('unclear', 'little text', 'open')
    for x in [' '.join(d.get('letters') or []), *(x for _, x, _ in (d.get('map') or {}).get('toc') or [])]:
        if (i := (y := fold(x).replace(' ', '')).find(re.sub(r'\W+', '', fold(root)))) < 0: continue
        seen = True; got |= {number(m) for m in re.findall(r'^\W*(?:v(?:ol(?:ume)?)?\.?|book|band|#)?0*(\d{1,2})(?!\d)', y[i + len(re.sub(r'\W+', '', fold(root))):])}
    if seen and got - {want}: return res('unclear', f'picture book: its cover or contents say volume {min(got - {want}):g}, not {want:g}', 'other')
    rec = rec and bool({fold(w) for a in d.get('opf_au') or [] for w in RE_WORD.findall(a)} & au)
    if seen and (want in got or rec and (want == 1 or num in {split_number(ro)[1]})): return res('right', 'picture book: ' + ('title and volume on its cover or in its contents' if want in got else 'title on its cover, volume in its record'))
    return res('unclear', 'little text', 'open')


def title_words(t): return tuple(w for x in RE_WORD.findall(t) if (w := fold(x)) not in {'the', 'a', 'an', 'der', 'die', 'das', 'illustrated', 'annotated', 'edition'})


def other_work(b, x, shelf):
    """F1154: shelf = Hardcover's books of our author [{'id', 'title'}]. The title x is one of them, ours is another one of them -> its title, else ''. The main title alone counts from three words
    on ('Theory of Everything'); collections, a volume of our title and one book under both titles prove nothing."""
    def ids(t):
        full, main = title_words(plain_title(t)), title_words(title_parts(t)[1] if len(title_parts(t)) > 1 else plain_title(t))
        return {str(o['id']): o['title'] for o in shelf if o.get('id') and (y := str(o.get('title') or '')) and ((w := title_words(plain_title(y))) == full or len(main) >= 3 and main in (w, title_words(title_parts(y)[1] if len(title_parts(y)) > 1 else y)))}
    mine, its = ids(b['t']), ids(x)
    if not mine or not its or mine.keys() & its.keys() or any(RE_OMNIBUS.search(t) or '/' in t for t in its.values()): return ''
    return next(iter(its.values()))


def count(d, k):
    """How often the title stands anywhere in the text; of a digest only the titles asked before are known."""
    n = d['key'].count(k) if d.get('key') else d['asked'].get(k, 0); d.setdefault('asked', {})[k] = n; return n


def omnibus(b): return bool(RE_OMNIBUS.search(f"{b['t']} {b.get('sub') or ''}")) or '/' in b['t'] or any(re.search(r'\d\s*[-–]\s*\d', str(q)) for _, q in b['ser'])


def missing_parts(d, b, lib):
    """F1003: the parts an omnibus names in its title ('The Guns of Navarone/Force 10 from Navarone') or by its numbers (#1-3, 'Books 1-3': the titles of these volumes in
    the library) that no page, heading or HTML title of the file names - when at least one other part is named. -> [titles]."""
    by, parts = {}, [x.strip() for x in plain_title(b['t']).split('/')] if '/' in b['t'] else []
    if not parts and (m := next((m for x in [*(str(q) for _, q in b['ser']), f"{b['t']} {b.get('sub') or ''}"] if (m := re.search(r'(?<![\d.])(\d{1,2})\s*(?:[-–&]|to|bis|and|und)\s*(\d{1,2})(?![\d.])', x))), None)):
        lo, hi = int(m[1]), int(m[2])
        for n, _ in b['ser']:
            for o in lib.series.get(key(n), ()):
                for n2, q in o['ser']:
                    if key(n2) == key(n) and number(q) is not None and str(q) == f'{number(q):g}' and lo <= number(q) <= hi and split_number(o['t'])[1] is None: by.setdefault(number(q), plain_title(o['t']))
        parts = [by[q] for q in sorted(by)] if 0 < hi - lo < 12 and len(by) == hi - lo + 1 else []
    keys = {x: key(x) for x in parts}
    if len(parts) < 2 or any(len(k) < 4 for k in keys.values()): return []
    seen = d['firsts'] | {key(x) for x in d['heads']} | {key(x) for x in d['titles']}
    gone = [x for x, k in keys.items() if not any(k in s and len(s) <= len(k) + 40 for s in seen)]
    if by:   # titles of the library: a part may be printed under another one ('Northern Lights' = 'The Golden Compass') or as a picture - only its own names, all missing, prove it
        nms = {x: lib.names(next((o.get('d') for o in lib.titles.get(k, ()) if o.get('d')), ''), {fold(w) for a in b['au'] for w in RE_WORD.findall(a)}, b.get('lang') == 'German') for x, k in keys.items()}
        gone = [x for x in gone if len(own := nms[x] - set().union(*(n for y, n in nms.items() if y != x))) >= 3 and not any(d['caps'][w] for w in own) and not count(d, keys[x])]
    return gone if len(gone) < len(parts) else []


def by_line(d, who, mine):
    """The title page names our title and this other person as its writer: 'Aftermath / by William Frank Diedrich' or in one line. A copyright line alone may be the real name behind a pen name."""
    w = key(who)
    for pg in d['start'][:12]:
        for i, x in enumerate(pg[:60]):
            if re.search(r'(?i)©|\(c\)|copyright', x) or RE_CREDIT.search(x) or i and len(pg[i - 1]) < 90 and RE_CREDIT.search(pg[i - 1]): continue
            if any(key(x) in (k + 'by' + w, k + 'von' + w, k + w) for k in mine): return True
            if key(re.sub(r'(?i)^\W*(?:by|von)\b', '', x)) == w and any(key(' '.join(pg[a:b])) in mine for a in range(max(0, i - 3), i + 2) for b in range(a + 1, min(a + 5, len(pg) + 1)) if not a <= i < b): return True
    return False


RE_NO_RECORD = re.compile(r'(?i)\bworking title\b|^\W*(?:untitled|unknown|unbekannt)\b|\.(?:docx?|indd|pdf|epub|x?html?)\W*$')


def written3210(a, x):
    """Our surname a closes the other name x or its half before the comma, spaces aside: 'LeGuin' = 'Le Guin', 'Dagger, Ravens' = 'RavensDagger'; 'Harris' only begins 'Harrison'."""
    p = [key(y) for y in str(x).split(',')]; return any(y.endswith(a) for y in [*p, ''.join(p), ''.join(p[::-1]), *(fold(w) for w in RE_WORD.findall(str(x)))] if y)


def others3210(who, au, title=''):
    """F3210 ('The Pretenders', Cemetery Girl 1 by Charlaine Harris, held 'Pretenders' by Lisi Harrison): the persons the file's record names as authors, when none of them is ours -> their names, else [].
    92 of 5,592 records name nobody of ours and are right all the same: title and author swapped, a sharer's handle, a publisher, an address. A person has two words or more, and our name does not stand in the record's title."""
    o = surnames(au); W = lambda x: {fold(w) for w in RE_WORD.findall(str(x))}
    if not o or not who or o & W(title) or any(written3210(a, x) for a in o for x in who) or any(alike(a, w) for a in o for x in who for w in W(x)) or any(W(x) and W(x) <= W(' '.join(au)) for x in who): return []
    return [x for x in who if re.fullmatch(r"[^\W\d_][\w'’.\-]*(?:,?\s+[^\W\d_][\w'’.\-]*){1,3}", x) and not W(x) <= W(title) and not re.search(r'(?i)verlag|press\b|publish|books?\b|media\b|unknown|unbekannt|^sort|^admin', x)]


def their_book3210(b, who, rec, shelf, hid):
    """F3210: Hardcover has a book of this title by the person the file names, another one than ours (hid, else nothing is proven: it may be ours under a pen name) and without our author. shelf = that person's books. -> its title or ''."""
    if not hid: return ''
    T = {title_words(plain_title(x)) for x in (b['t'], rec) if x} - {()}; au = surnames(b['au']); W = lambda L: {fold(w) for a in L or [] for w in RE_WORD.findall(str(a))}
    return next((o['title'] for o in shelf or [] if o.get('title') and title_words(plain_title(o['title'])) in T and not au & W(o.get('authors')) and surnames([who]) & W(o.get('authors')) and str(o.get('id')) != str(hid)), '')


def record_volume3212(d, b):
    """F3212 ('Heroes of Last Resort: 4th Edition', The Other Guys 4, stood as volume 3): the volume the file's record names in its title AND in its description beside the name of the series, when both are the same one and not ours -> number or None. Under our own title a number is another count of the same book ('Siege of Darkness', Legacy of the Drow 3 = Legend of Drizzt 9), unless our title or folder counts by editions."""
    ours = {number(q) for _, q in b['ser']} - {None}; ed = lambda x: {number(m[1]) for m in re.finditer(r'(?i)\b(\d{1,2})(?:st|nd|rd|th) edition\b', x or '')}; ro = d.get('opf') or ''
    if len(ours) != 1 or omnibus({**b, 'sub': ''}): return None
    bare_ = key(re.sub(rf'(?i)\W*\b{_L}\W{{0,3}}{_N}(?!\w).*', '', re.sub(r'\s*[(\[][^()\[\]]*[)\]]', '', ro))); full = key(plain_title(b['t']))
    t = {q for q in labels(ro).values() if q is not None and not ((bare_ == full or len(full) >= 5 and full in key(ro)) and full not in {key(n) for n, _ in b['ser']})} or (ed(ro) if ed(f"{b['t']} {b.get('sub') or ''} {b.get('folder') or ''}") == ours else set())   # an edition counts only where the series is counted by editions
    S = [x for x in ({fold(w) for w in RE_WORD.findall(n)} - {'the', 'a', 'an', 'series'} for n, _ in b['ser']) if x]
    W = lambda x: [fold(w) for w in RE_WORD.findall(x)]
    at = lambda x, m, s: re.match(r'(?i)\W*(?:in|of)\b', x[m.end():]) and s <= set(W(re.split(r'[,.;:(]', x[m.end():])[0])[1:len(s) + 4]) or s <= set(W(re.split(r'[.;:)]', x[:m.start()])[-1])[-len(s) - 1:])   # 'book 4 in the Pier Folk series', 'Pier Folk, Book 4'
    says = {number(m[1]) for x in d.get('opf_d') or [] for m in re.finditer(rf'(?i)\b{_L}\W{{0,3}}{_N}(?!\w)', x) if any(at(x, m, s) for s in S)}
    own = {q for x in (b['t'], b.get('sub'), b.get('folder')) for q in labels(x or '').values() if q is not None}   # 'Ascendance of a Bookworm: Part 5, Volume 5' is volume 26 of the series: both counts are ours
    return next(iter(t)) if len(t) == 1 and t == says and not t & (ours | own) else None


def record(d, b, mine, sib):
    """F1133: what the file's own record (title and authors of the OPF) says: ('ours', title), ('other', title) = another volume of the series, ('', '') = nothing. A record that has only the name of the
    series, a file name, a working title or somebody else as the author proves nothing. Title and author may be swapped, 'Artemis Fowl 03, Eternity Code 0786856289' is a title too."""
    au, who = surnames(b['au']), d.get('opf_au') or []; ser = {key(n) for n, _ in b['ser']}; root, num = split_number(b['t'])
    for t, a in ((d.get('opf') or '', ' '.join(who)), (' '.join(who), d.get('opf') or '')):
        aw = {fold(w) for w in RE_WORD.findall(a)}
        if not t or RE_NO_RECORD.search(t) or not (aw & au or any(alike(x, y) for x in aw for y in au)): continue
        t = re.sub(r'\b\d[\d-]{8,}[\dXx]\b', ' ', t).strip(); k1, k2 = key(t), key(re.sub(r'[(\[][^()\[\]]*[)\]]', ' ', t))
        nums = {q for q in volume_numbers({'places': [(('title', 1), k1, t), (('title', 1), k2, re.sub(r'\s*[(\[][^()\[\]]*[)\]]\s*', ' ', t))]}, {n for n, _ in b['ser']} | ({root} if num is not None else set()))}
        full = key(plain_title(b['t']))
        if len(full) >= 5 and full not in ser and (has(full, k1) or has(full, k2)): return 'ours', t
        ours = {num, *(number(q) for _, q in b['ser'])} - {None}
        if nums and ours: return ('ours', t) if nums & ours else ('other', t)
        if num is not None: return ('ours', t) if any(num == n and key(r) == key(root) for r, n in [split_number(t)]) else ('', '')
        if any(len(k) >= 5 and k not in ser and (has(k, k1) or has(k, k2)) for k in mine) or k1 in mine and k1 not in ser: return 'ours', t
        for k, o in sib.items():
            if k in (k1, k2) or len(k) >= 8 and (has(k, k1) or has(k, k2)): return 'other', t
    return '', ''


def title_page(d, au, lists, test):
    """F1133: a real title page: the title alone on one line (or on up to four in a row), one of its authors on a line of his own beside it. Not a sentence, a motto or a line of contents."""
    who = surnames(au); seen = 0
    def name(x): W = [fold(w) for w in RE_WORD.findall(x)]; return len(W) <= 7 and bool(who & set(W)) and x[-1:] not in '.,;:?!…' and not re.search('[“”‘"„»«]', x)
    for p, pg in enumerate(d['start'][:12]):
        if seen > 90: break
        if p not in lists:
            for i in range(min(len(pg), 60)):
                for n in range(1, 5):
                    x = re.split(r'(?i)\W*(?:copyright\b|©|\(c\))', ' '.join(pg[i:i + n]))[0].strip()
                    if i + n > len(pg) or not x or len(x) > 120 or x[0] in '—–-“‘"„»«' or not test(key(x), x): continue
                    if any(name(y) and test(key(y), y) is False for y in [*pg[max(0, i - 3):i], *pg[i + n:i + n + 4]]): return True
        seen += len(pg)
    return False


def _title_page(k, d, b, lists):
    """The line is a title page: among the first 60 lines, with the author, a copyright or 'a novel' within 6 lines - not one line of a table of contents."""
    au, seen = surnames(b['au']), 0
    for p, pg in enumerate(d['start'][:12]):
        for i in range(len(pg[:200])):
            if seen + i > 90 or p in lists: break
            if any(key(RE_OF.sub('', ' '.join(pg[i:i + n]))).startswith(k) for n in range(1, 5)):
                near = ' '.join(pg[max(0, i - 4):i + 8])
                if {fold(w) for w in RE_WORD.findall(near)} & au or re.search(r'(?i)©|copyright|\ba novel\b|\bby\b', near): return True
        seen += len(pg)
    return False


# ---------------------------------------------------------------- F1003 - F1006: which files, when, and what becomes of the result
def pack(d):
    """What a later judgement needs of the text (a new book gets its description only in its first runs) - about 30 kB. Not everything is in it (an author named once, a new
    title in the text): 'wrong' from a digest is only a reason to read the file again (Check.new)."""
    c = {w: n for w, n in d['caps'].items() if n >= (1 if d['n'] < 20000 else 2)}
    x = {'titles': d['titles'].most_common(40), 'start': [[y[:200] for y in p[:80]] for p in d['start'][:14]], 'heads': d['heads'][:150], 'isbn': sorted(d['isbn']), 'firsts': sorted(d['firsts'])[:400],
         'caps': c, 'words': {w: d['words'][w] for w in c}, 'n': d['n'], 'docs': d['docs'], 'asked': d.get('asked') or {}, **({'inside': {f'{float(q):g}': n for q, n in d['inside'].items()}} if d.get('inside') is not None else {}), **({'fan': d['fan']} if 'fan' in d else {}), 'opf': d.get('opf'), 'opf_au': d.get('opf_au') or [], **{q: d[q] for q in ('says', 'prints', 'edge', 'pics', 'letters', 'opf_d') if q in d}, **({'map': d['map']} if d.get('map') else {})}
    return base64.b64encode(zlib.compress(json.dumps(x, ensure_ascii=False).encode(), 9)).decode()


def unpack(t):
    d = json.loads(zlib.decompress(base64.b64decode(t)))
    return {**d, 'titles': Counter(dict(d['titles'])), 'isbn': set(d['isbn']), 'firsts': set(d['firsts']), 'caps': Counter(d['caps']), 'words': Counter(d['words']), 'key': ''}


def fetch(A, iid, size=0):
    """The e-book file through ABS (no library mount): small files whole, big ones in ranges."""
    url = f"{A.ABS_URL}/api/items/{iid}/ebook"
    def ask(rng=None):
        r = A.abs_session.get(url, timeout=120, **({'headers': {'Range': rng}, 'stream': True} if rng else {}))
        if r.status_code not in (200, 206): r.close(); raise IOError(f'ABS answers {r.status_code}')
        return r
    if size <= WHOLE: return io.BytesIO(ask().content)
    r = ask('bytes=0-0')
    m = re.search(r'/(\d+)$', r.headers.get('Content-Range') or '') if r.status_code == 206 else None; r.close()
    if not m:
        if size > MAX_FILE: raise Unreadable(f'{size // 1_000_000} MB: too big to check')
        return io.BytesIO(ask().content)
    def part(a, b):
        with ask(f'bytes={a}-{b}') as x:
            if x.status_code != 206: raise IOError('no ranges')
            return x.content
    return Remote(part, int(m[1]))


def fan_reason(s): return ('fan translation instead of the official English edition' if s[0] != 'web' else 'put together from web pages (EpubPress), not the official English edition') + f": '{s[1]}'"


def book_of(A, E, lid, it, twin=None):
    m = (it.get('media') or {}).get('metadata') or {}; plain = lambda t: A._plain_text(A.strip_rating_block(t or ''))
    parts = str(it.get('path') or '').rstrip('/').split('/')
    return {'id': it['id'], 't': str(m.get('title') or ''), 'sub': m.get('subtitle') or '', 'ser': [(n, q) for n, q in A.split_series_name(m.get('seriesName') or '', E.lib_series_names732(lid))],
            'au': E.author_list732(m.get('authorName')), 'd': plain(m.get('description')), 'lang': m.get('language') or '', 'isbn': m.get('isbn'), 'tw': plain(((twin.get('media') or {}).get('metadata') or {}).get('description')) if twin else '',
            'folder': E.folder_title854(it).replace('_', ' ') if twin is not False and len(parts) > 2 else '', 'dur': float((it.get('media') or {}).get('duration') or 0)}


def meta_sig(b): return hashlib.md5('|'.join(str(b[k]) for k in ('t', 'sub', 'ser', 'au', 'd', 'tw', 'lang', 'isbn', 'folder')).encode()).hexdigest()[:10] + f':{VERSION}.{JUDGE}'


BRANDS2973 = 1         # F2973: right files without a digest whose title is '<franchise>: X' are read once more under a new number (F2870 knows them only from the file)


RECORD3210 = 1         # F3210 / F3212: 'right' files whose record names another person, and the 'unclear' ones, are read once more under a new number


def work_sig(): return f'{VERSION}.{SEVERAL}.{YI.VERSION}.{JUDGE}.{WORDS}.{YI.NAMES}.{BRANDS2973}.{RECORD3210}'   # F1494: a repaired rule: the night job looks once for what has no digest (due())


def open_work(st):
    """For the web UI: does the pass over the old books have something to read tonight? (state) A new version of the rules: yes, until a pass has counted."""
    o = (st or {}).get('open') or {}
    return MODE == 'auto' and bool(PER_NIGHT) and (o.get('v') != work_sig() or o.get('n', 0) > 0 and o.get('full') != time.strftime('%Y-%m-%d'))


def night(now=None): return 2 <= time.localtime(now).tm_hour < 5


class Check:
    """One run. new() before the wrong-file orders of ebook_meta.run_task, orders() -> the orders, stock() at its end."""
    def __init__(self, A, E, ebooks, audio, dry):
        self.A, self.E, self.dry, self.path = A, E, dry or A.DRY_RUN, os.path.join(A.SCRIPT_DIR, FILE)
        self.st = A.rw_json(self.path, track=False) or {}; self.books = self.st.setdefault('books', {}); self.tries = self.st.setdefault('tries', {}); self.lib = None; self.gone = self.room = 0; self.changed = self.old = False; self.fails = 0; self.asked_ = [time.time(), False]; self.count = Counter(); self.found = {}  # F1131: {key: what the file read in this run says about ABS's ISBN and description}
        self.heard_ = None; self.audio, self.items = audio, {f"{l_}_{it['id']}": (l_, it) for l_, it in ebooks if not it.get('isMissing') and str((it.get('media') or {}).get('ebookFormat') or 'epub').lower() == 'epub'}

    @staticmethod
    def sig(it): return [it.get('size'), it.get('mtimeMs')]

    def book(self, k):
        l_, it = self.items[k]; tw = self.E._AUDIO_BY750.get(('__folder__', self.E.folder_key739(it.get('path'))))
        return book_of(self.A, self.E, l_, it, tw[1] if tw else None)

    def library(self):
        if self.lib is None: self.lib = Library([book_of(self.A, self.E, l_, it, False) for l_, it in [*self.items.values(), *self.audio]]); self.kept()
        return self.lib

    def kept(self):
        """F1540: titles that are certainly books though the library does not have them: the gap list of the series and the kept Hardcover answers. No request; without them only the library counts."""
        B = []
        try: B += [{'id': f"gap {x.get('asin') or x.get('title')}", 't': str(x.get('title') or ''), 'sub': '', 'ser': [(g['series'], x.get('num'))], 'au': self.E.author_list732(x.get('author') or g.get('author'))} for g in (self.A.rw_json(os.path.join(self.A.REPORT_DIR, 'missing_in_series.json'), track=False) or {}).get('series') or [] for x in g.get('missing') or []]
        except Exception as x: logging.debug(f"Gap list not read ({type(x).__name__}: {x})")
        try:
            for k, (_, v) in list(self.E.answers1044().items()):   # expired ones too: a book stays a book, the verdict does not change with the age of the answer
                if not k.startswith('aut871:'): continue
                try: y = json.loads(zlib.decompress(v)).get('b') or []
                except Exception: continue   # one broken answer hides no other
                if len(y) == 2 and y[0]: B.append({'id': k, 't': str(y[0]), 'sub': '', 'ser': [], 'au': [str(a) for a in y[1] or []]})
        except Exception as x: logging.debug(f"Kept Hardcover answers not read ({type(x).__name__}: {x})")
        for b in B:
            for a in surnames(b['au']): self.lib.more.setdefault(a, []).append(b)

    def shelf(self, b):
        """Hardcover's books of the author, None when it did not answer. One request, only for a file that passed all the other conditions of F1154."""
        if not getattr(self.A, 'HARDCOVER_ENABLED', False): return None
        try: return self.E.shelf762('a', [v for a in b['au'][:2] for v in self.E.name_forms762(a)]) or None
        except Exception as x: logging.info(f"   📕 '{b['t']}': the author's books not asked ({type(x).__name__}: {x})"); return None

    def joined3333(self, k, b, x):
        """F3333: does anything we know join our author and this person (a pen name, two who write together)? The library, the kept Hardcover answers, the aliases of authors_meta, last Hardcover's books of that person
        (one request): our own book among them, or one of this title that names ours. -> True / False. None = nobody can say: Hardcover is off, did not answer, or knows no book of that person (review: an empty answer is what a pen name's missing record or another
        spelling looks like, too). A name printed in capitals is asked in normal ones as well."""
        M = __import__('authors_meta'); A, E = self.A, self.E; one = lambda n, L: any(M.same_name(str(n), str(y)) for y in L or []); both = lambda L: one(x, L) and any(one(a, L) for a in b['au'])
        if any(both(E.author_list732(((it.get('media') or {}).get('metadata') or {}).get('authorName'))) for _, it in [*self.items.values(), *self.audio]): return True
        lib = self.library()
        if any(both(o['au']) for a in surnames(b['au']) for o in lib.more.get(a, [])): return True
        J = lambda f: d if isinstance(d := A.rw_json(os.path.join(A.SCRIPT_DIR, f), track=False), dict) else {}
        if any(isinstance(L, list) and both(L) for L in J('co_authors889.json').values()): return True
        c = J('author_meta_cache.json'); R = [r for v in (c.get('hc') or {}).values() for r in (v or {}).get('a') or [] if isinstance(r, dict)]; own = {}
        for r in R: own.setdefault(r.get('canon') or r.get('id'), []).extend([r.get('name'), *(r.get('alt') or [])])
        if any(both(L) for L in own.values()) or any(both([*(v.get('lab') or []), *(v.get('n') or [])]) for v in (c.get('wdp') or {}).values() if isinstance(v, dict)): return True
        if not getattr(A, 'HARDCOVER_ENABLED', False): return None
        q = sorted({f for n in (x, __import__('abs_series').caps_name_fix(x)) if n for f in E.name_forms762(n)})
        try: shelf = E.shelf762('a', q)
        except Exception as y: logging.info(f"   📕 '{b['t']}': the books of {x} not asked ({type(y).__name__}: {y})"); return None
        if not any(one(x, o.get('authors')) for o in shelf or []): return None
        hid = str((A.HC_CACHE.get(k) or {}).get('id') or '-'); full = title_words(plain_title(b['t']))
        return any(str(o.get('id')) == hid or both(o.get('authors')) or title_words(plain_title(str(o.get('title') or ''))) == full and any(one(a, o.get('authors')) for a in b['au']) for o in shelf)

    def file(self, it):
        """[size, time] of the e-book file itself: the time of the folder also changes when the mover or a cover touches it."""
        try: f = (self.E.full(it['id'])['media'].get('ebookFile') or {}).get('metadata') or {}; return [f['size'], f.get('mtimeMs')]
        except Exception: return None

    def verdict(self, k, d):
        l_, it = self.items[k]; b = self.book(k)
        if d.get('cover') and 'letters' not in d:   # F1634
            try: d['letters'] = [x[0] for x in (__import__('cover_text').examine(d.pop('cover')) or {}).get('x') or [] if x[1] >= 50][:40]
            except Exception as x: logging.debug(f"   📕 Cover of the picture book '{b['t']}' not read ({type(x).__name__}: {x})")
        r = judge(d, b, self.library()); e = self.books[k]; asked = True; was = e.get('v'), bool(e.get('many'))
        if r['v'] == 'unclear' and (x := r['ev'].get('work')):   # F1154 ('The Universe in a Nutshell' held 'The Theory of Everything' under a record that names ours)
            shelf = self.shelf(b)
            if shelf is None: asked = False
            elif t := other_work(b, x, shelf): r = {**r, 'v': 'wrong', 'why': f"the pages are headed '{x[:80]}', another work of the author ('{t[:80]}' at Hardcover); this book's title is nowhere in the text"}
        if r['v'] == 'unclear' and (x := r['ev'].get('by')):   # F3210
            E_ = self.E; shelf = None; hid_ = (self.A.HC_CACHE.get(k) or {}).get('id')
            if hid_ and getattr(self.A, 'HARDCOVER_ENABLED', False):   # no book of ours known yet (a new import): judged again with its description
                try: shelf = E_.shelf762('a', E_.name_forms762(' '.join(y.strip() for y in x.split(',')[::-1]))) or None
                except Exception as y: logging.info(f"   📕 '{b['t']}': the books of {x} not asked ({type(y).__name__}: {y})")
            if shelf is None: asked = False
            elif t := their_book3210(b, x, d.get('opf'), shelf, hid_): r = {**r, 'v': 'wrong', 'why': f"its record and its text name {x} as the author, and Hardcover has '{t[:80]}' by {x}; our author is nowhere in it"}
        if r['v'] != 'wrong' and (x := r['ev'].get('pen')):   # F3333
            j_ = self.joined3333(k, b, x)
            if j_ is None: asked = False
            elif not j_: r = {**r, 'v': 'wrong', 'why': f"another book of this name: its title page and its copyright line name {x} alone; our author is nowhere in it"}
        for x in ('why', 'miss', 'dg', 'bad', 'f', 'many', 'mf', 'mw', 'kind', 'size', 'df'): e.pop(x, None)
        h_, n_ = map(int, str(r['ev'].get('names') or '0/0').split('/')); self.found[k] = {'isbn': bool(r['ev'].get('isbn')), 'names': h_ >= 3 and h_ >= 0.2 * n_ or h_ >= 2 and h_ >= 0.34 * n_} if not r['ev'].get('several') else {'isbn': False, 'names': False}   # F1290: a collection proves neither
        e.update(v=r['v'], m=meta_sig(b), tv=1, bj=BRANDS2973, rv=RECORD3210); e.pop('o', None); e.pop('tt', None); e.pop('ta', None)
        if r['v'] != 'wrong' and not r.get('many') and (x := article3544(d, b)) is not None: e['ta'] = x   # F3544
        if r['v'] != 'wrong' and not r.get('many') and (x := file_title2890(d, b, self.library())): e['tt'] = x   # F2890: final_check writes it
        if d.get('opf') is not None: e['o'] = 1   # its record is known
        self.fan(e, d)
        if 'map' in d: e['mv'] = SEVERAL   # F1290: looked for
        e.pop('mj', None)
        if r.get('many'): e.update(many=r['why'][:300], mj=JUDGE)   # F1494: by which rule
        if 'imp' in d: self.imprint(e, d, b)
        if r['v'] != 'right': e['why'] = r['why'][:300]
        if r['v'] == 'unclear' and not r.get('many'):   # F1633: no order and no entry of the review list (nobody has to do anything): 'kind', one line in the log, the list in reports/ebook_text_findings.txt
            e['kind'] = r.get('kind') or 'open'
            if was[0] != 'unclear': logging.info(f"   📕 '{b['t']}': the text does not prove the book ({KINDS[e['kind']]}), noted, no download - {e['why']}")
        if d.get('cut'): e.pop('nw', None); r.pop('size', None)   # F2221 review: read in part only: these words say nothing about its length (words() asks for the whole text, three times)
        else: e['nw'] = d['n']
        if r.get('size'): e['size'] = r['size'][:200]; logging.info(f"   📕 '{b['t']}': right ({r['why']}), but {r['size']}")
        if r['v'] != 'wrong' and not e.get('part'): e.pop('hold', None)
        if r['v'] != 'wrong' and omnibus(b) and (d.get('firsts')) and (x := missing_parts(d, b, self.library())): e['miss'] = x[:12]
        if r['v'] == 'wrong' or r.get('many') or self.recent(it, 14 * 24) and r['v'] == 'unclear' or (it.get('addedAt') or 0) > (time.time() - 14 * 86400) * 1000 and may_hold_several(d) or not asked and e.get('ht', 0) < 3: e['dg'] = pack(d)   # F1290: the entry may still be renamed from the collection to its first volume
        if not asked and e.get('ht', 0) < 3: e.update(m='', w=int(time.time()), ht=e.get('ht', 0) + 1)   # Hardcover did not answer: tomorrow again, three times
        self.changed = True
        if r['v'] == 'wrong' and (p := e.get('p')) and p not in (t := self.tries.setdefault(it.get('path') or k, [])): t.append(p); del t[:-10]   # by folder: a new file may come as a new item
        if r['v'] == 'right': self.tries.pop(it.get('path') or k, None)
        if r['v'] == 'unclear' and e.get('p') in (t := self.tries.get(it.get('path') or k) or []): t.remove(e['p'])   # F1133: the old rule was wrong about it
        if r['v'] == 'wrong': logging.warning(f"   📕 '{b['t']}': wrong {'file' if r['ev'].get('several') else 'text'} - {r['why']}")
        logging.debug(f"   📕 text of '{b['t']}': {r['v']} ({r['why']}) {r['ev']}")
        if self.old and (it.get('addedAt') or 0) <= (time.time() - NEW_H * 3600) * 1000 and (r['v'] == 'wrong' != was[0] or r.get('many') and not was[1]): self.finding(k, e, b, was[0])
        return r

    def finding(self, k, e, b, was):
        """F1290: the pass over the old books found something: noted for the summary of the night; from the STOCK_ORDERS-th wrong file in 24 hours on no order (a faulty rule would load hundreds of books)."""
        o = 'question'
        if bad := e.get('part') or e['v'] == 'wrong' and e['why']:   # F2221
            n = sum(x.get('o') == 'ordered' and x.get('k') != k and x.get('t', 0) > time.time() - 86400 for x in self.st.get('finds') or [])
            o = 'noted' if brake.order(self.A, k, *RULE.split('|'), n, STOCK_ORDERS, f"'{b['t'][:60]}': {bad[:120]}") else 'ordered'
        if o == 'noted': e['hold'] = 1
        else: e.pop('hold', None)
        self.st['finds'] = [x for x in self.st.get('finds') or [] if x.get('k') != k and x.get('t', 0) > time.time() - FINDINGS_DAYS * 86400][-499:] + [{'t': int(time.time()), 'k': k, 'n': b['t'][:120], 'au': ', '.join(b['au'])[:80], 'was': was, 'o': o, 'why': e.get('part') or e.get('why') or e.get('many') or ''}]

    def withdraw(self, k, r, m=''):
        """F1494 (2026-12-25, 4 of the first 5 finds were false): the same file, judged by the repaired rule, is no find any more: its order no longer counts for the brake, the summary says so. An order that is only a question now stays in the summary as one.
        m = the find's old signature: only a find of older rules (JUDGE) may open the brake (`room`), not one that goes because of a new description: else a faulty rule got eight more orders on every day one of its finds went."""
        for x in self.st.get('finds') or []:
            if x.get('k') != k or x['o'] not in ('ordered', 'noted', 'question') or r['v'] == 'wrong' or r.get('many') and x['o'] == 'question': continue
            self.room += x['o'] != 'question' and str(m).split(':')[-1] != f'{VERSION}.{JUDGE}'; self.gone += 1; self.changed = True; was, x['o'] = x['why'], 'question' if r.get('many') else 'withdrawn'
            logging.info(f"   📕 '{x['n']}': withdrawn, {'only a question' if r.get('many') else 'no wrong file'} by the rules of today (was: {was})")

    def rebrake(self):
        """F1494: withdrawn orders leave room under STOCK_ORDERS: the hold of the brake ends (not one you have answered) and the held finds that still stand by the rules of today are ordered, what is too much is held anew.
        One not judged again yet (NEW_SEC) waits for the next run ('again')."""
        if self.dry or not self.room and not self.st.get('again'): return
        try:
            A = self.A; brake.begin(A)
            with A.IO_LOCK:
                h = brake.RUN.held.get(RULE) or {}; dec = A.rw_json(os.path.join(A.SCRIPT_DIR, 'review_decisions.json'), track=False) or {}
                if self.room and 'wave' in h and sum(x.get('o') == 'ordered' and x.get('t', 0) > time.time() - 86400 for x in self.st.get('finds') or []) < STOCK_ORDERS and f"{brake.KIND}|{brake.entry_key(RULE)}|{h['wave']}" not in dec:
                    for q, v in brake._load(A)[0].items(): brake.RUN.held.setdefault(q, v)   # another process may have added one
                    del brake.RUN.held[RULE]; brake._save(A, True); self.st['again'] = 1; self.changed = True
            if not self.st.get('again'): return
            if 'wave' in (brake.RUN.held.get(RULE) or {}): self.st.pop('again'); self.changed = True; return   # the limit is reached again: the rest is held as before
            was = {x['k']: x.get('was') for x in self.st.get('finds') or []}; held = sorted((k for k, e in self.books.items() if e.get('hold') and e.get('v') == 'wrong' and k in self.items), key=lambda k: -(self.items[k][1].get('addedAt') or 0))
            ready = [k for k in held if self.books[k].get('m') == meta_sig(self.book(k))]
            if ready or not held: self.changed = True
            if ready: logging.info(f"   📕 Finds withdrawn, the brake is open again: {len(ready)} held finds are looked at anew")
            for k in ready: self.finding(k, self.books[k], self.book(k), was.get(k, 'right'))
            if len(ready) == len(held): self.st.pop('again', None)
        except Exception as x: logging.warning(f"   📕 The brake of the text check was not renewed ({type(x).__name__}: {x})")

    def summary(self, since):
        """The findings of the pass, in the log and in reports/ebook_text_findings.txt (14 days, newest night first): to be looked through by a person."""
        F = sorted(self.st.get('finds') or [], key=lambda x: (time.strftime('%Y-%m-%d', time.localtime(x['t'])), {'ordered': 2, 'noted': 1}.get(x['o'], 0), x['t']), reverse=True)
        says = {'ordered': 'ORDERED (another file is loaded)', 'noted': 'NOTED ONLY (no order: too many in one night)', 'question': 'QUESTION (only probable, no order)', 'withdrawn': 'WITHDRAWN (a repaired rule finds no other book in it, no order)'}
        L = [f"{time.strftime('%Y-%m-%d %H:%M', time.localtime(x['t']))}  {says.get(x['o'], x['o'])}\n    {x['n']} - {x['au']}\n    {x['why']}\n    id {x['k'].split('_', 1)[-1]}\n" for x in F]
        now = [x for x in F if x['t'] >= since and x['o'] != 'withdrawn']
        if now: logging.warning(f"📕 Old e-books with a doubtful file, found in this pass: {len(now)} (all in reports/{FINDINGS})\n" + '\n'.join(f"      {x['o']}: '{x['n']}' [{x['k'].split('_', 1)[-1]}]: {x['why']}" for x in now))
        d = getattr(self.A, 'REPORT_DIR', None) or os.path.join(self.A.SCRIPT_DIR, 'reports'); p = os.path.join(d, FINDINGS); text = 'Pass over the e-books of the library: files that do not hold the book they are entered as\n\n' + '\n'.join(L)
        if N := sorted((e.get('kind') or 'open', str(((self.items[k][1].get('media') or {}).get('metadata') or {}).get('title')), k, e.get('why') or '') for k, e in self.books.items() if k in self.items and e.get('v') == 'unclear' and not e.get('many')) + sorted((LENGTHS[e['lk']], str(((self.items[k][1].get('media') or {}).get('metadata') or {}).get('title')), k, e['len']) for k, e in self.books.items() if k in self.items and e.get('v') == 'right' and e.get('len') and not e.get('part')) + sorted(('right, but', str(((self.items[k][1].get('media') or {}).get('metadata') or {}).get('title')), k, e['size']) for k, e in self.books.items() if k in self.items and e.get('v') == 'right' and e.get('size') and not ((e.get('len') or e.get('la')) and ' h: ' in e['size'])):   # F1633 / F2220
            L = L or N; text += f"\n\nNot proven by their text or of an odd length, no order, nothing to do ({len(N)})\n\n" + '\n'.join(f"{KINDS.get(q, q)}\n    {t}\n    {w}\n    id {k.split('_', 1)[-1]}\n" for q, t, k, w in N)
        try:
            if self.dry or not L and not os.path.exists(p) or os.path.exists(p) and open(p, encoding='utf-8').read() == text: return
            os.makedirs(d, exist_ok=True)
            with open(p + '.tmp', 'w', encoding='utf-8') as h: h.write(text)
            os.replace(p + '.tmp', p)
        except OSError as x: logging.warning(f"   📕 {FINDINGS} not written ({x})")

    @staticmethod
    def imprint(e, d, b):
        """F1107: the years of the imprint beside the verdict ('yv' = read with this version, 'yr' only when there are any)."""
        for x in ('yr', 'yf', 'yw'): e.pop(x, None)
        e['yv'] = YI.VERSION
        try: yr = YI.years(d['imp'], b['au'])
        except Exception as x: yr = {}; logging.warning(f"   📕 '{b['t']}': imprint not understood ({type(x).__name__}: {x})")
        if yr: e['yr'] = yr
        e['nv'], e['nd'] = YI.NAMES, 1   # F3257; F2530: the houses and numbers the page names
        for x in ('np', 'ni', 'hf', 'hw', 'ne'): e.pop(x, None)
        if d.get('imp_off'): e['ne'] = 1   # F3335: the page was not read (to the end): that it names no number proves nothing
        try:
            h, n = YI.names(d['imp']); n += [[y, 'r'] for x in d.get('ids') or [] if (y := _isbn13(x))]
            e.update({x: v for x, v in (('np', h), ('ni', n)) if v})
        except Exception as x: e['ne'] = 1; logging.warning(f"   📕 '{b['t']}': copyright page not understood ({type(x).__name__}: {x})")

    @staticmethod
    def fan(e, d):
        """F1153: ['fan' / 'web', line] beside the verdict; a digest from before says nothing about it."""
        if 'fan' in d: e.pop('fan', None)
        if d.get('fan'): e['fan'] = [str(x)[:200] for x in d['fan']]
        if 'fan' in d: e['fv'] = 1   # looked for

    def translated(self):
        """The keys of the e-books of light novel series: publisher, genre or tag of one volume counts for the whole series."""
        md = lambda it: (it.get('media') or {}).get('metadata') or {}; ser, out = {}, set()
        for k, (l_, it) in self.items.items():
            m = md(it); s = ser[k] = [key(n) for n, _ in self.A.split_series_name(m.get('seriesName') or '', self.E.lib_series_names732(l_))] if m.get('seriesName') else []
            if RE_LN_HOUSE.search(str(m.get('publisher') or '')) or any('light novel' in str(g).lower() for g in [*(m.get('genres') or []), *((it.get('media') or {}).get('tags') or [])]): out |= {k, *(('s', x) for x in s)}
        return {k for k in self.items if k in out or any(('s', x) in out for x in ser[k])}

    def fans(self, now_iso=''):
        """F1153: {key: order 'ebook_fan_edition'} for review.json. The book itself is the right one: nothing else about it changes. An entry stays until its file is another one (also one put into
        the file by hand for a book judged before F1153: 'p' = [size, ...] of the e-book file) or the file was read again without the sign; 'ignore' / lock_all on the book takes it away."""
        old = self.A.rw_json(os.path.join(self.A.SCRIPT_DIR, FAN_FILE), track=False) or {}; out = {}; ln = None
        for k, (l_, it) in self.items.items():
            e = self.books.get(k) or {}; o = old.get(k); m = (it.get('media') or {}).get('metadata') or {}; s = e.get('fan')
            if MODE == 'off' or not s and not o or e.get('v') == 'wrong': continue
            if e.get('s') not in (None, self.sig(it)): continue   # another file, not read yet
            if not s:
                if (e.get('p') or [None])[0] != (o.get('p') or [0])[0] or e.get('fv'): continue
                out[k] = o; continue
            if s[0] != 'fan':
                if ln is None: ln = self.translated()
                if k not in ln: continue   # a web serial saved from its author's own site, a story about a translator
            if 'lock_all' in __import__('abs_series').expand_locks({t.strip() for t in it['media'].get('tags') or [] if isinstance(t, str)}) or (self.A.OVERRIDES.get(k) or {}).get('ignore'): continue
            t = self.st.setdefault('fan_tries', {}).setdefault(it.get('path') or k, [])   # the chain has brought fan copies only: there may be no official edition
            if e.get('p') and e['p'] not in t:
                t.append(e['p']); del t[:-10]; self.changed = True
                if len(t) == MAX_TRIES + 1: logging.warning(f"   📕 '{m.get('title')}': already the {len(t)}. fan translation, no further download")
            if len(t) > MAX_TRIES: continue
            out[k] = {'item_id': it['id'], 'title': m.get('title'), 'authors': [a for a in str(m.get('authorName') or '').split(', ') if a], 'path': it.get('path'), 'media': 'ebook', 'kind': 'ebook_fan_edition',
                      'since': (o or {}).get('since') or now_iso, 'p': e.get('p'), 'reason': fan_reason(s)}
        if out != old:
            for k in out.keys() - old.keys(): logging.info(f"   📕 '{out[k]['title']}': {out[k]['reason']} -> listed for the chain")
            if not self.dry: self.A.rw_json(os.path.join(self.A.SCRIPT_DIR, FAN_FILE), out)
        if self.changed: self.save()
        return out

    @staticmethod
    def recent(it, hours=NEW_H): return max(it.get('addedAt') or 0, it.get('mtimeMs') or 0) > (time.time() - hours * 3600) * 1000

    def look(self, k):
        """Reads one file. A file ABS did not deliver is asked again after a day, three times."""
        l_, it = self.items[k]; old = self.books.get(k) or {}; p = self.file(it)
        if p and old.get('p') == p and 'v' in old and (old.get('ver') == VERSION and old.get('o') or old['v'] in ('right', 'unreadable')) and self.due(k) not in ('years', 'several', 'names', 'words') and not (old['v'] == 'unclear' and 'tv' not in old): old['s'] = self.sig(it); self.changed = True; return   # only the folder was touched
        if self.due(k) == 'words': return self.words(k, it, old, p)
        if self.due(k) == 'names': return self.names(k, it, old, p)
        if self.due(k) in ('years', 'several'): return self.look_again(k, it, old, p, self.due(k) == 'years')
        e = self.books[k] = {'s': self.sig(it), 'p': p, 'ver': VERSION}; self.changed = True; self.count['read'] += 1
        try:
            f = fetch(self.A, it['id'], (p or [it.get('size') or 0])[0])
            d = read(f)
        except Unreadable as x: e.update(v='unreadable', bad=str(x)[:200]); logging.info(f"   📕 '{self.book(k)['t']}': {x}"); return
        except Exception as x: self.fails += 1; e.update(f=(old.get('f') or 0) + 1, w=int(time.time())); logging.info(f"   📕 '{self.book(k)['t']}': file not read ({type(x).__name__}: {x})"); return
        self.fails = 0; self.verdict(k, d)

    def look_again(self, k, it, e, p, years):
        """F1107 / F1290 / F1154: a file judged by older rules, read once more: ONE read for its imprint and for a new verdict by all rules of today (a book once 'right' was never asked again: 'The Universe
        in a Nutshell' was one). Not delivered, cut off on the way or a fault: the old verdict stays; three tries."""
        self.changed = True; self.count['read'] += 1; f, w = ('yf', 'yw') if years else ('mf', 'mw'); d = None
        try:
            d = read(fetch(self.A, it['id'], (p or [it.get('size') or 0])[0])); self.fails = 0
            if not d['cut']: m = e.get('m'); self.withdraw(k, self.verdict(k, d), m)
            else: self.imprint(e, d, self.book(k)); self.fan(e, d); e.update(mv=SEVERAL, bj=BRANDS2973, rv=RECORD3210, **({'mj': JUDGE} if e.get('many') else {}))
            for x in ('mf', 'mw'): e.pop(x, None)
        except Exception as x:
            self.fails += not (d or isinstance(x, Unreadable))
            if d: self.imprint(e, d, self.book(k)); f, w = 'mf', 'mw'   # read, only the verdict failed
            e.update({f: e.get(f, 0) + 1, w: int(time.time())}); logging.info(f"   📕 '{((it.get('media') or {}).get('metadata') or {}).get('title')}': file not read once more ({type(x).__name__}: {x})")

    def names(self, k, it, e, p):
        """F2530: an old e-book without a publisher or an ISBN: its copyright page is read once more, at night. The verdict stays as it is."""
        self.changed = True; self.count['read'] += 1
        try: d = read(fetch(self.A, it['id'], (p or [it.get('size') or 0])[0])); self.fails = 0; self.imprint(e, d, self.book(k))
        except Exception as x:
            self.fails += not isinstance(x, Unreadable); e.update(hf=e.get('hf', 0) + 1, hw=int(time.time())); logging.info(f"   📕 '{((it.get('media') or {}).get('metadata') or {}).get('title')}': copyright page not read ({type(x).__name__}: {x})")

    def words(self, k, it, e, p):
        """F1850: a book that was 'right' before F1632 counted words: its number of words ('nw') and, as a note only ('size', reports/FINDINGS), an odd length against its audiobook or what the rules of today would
        say otherwise. The verdict stays 'right': no order, no review entry, no brake. A book with a digest is not read. Not delivered, damaged or cut off: three tries, a day between them, then never again.
        The one exception: the file itself, read now, is proven to be ANOTHER book by the rules of a new import ('wrong', not a collection that holds ours, too): the way of every find of the night (verdict, finding: eight orders a day, then only noted)."""
        self.changed = True; fresh = False
        def ask(d):
            try: return judge(d, b, self.library())
            except Exception as x: logging.info(f"   📕 '{b['t']}': words counted, not compared ({type(x).__name__}: {x})")
        try:
            b = self.book(k); d = unpack(e['dg']) if e.get('dg') else None; r = ask(d) if d else None
            if not r or r['v'] != 'right':   # only the file itself is evidence
                self.count['read'] += 1; d = read(fetch(self.A, it['id'], (p or [it.get('size') or 0])[0])); self.fails = 0
                if d['cut']: raise Unreadable('its text is cut off')
                r = ask(d); fresh = True
        except Exception as x:
            self.fails += not isinstance(x, Unreadable); e.update(wf=e.get('wf', 0) + 1, ww=int(time.time())); logging.info(f"   📕 '{((it.get('media') or {}).get('metadata') or {}).get('title')}': words not counted ({type(x).__name__}: {x})"); return
        e['nw'] = d['n']
        for x in ('wf', 'ww', 'size'): e.pop(x, None)
        if fresh and r and r['v'] == 'wrong' and not r['ev'].get('several'):
            keep = dict(e)
            try: e.update(ver=VERSION, **({'p': p} if p else {})); self.verdict(k, d); return
            except Exception as x: e.clear(); e.update(keep); logging.warning(f"   📕 '{b['t']}': another book in the file, but the verdict failed ({type(x).__name__}: {x}): noted")
        note = (r.get('size') if r['v'] == 'right' else r['why'] if d['n'] >= 1500 else '') if r else ''   # below that a picture book, whose cover was not looked at here
        if note: e['size'] = note[:200]; logging.info(f"   📕 '{b['t']}': stays right, but {note} (noted, no download)")

    def branded2973(self, k):
        t = str(((self.items[k][1].get('media') or {}).get('metadata') or {}).get('title') or ''); h, _, x = plain_title(t).partition(':') if ':' in t else ('', '', ''); return bool(x.strip()) and brand2870(h.strip())

    recs = None

    def other3210(self, k):
        """The kept record of this file (ebook_opf871.json) names somebody else as the author."""
        if self.recs is None: self.recs = self.A.rw_json(os.path.join(self.A.SCRIPT_DIR, 'ebook_opf871.json'), track=False) or {}
        r = self.recs.get(self.items[k][1]['id']) or {}; m = (self.items[k][1].get('media') or {}).get('metadata') or {}
        return bool(r.get('a')) and bool(others3210(r['a'], [x.strip() for x in str(m.get('authorName') or '').split(',')], r.get('t') or ''))

    def due(self, k):
        """'names' (F2530: no publisher or ISBN and the copyright page not asked for them), 'new' (never read), 'changed', 'again' (ABS did not deliver it), 'years' (read before F1107) and 'several' (before F1290 / F1154): the night's work, last; behind them 'words' (F1850); '' ."""
        e = self.books.get(k)
        if e is None: return 'new'
        if e.get('s') != self.sig(self.items[k][1]): return 'changed'
        if 'v' not in e: return 'again' if e.get('f', 0) < 3 and time.time() - e.get('w', 0) > 86400 else ''
        if (e.get('ver') != VERSION or not e.get('o')) and e['v'] not in ('right', 'unreadable'): return 'again'   # 'o': judged without the file's own record (before F1133), read once more
        if e['v'] == 'unclear' and 'tv' not in e and 'dg' not in e and e.get('f', 0) < 3: return 'again'   # F2890: a misprinted title makes a right file 'unclear'; F2950: with a digest new() judges it from that, no file is read
        if e['v'] == 'right' and e.get('bj') != BRANDS2973 and 'dg' not in e and self.branded2973(k) and e.get('mf', 0) < 3 and time.time() - e.get('mw', 0) > 86400: return 'several'
        if e.get('rv') != RECORD3210 and (e['v'] == 'unclear' or e['v'] == 'right' and self.other3210(k)) and e.get('mf', 0) < 3 and time.time() - e.get('mw', 0) > 86400: return 'several'
        if e['v'] in ('right', 'unclear') and e.get('yv') != YI.VERSION: return 'years' if e.get('yf', 0) < 3 and time.time() - e.get('yw', 0) > 86400 else ''   # F1107: only its imprint was never read (that pass looks for F1290, too)
        if e['v'] in ('right', 'unclear') and (e.get('mv') != SEVERAL or e.get('many') and e.get('mj') != JUDGE and 'dg' not in e): return 'several' if e.get('mf', 0) < 3 and time.time() - e.get('mw', 0) > 86400 else ''
        if e['v'] in ('right', 'unclear') and 'nd' not in e and e.get('hf', 0) < 3 and time.time() - e.get('hw', 0) > 86400 and re.match(r'(?i)tom doherty associates', str(((self.items[k][1].get('media') or {}).get('metadata') or {}).get('publisher') or '')): return 'names'   # F3257: read before the line 'A Forge Book' counted
        cut73_ = lambda x: bool(x) and bool(__import__('main_fields').RE_CUT2873.fullmatch(str(x)))
        if e['v'] in ('right', 'unclear') and (e.get('nv') != YI.NAMES or any(cut73_(h) for _, h in e.get('np') or ()) and ((p73_ := str(((self.items[k][1].get('media') or {}).get('metadata') or {}).get('publisher') or '').strip()) == '' or cut73_(p73_))) and e.get('hf', 0) < 3 and time.time() - e.get('hw', 0) > 86400:   # F2530: only where something is missing
            m = (self.items[k][1].get('media') or {}).get('metadata') or {}; A_ = __import__('main_fields')
            if not str(m.get('publisher') or '').strip() or not str(m.get('isbn') or '').strip() or A_.RE_MARK2531.search(str(m['publisher'])) or cut73_(str(m['publisher']).strip()) or self.contested(k, m['isbn']): return 'names'
        return 'words' if e['v'] == 'right' and 'nw' not in e and e.get('wf', 0) < 3 and time.time() - e.get('ww', 0) > 86400 else ''

    def contested(self, k, isbn):
        """F2532: the file of another e-book prints this book's number. Only this book's own file can tell whose it is."""
        n = sum(1 for e in self.books.values() if e.get('ni'))
        if getattr(self, 'printed_', (None, {}))[0] != n:
            d = {}
            for k2, e in self.books.items():
                for x, q in e.get('ni') or ():
                    if q in ('', 'e'): d.setdefault(_isbn13(x), set()).add(k2)
            self.printed_ = (n, d)
        return bool(self.printed_[1].get(_isbn13(str(isbn or '')) or '-', set()) - {k})

    def loop(self, keys, limit, until, tick=None):
        n = 0
        for k in keys:
            if n >= limit or time.time() > until: break
            try: self.look(k)
            except Exception as x: self.books[k] = {'s': self.sig(self.items[k][1]), 'f': 3, 'w': int(time.time())}; logging.warning(f"   📕 Text check of {k} failed ({type(x).__name__}: {x})")
            n += 1
            if tick: tick()
        return n

    def new(self):
        """New and replaced files (added or changed < 48 h ago: still on the cache disk), and the open ones whose title or description came meanwhile (no file is read)."""
        if MODE not in ('auto', 'all', 'new'): return
        for k in [k for k in self.books if k not in self.items]:
            if k.split('_', 1)[0] in self.A.EBOOK_LIBRARY_IDS: del self.books[k]; self.changed = True
        keys = [k for k, (_, it) in self.items.items() if self.due(k) not in ('', 'years', 'several', 'names', 'words') and (self.recent(it) or (self.books.get(k) or {}).get('v') in ('wrong', 'unreadable'))]
        swapped = {k for k in keys if (self.books.get(k) or {}).get('v') in ('right', 'unclear') and self.due(k) == 'changed'}   # a new VERSION touched no file
        if len(swapped) > 10: keys = [k for k in keys if k not in swapped]   # not swapped but written to, all of them (metadata put into the files): the night's work
        if len(keys) > 2: logging.info(f"   📕 Reading the text of {min(len(keys), NEW_MAX)} of {len(keys)} new or changed e-book files, each file once (up to {NEW_SEC} s)")  # F1048
        self.loop(sorted(keys, key=lambda k: ((self.books.get(k) or {}).get('v') != 'wrong', -(self.items[k][1].get('addedAt') or 0))), NEW_MAX, time.time() + NEW_SEC)
        t0 = int(time.time()); end = t0 + NEW_SEC
        for k, e in sorted(self.books.items(), key=lambda x: {'wrong': 0, 'unclear': 1}.get(x[1].get('v'), 2)):   # an order that may be false first; F2950: then the unproven ones (900 digests take 36 s)
            if e.get('dg') and k in self.items:
                if e['v'] != 'wrong' and not e.get('many') and not self.recent(self.items[k][1], 14 * 24) and e.get('m') and str(e['m']).split(':')[-1] == f'{VERSION}.{JUDGE}':   # F2950: not before the rules of today have seen it
                    if MODE == 'new' or not PER_NIGHT or self.due(k) != 'words': del e['dg']; self.changed = True   # F1850: else its words are counted from it first
                    continue
                try:
                    if e.get('m') == meta_sig(self.book(k)) or time.time() > end or time.time() - e.get('w', 0) < 86400: continue
                    if not e.get('m') and not self.recent(self.items[k][1]) and not night(): continue   # F1154, Hardcover did not answer: an old book's file is opened again at night only
                    if (r_ := judge(d := unpack(e['dg']), self.book(k), self.library()))['v'] == 'wrong' or r_['ev'].get('work') or r_['ev'].get('by') or r_['ev'].get('pen'):   # only the file itself is evidence for an order
                        try: self.count['read'] += 1; d = read(fetch(self.A, self.items[k][1]['id'], (e.get('p') or [self.items[k][1].get('size') or 0])[0]))
                        except Exception as x:
                            e['w'] = int(time.time()); self.changed = True
                            if e['v'] != 'wrong': e['df'] = e.get('df', 0) + 1; e.update(m=meta_sig(self.book(k))) if e['df'] >= 3 else None   # F2950 review: a book in good standing is tried three times, then its verdict stays
                            logging.info(f"   📕 '{self.book(k)['t']}': file not read ({type(x).__name__}: {x})"); continue   # tomorrow again
                    elif e['v'] == 'right' and not r_.get('many'):   # F1290: its digest is there for that question only
                        e['m'] = meta_sig(self.book(k)); self.changed = True; e.pop('tt', None)
                        if x := file_title2890(d, self.book(k), self.library()): e['tt'] = x   # F2950: and for the misprint in our title
                        continue
                    e.pop('w', None); m = e.get('m'); self.old = e.get('v') != 'wrong'   # F2950: an old book's new order goes through the brake of the night pass (verdict() leaves out what is younger than NEW_H); a find that stands already is withdraw()'s
                    try: self.withdraw(k, self.verdict(k, d), m)
                    finally: self.old = False
                except Exception as x: e.update(w=int(time.time())) if e.get('v') == 'wrong' else e.pop('dg', None); self.changed = True; logging.info(f"   📕 Text check of {k} not repeated ({type(x).__name__})")   # F1494: an order without its digest could never be judged again: tomorrow
        self.rebrake(); self.save()
        if self.gone or any(x['t'] >= t0 for x in self.st.get('finds') or []): self.summary(t0)

    def measure(self, k):
        """F2220: the words of an e-book that is 'right' against the unabridged audiobook of the same work (same title or number, or the same folder); from the listings and kept values, no file, no request.
        -> None (nothing to compare with) or ('fits' / 'long' / 'short', text, certain). Certain (F2221) = the file holds the title story of a collection."""
        l_, it = self.items[k]; e = self.books[k]; m = it['media']['metadata']; b = self.book(k); A = self.A; nw = e['nw']
        if RE_DRAWN.search(', '.join(map(str, m.get('genres') or []))): return None
        if self.heard_ is None: self.heard_ = {i['id']: (f'{l}_{i["id"]}', i) for l, i in self.audio}
        H = {i: h for i, h in self.library().heard(b).items() if i in self.heard_}; tw = self.E._AUDIO_BY750.get(('__folder__', self.E.folder_key739(it.get('path')))); t = None
        if tw and tw[1]['id'] in self.heard_:
            t = book_of(A, self.E, self.heard_[tw[1]['id']][0].split('_', 1)[0], tw[1], False)
            if t['dur'] > 600 and whole(t) and omnibus(t) == omnibus(b) and (not t['lang'] or not b['lang'] or t['lang'] == b['lang']): H[t['id']] = t['dur'] / 3600
            else: t = None
        aud = lambda i: (A.SOURCE_STATE.get(self.heard_[i][0]) or {}).get('aud') or {}
        H = {i: h for i, h in H.items() if not any(re.search(r'\d\s*[-–,&]\s*\d', str(s.get('part') or '')) for s in (aud(i).get('meta_raw') or {}).get('series') or [] if isinstance(s, dict))}   # Audible counts it as several volumes ('Elric of Melniboné' = 1-3, 8)
        if not H: return None
        R = [nw / h for h in H.values()]; kind = 'short' if max(R) < SHORT2220 * USUAL else 'long' if min(R) > LONG2220 * USUAL else 'fits'
        if kind == 'fits': return kind, '', False
        text = f"{nw:,} words, the audiobook has {'/'.join(f'{h:.1f}' for h in sorted(H.values())[:3])} h ({100 * (max(R) if kind == 'short' else min(R)) / USUAL:.0f} % of the usual {USUAL:,} words an hour): " + ('probably only a part of the book, or another version' if kind == 'short' else 'more than this book in the file, or an abridged recording')
        if not t or t['id'] not in H: text += '; that audiobook is in another folder: perhaps another edition, or not the same work'
        if kind == 'short' and RE_ONE_STORY.search(b['d']) and all(RE_STORIES.search(f"{x['title']} {x.get('subtitle') or ''}") for i in H for x in [self.heard_[i][1]['media']['metadata']]): return 'one', '', False   # F2223 'Graveyard Shift': the e-book is the one story, the recording the collection
        if kind != 'short' or not t or t['id'] not in H: return kind, text, False
        a = aud(t['id']); tm = tw[1]['media']['metadata']; many_ = collection(b)
        if not many_:   # F2500: a single book - only beside the other books of this author read by the same person
            if collection(t) or t['dur'] < LEAST2500 or RE_BONUS2500.search(f"{t['t']} {t.get('sub') or ''} {t.get('d') or ''}") or len(P := self.paces(k, tw[1])) < 3 or max(R) > PACE2500 * P[len(P) // 2] or max(R) > PACE2500 * P[0] / 0.9: return kind, text, False
            text = text.replace(' words an hour):', f' words an hour; {len(P)} other books of this author and reader have {100 * P[0] / USUAL:.0f} - {100 * P[-1] / USUAL:.0f} %):')
        sure = (max(R) <= SURE2221 * USUAL and collection(t) or not many_) and key(plain_title(RE_END2730.sub('', t['t']))) == key(plain_title(RE_END2730.sub('', b['t']))) and bool(a.get('asin')) and a['asin'] == tm.get('asin') and abs(float(a.get('runtime_sec') or 0) - t['dur']) <= 60 + 0.02 * t['dur'] and (A.RESULTS.get(self.heard_[t['id']][0]) or {}).get('status') == 'ok'
        return kind, text, sure

    def paces(self, k, au):
        """F2500: the words an hour of the other e-books of this author whose audiobook (same folder) has the same reader, slowest first. Not those with a note of their own."""
        f = lambda i, n: str(((i.get('media') or {}).get('metadata') or {}).get(n) or '').split(',')[0].strip().lower(); who = f(au, 'authorName'), f(au, 'narratorName'); out = []
        for k2, (l_, it) in self.items.items() if all(who) else ():
            e = self.books.get(k2) or {}; tw = self.E._AUDIO_BY750.get(('__folder__', self.E.folder_key739(it.get('path')))) if k2 != k and e.get('nw') and e.get('v') == 'right' and not e.get('many') and not e.get('len') and not e.get('part') and f(it, 'authorName') == who[0] else None
            d = float((tw[1].get('media') or {}).get('duration') or 0) if tw else 0
            if d > 3600 and (f(tw[1], 'authorName'), f(tw[1], 'narratorName')) == who: out.append(e['nw'] / d * 3600)
        return sorted(out)

    def lengths(self, new_only=False):
        """F2220 / F2221: 'len' = the note for the report, 'part' = the order. An import run looks at new files only, each once with the audiobook of its folder ('lc': the whole library takes 5 s), and at the standing orders. An order goes when the length fits or the entry is no collection any more; not because the audiobook is away for a while."""
        if MODE == 'off': return
        n = 0; known = self.A.rw_json(os.path.join(self.A.SCRIPT_DIR, ANSWERS), track=False)
        try: known = {i: float(a['nw']) for i, a in known.items() if isinstance(a, dict) and isinstance(a.get('nw'), (int, float))}   # written by hand: a slip in it never stops the orders of this run
        except AttributeError: known = {}
        for k in self.items:
            e = self.books.get(k) or {}
            if e.get('v') != 'right' or not e.get('nw') or e.get('many') or e.get('s') != self.sig(self.items[k][1]): continue
            if self.recent(self.items[k][1]):
                tw = self.E._AUDIO_BY750.get(('__folder__', self.E.folder_key739(self.items[k][1].get('path')))); lc = [e['nw'], tw and tw[1]['id'], tw and (tw[1].get('media') or {}).get('duration')]
                if new_only and e.get('lc') == lc and not e.get('part'): continue
                if e.get('lc') != lc: e['lc'] = lc; self.changed = True
            elif new_only and not e.get('part'): continue
            try: z = self.measure(k)
            except Exception as x: logging.info(f"   📕 {k}: length not compared ({type(x).__name__}: {x})"); continue
            b = self.book(k)
            if z and z[0] in LENGTHS and abs(known.get(k.split('_', 1)[-1], 0) - e['nw']) <= 0.02 * e['nw']: z = 'answered', '', False   # F2223; another text is a new question
            if z is None:
                if e.get('part') and (collection(b) or alone2500(e)): continue   # the audiobook is away for a while: its order stays
                z = 'none', '', False
            kind, text, sure = z; path = self.items[k][1].get('path') or k
            if text[:400] != e.get('len', ''):
                if text and kind != e.get('lk'): logging.info(f"   📕 '{b['t']}': {text} (noted)")
                e.pop('len', None); e.pop('lk', None); n += 1
                if text: e.update(len=text[:400], lk=kind)
            if bool(e.get('la')) != (kind in ('one', 'answered')): n += 1; e.pop('la', None) if e.get('la') else e.update(la=1)   # answered: F1632's older note is silent, too
            if e.get('part') and (kind != 'short' or not (collection(b) or alone2500(e))):
                e.pop('part'); e.pop('hold', None); n += 1; self.withdraw(k, {'v': 'right'}, 'F2221')
            elif sure and not e.get('part') or e.get('part') and e.get('hold'):
                if self.dry: continue
                if new := not e.get('part'):
                    e['part'] = f"{'only a part of this collection of stories' if collection(b) else ALONE2500}: {text.split('):')[0]})"[:400]; n += 1
                    if e.get('p') not in (t := self.st.setdefault('part_tries', {}).setdefault(path, [])): t.append(e.get('p')); del t[:-10]
                else: brake.begin(self.A)
                if new or 'wave' not in (brake.RUN.held.get(RULE) or {}): self.finding(k, e, b, 'right'); n += 1
            elif kind == 'fits' and path in (self.st.get('part_tries') or {}): self.st['part_tries'].pop(path); n += 1
        if self.room: self.rebrake()
        if n: self.changed = True; self.summary(float('inf'))
        self.save()

    def orders(self, known, now_iso=''):
        """{key: download order for the chain (kind 'ebook_wrong_file')} + the review list ('text', 'several', 'omnibus', 'unreadable'). A changed file has no finding until it is read
        again; lock_all or 'ignore' on the book = you have looked at it."""
        out = {}; self.doubt = {}
        for k, (l_, it) in self.items.items():
            e = self.books.get(k) or {}; m = (it.get('media') or {}).get('metadata') or {}; on = MODE != 'off' and e.get('s') == self.sig(it)
            if on and (e.get('v') in ('wrong', 'unreadable') or e.get('miss') or e.get('many') or e.get('part') or e.get('f', 0) >= 3) and ('lock_all' in __import__('abs_series').expand_locks({t.strip() for t in it['media'].get('tags') or [] if isinstance(t, str)}) or (self.A.OVERRIDES.get(k) or {}).get('ignore')): on = False
            part_ = on and e.get('v') == 'right' and e.get('part'); why_ = part_ or e.get('why'); several_ = bool(part_) or str(why_).startswith('file holds '); wrong = on and e.get('v') == 'wrong' or bool(part_); tries = (self.st.get('part_tries') or {} if part_ else self.tries).get(it.get('path') or k) or ()   # F2221
            if wrong and e.get('hold') and brake.released(self.A, RULE): del e['hold']; self.changed = True   # F1290: you applied the entry of the brake
            held = wrong and bool(e.get('hold')); stop = wrong and len(tries) > MAX_TRIES
            self.E.review758(k, 'text', None if part_ and alone2500(e) else f"{'' if several_ else 'wrong text in the file: '}{why_} - " + (f'already the {len(tries)}. wrong file, no further download: please look at it' if stop else 'only noted, no download: too many such files were found in one night' if held else 'the chain loads another file') if wrong else None, m.get('title'))
            self.E.review758(k, 'several', f"probably not this book alone, {e['many']}" if on and e.get('many') else None, m.get('title'))   # F1290
            self.E.review758(k, 'omnibus', f"collection incomplete? not found in the file: {', '.join(e['miss'])}" if on and e.get('miss') else None, m.get('title'))
            self.E.review758(k, 'unreadable', f"the text cannot be checked: {e.get('bad') or 'ABS does not deliver the file'}" if on and (e.get('v') == 'unreadable' or e.get('f', 0) >= 3) else None, m.get('title'))
            if on and e.get('v') == 'unclear' and e.get('nw', 0) >= DOUBT3261 and 'our author is nowhere in it, it names ' in str(e.get('why')) and k not in known:   # F3261
                self.doubt[k] = {'item_id': it['id'], 'title': m.get('title'), 'authors': [a for a in str(m.get('authorName') or '').split(', ') if a], 'path': it.get('path'), 'media': 'ebook', 'kind': 'ebook_doubtful_file', 'since': now_iso, 'reason': f"perhaps another book: {e['why']}"}
            if wrong and not stop and not held and k not in known:
                out[k] = {'item_id': it['id'], 'title': m.get('title'), 'authors': [a for a in str(m.get('authorName') or '').split(', ') if a], 'path': it.get('path'), 'media': 'ebook', 'kind': 'ebook_wrong_file',
                          'since': now_iso, 'reason': f"{'' if several_ else 'wrong text: '}{why_}: load this book's e-book"}
        return out

    def stock(self):
        try: self._stock()
        except Exception as e: logging.warning(f"   📕 Text check of the stock failed ({type(e).__name__}: {e})")

    def waiting(self):
        """An import waits for this process: a book ABS has got since the last look of the quick mode (a run over the library: since it began), or a job of the review list. Asked every 30 s."""
        if self.asked_[1] or time.time() - self.asked_[0] < 30: return self.asked_[1]
        self.asked_[0] = time.time(); A = self.A; job = getattr(A, 'EBOOK_TEXT_ONLY', False); since = float(os.getenv('EBOOK_TEXT_SINCE') or 0) if job else 0
        if job and A.rw_json(os.path.join(A.SCRIPT_DIR, 'pending_items.json'), track=False): self.asked_[1] = True
        for l_ in dict.fromkeys([*A.LIBRARY_IDS, *A.EBOOK_LIBRARY_IDS]):
            try: new_ = (A.abs_session.get(f"{A.ABS_URL}/api/libraries/{l_}/items", params={'sort': 'addedAt', 'desc': 1, 'limit': 3, 'minified': 1}, timeout=20).json() or {}).get('results') or []
            except Exception: continue
            if any(float(i_.get('addedAt') or 0) / 1000 > (since or A.PROC_START) for i_ in new_ if isinstance(i_, dict)): self.asked_[1] = True
        return self.asked_[1]

    def heard_first(self, k):
        """F1850: the order of the word counts: books whose audiobook is here (what F1632 compares with), then the others, the newest first."""
        try: return not self.library().hours(self.book(k)), -(self.items[k][1].get('addedAt') or 0)
        except Exception: return True, 0

    def _stock(self):
        """F1006: the books that were there before - only in a run over the whole library or the night job (EBOOK_TEXT_ONLY, started by the web UI while nothing else is to do), 02:00-05:00 (or EBOOK_TEXT_CHECK=all):
        PER_NIGHT new or changed files and SEVERAL_NIGHT that are read once more. A run over the library stops after 30 minutes, the job at the time it was given; both when an import waits or ABS delivers nothing."""
        if self.dry or getattr(self.A, 'ONLY_ITEMS', None) or not (MODE == 'all' or MODE == 'auto' and night()): return
        day = time.strftime('%Y-%m-%d'); t = self.st.get('night') or {}; t = t if t.get('d') == day else {}; done, gone, counted = t.get('n', 0), t.get('m', 0), t.get('w', 0); t0 = time.time(); job = getattr(self.A, 'EBOOK_TEXT_ONLY', False)
        end = float(os.getenv('EBOOK_TEXT_UNTIL') or t0 + 600) if job else t0 + RUN_SEC
        due = {k: q for k in self.items if (q := self.due(k))}; once = {k for k in due if due[k] in ('years', 'several', 'names')}; words = {k for k in due if due[k] == 'words'}
        first = sorted(due.keys() - once - words, key=lambda k: str(self.items[k][1].get('path')))[:max(0, PER_NIGHT - (done if MODE == 'all' else done - gone - counted))]   # folder by folder
        more = sorted(once, key=lambda k: -(self.items[k][1].get('addedAt') or 0))[:max(0, min(SEVERAL_NIGHT - gone, PER_NIGHT - done - len(first)) if MODE == 'all' else (SEVERAL_NIGHT - gone) * bool(PER_NIGHT))]   # behind them, the newest books first
        if words := sorted(words, key=self.heard_first)[:n] if (n := max(0, PER_NIGHT - len(first) - (done + len(more) if MODE == 'all' else done - gone))) else []: logging.info(f"   📕 F1850: the words of {len(words)} e-books are counted, last of all")
        keys = first + more + words; x = 0; y = len(keys); said = [0, t0]; self.old = True
        count = lambda: {'d': day, 'n': done + x, **({'m': gone + min(max(0, x - len(first)), len(more))} if gone or once else {}), **({'w': w_} if (w_ := counted + max(0, x - len(first) - len(more))) else {})}

        def tick():
            """F1132: after each file. Every 100 files the state is kept, the night's count with it (a deploy in between lost up to 30 minutes of reading); every 100 files or 60 s one line."""
            nonlocal x
            x += 1; now = time.time()
            if x % 100 == 0: self.st['night'] = count(); self.changed = True; self.save()
            if x >= y or x - said[0] < 100 and now - said[1] < 60: return
            said[:] = [x, now]; c = Counter((self.books.get(k) or {}).get('v') or 'not read' for k in keys[:x]); left = (now - t0) / x * (y - x); stop = end - now
            logging.info(f"   📕 Text of the e-books: {x} of {y} files read, {left / 60:.0f} min left (measured)" + (f', this run goes on for {max(0, stop) / 60:.0f} min' if left > stop else '')
                         + f", so far: {c['right']} right / {c['unclear']} unclear / {c['wrong']} wrong" + ''.join(f' / {c[v]} {v}' for v in ('unreadable', 'not read') if c[v]))
        why = ''
        try:
            for i in range(0, y, 5):
                why = 'time is up' if time.time() > end else 'the night is over' if MODE != 'all' and not night() else 'an import waits' if self.waiting() else 'ABS delivers no files' if self.fails >= MAX_FAILS else ''
                if why: break
                self.loop(keys[i:i + 5], 5, end, tick)
        finally: self.old = False
        left = sum(bool(self.due(k)) for k in self.items); open_ = {'v': work_sig(), 'n': left, **({'full': day} if left and not why and x >= y else {})}
        if keys or self.st.get('open') != open_: self.st['open'] = open_; self.changed = True
        if keys:
            self.st['night'] = count(); self.changed = True
            logging.info(f"📕 Text of the e-books: {x} of {len(due)} open files read in {time.time() - t0:.0f} s" + (f', stopped: {why}' if why else '') + f"; all so far: {dict(Counter(e.get('v') or 'not read' for e in self.books.values()))}")
        self.lengths(); self.save(); self.summary(t0)

    def save(self):
        if self.changed and not self.dry: self.A.rw_json(self.path, self.st)
        self.changed = False
