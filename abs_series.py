"""
ABS-only maintenance task (no Audible/Goodreads requests):

1. Series merge: finds series that are really the same series (Audible often uses different
   names within one series) and merges the smaller one into the series that had more entries.
   The merge is remembered in series_aliases.json, so the Audible sync maps the old name to the
   merged series from then on (no lock tag needed). series_index.json lists all existing series,
   so new books join an existing series instead of creating a split one.
1b. Author spellings: 'R. A. Salvatore' / 'R.A. Salvatore' are unified to the spelling used by
   more books (per book, so it can be undone).
2. Library report: reports/library_report.html (+ .json) with series gaps, duplicates,
   missing fields, author spelling variants, unmerged similar series ...

Called from abs_ratings.py at the end of a run (or alone with SERIES_ONLY=true).
All writes go through ctx['abs_update'], so they are journaled and respect DRY_RUN.
"""
import re, time, json, html, logging, difflib, os, unicodedata, functools, itertools
import genre_order as GO
import settle as RL
import rating_block as RB
from collections import defaultdict
from datetime import datetime

# Markers that make a series a different "edition" (never merged with the plain series)
VARIANT_MARKERS = {
    'fullcast': [r'full[\s-]*cast'],
    'dramatized': [r'dramati[sz](ed|ation)', r'audio\s*drama', r'radio\s*drama', r'h(ö|oe)rspiel'],
    'graphicaudio': [r'graphic\s*audio'],
    'abridged': [r'\babridged\b', r'(?<!un)gek(ü|ue)rzt'],  # F520 (round 60): 'ungekürzt' = unabridged
    'manga': [r'\bmanga\b', r'\bcomics?\b', r'graphic\s*novel'],
}
GENERIC_WORDS = {'series', 'saga', 'reihe', 'serie', 'trilogy', 'trilogie', 'cycle', 'zyklus', 'sequence',
                 'novels', 'novel', 'books', 'book', 'romane', 'roman', 'collection', 'edition', 'editions'}
LEADING_ARTICLES = {'the', 'a', 'an', 'der', 'die', 'das', 'le', 'la'}
# Format labels that don't make a different series ('Hell Mode' = 'Hell Mode Light Novel')
FORMAT_PHRASES = [r'light\s*novels?', r'\bunabridged\b', r'\bungek(ü|ue)rzt\b', r'\baudiobooks?\b', r'\bh(ö|oe)rbuch\b']
FUZZY_NAME_RATIO = 0.9


def append_jsonl(path, obj, lock=None):
    """F542/F543 (rounds 77/78): append one line to a .jsonl journal (changes / planned changes / undone). A torn last line (killed
    mid-write) must not swallow this entry - a fresh line is started first. lock: held for check + write (abs_ratings: IO_LOCK).
    Here because abs_undo must not import abs_ratings (its atexit savers) and abs_ratings imports this module already. OSError raises."""
    import contextlib
    with (lock if lock is not None else contextlib.nullcontext()):
        try:
            with open(path, 'rb') as f_:
                f_.seek(0, 2); lead_ = '\n' if f_.tell() and (f_.seek(-1, 2) or True) and f_.read(1) != b'\n' else ''
        except OSError: lead_ = ''
        with open(path, 'a', encoding='utf-8') as f: f.write(lead_ + json.dumps(obj, ensure_ascii=False) + "\n")


def steps357(lines):
    """F3592: the one reader of the journal for every step of this tool. A line that holds the whole way of a value within one run ('chain': [{'source', 'old', 'new', 'at'}, ...], F3593)
    is given out as one line per step, as if each step had written by itself; every other line passes unchanged (text or bytes, as it came). Every step keeps the time, the run and the
    book of the entry: an undone entry takes all its steps with it. Your side (abs_undo, history of the web page) reads the entry itself: from the first value to the last."""
    for l in lines:
        raw = isinstance(l, bytes)
        if (b'"chain": [' if raw else '"chain": [') not in l: yield l; continue
        try: e = json.loads(l.decode('utf-8', 'replace') if raw else l)
        except ValueError: yield l; continue
        c = e.get('chain') if isinstance(e, dict) else None
        if not c or not isinstance(c, list) or not all(isinstance(x, dict) for x in c): yield l; continue
        del e['chain']
        for x in c:
            s = json.dumps({**e, **x}, ensure_ascii=False) + '\n'; yield s.encode('utf-8') if raw else s


def journal_lines(path, *words):
    """The lines of a journal that hold one of the words, step by step (steps357: of a chain only the steps that hold one)."""
    for l in _lines1040(path, *words):
        if '"chain": [' in l: yield from (s for s in steps357((l,)) if any(w in s for w in words))
        else: yield l


def _lines1040(path, *words):
    """F1040: the lines of a journal that hold one of the words (plain ASCII text) - the same as reading all of it line by line, but only these lines are decoded:
    a run reads the 250 MB ten times (0.4 s -> 0.1 s each). Read in blocks, not mapped: a file cut short meanwhile would end the process, /mnt/user may refuse it.
    OSError as from open()."""
    ws = [w.encode('ascii') for w in words]
    with open(path, 'rb') as f:
        rest = []
        while True:
            b = f.read(1 << 23); i = b.rfind(b'\n') + 1
            if b and not i: rest.append(b); continue  # a line longer than the block
            m = b''.join([*rest, b[:i]]); rest = [b[i:]]
            at = {w: m.find(w) for w in ws}
            while (x := min((v for v in at.values() if v >= 0), default=-1)) >= 0:
                a = m.rfind(b'\n', 0, x) + 1; e = m.find(b'\n', x) + 1 or len(m)
                yield m[a:e].decode('utf-8', 'replace')
                for w, v in at.items():
                    if 0 <= v < e: at[w] = m.find(w, e)
            if not b: return


METADATA_LOCKS = {'lock_title', 'lock_series', 'lock_language', 'lock_genres', 'lock_publisher', 'lock_year', 'lock_narrators',
                  'lock_authors', 'lock_cover', 'lock_chapters', 'lock_explicit', 'lock_abridged', 'lock_isbn', 'lock_asin'}


def expand_locks(tags):
    """'lock_metadata' = every metadata lock (ratings are still written). 'lock_all' = the book is skipped completely (README): every lock,
    also the description / tags - code loop 2026-11-30 (F94): only the scan skipped it, chapter_check, series merges, author fixes and the
    rating-symbol / remove-ratings passes still wrote such a book."""
    if 'lock_all' in tags: return set(tags) | METADATA_LOCKS | {'lock_metadata', 'lock_description', 'lock_tags', 'lock_subtitle'}
    # code loop 2026-12-01 (F161): 'lock_metadata' = only ratings (README) - the Audible / Hardcover theme tags were still added
    return tags | METADATA_LOCKS | {'lock_tags'} if 'lock_metadata' in tags else tags


def series_variant(name):
    n = unicodedata.normalize('NFC', str(name or '')).lower()  # F529 (round 68): decomposed umlauts like series_key (F92); None-safe
    return frozenset(k for k, pats in VARIANT_MARKERS.items() if any(re.search(p, n) for p in pats))


# user 2026-12-01 (F127, 'The Ten Realms: A Military Portal Fantasy LitRPG Series'): a marketing tail after ':' / ' - ' in a series name
# is no part of the name - it blocked the series-label subtitle rule ('(The Ten Realms, Book 5)'). Needs 'A/An', a genre marketing word and
# a closing 'Series / Saga / Adventure / Novel': of 829 library + Audible series names only that one matches.
SERIES_MARKETING_TAIL = re.compile(r"(?i)\s*(?::|\s[-\u2013])\s+an?\s+(?:[\w'\u2019-]+\s+){0,5}?(?:litrpg|gamelit|progression fantasy|cultivation|xianxia|"
                                   r"wuxia|isekai|dungeon core)(?:\s+[\w'\u2019-]+){0,3}?\s+(?:series|saga|adventures?|novels?)\s*$")


def strip_marketing_tail(name):
    n = SERIES_MARKETING_TAIL.sub('', str(name or ''))
    return n if len(n.strip()) >= 2 else str(name or '')



def marketing_subtitle(sub):
    """F170 (import 2026-12-02, 'The Second Realm': Audible's subtitle 'A Military Portal Fantasy LitRPG Series'): a subtitle that is only a
    series' marketing tail (the F127 rule) - no information about the book."""
    m = SERIES_MARKETING_TAIL.search(': ' + str(sub or '').strip()) if sub and str(sub).strip() else None
    # F477 (import 2026-12-04, Murtagh: Audible.de 'Das große neue Fantasyabenteuer in Eragons Welt. Deutsche Ausgabe'): German shop lines
    return bool(m and m.start() == 0) or bool(RE_DE_MARKETING.search(str(sub or ''))) or sub_junk640(sub)


# F640 (import check 2026-12-11): shop lines that say nothing about the book - an imprint ('Penguin Classics': The Moonstone, Cold Comfort
# Farm), the series count ('Der siebte Rath-Roman'), author / screen tie-ins ('Vom Autor der Romanvorlage zu Babylon Berlin', 'Das Hörspiel
# zur Prime Video Serie von Sebastian Fitzek'), fan pitches ('Wer Blaubär mag, wird Qwert lieben!'); joined by ' | ' / ' - ' with 'Roman'
_ORD640 = r"(?:erste|zweite|dritte|vierte|f(?:ü|ue)nfte|sechste|siebte|siebente|achte|neunte|zehnte|elfte|zw(?:ö|oe)lfte|\d{1,2}\.)"
RE_SUB_JUNK640 = re.compile(r"(?i)^\s*(?:(?:penguin|oxford\s+world'?s|vintage|wordsworth|signet|bantam|puffin|collins|everyman'?s|dover\s+thrift)\s+classics?"
                            rf"|(?:der|die|das|ein)\s+{_ORD640}\s+[\w-]+-(?:roman|krimi|thriller|fall|band|abenteuer)"
                            r"|vom\s+autor\b.+|von\s+der\s+autorin\b.+|wer\s+.+\s+mag,?\s+wird\s+.+\s+lieben"
                            r"|(?:das\s+)?h(?:ö|oe)rspiel\s+zu[mr]\s+.*\b(?:serie|film|kinofilm|verfilmung)\b.*"
                            r"|(?:ein\s+)?(?:roman|kriminalroman))\s*[.!]?\s*$")


# F2168 ('Der Schnee begräbt alles. Nur die Lügen nicht.', 'Traue niemandem. Opfere alles.', 'A hidden past. A deadly secret.'): two or more short sentences, each with its stop, are the line of the cover, no subtitle (none in the library;
# 'Roman, Abenteuer': kinds of books in a row). A line that says what the book is stays ('A Memoir on Activism. A Manual for Progress.', '5 Märchen mit kurzen Musikeinleitungen. ...', '7 Years. 28,000 Miles.')
_SAYS2168 = re.compile(r"(?i)\d|[&:;|()\[\]]|\b(?:memoirs?|manual|guide|handbook|handbuch|ratgeber|history|geschichten?|story|stories|biograph\w*|biografie|lessons?|lektionen|essays?|poems?|gedichte|letters|briefe|how|why|wie|warum|what|was|learn|discover|improve|"
                       r"techniques?|tips|recipes|rezepte|book|buch|bücher|band|volume|teil|part|series|reihe|roman|novel|mystery|western|romance|thriller|krimi|märchen|sagen|study|practice|course|kurs|interviews?|essential|principles?|your|dein\w*|ihre?|reportagen|auszüge|tagebuch|diary|jokes?|witze|\w*anleitung|\w*ratgeber|\w*versuch|science|primer|systeme?|method\w*|sequel|fortsetzung|heilmittel|\w*mittel)\b")
_KINDS2168 = re.compile(r"(?i)(?:roman|krimi|kriminalroman|thriller|abenteuer|fantasy|liebesroman|science[ -]fiction|horror|novelle|erzählung|humor|historischer roman)")


def unseen2230(t):
    """F2230 ('Overlord, Vol. 13': 'stron-gest' with a soft hyphen, 45 descriptions; Myke Cole's biography): soft hyphens of the printed page and characters without width, which a search, a screen reader and some players stumble over.
    A zero-width space BETWEEN two letters could stand for a space: it stays."""
    return re.sub('[\u00ad\u2060\ufeff]|(?<![^\\W_])\u200b|\u200b(?![^\\W_])', '', t) if t and re.search('[\u00ad\u2060\ufeff\u200b]', t) else t


def apostrophe2641(t):
    """F2641 (owner's catalogue, 2026-12-26: 'I’ve Been Killing Slimes ... Vol. 13' beside twelve volumes with '): the straight apostrophe in titles, series and names. Between two letters always; at the edge of a word ('Travelers’ Guide', '’Salem') only in a text
    without single quotation marks (‘ … ’, ‚ … ‘). The letter ʼ (U+02BC) of some languages is no apostrophe and stays."""
    if not isinstance(t, str) or '’' not in t: return t
    t = re.sub('(?<=[^\\W_])’(?=[^\\W_])', "'", t)
    return t if re.search('[‘‚‛]', t) else re.sub('(?<=[^\\W_])’|’(?=[^\\W_])', "'", t)


def straight2641(updates):
    """The same for a change of a book: title, subtitle, names of the series, authors and readers."""
    out = dict(updates)
    for f in ('title', 'subtitle'):
        if f in out: out[f] = apostrophe2641(out[f])
    for f in ('series', 'authors', 'narrators'):
        if isinstance(out.get(f), list): out[f] = [dict(x, name=apostrophe2641(x.get('name'))) if isinstance(x, dict) else apostrophe2641(x) for x in out[f]]
    return out


def tail_label2234(sub, series, title):
    """F2234 ('Pinquickle's Folly' with the subtitle 'The Buccaneers', its series 'DemonWars: The Buccaneers' #1): the subtitle only repeats the second half of the name of the book's own numbered series.
    Not when the title carries the first half ('Reborn to Master the Blade' | 'From Hero-King to Extraordinary Squire': the name of the book itself), nor a kind of book ('The Death - Endzeit-Thriller')."""
    k = lambda t: re.sub(r'\W+', ' ', str(t or '')).strip().casefold()
    s = re.sub(r'(?i)[,:]?\s+(?:(?:book|volume|vol\.?|band|part|teil)\s*)?#?\d+(?:\.\d+)?$', '', str(sub or '').strip())
    if not k(s) or re.match(r'(?i)(?:an?|eine?)\s', s) or _KIND2234.search(s): return False
    for x in series or []:
        if not isinstance(x, dict) or not str(x.get('sequence') or x.get('part') or '').strip(): continue
        n = re.sub(r'\s*\([^()]*\)\s*$', '', str(x.get('name') or x.get('title') or ''))
        for m in re.finditer(r'\s*:\s+|\s+[-–—]\s+', n):
            if k(n[m.end():]) == k(s) and (h := k(n[:m.start()])) and f' {h} ' not in f' {k(title)} ': return True
    return False


_KIND2234 = re.compile(r'(?i)(?:thriller|krimi|litrpg|gamelit|fantasy|science[ -]fiction|romance|mystery|roman|novels?|adventures?|abenteuer|stories|geschichten|hörspiele?|horror)\b')


def slogan2168(sub, ladders):
    """ladders: Audible's categories - only a novel's; in non-fiction 'Do Good. Live Better. Save the Planet.' is the subtitle."""
    if not ladders or not all(fiction_ladder646(x) for x in ladders): return False
    s = re.sub(r'\s+', ' ', str(sub or '')).strip()
    p = re.findall(r"[^.!?…]+[.!?…]+", s)
    return len(p) > 1 and ''.join(p) == s and not _SAYS2168.search(s) and all(1 < len(x.split()) <= 8 for x in p) and len(p) <= 5 and not re.search(r'(?:^|\s)\S{1,3}\.\s(?=\S)', s.replace('nie. ', '').replace('dir. ', ''))


# F3100 ('The Wonderful Wizard of Oz' with Hardcover's 'Rediscover The Magic!'): a call to the reader that would fit on any book. The whole line, a fixed verb and a fixed noun; 'Discover Your Strengths', 'Uncovering the New World ...', 'Enter Trunks' say something
RE_CALL3100 = re.compile(r"(?i)\W*(?:(?:re-?)?discover|(?:re-?)?live|experience|re-?experience|feel|share|unlock|unleash|enter|join|celebrate|enjoy|embrace)\s+(?:the|a)\s+(?:(?:real|true|original|timeless|classic|whole|new|epic|great)\s+){0,2}"
                         r"(?:magic|adventures?|wonders?|excitement|thrill|fun|joy|legend|story|classic|enchantment|fantasy|fairy ?tale)(?:\s+(?:again|today|now|once more|anew|for yourself))?\W*")


def sub_junk640(sub):
    """F640: every part of the subtitle (split at ' | ' / ' - ') is such a shop line."""
    if RE_CALL3100.fullmatch(str(sub or '')): return True
    if len(ks_ := [x.strip(' .') for x in str(sub or '').split(',')]) > 1 and all(_KINDS2168.fullmatch(x) for x in ks_) or re.fullmatch(r'(?i)\w+ische\s+spannung', str(sub or '').strip()): return True  # F2168
    parts = [p for p in re.split(r'\s*\|\s*|\s+[-–]\s+', str(sub or '').strip()) if p.strip()]
    return bool(parts) and all(RE_SUB_JUNK640.match(p) for p in parts)


# F642 (corpus test 2026-12-11, 20,000 Audible books replayed as new imports): shop parts of a subtitle - the kind of book alone in a
# multi-part line ('Roman | Österreichischer Buchpreis 2022', 'Thriller - »Einfach unvergesslich.« Karin Slaughter'), quoted blurbs,
# prizes / bestseller notes, fan / screen / hype pitches ('Für Fans von ...', 'Der Dark-Romance-Hype endlich auf Deutsch', 'Jetzt auf
# Amazon Prime Video!', '+ BONUS: ...'), edition notes ('2nd Edition', '(Revised and Expanded)', 'Deutsche Ausgabe') and Audible.de's
# English translation in brackets ('Kommissarin Bernstein 2 [Inspector Bernstein, Book 2]')
_KIND642 = re.compile(r"(?i)^\s*\(?\s*(?:(?:ein|eine|der|die|das|an?)\s+)?(?:[\w-]+\s+){0,2}?[\w-]*(?:roman|romane|thriller|krimi|kriminalroman|"
                      r"novelle|novel|erz(?:ä|ae)hlung|h(?:ö|oe)rspiel|kom(?:ö|oe)die)\s*[.!)]?\s*$")
_PITCH642 = re.compile(r"(?i)^\s*[»„“\"]|[«“\"]\s*[(–-]?\s*(?-i:[A-ZÄÖÜ][\w.]+(?:\s+[A-ZÄÖÜ][\w.]+){0,3})\)?\s*$|\b(?:buchpreis|booker|pulitzer|prize|preistr(?:ä|ae)ger\w*|bestseller\w*|longlist|shortlist|ausgezeichnet|"
                       r"gewinner(?:in)?|award|nominiert|f(?:ü|ue)r\s+fans\s+von|for\s+fans\s+of|tiktok\w*|booktok\w*|[\w-]*hype|endlich\s+auf\s+deutsch|"
                       r"verfilm\w*|kinofilm|im\s+kino|prime\s+video|netflix|jetzt\s+auf|auftakt\s+der|neuausgabe|vom\s+autor|von\s+der\s+autorin|"
                       r"liest\s+sich\s+wie|guilty\s+pleasure|perfect\s+(?:christmas\s+)?gift|perfekte\s+geschenk|"
                       # F705 (live imports 2026-12-17: Conclave 'Now an Oscar and BAFTA winning movie', Hitchhiker's 'the comedy sci-fi classic,
                       # read by Stephen Fry'): screen pitches and reader credits
                       r"bafta|oscar[-\s]+(?:winning|winner|nominated)|major\s+motion\s+picture|now\s+an?\s+(?:[\w-]+\s+){0,6}?(?:movie|film|tv\s+series|series|show)|"
                       r"(?:read|narrated|performed)\s+by\s+(?-i:[A-Z][\w.]+))\b|^\s*\+?\s*bonus\s*:")
# F705 (live imports 2026-12-17: Conclave 'Now an Oscar and BAFTA winning movie', Hitchhiker's 'the comedy sci-fi classic, read by Stephen Fry')
RE_PITCH705 = re.compile(r"(?i)\b(?:bafta|oscar[-\s]+(?:winning|winner|nominated)|major\s+motion\s+picture|now\s+an?\s+(?:[\w-]+\s+){0,6}?(?:movie|film|tv\s+series|series|show)|(?:read|narrated|performed)\s+by\s+(?-i:[A-Z][\w.]+))\b")
_ED_WORD642 = (r"(?:\d{1,3}[\s-]+years?\s+anniversary|\d+(?:st|nd|rd|th|\.)|first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth|twentieth|[\w-]+\s+anniversary|revised|"
               r"[\w-]*anniversary|centenary|bicentenary|jubilee|dramati[sz]ed|audio|full[-\s]cast|encore|"  # F664: 'Encore Edition' (B0H6NP6HK6)
               # F660A: '20th-Anniversary', 'Centenary', 'Fully Dramatized Audio'
               r"updated|expanded|new|complete|definitive|special|deluxe|collector'?s|classic\s+tales|\d{4}|deutsche|german|english|"
               r"(?:ü|ue)berarbeitete|erweiterte|aktualisierte|neue|fully|completely|thoroughly)")  # F644: 'Fully Revised and Updated Edition'
_ED_RUN642 = rf"(?:the\s+)?(?:{_ED_WORD642}[\s,&]*(?:(?:and|und)\s+)?)+(?:edition|ausgabe|auflage)"
RE_EDITION_ONLY642 = re.compile(rf"(?i)^\W*{_ED_RUN642}\W*$|^\W*(?:annotated|illustrated)(?:\s+(?:edition|version))?\W*$"  # F671: "(annotated)" (review300_g36 B0H72CRWLT)
                                # F702 (live import 2026-12-16 The Graveyard Book, Audible's subtitle 'Full Cast Production'): a format note
                                r"|^\W*(?:an?\s+)?(?:full[-\s]cast|multi[-\s]cast|dramati[sz]ed)(?:\s+audio)?\s+(?:production|recording|performance|dramati[sz]ation|adaptation|audio\s*drama)\W*$")
RE_EDITION_TAIL642 = re.compile(rf"(?i)(?:\s*[,:(]\s*|\s+[-–/]\s+|\s+(?=\d+(?:st|nd|rd|th)\s))\(?\s*{_ED_RUN642}\s*\)?\s*$"
                                r"|\s*\(\s*(?:re-?issued|re-?issue|revised|updated|expanded|unabridged|ungek(?:ü|ue)rzt|annotated|illustrated)(?:\s*(?:and|&|,)\s*(?:revised|updated|expanded|unabridged|ungek(?:ü|ue)rzt|annotated|illustrated))*\s*\)\s*$")  # F656: also "(Unabridged)" / "(Annotated)" at the end of a subtitle
_DE_FUNC642 = re.compile(r"(?i)\b(?:der|die|das|und|ein|eine|einer|mit|f(?:ü|ue)r|von|zu|zum|zur|im|ist|nicht|auf|den|dem|des|wie|band|teil|folge)\b|[äöüß]")


# F682 (corpus pop2 B09G3GGLBD "Die Höhle des Teufels [The Devil's Den]" kept): 'den' / 'die' / 'band' are English words too - next to
# an English function word they don't make the bracket German
_EN_FUNC682 = re.compile(r"\b(?:[Tt]he|[Oo]f|[Aa]nd|[Aa]n?|[Tt]o|[Ii]n|[Oo]n|[Ff]or|[Ww]ith|[Mm]y|[Yy]our)\b")


def de_bracket682(b):
    """F682: the bracket text has a German function word / umlaut (_DE_FUNC642) that is not only an English homograph next to an English
    function word."""
    hits_ = [h_.lower() for h_ in _DE_FUNC642.findall(str(b or ''))]
    if not hits_: return False
    if _EN_FUNC682.search(str(b or '')) and set(hits_) <= {'den', 'die', 'band'}: return False
    return True


def en_bracket642(text, lang):
    """F642: Audible.de's English translation in square brackets at the end ('Hunters Entscheidung [Hunter's Decision]', 'Die letzten
    Menschen 1 [The Last People, Book 1]') of a GERMAN book -> the text without it, else None. Not when the bracket is German (umlaut /
    German function word: '[Kopfhörer-Hörspiel]') or carries a number the text lacks ('[Originaltonaufnahmen 1949/1952]', '[9-in-1]')."""
    if not str(lang or '').lower().startswith(('german', 'deutsch', 'ger', 'de')): return en_bracket652(text)
    m = re.match(r'^(.*\S)\s*\[([^\[\]]+)\]\s*$', str(text or '').strip())
    if not m or not re.search(r'[A-Za-z]{2}', m.group(2)) or de_bracket682(m.group(2)) \
            or not set(re.findall(r'\d+', m.group(2).split(': ')[0])) <= set(re.findall(r'\d+', m.group(1))) or len(m.group(1).strip()) < 2 \
            or m.group(1).count('[') != m.group(1).count(']'): return None
    return m.group(1).strip()


# F652 (corpus batch 7, review300_g4 #133 'Danza!: Amalia Hernández and El Ballet Folklórico de México [Dance!: Amalia Hernández and the
# Folkloric Ballet of Mexico]', a Spanish title on .com tagged English): function words of another language than English
_NONEN_FUNC652 = re.compile(r"(?i)\b(?:el|la|los|las|del|de|y|en|le|les|du|et|der|das|und|della)\b")


def en_bracket652(text):
    """F652: on a NON-German book, the English translation in square brackets at the end of a title in another language -> the title
    without it, else None: the part before it has 2+ Spanish / French / German / Italian function words, the bracket none of them
    but an English one (case-insensitive), a capitalised name of 4+ letters stands in both, and the bracket has no number the title lacks."""
    m = re.match(r'^(.*\S)\s*\[([^\[\]]+)\]\s*$', str(text or '').strip())
    if not m or m.group(1).count('[') != m.group(1).count(']') or len(m.group(1).strip()) < 3: return None
    h, b = m.group(1), m.group(2)
    if len(_NONEN_FUNC652.findall(h)) < 2 or _NONEN_FUNC652.search(b) or not re.search(r'(?i)\b(?:the|of|and|a|an)\b', b) \
            or not set(re.findall(r'\d+', b)) <= set(re.findall(r'\d+', h)): return None
    caps = lambda x: {w for w in re.findall(r'[^\W\d_]{4,}', x) if w[:1].isupper()}
    return h.strip() if caps(h) & caps(b) else None


# F651: a line that ends on a function word was cut off ('... von', '... of the')
RE_CUTOFF651 = re.compile(r"(?i)\s(?:von|vom|der|die|das|des|dem|den|und|mit|f(?:ü|ue)r|zu|zum|zur|ein|eine|einer|im|in|of|the|by|and|with|for|to|a|an|from)\s*$")


def _fold651(x):
    return ' '.join(re.findall(r'\w+', fold_accents(str(x or '')).lower()))


# F655 (corpus batch 10, review300_g7 #196 "The Art of Thinking Strategically in a Complex World 'Wooldridge is like the teacher you wish
# you'd had' GUARDIAN"): a press quote glued to the END of the subtitle - a quoted sentence (3+ words) and the source in CAPITALS after it.
# A subtitle that is itself a quotation (no capital source after it) stays
RE_PRESS_QUOTE655 = re.compile(r"\s+['‘\"“»„](?=[A-Z])(?:[^'‘’\"“”«»]|(?<=\w)['’](?=\w)){8,200}?\s[^'‘’\"“”«»]{2,}?[.!?]?['’\"”«“]"
                               r"\s*[-–—]?\s*(?:THE\s+)?[A-Z][A-Z&.'’-]{2,}(?:\s+[A-Z][A-Z&.'’-]+){0,3}\s*$")


# F658 (corpus batch 13, review300_g10 #57 'Mitreißend, spannend und berührend: Der Roman der Autorin von »Die Postkarte«'): a German blurb
# line as the WHOLE subtitle - an optional adjective list + 'Der (neue) Roman der Autorin / des Autors von »<another book>«' / 'Vom Autor
# von »…«' / 'Der neue Roman der »…«-Autorin'; and a German prize line as the whole subtitle ('Longlist Deutscher Buchpreis 2026', B0H6FXHP7X)
RE_BLURB658 = re.compile(r"(?i)^(?:[\wäöüß-]+(?:\s*,\s*[\wäöüß-]+){0,4}(?:\s+(?:und|&)\s+[\wäöüß-]+)?\s*[:–-]\s*)?(?:(?:der|ein|das)\s+(?:neue\s+|gro(?:ß|ss)e\s+|erste\s+)?"
                         r"[\wäöüß-]*roman\s+(?:der|des|vom|von\s+der|von\s+dem)\s+(?:(?:bestseller|erfolgs|spiegel-bestseller)-?)?(?:autorin|autors?|schriftstellerin|schriftstellers)"
                         r"|vo[mn]\s+(?:der\s+)?(?:bestseller-?)?(?:autor|autorin))\s+(?:von\s+|des\s+|der\s+)?[»«„“\"][^»«„“”\"]{2,80}[«»“”\"]\s*\.?$"
                         r"|^(?:der|ein)\s+(?:neue\s+)?[\wäöüß-]*roman\s+(?:der|des)\s+[»«„“\"][^»«„“”\"]{2,80}[«»“”\"]-(?:autorin|autors?)\s*\.?$")
RE_AWARD_LINE658 = re.compile(r"(?i)^\W*(?:(?:auf\s+der\s+)?(?:long|short)-?list(?:e)?|gewinner(?:in)?|nominiert(?:\s+f(?:ü|ue)r)?|preistr(?:ä|ae)ger(?:in)?|"
                              r"ausgezeichnet\s+mit)\s+(?:de[snmr]\s+)?(?:[\wäöüß-]+\s+){0,3}?[\wäöüß-]*(?:buchpreis|literaturpreis|preis)(?:es|s)?\s*(?:(?:19|20)\d\d)?\W*$")
# F659 (corpus batch 14, review300_g11 outside the sample): more German blurb lines as the WHOLE subtitle - 'Der mitreißende Roman der
# Musiker Jan Müller (Tocotronic) und Rasmus Engler' (the novel OF the book's own people: musicians, actors, presenters ...) and a line
# that ends as its own advert 'Eine bewegende und berührende Liebesgeschichte in der Provence – der große Sommerbestseller'
RE_BLURB659 = re.compile(r"(?i)^(?:der|ein)\s+(?:[\wäöüß-]+\s+){0,2}?[\wäöüß-]*roman\s+(?:der|des|von)\s+(?:(?:bekannten|beiden|erfolgreichen)\s+)?"
                         r"(?:musiker(?:in|innen)?|s(?:ä|ae)nger(?:in|innen)?|schauspieler(?:in|innen)?|moderator(?:in|en|innen)?|comedians?|kabarettist(?:in|en)?|"
                         r"journalist(?:in|en)?|rapper(?:in)?|youtuber(?:in)?|podcaster(?:in)?)\s+[A-ZÄÖÜ].{2,100}$")
RE_BESTSELLER_TAIL659 = re.compile(r"(?i)^(?:eine?|der|die|das)\s.{10,120}?\s[-–]\s+(?:der|die|das)\s+(?:gro(?:ß|ss)e\s+|neue\s+|internationale\s+)?"
                                   r"(?:sommer-?|jahres-?|spiegel-?|nummer-?1-?)?bestseller(?:\s+(?:aus|von)\s+.{2,40})?\s*$")
# F660A (corpus batch 15 part A, review300_g12 / g13 / g14: 1 + 4 + 2 sample rows, ~30 outside): ONE blurb check, both languages, for the
# whole subtitle and each ' | ' / ' - ' / '│' part. (1) a press quote in any quote style + a credit in normal case as the WHOLE line / part
# ('»Ein unvergessliches Buch!« Cólm Toibín', '‘The Best I’ve Ever Read’ – Andy McNab', '»…« Mike Altwicker, WDR4', "‘powerful’ (Stuart
# Broad)"); a quote followed by more text that is no name stays ('"Darf sich ein Mensch …" Eine Textauswahl aus Briefen …'). (2) publisher
# blurbs about the book / its author / its series ('The highly acclaimed sequel to …', 'Fall in love with this …', 'From The CWA Historical
# Dagger Winning Author', 'the shocking 5th novel in the thrilling Dirty Girls series', '… perfect for fans of …', 'Für Minecraft-Fans …',
# 'Bridgerton-Fans werden diese Reihe lieben', 'Die … Reihe … geht weiter!', 'Nobelpreis für Literatur 2023', 'Der charmanteste und
# erbaulichste Roman 2024', 'Erstmals auf Deutsch', 'Neu übersetzt von X', 'Mit einer Einführung von X', 'With an introduction by X').
# The '<adjective> novel / read / series from <name>' form is blurb660a (needs an ad adjective or the book's author as the name)
# (a credit in CAPITALS is a work or a character, no press source: "'To be or not to be, that is the question' HAMLET" stays, F655)
_QNAME660A = r"(?=[^,()]*?(?-i:[a-zß-ÿ]))(?-i:[A-ZÀ-ÖØ-Þ])[\w.'’-]*(?:\s+(?:(?-i:[A-ZÀ-ÖØ-Þ])[\w.'’-]*|von|van|de|der|den|du|le|la|di|da|del|ten|zu)){0,4}"
RE_QUOTE_CREDIT660A = re.compile(rf"(?i)^\W{{0,2}}?[»«„“”\"'‘’](?=\S)(?P<q>.{{2,300}}?\S)[«»“”\"'’‘]\s*[-–—,:]?\s*(?P<br>\()?\s*(?!(?:the|an?|ein|eine|der|die|das|und|and|mit|with)\s)"
                                 rf"{_QNAME660A}(?:\s*,\s*[\w.'’&-]+(?:\s+[\w.'’&-]+){{0,3}})?\s*\)?\s*$")
RE_BLURB660A = re.compile(
    r"(?i)^(?:the|an?)\s+(?:[\w,'’-]+\s+){0,5}?(?:sequel|follow-?up)\s+to\s+\S"
    r"|^fall\s+in\s+love\s+with\s+(?:this|these|the)\b"
    r"|^(?:the\s+)?(?:start|beginning|first\s+book)\s+of\s+(?:an?|the)\s+(?:[\w,'’-]+\s+){0,5}?(?:series|saga|trilogy)\b"
    r"|^(?:from|by)\s+(?:the\s+)?(?:[\w#'’&,-]+\s+){0,8}?(?:author|writer)s?(?:\s+of\s+.{2,100})?\W*$"
    r"|^(?:the|an?)\s+(?:[\w,'’-]+\s+){0,3}?(?:\d+(?:st|nd|rd|th)|first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth|latest|next|new|final)\s+"
    r"(?:[\w-]+\s+){0,2}?(?:novel|book|instal?lment|mystery|thriller|adventure|story|romance)\s+in\s+the\s+.{0,80}?\b(?:series|saga|trilogy|chronicles|sequence)\W*$"
    r"|^\W*(?:[\w'’,-]+\s+){0,10}?perfect\s+for\s+fans\s+of\b"
    r"|^\W*f(?:ü|ue)r\s+(?:alle\s+)?[\wäöüß]+-fans\b|^\W*[\wäöüß]+-fans\s+(?:werden|lieben|aufgepasst)\b|^[\w'’-]+\s+fans\s+will\s+love\b"
    r"|^\W*(?:die|der|das)\s.{0,100}?\b(?:reihe|serie|saga|trilogie)\b.{0,60}?\bgeht\s+weiter\W*$"
    r"|^\W*(?:literatur-?)?nobelpreis(?:tr(?:ä|ae)ger(?:in)?)?(?:\s+f(?:ü|ue)r\s+literatur)?(?:\s+(?:19|20)\d\d)?\W*$"
    r"|^\W*(?:winner\s+of\s+the\s+)?nobel\s+prize(?:\s+(?:in|for)\s+literature)?(?:\s+(?:19|20)\d\d)?\W*$"
    r"|^(?:der|die|das)\s+(?:[\wäöüß-]+ste[nrs]?\s+(?:und\s+)?)+(?:[\wäöüß-]+\s+)?(?:roman|krimi|thriller|buch|liebesroman|h(?:ö|oe)rbuch)\s*(?:des\s+jahres\s*)?(?:(?:19|20)\d\d)?\W*$"
    r"|^\W*(?:jetzt\s+)?(?:erstmals|endlich|zum\s+ersten\s+mal)\s+(?:auf|in)\s+deutsch(?:er\s+(?:sprache|(?:ü|ue)bersetzung))?\W*$"
    r"|^\W*(?:neu|erstmals|vollst(?:ä|ae)ndig)\s+(?:(?:ü|ue)bersetzt|(?:ü|ue)bertragen)\s+(?:von|aus)\s+\S.{1,60}$"
    r"|^\W*mit\s+(?:einer|einem)\s+(?:neuen\s+)?(?:einf(?:ü|ue)hrung|einleitung|vorwort|nachwort)\s+von\s+\S.{1,60}$"
    r"|^\W*with\s+an?\s+(?:new\s+)?(?:introduction|foreword|afterword)\s+by\s+\S.{1,60}$"
    r"|^\W*nach\s+(?:einer|einem|dem|der)\s+(?:idee|figurenwelt|figur|vorlage|motiven|geschichte)\s+von\s+\S.{1,60}$")
# '<article> <adjectives> novel / read / series ... from / by <Name>' (optionally ', author of <title>')
RE_FROM_NAME660A = re.compile(r"(?i)(?:^|[.!?]\s+)(?:the|an?|this)\s+(?P<adj>(?:[\w,'’-]+\s+){1,6}?)(?:novel|read|series|story|saga|thriller|mystery|romance|"
                              r"tale|page-?turner|book|memoir|debut|romcom|rom-com)\s+(?:from|by)\s+(?P<name>(?-i:[A-Z])[\w.'’-]*(?:\s+(?-i:[A-Z])[\w.'’-]*){0,3})"
                              r"(?P<auth>\s*,\s*(?:the\s+)?(?:[\w-]+\s+){0,3}?author\s+of\s+.{2,100})?(?:\s+for\s+(?:19|20)\d\d)?\W*$")  # F661A: an initial ('Fenella J Miller'), '… for 2026'
_AD_ADJ660A = re.compile(r"(?i)\b(?:uplifting|heart-?warming|heart-?breaking|unforgettable|gripping|joyful|romantic|moving|emotional|feel-?good|cosy|cozy|"
                         r"charming|utterly|brilliant|stunning|captivating|enchanting|hilarious|thrilling|twisty|addictive|delightful|unputdownable|"
                         r"page-?turning|gritty|spellbinding|riveting|breathtaking|sweeping|poignant|dazzling|irresistible|compelling|shocking|chilling|"
                         r"heart-?stopping|explosive|epic|sizzling|steamy|swoon-?worthy|unmissable|highly\s+acclaimed|acclaimed|bestselling)\b")
# F664 (review300_g24 #35, B0H4P2P5JT, B0H8YG24VS): a nameless blurb - 'from the <praise> author / novelist / bestseller / queen of … /
# national treasure' at the END of a line that also says 'new', a year or a praise word ('The new 2027 crime thriller from the
# multi-million selling author'); real 'from the' subtitles ('Life Lessons from the Wilderness', 'Notes from the Author's Garden') stay
RE_FROM_THE664 = re.compile(r"(?i)\bfrom\s+the\s+(?:[\w,'’&-]+\s+){0,6}?(?:author|writer|novelist|storyteller|bestseller|"
                            r"(?:queen|king|master|mistress|godmother|godfather|doyenne)\s+of\s+(?:[\w'’-]+\s+){0,3}[\w'’-]+|national\s+treasure)[\s.!]*$")
RE_NEW_YEAR664 = re.compile(r"(?i)\b(?:(?:brand[- ])?new|latest|(?:19|20)\d\d|multi-?million|million-?copy|beloved|best-?loved|much-?loved|best-?selling|no\.?\s*1)\b")
# tails / heads that go while a real front / rest stays: an award line ('… - Non-Fiction Book of the Year 2025, An Post Irish Book Awards',
# '… Dunnes Stores SHORTLISTED FOR THE IRISH BOOK AWARDS 2025'), 'as Seen on BookTok' / 'Featured on Channel 4's …', '… vom Autor der
# "Sternstunden der Menschheit"', a German 'Neuausgabe' line ('… wird. Überarbeitete und erweiterte Neuausgabe'), 'Radio 4 Book of the Week, …'
# and an edition head ('Twenty-Fifth Anniversary Edition: The Trouble with Gold Stars …')
RE_AWARD_PART660A = re.compile(r"(?i)^\W*(?:the\s+)?(?:winner|shortlisted|long-?listed|nominated|finalist)\b.{0,90}?\b(?:awards?|prize|book\s+of\s+the\s+year|medal)\b.{0,60}$"
                               r"|^\W*(?:shortlisted|long-?listed|nominated)\s+for\s+(?:the\s+)?\S.{1,80}$"
                               r"|^\W*(?:[\w-]+\s+){0,4}?book\s+of\s+the\s+year(?:\s+(?:19|20)\d\d)?(?:\s*,\s*.{2,60}?\bawards?)?\W*$")
RE_AWARD_CAPS660A = re.compile(r"\s+(?:(?:WINNER|SHORTLISTED|LONGLISTED|LONG-LISTED|NOMINATED|FINALIST)\b[A-Z0-9 ,'’&:.-]{6,120})$")
RE_SEEN_ON660A = re.compile(r"(?i)(?:\s*,\s*|\s+)(?:as\s+)?(?:seen|featured|heard)\s+(?:on|in)\s+(?:[\w'’&.-]+\s*){1,6}$")
RE_AUTHOR_OF660A = re.compile(r"(?i)\s*[-–,.]?\s+(?:vo[mn]\s+(?:der\s+)?(?:bestseller-?)?(?:autor|autorin)\s+(?:von\s+|des\s+|der\s+)?"
                              r"|(?:from|by)\s+the\s+(?:[\w-]+\s+){0,3}?author\s+of\s+)[»«„“\"'‘]?[^»«„“”\"|·—]{2,80}[«»“”\"'’]?\s*\.?$")
RE_NEUAUSGABE660A = re.compile(r"(?i)(?:\.\s+|\s*[,:(]\s*|\s+[-–/]\s+)(?:(?:(?:ü|ue)berarbeitete|erweiterte|aktualisierte|komplett|vollst(?:ä|ae)ndig)\w*[\s,]*(?:und\s+)?)*"
                               r"(?:neuausgabe|neuauflage|sonderausgabe|jubil(?:ä|ae)umsausgabe)\s*\)?\s*$")
RE_ED_HEAD660A = re.compile(rf"(?i)^\W*{_ED_RUN642}\s*[:–-]\s+(?=\S)")
RE_BOOK_WEEK660A = re.compile(r"(?i)^\W*(?:(?:as\s+heard\s+on\s+)?(?:bbc\s+)?radio\s+4(?:'s)?\s+book\s+of\s+the\s+week)\s*[,:–-]\s*(?=\S)")
# F661A (corpus batch 16 part A, review300_g15 #210 / #287 + 9 outside, review300_g16 #137 / #241 + 6 outside): more blurb / credit / shop
# lines as the WHOLE subtitle / part. English: 'Translated (and Narrated) by X', 'Translated from the German by X', 'Narrated by X',
# ', for fans of X' after a kind noun, '… in the 25th Eagles of the Empire novel!', 'Collect them all!', '… Read to me book for the entire
# family to enjoy.', 'From the familiar and much-loved face on our television screens …', '… BRAND NEW for 2026!', '…a heartwarming and
# uplifting staycation treat of a read!', the shop line 'by Michael C. Stone (2007-05-03)'; German: 'Die große Fortsetzung des
# Weltbestsellers »Die Firma«', 'Der Autor von "Der Glaspalast" mit seinem neuen …', 'Ein Romantasy-Roman der Atlas-Six-Autorin', '… ein
# Muss für Grusel- und Wednesday-Fans!' ('-Fans' anywhere, not only at the head)
RE_BLURB661A = re.compile(
    r"(?i)^\W*(?:newly\s+)?translated(?:\s+and\s+(?:narrated|read|introduced|edited|annotated))?(?:\s+from\s+the\s+[\w-]+)?(?:\s+by\s+\S.{1,60})?\W*$"
    r"|^\W*(?:read|narrated|performed)\s+by\s+(?:the\s+author|(?-i:[A-Z])\S*(?:\s+\S+){0,4})\W*$"
    r"|^(?:the|an?)\s.{3,120}?\b(?:novel|read|thriller|mystery|romance|saga|story|tale|series|book|romcom|rom-com|fantasy|debut),\s+(?:perfect\s+)?for\s+fans\s+of\s+\S"
    r"|\b(?:in|is)\s+the\s+(?:\d+(?:st|nd|rd|th)|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth|eleventh|twelfth|latest|next|final)\s+"
    r"(?:[\w'’&-]+\s+){1,6}?(?:novel|book|mystery|thriller|adventure|instal?lment)\s*[!.]*\s*$"
    r"|^\W*collect\s+them\s+all\W*$|\bread[-\s]to[-\s]me\s+book\b|\bfor\s+the\s+(?:entire|whole)\s+family\s+to\s+enjoy\W*$"
    r"|^\W*from\s+(?:the\s+|our\s+)?(?:[\w,'’-]+\s+){0,6}?(?:face|voice|star|presenter|host|comedian|actor|actress)\s+(?:on|of)\s+(?:our\s+|the\s+)?(?:[\w'’-]+\s+){0,2}?"
    r"(?:screens?|tv|television|radio|bbc|itv)\b"
    r"|\bbrand\s+new\b.{0,150}?\bfor\s+(?:19|20)\d\d\W*$"
    r"|(?:\.\.\.|…|[.!?]\s)\s*(?:an?|the)\s+(?:[\w,'’-]+\s+){0,6}?treat\s+of\s+a\s+read\W*$"
    r"|^by\s+\S.{1,60}?\s*\((?:19|20)\d\d-\d\d-\d\d\)\s*$"
    r"|^\W*(?:die\s+|eine\s+)?(?:[\wäöüß-]+\s+){0,2}?fortsetzung\s+(?:des|von|zu[mr]?)\s+(?:[\wäöüß-]+\s+){0,2}?(?:welt-?|spiegel-?|nummer-?1-?|mega-?)?bestsellers?\b"
    r"|^\W*(?:der|die)\s+(?:bestseller-?)?autor(?:in)?\s+(?:von|des|der)\s+[»«„“\"'‘]"
    r"|\b(?:der|des|vom|von\s+der|von\s+dem)\s+[\wäöüß]+(?:-[\wäöüß]+)*-(?:bestseller-?)?autor(?:in|s)?\b"
    r"|\b[\wäöüß]+-fans\b"
    r"|^\W*(?:[^\W\d_][\wäöüß-]*\s+(?:und\s+)?){0,4}?[\wäöüß-]*h(?:ö|oe)r(?:buch|spiel)\s+(?:f(?:ü|ue)r\s+(?:kinder|jugendliche)\s+)?ab\s+\d{1,2}(?:\s+jahren)?\W*$")  # 'Spannendes und witziges Vampirhörbuch ab 10'
# F661A (review300_g16 #45 'A Crime Novel', #282 'A Mystery'): a kind tagline like 'A Novel' as the whole line
# (only the plain kind - a genre tagline 'A Psychological Thriller' stays, F579 / test_f642)
RE_KINDLINE661A = re.compile(r"(?i)\W*(?:an?\s+)?(?:crime\s+novel|mystery|novel\s+of\s+crime)\W*")
RE_FROM_AUTHOR661A = re.compile(r"(?i)(?:^|[.!?]\s+|\bin\s+)(?:the|an?|this)\s+(?:[\w,'’-]+\s+){0,6}?(?:novel|read|series|story|saga|thriller|mystery|romance|tale|"
                                r"page-?turner|book|memoir|debut|romcom|rom-com|fantasy|adventure)\s+(?:[\w,'’-]+\s+){0,10}?from\s+"
                                r"(?P<name>(?-i:[A-Z])[\w.'’-]*(?:\s+(?-i:[A-Z])[\w.'’-]*){0,3})(?:\s+for\s+(?:19|20)\d\d)?\W*$")


# F662A (corpus batch 17 part A, review300_g18 / g19 / g20 = 900 never-seen imports, code a4e43b5; German 2026 new releases): ONE ad /
# blurb / award / credit test for a line or a part, the form ANYWHERE in it (blurb660a judges a ' - ' line only by a match at its start,
# the parts alone): pitch words ('Must-Listen', 'Suchtpotenzial', '… geht weiter!', 'Die dänische Antwort auf "X"', 'Nervenkitzel
# garantiert!', '… ist Kult!', 'die perfekte Sommerlektüre', 'beste Küstenkrimi-Unterhaltun[g]', '… des Sommers'), heads ('Das fulminante
# Finale der … Dilogie', 'Die Fortsetzung der epischen Dark Fantasy', 'Das Debüt der irischen Kultautorin', 'Der neue Roman der …'), author
# credits with any prefix and typos ('von Bestellerautrin', 'vom Erfolgsautor von »X«', 'von »Zimt«-Autorin', 'der Autorin von »X«', 'Die
# deutsche Ausgabe der …'), award / sales lines ('Nominiert für …', 'Shortlist …', 'Buchpreis', '130 Auflagen', 'verkaufte Bücher', 'Das
# Buchereignis des Jahres'), credits ('Volltextlesung von X', 'Foreword by X'), 'Mit exklusivem Bonuskapitel!', a genre word with a German
# ad adjective ('Spannender Abenteuer-Roman', 'Fesselnde Dark Academia Fantasy'), an adjective list ('Witzig, spannend, very British'), age
# lines ('Für Kinder ab 10 Jahren', '… Fantasy-Abenteuer ab 10'), quoted fans ('für alle »Nussknacker«-Fans'), English 'Crime Grant
# Finalist', 'Read the brilliant … from the Queen of Crime Drama', 'A gorgeously uplifting story of new beginnings!' and the book's OWN
# author named at the end after von / by / des / der ('… by Fenella J. Miller', '… des BookTok-Duos Elizabeth Sagan und James Trevino')
_ADJ662A = (r"(?:spannend|fesselnd|packend|witzig|humorvoll|hei(?:ß|ss)|heldenhaft|unwiderstehlich|temporeich|mitrei(?:ß|ss)end|"
            r"herzerw(?:ä|ae)rmend|romantisch|prickelnd|m(?:ä|ae)rchenhaft|bezaubernd|ber(?:ü|ue)hrend|bewegend|hochemotional|d(?:ü|ue)ster|episch|"
            r"dramatisch|warmherzig|erfrischend|charmant|lustig|skurril|rasant|actionreich|gef(?:ü|ue)hlvoll|sinnlich|leidenschaftlich|tiefgr(?:ü|ue)ndig|"
            r"atmosph(?:ä|ae)risch|gruselig|schaurig|herzzerrei(?:ß|ss)end|turbulent|aufregend|zauberhaft|unterhaltsam|hochspannend|nervenaufreibend|"
            r"beklemmend|abgr(?:ü|ue)ndig|fulminant|grandios|herrlich|wunderbar|opulent|genial)")
_GENRE662A = (r"[\wäöüß-]*(?:roman|romane|thriller|krimi|krimis|fantasy|romance|romantasy|dystopie|mystery|lovestory|liebesgeschichte|jugendbuch|"
              r"h(?:ö|oe)rbuch|unterhaltung|lekt(?:ü|ue)re|feelgood|dilogie|trilogie|-abenteuer|abenteuerroman)\b")
_INTENS662A = r"(?:(?:herrlich|wunderbar|sehr|so|einfach|zutiefst|absolut|unglaublich|extrem|total|richtig|hoch)\s+)?"
_AUTH662A = r"aut(?:o)?r(?:in|innen|s)?"
RE_AD662A = re.compile(
    r"(?i)\bmust-?listen\b|^\W*must-?read\b|\bsuchtpotenzial\b|\bsuchtfaktor\b"
    r"|[\wäöüß-]*(?:abenteuer|reihe|serie|saga|roman|fantasy|romance|romantasy|thriller|krimi|trilogie|dilogie)\b.{0,120}?\bgeht\s+weiter\W*$"
    r"|^\W*(?:die|eine)\s+(?:[\wäöüß-]+\s+){0,2}?antwort\s+auf\s+[»„“\"'‚]"
    r"|\b(?:nervenkitzel|spannung|g(?:ä|ae)nsehaut|herzklopfen|lachanf(?:ä|ae)lle|lacher|spa(?:ß|ss)|tr(?:ä|ae)nen|suchtgefahr|kopfkino|happy\s+end)\s+garantiert\b"
    r"|\bist\s+kult\s*!|\b(?:die|das|der|den)\s+perfekte[nrs]?\s+(?:[\wäöüß-]*(?:lekt(?:ü|ue)re|h(?:ö|oe)rbuch|thriller|krimi|roman|romance|geschenk)\b|(?:sommer|urlaubs|strand|ferien|weihnachts)[\wäöüß-]*)"
    r"|\bnicht\s+mehr\s+losl(?:ä|ae)sst\b|,\s*(?:das|der|die)\s+dich\s+(?:an\s+deinem|nicht|um\s+den)\b|\bbeste[n]?\s+[\wäöüß-]*unterhalt\w*|\bvoller\s+(?:[\wäöüß-]+\s+)?(?:plot-?)?twists?\b"
    r"|\b[\wäöüß-]+ste[nrs]?\s+[\wäöüß-]*(?:roman|krimi|thriller|buch|h(?:ö|oe)rbuch|romance|lekt(?:ü|ue)re)\s+des\s+(?:jahres|sommers|winters|herbstes|fr(?:ü|ue)hlings)\b"
    r"|^\W*(?:(?:das|die|der)\s+)?(?:[\wäöüß-]+\s+){0,3}?(?:finale|fortsetzung|deb(?:ü|ue)t|prequel|auftakt)\s+(?:der|des|vom|von|zu[mr])\s+.{0,80}?"
    rf"[\wäöüß»«„“\"-]*(?:reihe|serie|saga|trilogie|dilogie|dystopie|fantasy|romantasy|romance|thriller|krimi|roman|geschichten|abenteuer|{_AUTH662A}|bestsellers?|welterfolgs?)\b"
    r"|^\W*(?:der|die|das|ein|eine)\s+neue\s+(?:gro(?:ß|ss)e\s+)?[\wäöüß-]*(?:roman|thriller|krimi|romance|fantasy|bestseller)\b"
    rf"|\b(?:vo[mn]|von\s+der|von\s+dem|der|des)\s+(?:[\wäöüß-]+\s+){{0,3}}?(?:[»«„“\"][^»«„“”\"]{{1,60}}[«»“”\"]-?)?[\wäöüß-]*(?:bests?eller|erfolgs|kult|spiegel|booktok|tiktok|star|top|nummer-?1)-?{_AUTH662A}\b"
    rf"|[»«„“\"][^»«„“”\"]{{1,60}}[«»“”\"]-(?:[\wäöüß]+-?)?{_AUTH662A}\b|\b(?:der|des)\s+{_AUTH662A}\s+(?:von|des)\s+[»«„“\"]"
    r"|^\W*die\s+deutsche\s+ausgabe\s+(?:der|des|von)\b"
    r"|\bnominiert\s+f(?:ü|ue)r\b|\b(?:short|long)-?list(?:e)?\b|\b[\wäöüß-]*buchpreis(?:es)?\s+(?:19|20)\d\d\b|\b(?:\d[\d.,]*|millionen?)\s+(?:verkaufte|auflagen\b)|\bverkaufte[n]?\s+(?:b(?:ü|ue)cher|exemplare)\b"
    r"|\bbuchereignis\b|^\W*(?:ungek(?:ü|ue)rzte\s+|gek(?:ü|ue)rzte\s+|volltext)?lesung\s+(?:von|mit)\s+\S|^\W*gelesen\s+von\s+\S"
    r"|^\W*(?:with\s+an?\s+)?(?:foreword|preface|afterword|introduction)s?\s+(?:by|from)\s+(?-i:[A-Z])\S*(?:\s+\S+){0,4}\W*$"
    r"|\bmit\s+(?:(?:exklusive[mn]?|zus(?:ä|ae)tzliche[mn]?)\s+)?bonus-?\s*(?:kapitel|geschichte|story|szene)\b|^\W*includes?\s+(?:an?\s+)?(?:exclusive\s+)?bonus\s+(?:story|chapter|novella|epilogue)\b"
    rf"|\b(?:atemberaubend|unglaublich|irre|wahnsinnig|unfassbar|herrlich|wunderbar|zutiefst)\s+{_ADJ662A}\b"
    rf"|\b{_ADJ662A}[\wäöüß-]*\s+(?:[\wäöüß-]+\s+){{0,3}}?{_GENRE662A}|\b(?:hoch)?{_ADJ662A}\w*\s+(?:ya|new\s+adult)\b"
    rf"|(?:^|[.!?:]\s+)\W*{_INTENS662A}{_ADJ662A}[\wäöüß]*\s*(?:,\s*|\s+(?:und|&)\s+){_INTENS662A}{_ADJ662A}"
    # (an age line only as its own sentence or right after a fiction kind: '55 kreative Lernangebote für Kinder von 3 bis 10 Jahren' stays)
    r"|(?:^|[.!?]\s+)\W*f(?:ü|ue)r\s+(?:alle\s+)?(?:kinder|jungen|m(?:ä|ae)dchen|jugendliche|leser(?:innen)?|teens?)(?:\s+und\s+(?:m(?:ä|ae)dchen|jungen|jugendliche|erwachsene))?\s+(?:ab|von)\s+\d{1,2}(?:\s*(?:-|–|bis)\s*\d{1,2})?(?:\s+jahren?)?\W*$"
    r"|[\wäöüß-]*(?:roman|thriller|krimi|fantasy|romantasy|mystery|abenteuer|dystopie|romance|reihe|serie|trilogie|saga)\s+(?:f(?:ü|ue)r\s+(?:alle\s+)?(?:kinder|jungen|m(?:ä|ae)dchen|jugendliche)(?:\s+und\s+(?:m(?:ä|ae)dchen|jungen))?\s+)?ab\s+\d{1,2}\b"
    r"|\bein\s+buch\s+f(?:ü|ue)r\s+junge\s+(?:menschen|leser\w*)\s+ab\s+\d"
    r"|[»«„“\"][^»«„“”\"]{1,60}[«»“”\"]-fans\b|^\W*(?:zum\s+ersten\s+mal|erstmals)\s+(?:erscheinen|erscheint|vereint|in\s+einem\s+band)\b|^\W*achtung[,:!]?\s+(?:es\s+wird\s+)?(?:hei(?:ß|ss)|spicy|spice|suchtgefahr)"
    r"|^\W*(?:[\w'’&-]+\s+){0,5}?(?:prize|award|grant|medal|dagger)s?\s+(?:finalist|winner|nominee)\W*$|^\W*(?:finalist|winner|nominee)\s*(?:,|:|-|of|for)\s+(?:the\s+)?.{2,80}?\b(?:prize|award|grant|medal|dagger)s?\b.{0,40}$"
    r"|^\W*read\s+the\s+.{0,80}?\bfrom\s+(?:the\s+)?(?:queen|king|master|mistress|godfather|godmother|grandmaster|doyenne|princess|prince)\s+of\b")
RE_AD_EN662A = re.compile(r"(?i)^(?:an?|the)\s+(?:[\w-]+ly\s+)?(?:[\w'’-]+\s+){0,2}?(?:story|read|tale|romance|novel|page-?turner)\s+(?:of|about)\b[^!?]{2,120}!\s*$")


def ad662a(p, authors=None):
    """F662A: the start of the first ad / blurb form in the line / part (see above), None = none."""
    p = re.sub(r'\s+', ' ', str(p or '')).strip()
    # a trailing bracket is judged alone by shop_cut642 ('Weltkriegs-Thriller über ein deutsches U-Boot im Einsatz (Spannende U-Boot Romane von EK-2 Publishing)')
    if len(re.findall(r'[^\W\d_]', c_ := re.sub(r'\s*\([^()]*\)\s*$', '', p))) >= 3: p = c_
    if not p: return None
    if (m := RE_AD662A.search(p)): return m.start()
    if RE_AD_EN662A.match(p) and _AD_ADJ660A.search(p): return 0  # 'A gorgeously uplifting story of new beginnings!'
    # the book's OWN author at the end after von / by / des / der (a name that is NOT the author stays: 'Briefe von Kafka' on another author;
    # 'from' is no credit: 'Advice & Inspiration from YouTube Sensation Chelsea Crockett')
    au_ = [a for a in (_fold651(x) for x in authors or [] if isinstance(x, str)) if len(a.split()) >= 2]
    # - only with a role word in front ('von Bestellerautrin Corina Bomann', 'des bekannten BookTok-Duos …') or on a kind line ('A tale of love
    # in the darkest of times by Fenella J. Miller'): 'Die gesammelten Schriften von Jeff Bezos', 'And Other Poems by Maya Angelou', 'A New
    # Translation by Caroline Alexander', 'Insights on Work and Life by Arthur C. Brooks' stay
    if au_ and (m := re.search(r"(?i)\b(?:von|vom|by|des|der)\s+(?P<w>(?:[\wäöüß»«„“”\"'’-]+\s+){0,4}?)(?P<n>(?-i:[A-ZÄÖÜ])[\w.'’-]*(?:\s+(?:[\w.'’-]+|und|and|&)){1,8})\W*$", p)):
        tail_ = _fold651(m.group('n'))
        if any(tail_ == a or tail_.endswith(' ' + a) or tail_.startswith(a + ' und ') or tail_.startswith(a + ' and ') for a in au_) \
                and (re.search(rf"(?i){_AUTH662A}\b|duos?\b|bestseller|erfolgs|queen|king|master|meister", m.group('w') + ' ' + m.group('n'))
                     or re.match(r"(?i)(?:an?|the|ein|eine)\s+(?:[\w'’-]+\s+){0,2}?(?:tale|story|novel|romance|saga|thriller|mystery|roman|krimi|liebesroman|m(?:ä|ae)rchen)\b", p)):
            return m.start()
    return None


def first_part662a(s, authors=None):
    """F662A: a line whose ad form (ad662a) starts after a real first sentence keeps that sentence ('Das Wikinger-Mysterium. Ein spannender
    Abenteuerroman für Jungen und Mädchen ab 10' -> 'Das Wikinger-Mysterium'); '' = all ad copy; None = no ad form / not judged here (a
    ' | ' / ' - ' line: its parts are judged alone). A first sentence with a genre / kind word ('Fantasy-Trilogie in einem Reich …') or a
    teaser question / exclamation ('Was macht das Leben auf der Erde aus?', 'Erlebe, wie … schlägt!') is no real part."""
    s = re.sub(r'\s+', ' ', str(s or '')).strip()
    if not s or re.search(r'\s[|·│]\s|\s[-–—]\s', s) or ad662a(s, authors) is None: return None
    sn = [x for x in re.split(r'(?<=[.!?])\s+(?=[^\W\d_])', s) if x.strip()]
    for i in range(1, len(sn)):
        if ad662a(sn[i], authors) is not None:
            h = ' '.join(sn[:i]).strip()
            if ad662a(h, authors) is not None or h.endswith(('?', '!')) or len(h.split()) < 2 or _KIND642.match(h) \
                    or re.search(rf"(?i){_GENRE662A}|\b(?:saga|reihe|serie|series|krimi|thriller)\b|abenteuer|geschichte|\b{_ADJ662A}", h): return ''
            return h.rstrip('.').strip() if all(ad662a(x, authors) is not None or _KIND642.match(x) for x in sn[i + 1:]) else None
    return ''


RE_SENSATION680 = re.compile(r"(?i)^(?:the|an?)\s+(?:[\w'’-]+\s+){1,7}(?:sensation|phenomenon|smash[- ]hit|hit|blockbuster|bestseller)\W*$")


def blurb660a(p, authors=None):
    """F660A: the line / part is a publisher blurb, award / edition / credit note (see above) - True = no subtitle."""
    p = re.sub(r'\s+', ' ', str(p or '')).strip()
    if not p: return False
    if (mq_ := RE_QUOTE_CREDIT660A.match(p)) and (len(mq_.group('q').split()) >= 4 or re.search(r'[.!?…]$', mq_.group('q')) or mq_.group('br')): return True
    if RE_BLURB660A.search(p) or RE_AWARD_PART660A.match(p): return True  # ('"A Christmas Carol" Continues' is a real subtitle: a quote of 3 words or less without end mark)
    if RE_FROM_THE664.search(p) and (RE_NEW_YEAR664.search(p) or _AD_ADJ660A.search(p)): return True  # F664 nameless 'from the … author'
    # F680 (real-import replay B0FBSB7YMB Brimstone: 'The Utterly Addictive Enemies-To-Lovers Romantasy Sensation'): a whole line '<the/an>
    # <praise words> … sensation / phenomenon / hit / blockbuster' with a praise adjective is ad copy
    if RE_SENSATION680.match(p) and _AD_ADJ660A.search(p): return True
    if (m := RE_FROM_NAME660A.search(p)):
        nm, au_ = _fold651(m.group('name')), [_fold651(a) for a in authors or [] if isinstance(a, str) and _fold651(a)]
        if m.group('auth') or _AD_ADJ660A.search(m.group('adj')) or any(nm == a or nm.split()[-1] == a.split()[-1] for a in au_ if nm):
            return True
    # a part with 'Featured on' / 'as Seen on' that opens with an article is all ad copy ('The Moving Memoir from the Narrowboat Dweller Featured on …')
    if RE_SEEN_ON660A.search(p) and re.match(r'(?i)^(?:the|an?)\s', p) and _AD_ADJ660A.search(p): return True
    # F661A: a ' | ' / ' · ' keyword line is judged part by part (shop_cut642) - 'Easy ans Ziel kommen … | Der neue Anti-Ratgeber der
    # SPIEGEL-Bestsellerautorin' keeps its first part
    if re.search(r'\s[|·│]\s', p): return False
    # F662A: an ad / blurb form anywhere (ad662a) - on a ' - ' line only at its start (the parts are judged alone), a real first sentence
    # in front of it is kept by shop_cut642 (first_part662a)
    if (a662_ := ad662a(p, authors)) is not None and (a662_ == 0 or not re.search(r'\s[-–—]\s', p)) and not first_part662a(p, authors): return True
    # (on a ' - ' line only a match at its start: the parts are judged alone - 'Roman - Große Gefühle treffen auf elektrisierende Spannung –
    # der Auftakt der …-Reihe der …-Autorin' keeps its front like before)
    if (mb_ := RE_BLURB661A.search(p)) and (mb_.start() == 0 or not re.search(r'\s[-–—]\s', p)): return True
    # F661A (review300_g16 outside: 'A laugh-out-loud getaway romance full of sunshine from Leonie Mack', 'A BRAND NEW heartwarming story of
    # family secrets, sisterhood and second chances from Helen Rolfe', 'Practical Magic meets Bridgerton in this witchy historical romance
    # from Darcy McGuire for 2026'): words between the kind noun and 'from <Name>' - only when <Name> is the book's author
    if (m := RE_FROM_AUTHOR661A.search(p)):
        nm, au_ = _fold651(m.group('name')), [_fold651(a) for a in authors or [] if isinstance(a, str) and _fold651(a)]
        if nm and any(nm == a or (len(nm.split()) >= 2 and nm.split()[-1] == a.split()[-1]) for a in au_): return True
    return False


def blurb_cut660a(s):
    """F660A: the line without a blurb TAIL / head (award, 'as Seen on', 'vom Autor der »X«', 'Neuausgabe', 'Radio 4 Book of the Week, ',
    an edition head) - a real front / rest of 3+ letters stays; unchanged when nothing matches."""
    x = s
    for rx in (RE_AWARD_CAPS660A, RE_SEEN_ON660A, RE_NEUAUSGABE660A):
        if len(re.findall(r'[^\W\d_]', c_ := rx.sub('', x).strip(' ,:;-–')) ) >= 3: x = c_
    if (m := RE_AUTHOR_OF660A.search(x)) and len(re.findall(r'[^\W\d_]', h_ := x[:m.start()].strip(' ,:;-–|·'))) >= 3:
        pitch_ = lambda p: bool(re.match(r'(?i)^(?:eine?|an?|the|der|die|das)\s', p) and len(p.split()) <= 4)
        pp_ = re.split(r'\s+[-–]\s+', h_)  # the pitch right before it goes with it ('Roman - Das große Epos vom Autor der …')
        if re.search(r'[|·]\s*$', x[:m.start()]): x = h_  # its own ' | ' part ('… erklärt | Vom Autor von »…«')
        elif len(pp_) == 1: x = '' if re.match(r'(?i)^(?:wie|like)\s', h_) or len(h_.split()) <= 2 or pitch_(h_) else h_
        else: x = ' - '.join(pp_[:-1]) if pitch_(pp_[-1]) else h_
        x = '' if _KIND642.match(x) else x  # only 'Roman' left
    for rx in (RE_BOOK_WEEK660A, RE_ED_HEAD660A):
        if x and len(re.findall(r'[^\W\d_]', c_ := rx.sub('', x).strip())) >= 3: x = c_
    return x


def shop_cut642(sub, lang=None, authors=None, _again=True):
    """F642: the subtitle without shop parts (see above) - '' when nothing of the book is left. Parts are split at ' | ' / ' · ' (Amazon /
    Audible.de keyword lines: only the first part is the subtitle; a kind word or pitch as first part makes it all shop text) and at
    ' - ' (only the kind / pitch parts go: 'Familienchaos ahoi - Roman' -> 'Familienchaos ahoi'). A plain subtitle comes back unchanged."""
    s = re.sub(r'\s+', ' ', str(sub or '')).strip()
    if not s: return sub
    if (e_ := en_bracket642(s, lang)) is not None: s = e_
    # F660A: U+2502 as a part separator; a blurb / award / edition line as the whole line, else its tail / head only
    s = re.sub(r"\s+│\s+", " | ", s)
    # F662A (review300_g18 #192 '… die große Fragen stellen| Einzigartige Mischung …'): a pipe with a space on one side only is a separator too;
    # a real first sentence before an ad form stays alone ('Das Wikinger-Mysterium. Ein spannender Abenteuerroman für Jungen und Mädchen ab 10')
    # (a line the whole-line test drops stays dropped: 'Gefahr, Geheimnisse und ein unwiderstehlicher Highlander| Gefühl- und Spice-Garantie von
    # der Besteseller-Autorin der Adairs-Reihe', batch 16's fix)
    if re.search(r"(?<=\S)\|\s+|\s+\|(?=\S)", s) and blurb660a(s, authors): s = ''
    s = re.sub(r"(?<=\S)\|\s+|\s+\|(?=\S)", " | ", s)
    s0_ = s
    if (h662_ := first_part662a(s, authors)): s = h662_
    # F663 (corpus g21 5.1 B0G43MN3HC 'Mörderische Geheimnisse - Auftakt der packenden … der »Inheritance Games«-Autorin', g22 B0HQBS92T8
    # 'Fantasy-Abenteuer für Kinder ab 10 – Drei Geschwister und der Drache ohne Farben'): a line of TWO ' - ' parts where one is a blurb and the
    # other a short real name (2-8 words, no kind / pitch / age / blurb form) keeps that part
    if len(p663_ := [x.strip() for x in re.split(r'\s+[-–]\s+', s)]) == 2 and blurb660a(s, authors):
        k663_ = [x for x in p663_ if not blurb660a(x, authors) and ad662a(x, authors) is None]
        if len(k663_) == 1 and 2 <= len(k663_[0].split()) <= 8 and re.match(r'[A-ZÄÖÜ»"„]', k663_[0]) and not re.search(r'\d|[!?]', k663_[0]) \
                and not re.search(r'(?i)deb(?:ü|ue|u)t|gefeiert|bestseller|preisgekr|erfolgs|celebrated|acclaimed|award|autor|author', k663_[0]) \
                and not (_KIND642.match(k663_[0]) or _PITCH642.search(k663_[0]) or RE_KIDS_AGE644.match(k663_[0]) or RE_KIDS_AGE_EN649.match(k663_[0])):
            s = k663_[0]
    s = "" if blurb660a(s, authors) else blurb_cut660a(s)
    s = "" if s and blurb660a(s, authors) else s  # what is left of it may be one itself ('Shortlisted for the HWA Gold Crown, from the bestselling author of …')
    junk = lambda p: bool(_KIND642.match(p) or _PITCH642.search(p) or RE_SUB_JUNK640.match(p) or RE_EDITION_ONLY642.match(p) or RE_KIDS_AGE644.match(p) or RE_KIDS_AGE_EN649.match(p) or blurb660a(p, authors))
    if re.search(r'\s[|·]\s', s):
        parts = [p.strip() for p in re.split(r'\s+[|·]\s+', s) if p.strip()]
        # F652 (corpus batch 7, review300_g4 outside the sample: '7 Books | ...', '2 in 1 Buch | ...'): a bare pack count as the first part
        # is no subtitle either
        # F660A (review300_g13 N1 'romantic suspense meets dead best friend │ Spannungsgeladener Roman'): a first part all in lower case (3+ words) is a keyword line too
        s = '' if not parts or junk(parts[0]) or (len(parts) >= 2 and parts[0] == parts[0].lower() and len(parts[0].split()) >= 4 and not re.search(r'\d', parts[0])) or re.fullmatch(r'(?i)\W*\d{1,3}\s*(?:-?\s*in\s*-?\s*1\s*)?(?:books?|b(?:ü|ue)cher|buch|b(?:ä|ae)nde|teile|folgen)\W*', parts[0]) else parts[0]
        # F661A (review300_g15 B0H3C5CBGR '… from the KJV of the Bible (Breaking Down the Bible | A … into Modern English, 31)'): a bracket
        # the split cut open goes ('… of the Bible (Breaking Down the Bible' -> '… of the Bible')
        if s and s.count('(') > s.count(')') and len(re.findall(r'[^\W\d_]', c_ := re.sub(r'\s*\([^()]*$', '', s).strip(' ,:;-–'))) >= 3: s = c_
    if s and re.search(r'\s[-–]\s', s):
        # a dash inside a quote ('»Reacher – Staffel 3«') is no separator
        q_ = re.sub(r'[»„“"][^»«„“”"]*[«“”"]', lambda m: m.group(0).replace(' – ', ' \x00 ').replace(' - ', ' \x01 '), s)
        parts = [p.strip().replace(' \x00 ', ' – ').replace(' \x01 ', ' - ') for p in re.split(r'\s+[-–]\s+', q_) if p.strip()]
        keep = [p for p in parts if not junk(p)]
        # F651 (corpus batch 6, review300_g3 #148 / #195): a part written twice ('Ein Fall für Hercule Poirot - Ein Fall für Hercule
        # Poirot') is one part; after a shop cut, a kept part that stops on a function word ('Die Fortsetzung der epischen ... von' - Audible
        # cut its own copy off) or that only starts a dropped part is no subtitle either
        dd_ = [p for i_, p in enumerate(keep) if not any(_fold651(p) == _fold651(q_) for q_ in keep[:i_])]
        if len(keep) < len(parts):
            dd_ = [p for p in dd_ if not RE_CUTOFF651.search(p) and not any(len(_fold651(p)) >= 12 and _fold651(q_).startswith(_fold651(p) + ' ')
                                                                             for q_ in parts if q_ not in keep)]
            # F662A (review300_g20 #149 'Historischer Roman. Spannend und temporeich – eine Mordserie zu Beginn des 17. Jahrhunderts'): a kept part
            # in lower case right after a dropped ad part is the rest of that sentence
            dd_ = [p for p in dd_ if not (p[:1].islower() and (i_ := parts.index(p)) > 0 and parts[i_ - 1] not in keep and ad662a(parts[i_ - 1], authors) is not None)]
        if len(dd_) < len(parts): s = ' - '.join(dd_)
    s = re.sub(r'\s*\(\s*(?:roman|novel)\s*\)\s*$', '', s, flags=re.I).strip()
    if s and len(c_ := RE_BOXSET_BR644.sub('', s).strip()) >= 3: s = c_  # F644: "Blake Franklin's Early Cases (Box Set)" -> the name
    if s and sub_ad644(s): s = ''  # F644: the whole line is ad copy, a box-set count or a fan pitch
    if s and RE_EDITION_ONLY642.match(s): s = ''
    if s and RE_PITCH705.search(s): s = ''  # F705: the whole line is a screen pitch / reader credit
    if s and (c_ := RE_EDITION_TAIL642.sub('', s).strip(' ,:-–')) and len(c_) >= 3: s = c_
    if s and (c_ := RE_PRESS_QUOTE655.sub('', s).strip(' ,:-–')) != s and len(c_.split()) >= 2: s = c_  # F655
    if s and (RE_BLURB658.match(s) or RE_AWARD_LINE658.match(s)): s = ''  # F658
    if s and (RE_BLURB659.match(s) or RE_BESTSELLER_TAIL659.search(s)): s = ''  # F659
    if s and RE_KINDLINE661A.fullmatch(s): s = ''  # F661A
    # F662A: an ad bracket at the end goes alone ('… im Einsatz (Spannende U-Boot Romane von EK-2 Publishing)')
    if s and (mb_ := re.match(r'^(?P<h>.*?\S)\s*\((?P<b>[^()]+)\)\s*$', s)) and ad662a(mb_.group('b'), authors) is not None and ad662a(mb_.group('h'), authors) is None \
            and len(re.findall(r'[^\W\d_]', mb_.group('h'))) >= 3 and mb_.group('h').count('(') == mb_.group('h').count(')'): s = mb_.group('h').strip(' ,:;-–')
    # F662A (review300_g18 B0F1W3DKJG '… of the World (Shark Week Author, Ocean Biology Books, Great White Shark, Aquatic History, Science and
    # Nature Books,'): a trailing keyword bracket in Title Case - left open with 3+ items, or closed with 4+ items and a shelf word
    if s and len(re.findall(r'[^\W\d_]', c_ := re.sub(r'\s*\((?:[^(),]{2,40},\s*){2,}[^(),]{0,40}$', '', s).strip(' ,:;-–'))) >= 3: s = c_
    if s and re.search(r'(?i)\b(?:books?|author|guide|gifts?|for\s+(?:kids|adults|beginners))\s*[,)]', s) \
            and len(re.findall(r'[^\W\d_]', c_ := re.sub(r'\s*\((?:[^(),]{2,40},\s*){3,}[^(),]{2,40}\)\s*$', '', s).strip(' ,:;-–'))) >= 3: s = c_
    # F662A: what a partial cut left is judged again ('Roman - Die dänische Antwort auf "Downton Abbey" – opulent, …', 'Das Buchereignis des Jahres: …')
    if _again and s and s != s0_: s = shop_cut642(s, lang, authors, _again=False) or ''
    return s if s != re.sub(r'\s+', ' ', str(sub or '')).strip() else sub


# F644 (corpus batch 2, manual review of 300 replayed imports): shop lines Audible gives as a subtitle that say nothing about the book -
# KDP ad copy ('An absolutely gripping and twisty psychological thriller', 'A thrilling read of corruption, danger and revenge by Andrew
# Warren', 'The masterpiece of historical fiction perfect for fans of ALEXANDER'), box-set counts ('Four-Book Series', '12 Book Mail Order
# Bride Boxset', '25 Book Box Set', 'Epic LitRPG Boxset') and fan pitches as the whole line. 'gripping' / 'thrilling' alone are no ad
# ('A Gripping Account of Terror, Betrayal ...' and 'The Thrilling Story of the First Mission to the Moon' are real subtitles): only with
# a genre / reading noun ('thriller', 'mystery', 'read', 'page-turner' ...)
_NUM_W644 = r"(?:\d+|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|zwei|drei|vier|f(?:ü|ue)nf|sechs|sieben|acht|neun|zehn)"
_AD_STRONG644 = re.compile(r"(?i)\b(?:unputdownable|addictive|jaw-?dropping|page-?turner|twisty|nail-?biting|heart-?pounding|pulse-?pounding|"
                           r"heart-?stopping|edge-of-(?:your|the)-seat|must-?read|brand\s+new\b.*\bfor\s+20\d\d|perfect\s+for\s+(?:fans|20\d\d|autumn|"
                           r"summer|winter|spring|christmas|the\s+holidays))\b")
_AD_WEAK644 = re.compile(r"(?i)\b(?:gripping|thrilling|spellbinding|riveting|breathtaking)\b.*\b(?:thrillers?|myster(?:y|ies)|read|romance|crime|"
                         r"novel|suspense|page-?turner|whodunn?it)\b")
RE_BOXSET644 = re.compile(rf"(?i)^\W*(?:(?:the|an?|ein|eine)\s+)?(?:complete\s+)?{_NUM_W644}[-\s]+(?:books?|b(?:ü|ue)cher|band|b(?:ä|ae)nde)\b[^:;|]{{0,60}}?"
                          r"(?:series|serie|reihe|box\s*set|boxset|bundle|collection|sammelband|set)\W*$"
                          r"|^(?:[^:;|()'’]{0,60}?\s)?(?:box\s*set|boxset|bundle)\W*$")  # not a named set: "Blake Franklin's Early Cases (Box Set)"
RE_BOXSET_BR644 = re.compile(r"(?i)\s*\(\s*(?:box\s*set|boxset|bundle)\s*\)\s*$")
# F644: Audible.de's age line as a part of the subtitle ('Für Kinder ab 5 Jahren', 'Abenteuer-Hörbuch für Kinder ab 8 Jahren') and a line
# that calls itself a 'Hörbuch für Kinder' ('Erlebe, wie ... Höllisch lustiges Hörbuch für Kinder ab 10 Jahren')
RE_KIDS_AGE644 = re.compile(r"(?i)^\W*(?:[\w-]+\s+){0,2}?(?:[\w-]*h(?:ö|oe)rbuch\s+)?f(?:ü|ue)r\s+(?:kinder|jugendliche)\s+ab\s+\d+(?:\s+jahren?)?\W*$")
# F649 (corpus batch 4, review300_f1 #193 'Soccer Books For Kids 8-12'): the English age line - a shelf word ('Books', 'Stories') + 'for
# kids / children / boys / girls / teens (ages) N(-M)', or the age alone ('For Ages 8-12', 'Ages 4-8'). Topic words without a shelf word
# ('Fun Facts for Kids 8-12') stay
RE_KIDS_AGE_EN649 = re.compile(r"(?i)^\W*(?:(?:[\w'’-]+\s+){0,2}?(?:(?:picture|chapter|activity|bedtime|baby|board)\s+)?(?:books?|stories|story|novels?)\s+)?"
                               r"for\s+(?:kids|children|boys|girls|teens|tweens|toddlers|young\s+readers)(?:\s+(?:ages?|aged))?\s+\d{1,2}\s*(?:(?:-|–|to)\s*\d{1,2}|\+|\s+and\s+up)?\W*$"
                               r"|^\W*(?:for\s+)?(?:ages?|aged)\s+\d{1,2}\s*(?:(?:-|–|to)\s*\d{1,2}|\+|\s+and\s+up)?\W*$")
RE_KIDS_LINE644 = re.compile(r"(?i)\bh(?:ö|oe)rbuch\s+f(?:ü|ue)r\s+(?:kinder|jugendliche)\b")
RE_FANS_LINE644 = re.compile(r"(?i)^\W*(?:[\w'’-]+\s+){0,8}?(?:perfect\s+for\s+fans\s+of|for\s+fans\s+of|f(?:ü|ue)r\s+fans\s+von)\b")


def sub_ad644(sub):
    """F644: the whole subtitle is shop text - ad copy (a line opening with an article and carrying a strong ad word, or 'gripping' /
    'thrilling' with a genre noun), a box-set count, or a fan pitch. Real subtitles (no article, no ad word) never match."""
    s = str(sub or '').strip()
    if not s: return False
    if RE_BOXSET644.match(s) or RE_FANS_LINE644.match(s) or RE_KIDS_AGE644.match(s) or RE_KIDS_LINE644.search(s) or RE_KIDS_AGE_EN649.match(s): return True
    if re.match(r'(?i)^(?:an?|the)\s', s) and (_AD_STRONG644.search(s) or _AD_WEAK644.search(s)): return True
    return False


# F644: a series / imprint label as the subtitle of a book that has NO series at all (folder / ABS / Audible): 'Joyce McPherson
# Biographies', 'Made for Success Collection', 'MIT Press Essential Knowledge Series', 'The Neville Collection, Book 2', 'Nonprofit Law
# Series, Book 1', 'The Pack Series Book Five Part II: The Trafficking Ring' (-> the rest after the label). Without a number only the
# kind words Series / Collection(s) / Biographies / Library (Saga / Trilogy / Chronicles name real subtitles too: 'The Plantagenet
# Chronicles'); 'A ... Collection' is a genre tagline (left to the tagline rules)
RE_NOSER_NUM644 = None  # built lazily (needs _WORD_NUM, defined further down)
RE_NOSER_BARE644 = re.compile(r"^\(?\s*(?!An?\s)(?:The\s+)?[A-Z0-9][\w'’.&!?-]*\s+(?:(?:[A-Z0-9][\w'’.&!?-]*|for|of|and|the|to|in|on|&)\s+){0,5}(?i:series|collections?|biographies|library)\s*\)?$")


def _noser_num_re644():
    global RE_NOSER_NUM644, RE_NOSER_OF649
    if RE_NOSER_NUM644 is None:
        num = rf"(?:\d+(?:\.\d+)?|[IVXLC]+|{'|'.join(_WORD_NUM)})"
        num_re_ = re.compile(rf"(?i)^\(?\s*(?P<name>(?-i:[A-Z0-9])[\w'’.&!?-]*(?:\s+[\w'’.&!?-]+){{0,7}}?)\s*,?\s+"
                                     rf"(?P<word>book|volume|vol\.?|band|teil|folge)\s+(?P<num>{num})(?:\s+of\s+(?:\d+|{'|'.join(_WORD_NUM)}))?"
                                     rf"(?:\s*,?\s+part\s+(?P<part>{num}))?\s*\)?(?:\s*:\s+(?P<rest>.+))?$")
        # F649: 'Book 12 of the Nicholas Cruwys Naval Series' (the number in FRONT, 'of the' + a capitalised name). Parallel books (threads):
        # RE_NOSER_OF649 is set BEFORE RE_NOSER_NUM644, so a thread that sees the number pattern built sees both (corpus run b4_tr: one
        # book raised 'NoneType has no attribute match')
        RE_NOSER_OF649 = re.compile(rf"(?i)^\(?\s*(?:book|volume|vol\.?)\s+(?P<num>{num})\s+(?:of|in)\s+(?:the\s+)?"
                                    rf"(?P<name>(?-i:[A-Z0-9])[\w'’.&!?-]*(?:\s+[\w'’.&!?-]+){{0,7}}?)\s*\)?$")
        RE_NOSER_NUM644 = num_re_
    return RE_NOSER_NUM644


RE_NOSER_OF649 = None  # built with RE_NOSER_NUM644
# F649 (corpus batch 4, review300_f1 cat. B - books WITHOUT a series object on Audible): more label forms - 'A Beauregard the Monster Hunter
# Collection' (an article + a capitalised name of 2+ words + Collection / Series), a series line after a dash ('Global Basics 101 – Deine
# Serie für modernes Wissen'), and a label in brackets at the END of a real subtitle ('Craft a Clear Message ... (HBR 20-Minute Manager
# Series)', '... Online (The Art & Business of Writing, Book 2)': only the bracket goes)
RE_NOSER_A649 = re.compile(r"^An?\s+(?!(?i:history|story|guide|look|celebration|journey)\b)[A-Z][\w'’.&!?-]*(?:\s+(?:[A-Z0-9][\w'’.&!?-]*|the|and|&|in|on|for|to)){1,6}\s+(?:Collection|Series)$")  # no 'of' phrase: 'A History of the World Series' is a subtitle
RE_SER_PITCH649 = re.compile(r"(?i)^(?:deine|die|eine|ihre|your|the|a)\s+(?:[\w-]+\s+)?(?:serie|reihe|buchreihe|h(?:ö|oe)rbuch(?:reihe|serie)|series)\s+"
                             r"(?:f(?:ü|ue)r|zum|zur|(?:ü|ue)ber|for|about|on)\b")
_NOSER_KIND649 = re.compile(r"(?i)^(?:the\s+)?(?:series|trilogy|saga|duology|collection|books?|set|sequence)$")


# F650 (corpus batch 5, review300_g2 #67 / #76 / #90 - books WITHOUT any series): (a) '<Name> N' alone, Audible.de's series slot ('Einfach
# Programmieren lernen 7', also with Audible.de's English translation '[Easy to Learn Programming 7]'; 1-6 capitalised words - one lower-case
# word in a name of 3+ words -, N 1-99, no
# other digit, not an age / measure line - 'Erotische Kurzgeschichten ab 18', 'Why Life Gets Better After 50', 'Formula 1'), (b) '<Name> #N'
# ('A collection of St. Patrick's Day and Valentine's Day Fairy Tales #4'; 2+ words, no 'Bestseller #1'), (c) a series line after a dash at
# the end of a real subtitle ('Wege in die Freiheit - The Power of Now! Serie': only the line goes, no number = no series fill).
_NOSER_PART650 = r"(?:und|and|&|of|the|der|die|das|des|dem|den|von|vom|zum|zur|im|in|auf|aus|mit|for|a|an|le|la|de|du|des|et)"
RE_NOSER_N650 = re.compile(rf"^(?P<name>[A-ZÄÖÜ][\w'’.!&-]*(?:\s+[\w'’.!&-]+){{0,5}})\s+0*(?P<num>[1-9]\d?)"
                           rf"(?:\s*\[[^\[\]\d]+\s0*(?P=num)\])?$")
RE_NOSER_NBAD650 = re.compile(r"(?i)\b(?:ab|at|after|over|under|to|bis|um|age|ages|alter|kids|kinder|formula|formel|section|module|modul|top|nr|no|"
                              r"number|nummer|chapter|kapitel|episode|staffel|season|teil|band|folge|book|volume|vol|part|bestseller|best|edition|"
                              r"level|stufe|klasse|grade|class|day|days|tag|tage|week|weeks|woche|wochen|step|steps|schritt|schritte|minute|minuten|"
                              r"minutes|hour|hours|stunden|year|years|jahre|jahren|plus"
                              # F673 (review300_g40 #187 'On the Front Lines with Station 8', B0F4BXFHBW 'Germany versus Russia in World War 2'):
                              # a place / unit / event number ends a real subtitle - no series label
                              r"|station|war|apollo|route|highway|flight|gate|terminal|zone|platform|sector|district|ward|room|floor|street|avenue"
                              r"|road|exit|interstate|channel|track|pier|precinct|squad|company|battalion|regiment|division|unit|area|lane|hangar|bay)\.?$")
RE_NOSER_HASH650 = re.compile(r"^(?P<name>[A-Z][^#\d:()\[\]]{3,90}?)\s*#\s?0*(?P<num>\d{1,3})$")
RE_NOSER_DASH650 = re.compile(r"^(?P<h>.*[^\W_].*?)\s+[-–]\s+(?P<l>[A-ZÄÖÜ][^-–:()\[\]\d]{2,60}?\s(?:Serie|Series|Reihe))$")


# F651 (corpus batch 6, review300_g3 #94 'A FranklinCovey Title', #180 'Book 2' on 'Terror Time' - books WITHOUT any series): a publisher's
# imprint line '<A/An> <Brand> Title' (1-3 capitalised words; 'A Novel' has none) and a bare volume label without a name (the caller may
# take the title as the series name)
RE_NOSER_TITLE651 = re.compile(r"^An?\s+(?:[A-Z][\w&.'’-]*\s+){1,3}Title$")
RE_NOSER_BOOKN651 = re.compile(r"(?i)^(?:book|band|buch|teil|volume|vol\.?)\s+0*([1-9]\d?)$")


def bare_volume651(sub):
    """F651: the number of a bare 'Book N' / 'Band N' / 'Volume N' subtitle (no name), else None."""
    m = RE_NOSER_BOOKN651.match(re.sub(r'\s+', ' ', str(sub or '')).strip())
    return str(int(m.group(1))) if m else None


def _noser650(s):
    """F650: (rest, name, number) of the forms (a)-(c) above, else None."""
    low_ = lambda nm: [w for w in nm.split()[1:] if not w[:1].isupper() and not re.fullmatch(rf'(?i){_NOSER_PART650}', w)]
    if (m := RE_NOSER_N650.match(s)) and not RE_NOSER_NBAD650.search(m.group('name')) and len(re.sub(r'\W', '', m.group('name'))) >= 3 \
            and (not low_(m.group('name')) or (len(low_(m.group('name'))) == 1 and len(m.group('name').split()) >= 3)) \
            and not _NOSER_KIND649.match(m.group('name')) and not re.fullmatch(rf'(?i){_LBL647}', m.group('name')):
        return '', m.group('name').strip(), m.group('num')
    if (m := RE_NOSER_HASH650.match(s)) and len(m.group('name').split()) >= 2 and not re.search(r'(?i)\bbest[-\s]?sell|\b(?:top|nr|no|number)\b', m.group('name')):
        return '', m.group('name').strip(' ,:;-–'), m.group('num')
    if (m := RE_NOSER_DASH650.match(s)) and len(re.sub(r'\W', '', m.group('h'))) >= 3 and len(m.group('l').split()) <= 7:
        return m.group('h').strip(), None, None
    return None


# F673 (batch 27, review300_g39 B0F5KK7XDX 'The Complete Series', g40 B0F3KZLFKP 'The Completed Series' -> series 'The Complete' /
# 'The Completed', batch 26 regression): a name made only of completeness / omnibus words is a pack note, never a series name
_OMNI_W673 = frozenset('the a an complete completed entire full whole finished box boxed set sets boxset collected collection collections omnibus ultimate definitive and &'.split())


def omni_only673(name):
    """F673: True when the series name holds only completeness / omnibus words ('The Complete', 'The Completed', 'Box Set', 'Full')."""
    ws = re.findall(r"[^\W\d_][\w'’-]*|&", str(name or '').lower())
    return bool(ws) and all(w in _OMNI_W673 for w in ws)


def noseries_name657(sub):
    """F673: _noseries_name657 without a name of completeness / omnibus words only (omni_only673)."""
    r = _noseries_name657(sub)
    if r and re.match(r"(?i)part\s+of\s+\S", r): r = re.sub(r"(?i)^part\s+of\s+", "", r)  # 'Part of The Great States Series' (B0CY57K43K)
    return None if r and omni_only673(r) else r


def _noseries_name657(sub):
    """F657: the unnumbered series name of a bare '<Name> Series' subtitle ('Clean Sweep Cozy Mystery Series' -> 'Clean Sweep Cozy Mystery'):
    2-6 words, every word capitalised, no article in front, no kind line ('Cozy Mystery Series', desc_series650, 'EMP Apocalyptic Fiction
    Series') or imprint line ('New Classics Series'), no digit; else None."""
    s = re.sub(r'\s+', ' ', str(sub or '')).strip()
    # F671 (review300_g36 B0GRC4GCND 'The River Series', g37 'The Herbal Path Series', 'The Canon of Daoist Magic Series', g35 B0GNN9QXWQ
    # '(Women Missionaries Collection)'): 'The' in front and 'of' / 'and' inside a capitalised name; a '(<Name> Collection)' bracket
    if (mc_ := re.fullmatch(r"(?:.*\S\s+)?\((?P<n>(?:[A-Z][\w'’&.-]*\s+){1,4}Collection)\)", s)) and not re.search(r'\d', mc_.group('n')) \
            and not desc_series650(mc_.group('n')) and not re.match(r'(?i)(?:the\s+)?(?:complete|classic|short|story|stories|essential|best)\b', mc_.group('n')):
        return mc_.group('n')
    # F675 (review300_g46 B07L5YN66N 'The Passport to Fluency Series', B09FFQ9P3G 'The Jim Weiss Audio Collection'): 'to' / 'in' / 'for' inside the
    # name; 'The <Name> Collection' is the series name as written
    if (mc675_ := re.fullmatch(r"The\s+(?:[A-Z][\w'’&.-]*\s+){2,4}Collection", s)) and not re.search(r'\d', s) and not desc_series650(s) \
            and not re.match(r'(?i)the\s+(?:complete|classic|short|story|stories|essential|best|ultimate|definitive|deluxe|audio|bbc|radio)\b', s):
        return s
    if (mt_ := re.fullmatch(r"The\s+(?P<n>[A-Z][\w'’&.-]*(?:\s+(?:of|and|the|to|in|for|[A-Z][\w'’&.-]*)){0,4})\s+Series", s)) and not re.search(r'\d', s) \
            and not re.search(r'(?i)\b(?:of|and|the)$', mt_.group('n')) and not desc_series650(s) and not desc_series650(mt_.group('n')) \
            and not _NOSER_KIND649.match(mt_.group('n')) and len(re.sub(r'\W', '', mt_.group('n'))) >= 4 \
            and not re.search(r'(?i)\b(?:box\s*sets?|boxsets?|bundles?|omnibus|collection|prequel|sequel)\b', mt_.group('n')) \
            and not re.search(r'(?i)\b(?:fiction|nonfiction|non-fiction|classics|library|press|editions?|publishing|mystery|mysteries|romance|thriller)$', mt_.group('n')):
        return 'The ' + mt_.group('n')
    # F675 (review300_g45 B0DDQV5JV5 'A forbidden-lovers romance (Wolf Hollow Pack series)'): a lower-case 'series' too
    # F673 (review300_g39 B00RLWQTOQ '… (Magnetic Memory Series)', B0FW6N2BHK '(ELMM Career Navigation Series)', g40 #250 "(Deacon OMaley's
    # How-To & Self-Help Series)"): a '(<Name> Series)' bracket at the end of a real subtitle (the rest stays the subtitle) -> that series
    if (mb_ := re.fullmatch(r"(?:.*\S\s+)?\((?P<n>[A-Z][\w'’&.-]*(?:\s+(?:of|and|for|the|&|[A-Z][\w'’&.-]*)){0,5})\s+(?i:series)\)", s)) \
            and not re.search(r'\d', mb_.group('n')) and len(re.sub(r'\W', '', mb_.group('n'))) >= 4 and not desc_series650(mb_.group('n')) \
            and not desc_series650(mb_.group('n') + ' Series') and not _NOSER_KIND649.match(mb_.group('n')) and not _genre_only667(mb_.group('n')) \
            and not re.search(r'(?i)\b(?:of|and|for|the)$', mb_.group('n')) \
            and not re.search(r'(?i)\b(?:fiction|nonfiction|non-fiction|classics|library|press|editions?|publishing|stories|collections?)$', mb_.group('n')):
        return mb_.group('n')
    # F673 (review300_g38 B0DSCKB27S / B0DTW9NJPC 'Inspiring Stories of Great Minds Series'): 'of' / 'and' / 'for' / '&' inside the name
    m = re.fullmatch(r"(?P<n>[A-Z][\w'’&.-]*(?:\s+(?:of|and|for|to|in|&|[A-Z][\w'’&.-]*)){0,4}\s+[A-Z][\w'’&.-]*)\s+Series", s)  # F675: 'Keys to …'
    if not m or re.match(r'(?i)(?:an?|the)\s', s) or re.search(r'\d', s) or desc_series650(s) or desc_series650(m.group('n')) \
            or _NOSER_KIND649.match(m.group('n')) or len(re.sub(r'\W', '', m.group('n'))) < 6 \
            or re.search(r'(?i)\b(?:fiction|nonfiction|non-fiction|classics|library|press|editions?|publishing)$', m.group('n')): return None  # a kind / imprint line
    return m.group('n')


# F664 (review300_g24 5.3, books WITHOUT any series): '<Name> – Book N', '<Name>: Book N', '<Name> — Volume 3-6', '<Name>, Folgen 96-100',
# '<Name> - Hörspiel 7', 'Book #16 of The Great Nations Series', 'Book #11 of the "GREAT NATIONS" series'
RE_NOSER664 = re.compile(r"^(?P<name>[A-ZÄÖÜ][^:–—()\[\]|]{2,60}?)\s*(?:\s[-–—]\s|:\s|,\s)\s*(?i:book|volume|vol\.|folgen?|teil|band|buch|h(?:ö|oe)rspiel)"
                         r"\s*#?\s*(?P<n>\d{1,4}(?:\s*-\s*\d{1,4})?)$")
# F668 (review300_g25 B0HRNFF1TW 'Book 7 of "The Great Nations" series'): a QUOTED name, the '#' optional, 'The' inside the quotes
RE_NOSER_OFQ668 = re.compile(r"^(?i:book)\s*#?\s*(?P<n>\d{1,4})\s+(?i:of)\s+(?i:the\s+)?[\"“](?i:the\s+)?(?P<name>[A-Z][^\"“”()]{2,50}?)[\"”]\s+(?i:series)$")
RE_NOSER_OF664 = re.compile(r"^(?i:book)\s*#\s*(?P<n>\d{1,4})\s+(?i:of)\s+(?i:the\s+)?[\"“']?(?P<name>[A-Z][^\"“”()]{2,50}?)[\"”']?\s+(?i:series)$")


_COMMON664 = frozenset('''present day days part parts volume volumes season seasons book books series story stories the and new old time times life
    world year years week weeks month today tonight past future history collection edition chapter chapters episode episodes short true real
    best one two three first second third last final end beginning special bonus classic classics complete selected essential official
    original extended unabridged abridged part volume level stage phase round session lesson lessons unit units module modules guide guides
    folge folgen teil band staffel heute gestern morgen zeit tag tage jahr jahre leben welt neue neuer neues alte alter erste zweite letzte
    geschichte geschichten buch reihe serie sammlung ausgabe kapitel'''.split())


def noser_label664(s):
    """F664: ('', name, number) for the label forms above, else None (a name of 1-8 words, no kind word / description / numbered name)."""
    m = RE_NOSER664.match(s) or RE_NOSER_OF664.match(s) or RE_NOSER_OFQ668.match(s)
    if not m: return None
    name, n = m.group('name').strip(' ,:;-–—'), re.sub(r'\s+', '', m.group('n'))
    if m.re is not RE_NOSER664 and name.isupper(): name = name.title()
    # a series-like name: one capitalised content word that is no common time / kind / filler word ('Present Day: Volume 3' on
    # 'Strange Disappearances' is no series; 'Fourfold', 'Great Nations', 'Kottan ermittelt' are)
    if not any(w[:1].isupper() and fold_accents(w).lower() not in _COMMON664 for w in re.findall(r"[^\W\d_][\w'’-]{2,}", name)): return None
    if not re.search(r'[^\W\d_]{3}', name) or len(name.split()) > 8 or _NOSER_KIND649.match(name) or desc_series650(name) or re.search(r'\d', name) \
            or (re.fullmatch(r'\d+-\d+', n) and int(n.split('-')[1]) <= int(n.split('-')[0])):
        return None
    return '', name, n


_GENRE_W667 = frozenset('''psychological suspense thriller thrillers mystery mysteries romance romantic fantasy epic crime cozy cosy dark
    paranormal historical urban contemporary science fiction sci-fi military space opera litrpg action adventure horror detective police
    procedural legal spy christian clean sweet small-town western kriminalroman krimi thriller roman psychothriller fantasyroman
    liebesroman novel novels series book books saga'''.split())


def _genre_only667(name):
    """F667 (4): a label name of genre / kind words only ('Psychological Suspense Thriller') - no series."""
    ws = re.findall(r"[^\W\d_][\w'’-]*", str(name or '').lower())
    return bool(ws) and all(w in _GENRE_W667 or w in ('a', 'an', 'the', 'and', '&') for w in ws)


def noseries_label644(sub, _br=True):
    """F667 (4): _noseries_label644 with a clean series name - no trailing ' -' / '&' ('This Artificial Life - 1'), no 'Books 1 &' name, no
    name of genre words only ('Psychological Suspense Thriller - Book 2'): such a label makes no series (None, the subtitle is judged as before)."""
    r = _noseries_label644(sub, _br)
    # F676 (review300_g48 B0GWKDH6M2 '… sweet romance (Seasons of Sugar Creek: The Fletcher Family, Book 6' - Audible lost the closing ')'):
    # a label bracket left open at the end is read as if closed
    if (not r or not r[1]) and isinstance(sub, str) and sub.count('(') == sub.count(')') + 1 and re.search(r'\([^()]{3,}$', sub.rstrip()):
        r2_ = _noseries_label644(sub.rstrip() + ')', _br)
        if r2_ and r2_[1]: r = r2_
    if not r or not r[1]: return r
    name = re.sub(r'[\s,:;&–—-]+$', '', r[1]).strip()
    # F676 (review300_g47 B0FPDS4WSS '(Sweethearts Series Book #1)' -> 'Sweethearts Series Book'): no label word at the end of the name
    name = re.sub(r'(?i)(?<=\w)\s+(?:book|vol\.?|volume|part)$', '', name).strip() or name
    # F671 (review300_g37 B0H4SCJRB5 'Book 1 in the Pete & Tom Series.'): no '.' at the end (an abbreviation like 'Vol.' / 'St.' stays)
    if name.endswith('.') and not re.search(r"(?:^|\s)[A-Za-z]{1,3}\.$|\.\.$|(?:[A-Z]\.){2,}$", name): name = name[:-1].rstrip()
    if len(name) < 3 or re.match(r'(?i)books?\s+\d', name) or _genre_only667(name): return None
    return (r[0], name, r[2])


# F670 (batch 25, reviews review300_g32 C / B, g33 C, g34 B / C, books WITHOUT any series): more own label forms that name a series + number
# - an edition bracket after the label ('Unlock Boundless Power! 3 (Revised Edition)' - Supreme Martial Arts arcs) is cut first;
# - '(<Name> Series) : Book 1', '<Name>: Book Two' (number words), '<Name>, Episode 6';
# - ':' like ' - ' between the series and a sub-series: 'Lynyrd Station Protectors: Trafficking, Book 3' (the siblings' ' - Trafficking,
#   Book N' worked), also in a label bracket '(Tabby's Inspirations: Quick Guides, Book 10)';
# - '(The) <ordinal> Novel / Book in the <Name> Series' ('Tenth Novel in the Yesterdays War series', 'The 20th Novel in the …');
# - a label behind a tagline: '<tagline> | Book One of <Name>', '<sentence>. <Name>: Book One' -> the tagline stays as the rest.
_ORD670 = ('first second third fourth fifth sixth seventh eighth ninth tenth eleventh twelfth thirteenth fourteenth fifteenth sixteenth '
           'seventeenth eighteenth nineteenth twentieth').split()
RE_ED_BR670 = re.compile(r"(?i)\s*\((?:revised|updated|expanded|new|second|2nd|third|3rd|anniversary|special)(?:\s+(?:and|&)\s+\w+)?\s+edition\)\s*$")
RE_ORDLBL670 = re.compile(r"^(?i:the\s+)?(?P<o>[A-Za-z]+|\d{1,3}(?:st|nd|rd|th))\s+(?i:novel|book|installment|instalment|volume|adventure|mystery|thriller)\s+"
                          r"(?i:in|of)\s+(?i:the\s+)?(?P<name>[A-Z][^()|:]{2,60}?)\s+(?i:series|saga|trilogy|chronicles)$")


def _num670(w):
    w = str(w or '').strip().lower()
    if re.fullmatch(r'\d{1,4}', w): return str(int(w))
    if w in _WORD_NUM: return str(_WORD_NUM[w])
    if w in _ORD670: return str(_ORD670.index(w) + 1)
    if (m := re.fullmatch(r'(\d{1,3})(?:st|nd|rd|th)', w)): return str(int(m.group(1)))
    return None


def noser_label670(s, _tail=True):
    """F670: ('' or the tagline, name, number) for the forms above, else None."""
    s = re.sub(r'\s+', ' ', str(s or '')).strip()
    if not s: return None
    if (me_ := RE_ED_BR670.search(s)) and me_.start() > 0:
        r_ = _noseries_label644(s[:me_.start()])
        return r_ if r_ and r_[1] and r_[2] else None
    if (m := re.fullmatch(r"\((?P<name>[A-Z][^()]{2,60}?)\)\s*[:,–—-]\s*(?i:book|volume|episode)\s+#?(?P<n>\w+)", s)) and (n := _num670(m.group('n'))):
        nm_ = re.sub(r'(?i)\s+series$', '', m.group('name').strip())
        return ('', nm_, n) if len(nm_) >= 3 and not _NOSER_KIND649.match(nm_) and not desc_series650(nm_) else None
    s2 = re.sub(r'^\((.*)\)$', r'\1', s)
    if (m := re.fullmatch(r"(?P<a>[A-ZÄÖÜ][^:()\[\]|]{2,60}?)(?::\s+(?P<b>[A-Z][^:,()\[\]|]{2,40}?))?\s*(?:,\s|:\s|\s[-–—]\s)\s*(?i:book|episode|volume)\s+#?(?P<n>[A-Za-z]+|\d{1,4})", s2)) \
            and (n := _num670(m.group('n'))) and (m.group('b') or not re.fullmatch(r'\d{1,4}', m.group('n')) or re.match(r'(?i)episode', s2[m.end('a'):].strip(' ,:-–—'))):
        nm_ = f"{m.group('a').strip()}: {m.group('b').strip()}" if m.group('b') else m.group('a').strip(' ,:;-–—')
        r_ = noser_label664(f"{nm_.replace(': ', ' - ')} - Book {n}")
        return ('', nm_, n) if r_ and r_[2] == n else None
    if (m := RE_ORDLBL670.match(s)) and (n := _num670(m.group('o'))) and not _NOSER_KIND649.match(m.group('name')) and not _genre_only670(m.group('name')):
        return '', m.group('name').strip(), n
    if _tail:
        for sep_ in (r'\s+\|\s+', r'(?<=[.!?])\s+'):
            parts_ = re.split(sep_, s)
            if len(parts_) >= 2 and len(parts_[0]) >= 8:
                tl_ = parts_[-1]
                r_ = noser_label670(tl_, _tail=False) or (noser_label664(tl_) if re.search(r'\d', tl_) else None)
                if r_ is None and (mo_ := re.fullmatch(r"(?i:book)\s+(?P<n>[A-Za-z]+|\d{1,3})\s+(?i:of)\s+(?P<name>(?:The\s+)?[A-Z][\w'’-]*(?:\s+[A-Z][\w'’-]*){0,5})", tl_)) \
                        and (n_ := _num670(mo_.group('n'))):
                    r_ = ('', re.sub(r'(?i)\s+series$', '', mo_.group('name')), n_)
                # F678 (review300_g54 B0H7TDVZSL 'A Sweet Seaside Regency Summer Romance | Brighton Pavilion Book 3'): '| <Name> Book N' after a pipe
                if r_ is None and sep_ == r'\s+\|\s+' and (mo_ := re.fullmatch(r"(?P<name>(?:The\s+)?[A-Z][\w'’-]*(?:\s+[A-Z][\w'’-]*){0,4})\s+(?i:book|volume)\s+#?(?P<n>\d{1,3}|[A-Za-z]+)", tl_)) \
                        and (n_ := _num670(mo_.group('n'))) and not _NOSER_KIND649.match(mo_.group('name')) and not _genre_only670(mo_.group('name')) \
                        and not desc_series650(mo_.group('name')):
                    r_ = ('', re.sub(r'(?i)\s+series$', '', mo_.group('name')), n_)
                if r_ and not r_[0] and r_[1] and r_[2] and ',' not in r_[1]:  # a keyword list ('Explore Spanish Culture, Food, Flamenco, Book 4') is no name
                    return s[:len(s) - len(tl_)].strip(' |'), r_[1], r_[2]
    return None


def _genre_only670(name):
    return _genre_only667(re.sub(r'(?i)\band\b', ' ', str(name or '')))


def _noseries_label644(sub, _br=True):
    """F644: for a book WITHOUT any series - the subtitle is a series / imprint label: returns (rest, name, number) with rest = what is
    left of the subtitle ('' when nothing), name / number = the label's series (number None for a bare label or a 'Part' split), else
    None. The name must be capitalised; a numbered label needs a kind word or ', Book N' / 'Book N' after a name.
    F649: also 'X Vol 4 of 6', 'Book N of the X Series', 'A X Collection', a series pitch after a dash and a label bracket at the end.
    F650: '<Name> N', '<Name> #N', ' - <Name> Serie' (_noser650). F664: noser_label664's separator / range forms."""
    # F673 (review300_g38 #5 B0H96G8PKD '(Correctness‑Preserving Economics, Book 1)'): the non-breaking hyphens U+2010 / U+2011 read as '-'
    s = re.sub(r'\s+', ' ', str(sub or '').replace('‑', '-').replace('‐', '-')).strip()
    if not s: return None
    if (r664_ := noser_label664(s)): return r664_
    # F673 (review300_g38 B0H4WDFD2C 'Book Two of The Starwrought Saga — An Epic Space Opera for Fans of James S.A. Corey, …'): a promo tail
    # after ' — ' / ' – ' / ' - ' behind a 'Book N of (the) X' label - the label alone is parsed; a tail that is no promo stays as the rest
    if (mp_ := re.match(r'^(?P<h>(?i:book|volume|vol\.?)\s+\S+\s+(?i:of|in)\s+.+?)\s+[-–—]\s+(?P<t>\S.*)$', s)) and _noser_num_re644() \
            and (mo_ := RE_NOSER_OF649.match(mp_.group('h'))) and len(mo_.group('name').strip(' ,:;-–')) >= 3 \
            and not _NOSER_KIND649.match(mo_.group('name').strip(' ,:;-–')):
        w = mo_.group('num')
        n_ = _WORD_NUM.get(w.lower()) if w.lower() in _WORD_NUM else (_roman(w) if re.fullmatch(r'(?i)[ivxlc]+', w) else w)
        promo_ = re.search(r"(?i)\bfor\s+fans\s+of\b|^an?\s+(?:[\w'’-]+\s+){0,4}(?:novel(?:la)?|saga|opera|thriller|romance|fantasy|adventure|mystery|series|epic)\b", mp_.group('t'))
        return ('' if promo_ else mp_.group('t').strip()), re.sub(r'(?i)\s+series$', '', mo_.group('name').strip(' ,:;-–')), str(n_)
    if (r670_ := noser_label670(s)): return r670_  # F670
    # F658 (corpus batch 13, review300_g10 outside the sample, KILLER SECRET: 'A Whisper Island Mystery Novel - Book 3 (Whisper Island
    # Mysteries)'): the series tagline + 'Book N' + the series name in brackets -> that series + N
    if (mk_ := re.fullmatch(r"(?i:an?)\s+(?:[A-Z][\w'’&-]*\s+){1,5}(?i:novel|mystery|thriller|romance|story)\s*[-–:,]\s*(?i:book)\s+(?P<n>\d{1,3})\s*"
                            r"\((?P<name>[A-Z][^()]{2,60}?)\)", s)) and not _NOSER_KIND649.match(mk_.group('name')) and not desc_series650(mk_.group('name')):
        return '', mk_.group('name').strip(), mk_.group('n')
    if RE_NOSER_BARE644.match(s):
        # F657 (review300_g9 #50 'Book One of the Red Storm Series' was read as a bare label): the 'Book N of the X' form names a number
        if (mo_ := _noser_num_re644() and RE_NOSER_OF649.match(s)) and not _NOSER_KIND649.match(mo_.group('name').strip(' ,:;-–')) \
                and len(mo_.group('name').strip()) >= 3:
            w = mo_.group('num')
            return '', re.sub(r'(?i)\s+series$', '', mo_.group('name').strip(' ,:;-–')), str(_WORD_NUM.get(w.lower()) if w.lower() in _WORD_NUM else (_roman(w) if re.fullmatch(r'(?i)[ivxlc]+', w) else w))
        return '', None, None
    if RE_NOSER_TITLE651.match(s): return '', None, None  # F651: 'A FranklinCovey Title' - the publisher's line, no subtitle
    if RE_NOSER_A649.match(s) and not _GENRE567.match(s): return '', None, None  # a genre tagline ('A Historical Regency Romance Collection') stays (F644)
    if '(' not in (s_ := re.sub(r'^\((.*)\)$', r'\1', s)) and len(parts_ := re.split(r'\s+[-–|]\s+', s_)) > 1 and any(RE_SER_PITCH649.match(p_) for p_ in parts_[1:]): return '', None, None
    m = _noser_num_re644().match(s)
    if not m and (mo_ := RE_NOSER_OF649.match(s)):
        name, w = mo_.group('name').strip(' ,:;-–'), mo_.group('num')
        if len(name) < 3 or not re.search(r'[^\W\d_]{2}', name) or _NOSER_KIND649.match(name): return None
        n = _WORD_NUM.get(w.lower()) if w.lower() in _WORD_NUM else (_roman(w) if re.fullmatch(r'(?i)[ivxlc]+', w) else w)
        return '', name, str(n)
    if not m and (r650_ := _noser650(re.sub(r'^\((.*)\)$', r'\1', s))) is not None: return r650_  # F650
    if not m and _br and (mb_ := re.match(r'^(?P<h>.*[^\W_].*?)\s*(?P<b>\([^()]+\))$', s)) and mb_.group('h').count('(') == mb_.group('h').count(')') \
            and len(re.sub(r'\W', '', mb_.group('h'))) >= 3 and (r_ := noseries_label644(mb_.group('b'), _br=False)) is not None and not r_[0]:
        # only a volume word left ("Volume 6 (Best Women's Erotica Series)"): the label's series + that number, nothing left
        if not r_[2] and (mv_ := re.fullmatch(r'(?i)(?:book|volume|vol\.?|band|teil)\s+(\d{1,3})', mb_.group('h').strip(' ,:;-–'))):
            return '', r_[1] or mb_.group('b').strip('() '), mv_.group(1)
        return mb_.group('h').strip(' ,:;-–'), r_[1], r_[2]
    if not m: return None
    name, rest = m.group('name').strip(' ,:;-–'), (m.group('rest') or '').strip()
    if len(name) < 3 or not re.search(r'[^\W\d_]{2}', name): return None
    if rest and (len(rest) < 3 or _noser_num_re644().match(rest)): return None
    w = m.group('num')
    n = _WORD_NUM.get(w.lower()) if w.lower() in _WORD_NUM else (_roman(w) if re.fullmatch(r'(?i)[ivxlc]+', w) else w)
    if m.group('part'): n = None  # 'Book Five Part II': one of the parts of a volume - no series number of its own
    return rest, name, (str(n) if n is not None else None)




# F647 (corpus batch 3, review of 300 holdout imports run h2, cat. B / D / E): more shop lines Audible gives as the subtitle of a NEW book.
# (1) an edition / format note of Audible.de ('Gekürzte Hörfassung', 'Ungekürztes Hörbuch', 'Die vollständige Lesung', 'Komplette Reihe', 'Die
# komplette Reihe in einem Buch', 'Das ungekürzte Hörspiel', 'Das Original-Hörspiel zum Kinofilm'), (2) an 'Originally published as ...'
# tail, (3) an imprint bracket at the end ('How Markets Shape Cities (The MIT Press)', '(Grapevine Press)')
RE_EDITION_LINE647 = re.compile(r"(?i)^\W*(?:(?:die|das|der|eine?)\s+)?(?:(?:gek(?:ü|ue)rzte[srn]?|ungek(?:ü|ue)rzte[srn]?|vollst(?:ä|ae)ndige[srn]?|komplette[srn]?)"
                                r"\s+(?:und\s+)?)+(?:h(?:ö|oe)rfassung|lesung|h(?:ö|oe)rbuch(?:fassung)?|ausgabe|mp3-ausgabe|fassung|h(?:ö|oe)rspiel(?:fassung)?|"
                                r"reihe(?:\s+in\s+einem\s+(?:buch|band|h(?:ö|oe)rbuch))?|serie)\W*$"
                                r"|^\W*(?:das\s+)?original[-\s]*h(?:ö|oe)rspiel\s+zu[mr]\s+(?:kino)?film\W*$")
RE_ORIG_PUB647 = re.compile(r"(?i)\s*[(\[,;:–-]?\s*(?:originally\s+published\s+(?:as|under)|urspr(?:ü|ue)nglich\s+erschienen\s+(?:als|unter))\b.*$")
RE_IMPRINT_BR647 = re.compile(r"(?i)\s*\(\s*(?:the\s+)?(?:[\w.&'’-]+\s+){0,4}(?:press|publishing|publishers|verlag)\s*\)\s*$")


def sub_shop647(sub):
    """F647: the subtitle without (1)-(3) above - '' when nothing of the book is left; a plain subtitle comes back unchanged."""
    s = re.sub(r'\s+', ' ', str(sub or '')).strip()
    if not s: return sub
    if RE_EDITION_LINE647.match(s): return ''
    if (c_ := RE_ORIG_PUB647.sub('', s).strip(' ,;:-–')) != s: s = c_ if len(c_) >= 3 else ''
    if s and (c_ := RE_IMPRINT_BR647.sub('', s).strip()) != s and len(c_) >= 3: s = c_
    return s if s != re.sub(r'\s+', ' ', str(sub or '')).strip() else sub


# F647 (B): the subtitle is a label of the book's OWN series under a shorter / other spelling and the own number - Audible.de's '<Name> <N>'
# ('Bibi und Tina 6' on 'Bibi und Tina 1-50' #6, 'Pendergast 4' on 'Aloysius Pendergast' #4, 'Robert Langdon 3' on 'Robert Langdon
# (gekürzt)' #3, 'Gezeitensternsaga 3' on 'Gezeitenstern-Saga' #3, 'Der Weg des Waldläufers, Buch 9' on #9 - 'Buch' is no label word of
# _LBL_WORD). The label's words (without article / kind words) must all be words of the series name, or the bare form '<Name> <N>' (no
# label word, no ':' / brackets - the Audible.de series slot) carries the own number while it shares NO word with it ('Taxi, Tod und
# Teufel 15' on 'Mord auf Friesisch' #15, 'Hanna Ahlander 3' on 'Ein Polarkreis-Krimi' #3). A label naming MORE than the series (a
# sub-series: 'Star Trek Vanguard 1' on 'Vanguard', 'Die Krosann-Saga - Lehrjahre 2') or with ':' ('Legend of Drizzt: Dark Elf Trilogy,
# Book 3') stays (F373); 'Life Reset - Neo, Book 5' (a label word, no shared word) stays too.
_GEN647 = {'the', 'a', 'an', 'der', 'die', 'das', 'ein', 'eine', 'and', 'und', 'of', 'von', 'series', 'serie', 'reihe', 'saga', 'trilogy', 'trilogie',
           'zyklus', 'cycle', 'chronicles', 'chroniken', 'novels', 'romane', 'books', 'buecher', 'hoerspiele', 'hoerspiel', 'gekuerzt',
           'ungekuerzt', 'unabridged', 'abridged', 'original', 'complete', 'edition', 'ausgabe', 'collection', 'krimi', 'thriller', 'roman'}
_LBL647 = r'(?:Books?|Buch|Band|Teil|Folge|Episode|Staffel|Season|Volume|Vol\.)'


def _w647(x):
    t = str(x or '').lower().replace('&', ' und ').replace('ß', 'ss').replace('ä', 'ae').replace('ö', 'oe').replace('ü', 'ue')
    t = fold_accents(t)
    out = []
    for y in re.findall(r'[a-z0-9]+', t):
        y = re.sub(r'(?<=[a-z]{4})(?:reihe|serie|saga)$', '', y)
        out.append(y)
    return out


_PACK647 = re.compile(r"(?i)\b(?:pack|box|set|boxset|bundle|sammelband|omnibus|collection|anthology)\b")  # F80: a pack's label says what it holds


def own_variant_label647(sub, series):
    """F647 (B): True when the whole subtitle is such a variant label of an own series with its own number (see above)."""
    s = re.sub(r'\s+', ' ', str(sub or '')).strip()
    m = re.match(rf'^(?P<name>[^\W\d][^:()\[\]]*?)\s*[,\-–]?\s+(?:(?P<w>{_LBL647})\s+)?(?P<n>\d{{1,4}}(?:\.\d+)?)$', s)
    if not m or not (own := [x for x in series or [] if isinstance(x, dict) and x.get('name') and _own_number(m.group('n'), [x])]): return False
    name = m.group('name').strip(' ,-–')
    nw = [y for y in _w647(name) if y not in _GEN647]
    if not nw and not m.group('w') and re.fullmatch(rf'(?i){_LBL647}', name): return True  # 'Staffel 1' / 'Season 1' alone, own number
    for x in own:
        sw_all = _w647(x['name'])
        if ''.join(_w647(name)) == ''.join(sw_all): return True  # 'Gezeitensternsaga' = 'Gezeitenstern-Saga'
        sw = [y for y in sw_all if y not in _GEN647]
        if nw and len(''.join(nw)) >= 4 and set(nw) <= set(sw): return True
        # the bare Audible.de form, no shared word: 1-6 name words, capitalised (particles / 'und' / '&' inside)
        if not m.group('w') and nw and not set(nw) & set(sw) and 1 <= len(name.split()) <= 6 and not _PACK647.search(name) \
                and all(p[:1].isupper() or p.lower() in ('und', 'and', '&', 'of', 'von', 'der', 'die', 'das', 'to', 'the', 'de', 'du', 'la', 'le')
                        for p in re.split(r'[\s,]+', name) if p): return True
    return False


def own_part_label649(sub, series):
    """F649 (corpus batch 4, review300_f1 #28 'Die Krosann-Saga - Lehrjahre 1' on Die Krosann-Saga #1, #79 'Kloster, Mord und Dolce Vita -
    Sammelband 2' on 'Kloster, Mord und Dolce Vita - Schwester Isabella ermittelt' #4-6): the subtitle is a label of an OWN series -
    (a) the FULL own name + ' - ' + a part name of 1-3 words + the own number (the volume's place in the series; F647 kept such a sub-series
    label, the series field holds the number), or (b) the own name (or its part before ' - ', 2+ words) + a pack word + a number on a book
    whose own number is a RANGE (the series field says which volumes the pack holds). Another number / another series stays."""
    s = re.sub(r'\s+', ' ', str(sub or '')).strip()
    if not s or not series: return False
    nk = lambda x: ''.join(_w647(re.sub(r'(?i)\s*[(\[][^()\[\]]*[)\]]\s*$', '', str(x or ''))))
    m = re.match(r"^(?P<name>.+?)\s+[-–]\s+(?P<part>[^\W\d][\w'’-]*(?:\s+[^\W\d][\w'’-]*){0,2}),?\s+(?P<n>\d{1,3}(?:\.\d+)?)$", s)
    if m and not _PACK647.search(m.group('part')) and len(nk(m.group('name'))) >= 5:
        for x in series:
            if isinstance(x, dict) and nk(x.get('name')) == nk(m.group('name')) and _own_number(m.group('n'), [x]): return True
    m = re.match(r"(?i)^(?P<name>.+?)\s*[-–,:]?\s+(?:sammelband|box\s*set|boxset|bundle|omnibus|collection|gesamtausgabe|sammlung)\s+(?P<n>\d{1,3})$", s)
    if m and len(nk(m.group('name'))) >= 5 and len(m.group('name').split()) >= 2:
        for x in series:
            q = str((x or {}).get('sequence') or '').strip() if isinstance(x, dict) else ''
            if not re.fullmatch(r'\d+(?:\.\d+)?\s*[-–]\s*\d+(?:\.\d+)?', q): continue
            nm = str(x.get('name') or '')
            if nk(m.group('name')) in {nk(nm), nk(re.split(r'\s+[-–]\s+', nm)[0])}: return True
    return False


# F650 (corpus batch 5, review300_g2 cat. B 'script rule', 7 books): more spellings of an OWN series label as a NEW book's subtitle, compared
# after normalising both sides: (a) the own number INSIDE the name ('Perry Rhodan Silber Edition 26. Der 5. Zyklus. Die Meister der Insel' on
# 'Perry Rhodan Silber Edition. Der 5. Zyklus. Die Meister der Insel' #26 - the text without that number is the name, word for word), (b) a
# spaced range of the own range number ('Perry Rhodan, Band 2960 - 2969' on 'Perry Rhodan 2950-2999' #2960-2969; edition brackets of the name
# - '(gekürzt)' - do not count; NOT on a pack title, F80: 'Die Wunderfrauen - Hörbuch-Bundle' keeps 'Wunderfrauen-Trilogie, Band 1 - 3'
# like the library's 'Legend of the Arch Magus: Publisher's Pack 5' + 'Legend of the Arch Magus, Books 9-10'), (c) a kind word after the
# label ('Die Origin-Trilogie Band 3. Roman' on Origin #3), (d) 'Band N der/des <words> Reihe/Serie/Saga ...' with the own number and the
# own name's LAST word ('Band 9 der historisch-spannenden Krimi-Reihe um Kommissar Oppenheimer' on 'Ein Fall für Kommissar Oppenheimer' #9;
# 'Kommissar' alone is no evidence), (e) such a label in a bracket at the end ('Epic LitRPG Boxset (Die Welt aufleveln Boxset 1)' on Die
# Welt Aufleveln #1-3): only the bracket goes, a pack line before it ('Epic LitRPG Boxset') with it.
_KINDTAIL650 = re.compile(r"(?i)\s*[.,]\s*(?:(?:ein|eine|an?)\s+)?(?:roman|krimi|kriminalroman|thriller|novel|novelle|erz(?:ä|ae)hlung)\s*\.?\s*$")
_SERWORD650 = re.compile(r"(?i)(?:reihe|serie|series|saga|trilogie|trilogy|zyklus|chroniken|chronicles)\b")
_NUMLBL650 = re.compile(r"(?i)^(?:band|buch|teil|folge|book|volume|vol\.)\s+0*(?P<n>\d{1,4}(?:\.\d+)?)\s+(?:der|des|einer|eines|aus\s+der|of|in)\s+(?:the\s+)?(?P<r>.{6,100})$")


def _seq650(q):
    """'1 - 3' -> '1-3', '03' -> '3' (a series number or range, comparable); '' when it is no number."""
    p = re.split(r'\s*[-–]\s*', str(q or '').strip())
    if not p or not all(re.fullmatch(r'\d+(?:\.\d+)?', x) for x in p) or len(p) > 2: return ''
    return '-'.join(f"{float(x):g}" for x in p)


RE_SERTAIL654 = re.compile(r"(?i)^(?P<h>.+?)\s*(?::|\s[-–]\s)\s*(?P<s>[^:]+?)\s*-?\s*(?:serie|reihe|series|saga)\s+0*(?P<n>\d{1,4}(?:\.\d+)?)$")
RE_SERBR655 = re.compile(r"(?i)^(?P<s>[^:()]+?)\s*[-–,]?\s*(?:serie|reihe|series|saga)\s+0*(?P<n>\d{1,4}(?:\.\d+)?)$")
RE_TAGHEAD654 = re.compile(r"(?i)^(?:an?|eine?|the)?\s*(?:[\w'’&-]+\s+){0,6}[\w'’-]*(?:serie|series|reihe|saga|thriller|roman|romance|fantasy|krimi|abenteuer|"
                           r"adventure|mystery|litrpg)$")


def tag_serlabel655(sub, series):
    """F655: '<genre tagline of the SERIES> (<own series> [-,] Serie / Reihe / Series / Saga N)' with the own number (see own_label650) ->
    True. Only a head that describes the series ('Eine militärische Zombie-Survival-Thriller-Serie'); a book tagline ('Ein Yorkshire-Krimi
    (Die Tom-Raven-Reihe 2)', 'Historischer Liebesroman mit einem Hauch Fantasy (Grace-Reihe 2)') stays like the library's taglines."""
    s = re.sub(r'\s+', ' ', str(sub or '').replace('\xa0', ' ')).strip()
    own = [x for x in series or [] if isinstance(x, dict) and str(x.get('name') or '').strip() and _seq650(x.get('sequence'))]
    if not own or not (mb := re.match(r'^(?P<h>.*[^\W_].*?)\s*\((?P<b>[^()]+)\)$', s)) or not RE_TAGHEAD654.match(h := mb.group('h').strip(' ,:;-–')) \
            or not re.search(r'(?i)(?:serie|series|reihe|saga)$', h): return False
    m5 = RE_SERBR655.match(mb.group('b').strip())
    return bool(m5) and any(_seq650(m5.group('n')) == _seq650(x['sequence']) and _same_series_name(m5.group('s').strip(' ,-–'), str(x['name'])) for x in own)


def own_label650(sub, series, title=None):
    """F650: the rest of the subtitle when it is (or ends with, in brackets) such an own-series label - '' when nothing is left - else None."""
    s = re.sub(r'\s+', ' ', str(sub or '').replace('\xa0', ' ')).strip()
    own = [x for x in series or [] if isinstance(x, dict) and str(x.get('name') or '').strip() and _seq650(x.get('sequence'))]
    if not s or not own: return None
    # F80 (library convention): a PACK keeps the range label of the volumes it holds ('Legend of the Arch Magus: Publisher's Pack 5' +
    # 'Legend of the Arch Magus, Books 9-10'; 'Die Wunderfrauen - Hörbuch-Bundle' + 'Wunderfrauen-Trilogie, Band 1 - 3' too)
    pk_ = bool(re.search(r"(?i)\b(?:pack|box(?:ed)?\s*set|boxset|collection|omnibus|bundle|sammelband|gesamtausgabe|books?\s*\d)", str(title or '')))
    if _own_label650(s, own, pk_): return ''
    # F654 (corpus batch 9, review300_g6 #73 'Eine militärische Zombie-Survival-Thriller-Serie: Die Totengräber -Serie 4' on Die Totengräber #4):
    # '<head>: <own series> -Serie / Reihe N' with the own number - a genre tagline head goes with it, another head stays
    if (m4 := RE_SERTAIL654.match(s)) and any(_seq650(m4.group('n')) == _seq650(x['sequence']) and _same_series_name(m4.group('s').strip(' -–'), str(x['name']))
                                              for x in own):
        h = m4.group('h').strip(' ,:;-–')
        hk = f" {' '.join(_w647(h))} "
        return '' if not h or RE_TAGHEAD654.match(h) or len(re.sub(r'\W', '', h)) < 3 \
            or any(f" {' '.join(_w647(x['name']))} " in hk for x in own if _w647(x['name'])) else h  # a head naming the series is ad copy
    mb = re.match(r'^(?P<h>.*[^\W_].*?)\s*\((?P<b>[^()]+)\)$', s)
    if mb and mb.group('h').count('(') == mb.group('h').count(')') and (own_variant_label647(mb.group('b'), own) or own_part_label649(mb.group('b'), own)
                                                                         or _own_label650(mb.group('b').strip(), own, pk_)):
        h = mb.group('h').strip(' ,:;-–')
        if not h or (_PACK647.search(h) and len(h.split()) <= 5) or _own_label650(h, own, pk_): return ''
        # F655 (corpus batch 10, review300_g7 #102 'Eine militärische Zombie-Survival-Thriller-Serie (Die Totengräber - Serie 1)'): the
        # bracket form of the F654 label '<own series> [-,] Serie / Reihe / Series / Saga N' with the own number - a genre tagline head goes
        # with it like in the ':' form ('A LitRPG Adventure (Defiance of the Fall, Book 5)' keeps its tagline: no Serie-word label)
        if tag_serlabel655(s, own): return ''
        return h if len(re.sub(r'\W', '', h)) >= 3 else ''
    return None


# F656 (corpus batch 11, review300_g8): a NEW book's subtitle that is only a label of the book's own volume, in forms the F647-F655 label
# checks do not know. (a) #205 '<ANY of Audible's series names of the product> [label word] <own number>' - also the name of an UNNUMBERED
# Audible series ('Eifel-Krimi - Ein Fall für Siggi Baumeister 20' on 'Eifel-Krimi: Ein Fall für Siggi Baumeister' + 'Siggi-Baumeister-Krimi'
# #20; compared word by word, punctuation folded), its part after ': ' / ' - ' too; a NUMBERED series' name only with its own number (another
# number = a sub-series label, F373). (b) #207 the plural label word + the own RANGE ('LEGO Ninjago - Folgen 241-242' on #241-242; 'Folgen
# 13, 14, 15' on #5 stays). (c) '<own series>: <1-6 words>, <own number>' ('Cirque du Freak: The Saga of Darren, 9' on Cirque du Freak #9).
# (d) an imprint line before ' / ' + such a label ('Edgar Rice Burroughs Authorized Library / Barsoom Saga 3' on Barsoom #3): the imprint part
# names an author of the book or ends in Library / Collection / Classics / Edition / Series, no digit.
_LBL656 = r"(?:books?|buch|b(?:ü|ue)cher|band|b(?:ä|ae)nde|teil|teile|folgen?|episoden?|episodes?|volumes?|vol\.?|part|parts|nr\.?|no\.?|#)"
RE_LBL656 = re.compile(rf"(?i)^(?P<h>.*?[^\W\d_].*?)[\s,:\-–]*(?:\b{_LBL656}\s*)?0*(?P<n>\d{{1,4}}(?:\.\d+)?(?:\s*[-–]\s*\d{{1,4}}(?:\.\d+)?)?)$")


def own_label656(sub, series, aud_series=None, authors=None):
    """F656: True when the whole subtitle is such an own label (see above). series = the book's own series (name + sequence), aud_series =
    every series Audible lists for the product (name + part / sequence, numbered or not)."""
    s = re.sub(r'\s+', ' ', str(sub or '').replace('\xa0', ' ')).strip()
    own = [x for x in series or [] if isinstance(x, dict) and str(x.get('name') or '').strip() and _seq650(x.get('sequence'))]
    if not s or not own: return False
    core = lambda n: re.sub(r'\s*[(\[][^()\[\]]*[)\]]\s*$', '', str(n or '').replace('\xa0', ' ')).strip()
    # a book in TWO numbered series keeps a label of one of them (F373 / library: 'Forgotten Realms: The Sellswords, Book 3' on Legend of
    # Drizzt + 'Forgotten Realms - Sellswords')
    if len({''.join(w for w in _w647(core(x['name'])) if w not in _GEN647) for x in own}) > 1: return False
    own_q = {_seq650(x['sequence']) for x in own}
    # F657 (corpus batch 12, review300_g9 #285 'Die Zwerge Saga 1' on Audible's 'Die Zwerge Saga' #1.2 = saga 1, part 2): the whole-number part
    # of an own DECIMAL number is the label's number too (only for the series with that decimal number)
    whole_ = {q_.split('.')[0]: q_ for q_ in own_q if re.fullmatch(r'\d+\.\d+', q_)}
    names = []  # (word key, the series' own number or '' = unnumbered)
    for x in list(own) + [y for y in aud_series or [] if isinstance(y, dict)]:
        nm = core(x.get('name'))
        # F657: Audible.de's radio-play tail in a series name ('Dragons. Das Original-Hörspiel zur Serie') is no part of the name
        nm = re.sub(r'(?i)\s*[.:,–-]?\s*(?:das\s+)?original[-\s]*h(?:ö|oe)rspiel(?:\s+zu[mr]\s+(?:tv-)?(?:serie|film|kinofilm))?\s*$', '', nm).strip() or nm
        q = _seq650(x.get('sequence') if x.get('sequence') not in (None, '') else x.get('part'))
        for v in {nm} | {p.strip() for p in re.split(r'\s*:\s+|\s+[-–]\s+', nm, maxsplit=1)[1:]}:
            if len(''.join(_w647(v))) >= 5 and len(v.split()) >= 1: names.append((_w647(v), q))

    def lbl(t):
        m = RE_LBL656.match(t.strip())
        if not m: return False
        q = _seq650(m.group('n'))
        if q not in own_q and q not in whole_: return False
        hw = _w647(m.group('h'))
        hg = [w for w in hw if w not in _GEN647]
        for w, nq in names:
            if nq and nq != q and whole_.get(q) != nq: continue  # a numbered series' name with ANOTHER number: a sub-series label (F373)
            if hw == w or (hg and len(''.join(hg)) >= 5 and hg == [y for y in w if y not in _GEN647]): return True
        # F657 (review300_g9 outside the sample): the OWN number after the full own name + a short extra part - an alias / imprint ('Carl
        # Mørck, Sonderdezernat Q - Band 2' on Carl Mørck #2), a season number before ', Folge' ('Robin Hood 4, Folge 45' on #45), a
        # sub-series name with the own (running) number ('Dragons - Auf zu neuen Ufern 31' on #31). Only the exact own number (no whole part),
        # the name of a numbered series only with that number.
        if q in own_q and (mx := re.match(r'^(?P<a>.+?)(?:\s*,\s+|\s+[-–]\s+|\s*:\s+|\s+)(?P<x>[^,:\d]{3,40}|\d{1,2})\s*[,:]?\s*$', m.group('h').strip())):
            ak, xw = _w647(mx.group('a')), mx.group('x').strip()
            sep_ = m.group('h')[len(mx.group('a')):].lstrip()[:1]
            if xw.isdigit() and not re.search(rf"(?i),\s*{_LBL656}\s*0*{re.escape(m.group('n'))}$", t.strip()): return False  # 'Robin Hood 4, Folge 45' only
            if not xw.isdigit() and (sep_ not in (',', '-', '–') or len(xw.split()) > 4): return False  # 'X: Sub-series, Book N' stays (F373)
            for w, nq in names:
                if (not nq or nq == q) and ak == w and len(''.join(w)) >= 5: return True
        return False
    if lbl(s): return True
    # (c) '<own series>: <a few words>, <own number>'
    if (m := re.match(r"^(?P<a>[^:]{3,}?)\s*:\s+(?P<r>[^:\d]{3,60}?)\s*,?\s+0*(?P<n>\d{1,4})$", s)) and _seq650(m.group('n')) in own_q \
            and len(m.group('r').split()) <= 6 and any(_w647(m.group('a')) == _w647(core(x['name'])) and _seq650(x['sequence']) == _seq650(m.group('n'))
                                                         for x in own) and len(''.join(_w647(m.group('a')))) >= 5:
        return True
    # (d) '<imprint line> / <own label>'
    parts = [p.strip() for p in re.split(r'\s+/\s+', s)]
    if len(parts) == 2 and (lbl(parts[1]) or own_variant_label647(parts[1], own)) and not re.search(r'\d', parts[0]) and len(parts[0].split()) <= 7:
        pk = f" {' '.join(_w647(parts[0]))} "
        if re.search(r'(?i)\b(?:library|collection|classics|edition|series)$', parts[0]) \
                or any(len(_w647(a)) >= 2 and f" {' '.join(_w647(a))} " in pk for a in authors or [] if isinstance(a, str)):
            return True
    return False


# F650 (corpus batch 5, review300_g2 #296 'Viktorianische Mystery-Krimireihe, Band 2' filled the series 'Viktorianische Mystery-Krimireihe' #2):
# a series 'name' that only describes the kind of series - an optional adjective + a genre + Reihe / Serie ('Mystery-Krimireihe',
# 'Historische Krimi-Reihe', 'Cozy Mystery Series') - is no name: the label's number does not fill the series field
_DESC_GENRE650 = r"(?:krimi|kriminal|thriller|mystery|fantasy|romance|liebesroman|roman|horror|science[-\s]?fiction|sci-?fi|abenteuer|cosy|cozy|whodunit|suspense)"
RE_DESC_SERIES650 = re.compile(rf"(?i)^(?:(?:(?-i:[A-ZÄÖÜ])[a-zäöüß]+(?:e|en|er|es)|cozy|cosy|historical|paranormal|dark|contemporary|romantic|christian|"
                               rf"victorian|psychological|clean|sweet|small[-\s]town|regency)\s+)?(?:[\w]+-)*\w*{_DESC_GENRE650}\s*-?\s*(?:reihe|serie|series)$")


def desc_series650(name):
    return bool(RE_DESC_SERIES650.match(re.sub(r'\s+', ' ', str(name or '')).strip()))


_GENRE_W651 = frozenset({'litrpg', 'gamelit', 'fantasy', 'romantasy', 'krimi', 'thriller', 'romance', 'mystery', 'horror', 'scifi', 'sci', 'fi', 'science',
                          'fiction', 'abenteuer', 'adventure', 'dark', 'epic', 'urban', 'cozy', 'cosy', 'progression', 'cultivation', 'isekai', 'liebes',
                          'roman', 'romane', 'portal', 'dungeon', 'system', 'apocalypse', 'endzeit', 'dystopie', 'space', 'opera', 'military', 'western',
                          'serie', 'reihe', 'saga', 'series', 'trilogie', 'trilogy', 'buchreihe', 'romanreihe', 'krimireihe', 'thrillerreihe'})


def _genre_series651(r):
    """F651: 'erfolgreichen LitRPG-Fantasy-Serie' - lower-case adjectives + a compound of genre words that ends in Serie / Reihe / Saga."""
    w = str(r or '').strip(' .!').split()
    if not w or len(w) > 4: return False
    parts = [x for x in re.split(r'-', w[-1].lower()) if x]
    if not parts or not re.search(r'(?:serie|reihe|saga|series|trilogie|trilogy)$', parts[-1]): return False
    return all(x in _GENRE_W651 for x in parts) and all(x[:1].islower() or x.lower() in _GENRE_W651 for x in w[:-1])


# F652 (corpus batch 7, review300_g4: 'Band 3 der epischen Drachen-Romantasy mit magischem Academy-Setting' on 'Dragons of Elements' #3):
# lower-case adjective(s) + a (compound) genre word, then at most a short 'mit / im / voller ...' tail - no name of another series
RE_GENRE_LINE652 = re.compile(r"^(?:[a-zäöüß][\w-]*\s+){1,2}(?:[A-ZÄÖÜ][\w]*-)*(?:Romantasy|Fantasy|Romance|Thriller|Krimi|Saga|LitRPG|Dystopie|Science-Fiction)"
                              r"(?:\s+(?:mit|im|in|um|voller|aus)\s+[^:()\[\]|]{3,60})?$")


def _genre_line652(r):
    return bool(RE_GENRE_LINE652.match(re.sub(r'\s+', ' ', str(r or '')).strip(' .!')))


def _typo651(a, b):
    """F651: the names differ in exactly one word by one letter (insert / delete / replace); 2+ words, that word 4+ letters."""
    core = lambda n: re.sub(r'\s*[(\[][^()\[\]]*[)\]]\s*$', '', str(n or '').replace('\xa0', ' ')).strip()
    x, y = _w647(core(a)), _w647(core(b))
    if len(x) != len(y) or len(x) < 2: return False
    d = [(p, q) for p, q in zip(x, y) if p != q]
    if len(d) != 1 or min(len(d[0][0]), len(d[0][1])) < 3 or max(len(d[0][0]), len(d[0][1])) < 4: return False
    p, q = d[0]
    if len(p) == len(q): return sum(c1 != c2 for c1, c2 in zip(p, q)) == 1
    if abs(len(p) - len(q)) != 1: return False
    lo, hi = (p, q) if len(p) < len(q) else (q, p)
    return any(hi[:i] + hi[i + 1:] == lo for i in range(len(hi)))


def _own_label650(s, own, pack=False):
    words = lambda x: [y for y in _w647(x) if y not in _GEN647]
    core = lambda n: re.sub(r'\s*[(\[][^()\[\]]*[)\]]\s*$', '', str(n or '').replace('\xa0', ' ')).strip()
    for x in own:
        q, nm = _seq650(x['sequence']), core(x['name'])
        nk = ''.join(_w647(nm))
        # (a) the own number inside the name
        if '-' not in q and len(nk) >= 6:
            for m in re.finditer(r'(?<![\w.])0*(\d{1,4}(?:\.\d+)?)(?![\w])', s):
                if m.end() < len(s) and _seq650(m.group(1)) == q and ''.join(_w647(s[:m.start()] + ' ' + s[m.end():])) == nk: return True
        # (b) the own range, spaced or not ('X, Band 1 - 3', 'X 1-3')
        if '-' in q and not pack and (m := re.match(rf"^(?P<name>[^\W\d][^:()\[\]]*?)\s*[,:\-–]?\s+(?:{_LBL647}\s+)?(?P<n>\d+(?:\.\d+)?\s*[-–]\s*\d+(?:\.\d+)?)$", s)) \
                and _seq650(m.group('n')) == q:
            nw, sw = words(m.group('name')), words(nm)
            if nw and len(''.join(nw)) >= 4 and set(nw) <= set(sw): return True
        # (d) 'Band N der ... Reihe um <own name words>'
        if (m := _NUMLBL650.match(s)) and _seq650(m.group('n')) == q and _SERWORD650.search(m.group('r')) \
                and (wn_ := words(nm)) and len(wn_[-1]) >= 4 and wn_[-1] in words(m.group('r')):  # the name's last word (the person / place)
            return True
        # F655 (corpus batch 10, review300_g7 #294 'Buch 2 Der Trilogie, Apokalypse USA' on Audible's garbled "Der Trilogie,Apokalypse
        # USA'" #2): the rest names the WHOLE own series, compared word by word (punctuation folded) - a short last word ('USA') is fine then
        if (m := _NUMLBL650.match(s)) and _seq650(m.group('n')) == q and (wn_ := words(nm)) and len(''.join(wn_)) >= 6 \
                and words(re.sub(r'(?i)^(?:der|die|das|the)\s+', '', m.group('r'))) == wn_:
            return True
        # F651 (corpus batch 6, review300_g3 #107 "Anne Rule's Crime Files, #2" on "Ann Rule's Crime Files" #2): the own label with ONE
        # word misspelt by one letter (same word count, 2+ words, the word 4+ letters) - anchored on the own number
        if '-' not in q and (m := re.match(rf"^(?P<name>[^\W\d][^:()\[\]#]*?)\s*,?\s+(?:#\s*|{_LBL647}\s+)0*(?P<n>\d{{1,4}}(?:\.\d+)?)$", s)) \
                and _seq650(m.group('n')) == q and _typo651(m.group('name'), nm):
            return True
        # F651 (review300_g3 outside the sample, 'Band 1 der erfolgreichen LitRPG-Fantasy-Serie' on 'Deadworld Isekai (German)' #1): 'Band N
        # der <adjective> <genre words>-Serie' with the own number and NO name - only genre words, nothing that could name another series
        if (m := _NUMLBL650.match(s)) and _seq650(m.group('n')) == q and (_genre_series651(m.group('r')) or _genre_line652(m.group('r'))):
            return True
    # (c) a kind word after the label
    if (s2 := _KINDTAIL650.sub('', s).strip()) != s and len(s2) >= 3:
        return own_variant_label647(s2, own) or own_part_label649(s2, own) or _own_label650(s2, own, pack)
    return False


# F647 (E): an Audible.de series name that is a genre line, not a name ('Ein Wolf-Gestaltwandler-Liebesroman', 'Ein Polarkreis-Krimi')
RE_GENRE_SERIES647 = re.compile(r"(?i)^\s*(?:ein|eine)\s+(?:[\w'’-]+\s+){0,2}[\w'’-]*(?:krimi|roman|thriller|romance|abenteuer|mystery)\s*$")


def genre_series_label647(series_name, sequence, sub):
    """F647 (E): the book's series is such a genre line and Audible's subtitle names a real series with the SAME number ('Rune Moon Wolves,
    Book 2' on 'Ein Wolf-Gestaltwandler-Liebesroman' #2, 'Die Åre-Morde, Band 5' on 'Ein Polarkreis-Krimi' #5) -> that name, else None."""
    if not series_name or not RE_GENRE_SERIES647.match(str(series_name)): return None
    q = str(sequence or '').strip()
    if not re.fullmatch(r'\d+(?:\.\d+)?', q): return None
    s = re.sub(r'\s*\[[^\[\]]*\]\s*$', '', re.sub(r'\s+', ' ', str(sub or '')).strip())
    m = re.match(r'^(?P<name>[^\W\d][^:()\[\]]*?),?\s+(?:Books?|Buch|Band|Teil|Folge)\s+(?P<n>\d+(?:\.\d+)?)$', s)
    if not m or float(m.group('n')) != float(q): return None
    name = m.group('name').strip(' ,-–')
    if RE_GENRE_SERIES647.match(name) or len(re.sub(r'\W', '', name)) < 4 or not name[:1].isupper(): return None
    return name


def author_sub647(sub, authors):
    """F647 (D): the subtitle only credits the book's author - the name alone, 'A Leo Tolstoy Short Story' (an article + the author + a kind
    word) or 'Ein Porträt von Simon Graf' / 'A Novel by X' (a kind word + by / von + the author). The author's full name (2+ words) must
    stand there; a subject named like the author is no credit ('A Portrait of X' stays)."""
    s = re.sub(r'\s+', ' ', str(sub or '')).strip()
    if not s: return False
    kind = (r"(?:short\s+)?(?:novel|novella|story|stories|tale|tales|classic|thriller|mystery|roman|krimi|novelle|erz(?:ä|ae)hlung|"
            r"portr(?:ä|ae)t|biografie|biographie|h(?:ö|oe)rspiel|lesung)")
    for a in authors or []:
        a = re.sub(r'\s+', ' ', str(a or '')).strip()
        if len(a.split()) < 2 or len(a) < 6: continue
        ea = re.escape(a)
        if plain_key(s) == plain_key(a) and person_like(a): return True  # the name alone (a person's: 'Märchen aus 1001 Nacht' is a brand)
        if s.isascii() and a.isascii() and a.lower() not in s.lower(): continue  # F1044: no pattern is built for a name that does not stand there
        if re.fullmatch(rf"(?i)(?:an?|ein|eine)\s+{ea}(?:['’]s)?\s+{kind}", s): return True
        if re.fullmatch(rf"(?i)(?:(?:an?|ein|eine)\s+)?(?:[\w-]+\s+)?{kind}\s+(?:by|von)\s+{ea}", s): return True
    return False


def other_labels644(sub, series):
    """F644 (import check 2026-12-11, The Reversal = 'A Lincoln Lawyer Novel' #3: 'Harry Bosch, Book 16 (Mickey Haller, Book 3)'): the
    subtitle is only series labels - '<label> (<label>)' or '<label>, <label>' - and one of them carries the book's OWN number (its own
    series under another name): no subtitle. One label alone keeps the F373 rule (a sub-series label is its only mention)."""
    s = str(sub or '').strip()
    m = re.match(r'^(.+?)\s*\(([^()]+)\)\s*$', s)
    parts = [m.group(1), m.group(2)] if m else (joined_label_parts(s) or [])
    if len(parts) < 2: return False
    lab = re.compile(rf'(?i)^(?:[^\W\d_][\w\'’.&-]*\s+){{0,6}}[^\W\d_][\w\'’.&-]*,?\s+{_LBL_WORD}\s+(\d+(?:\.\d+)?)$')
    own = set()
    for x in series or []:
        try: own.add(float(str(x.get('sequence') or '').strip()))
        except (ValueError, AttributeError): pass
    ms = [lab.match(_label_text(p)) for p in parts]
    if not all(ms) or not any(float(x.group(1)) in own for x in ms): return False
    # F611 decides when a part names the own series itself ('Light of Terra, Book 4 (The Duchy of Terra, Book 1)': the front label stays)
    heads = [re.sub(rf'(?i),?\s+{_LBL_WORD}\s+\d+(?:\.\d+)?$', '', _label_text(p)).strip() for p in parts]
    return not any(_same_series_name(h, str(x.get('name') or '')) for h in heads for x in series or [] if isinstance(x, dict))


# (review: anchored, 'große' / 'lang erwartete' needed - 'Das neue Abenteuer von Pettersson und Findus' is a real subtitle; 'Deutsche Ausgabe'
# alone is no reason - 'Die Rückkehr des Königs. Deutsche Ausgabe')
RE_DE_MARKETING = re.compile(r"(?i)\bspiegel-?bestseller|^\s*(?:das|der|die)\s+(?:große|grosse|lang erwartete)\s+(?:neue\s+)?\S*(?:abenteuer|roman|thriller|bestseller)\b")

@functools.lru_cache(maxsize=65536)  # improvement 2026-12-02 (I16): ~45,000 calls per series task, ~20 regexes each - pure function
def series_key(name):
    """Normalized series name: no edition markers, punctuation, leading article or generic words."""
    n = unicodedata.normalize('NFC', strip_marketing_tail(name)).lower()  # F91: None-safe; F92: decomposed umlauts == composed; F127
    for pats in VARIANT_MARKERS.values():
        for p in pats: n = re.sub(p, ' ', n)
    for p in FORMAT_PHRASES: n = re.sub(p, ' ', n)
    n = n.replace('&', ' and ')  # 'Memory, Sorrow & Thorn' = 'Memory, Sorrow, and Thorn'
    n = re.sub(r'[\(\)\[\]]', ' ', n)
    n = re.sub(r'[^\w\s]', ' ', n)
    words = n.split()
    while words and words[0] in LEADING_ARTICLES: words = words[1:]
    while words and words[-1] in GENERIC_WORDS: words = words[:-1]
    return ' '.join(words)


def parse_seq(seq):
    """'3' -> 3.0, '2.5' -> 2.5, '1-3' / 'Book 4' -> first number, None if no number."""
    if seq is None: return None
    m = re.search(r'\d+(?:\.\d+)?', str(seq))
    return float(m.group()) if m else None


# F659 (Non-Fiction run 2026-12-12: the library report listed ~740 'missing' volumes of 'Very Short Introductions' 52-87, 89, ... 739-756):
# a publisher's numbered collection is no series you complete - its gaps are not reported. By name (Very Short Introductions, the Penguin /
# Oxford classics lines, Great Courses) or by numbers: 100+ numbers wide and the library holds less than a tenth of them
RE_PUB_COLLECTION659 = re.compile(r"(?i)^\s*(?:very\s+short\s+introductions?|oxford\s+very\s+short\s+introductions?|penguin\s+(?:modern\s+)?classics|"
                                  r"penguin\s+great\s+ideas|oxford\s+world'?s\s+classics|the\s+great\s+courses|great\s+courses|"
                                  r"for\s+dummies|a\s+very\s+short\s+introduction)\s*$")


def publisher_collection659(name, nums=()):
    if RE_PUB_COLLECTION659.match(str(name or '')): return True
    ns = sorted({int(n) for n in nums or () if n is not None})
    return len(ns) >= 2 and ns[-1] - ns[0] >= 100 and len(ns) * 10 < ns[-1] - ns[0] + 1


def fmt_seqs(nums):
    """[1,2,3,5,6,7] -> '1-3, 5-7'"""
    nums = sorted(set(nums))
    if not nums: return '-'
    out, start, prev = [], nums[0], nums[0]
    for x in nums[1:] + [None]:
        if x is not None and x == prev + 1 and float(x).is_integer() and float(prev).is_integer():
            prev = x; continue
        out.append(f"{_n(start)}-{_n(prev)}" if start != prev else _n(start))
        if x is not None: start = prev = x
    return ', '.join(out)


def _n(x): return str(int(x)) if float(x).is_integer() else str(x)


# Role credits that are not authors ('Kevin Steinbach - translator', 'X - Illustrator', 'Y - Übersetzer'): Audible lists them in the authors list
# F645 (corpus test 2026-12-11, 20,000 Audible books): Audible also writes a degree / rank AFTER the role ('John Stracks — Introduction MD',
# 'Jeffrey Hopkins — Editor Ph.D.', 'LTG Ben Hodges - Foreword USA (Ret.)', 'Eddie S. Glaude — Introduction Jr.'), 'by' after it ('Bob Burg
# - foreword by', 'Franck Gombert - adapted by'), two roles ('editor and translator', 'translator editor'), 'series editor' and a few more
# roles (director, essay, prologue, epilogue, Einleitung). The degree tokens are case-sensitive (capitalised abbreviations only).
# F674 (review300_g41 B0GGJLL9MW 'Ann Elliott Cutting - photographer'): photographer credits too
# F678 (review300_g53 B00AU40QPU 'Ahmad Hakkak - poetry editor; Nahid Mozaffari - editor' -> only the poetry editor WITH its suffix):
# a qualifier word before the role ('poetry / series / general / consulting / contributing editor') - the person's role credit as for 'editor'
_EDQ678 = r'(?:(?:series|poetry|general|consulting|contributing|volume|managing|senior|guest|associate|founding)\s+)?'
# (EDITOR_ROLE_RE / RE_EDITOR661: never 'series' / 'general' - the series editor of a collection is no editor of THIS book: F645 William Irwin)
_EDQE678 = r'(?:(?:poetry|fiction|guest|volume|contributing)\s+)?'
_ROLE_WORD645 = (_EDQ678 + r'(?:other|illustrat\w*|photograph\w*|illustrations?|translat\w*|edited|editor|editors|abridg\w*|introductions?|intro|foreword|foreward|afterword|preface|dramati[sz]\w*|regie\w*|'
                 r'contributor|creator|adapt\w*|cover\s+\w+|director|essays?|prologue|epilogue|übersetz\w*|übertragen\w*|herausgeb\w*|hrsg\.?|zeichn\w*|'
                 r'illustriert\w*|vorwort|nachwort|einleitung|einf(?:ü|ue)hrung|bearbeit\w*)')  # F653: 'Einführung'
# F661B (review300_g16 outside the sample, 1722550066 'Mitch Horowitz - abridgement and introduction'): 'abridg...' (abridgement / abridged by)
# F660B (corpus batch 15 part B, review300_g12 #64 'Jerry Robbins - dramatization', B071XJ4SXH 'Thomas Wolfertz — Other Regieassistenz', g13 N7
# 'Greg LeMond - foreward', 'Irving Wardle - intro', g14 'Pia Jüngert -Übersetzer'): 'intro', the misspelt 'foreward', 'dramatization', 'Regie...' and a dash glued to the role
# F652 (corpus batch 7, review300_g4: 'Emily Dickinson - introduction MEd LPC'): mixed-case degrees too (MEd, MSc, MPhil ...)
_ROLE_TAIL645 = r'(?:\s+by)?(?:\s+(?-i:[A-Z]{2,5}|(?:[A-Z][a-z]{0,2}\.){1,3}|Ph\.?D\.?|Psy\.?D\.?|Jr\.?|Sr\.?|\(Ret\.?\)|MEd|MSc|BSc|MPhil|DPhil|EdD|MDiv|DMin|ThD))*'
# F652 (corpus batch 7, review300_g4 #267 'Zoe Heller (Foreword By)'): the role in brackets at the end, like NARR_ROLE650 for narrators
# F653 (review300_g5: 'Yuri Rasovsky - adaptation from translation'): 'from' joins two roles too
ROLE_CREDIT_RE = re.compile(r'(?:\s+[-–—]\s*(?:\S.*?\s+[-–—]\s+)?(' + _ROLE_WORD645 + r'(?:(?:\s*(?:and|&|/|,)\s*|\s+from\s+|\s+)' + _ROLE_WORD645 + r')*)'
                            + _ROLE_TAIL645 + r'|\s*\(\s*' + _ROLE_WORD645 + r'(?:\s*(?:and|&|/|,)\s*' + _ROLE_WORD645 + r')*(?:\s+by)?\s*\))\s*$', re.I)


CREDIT_PREFIX_RE = re.compile(r'^\s*(?:(?:written|read|narrated)\s+)?by\s*:\s*|^\s*(?:von|author|autor(?:in)?)\s*:\s*', re.I)
# F659 / F994 / F1243 ('Dr Paul Goldsmith', 'Prof. Dr. med. Eva Muster'): the academic title in front of a full name is no part of it (2+ words must remain: 'Dr. Seuss' stays)
RE_DR994 = re.compile(r'^\s*(?:(?:Dr|Prof|Professor|PD)\.?\s+(?:(?:med|phil|jur|theol|rer|nat|pol|habil|h|c)\.\s*)*)+(?=[^\W\d_a-z]\S*\s+\S)')

def is_role_credit(name): return bool(name and ROLE_CREDIT_RE.search(name))


_FOLD_EXTRA = str.maketrans({'ø': 'o', 'Ø': 'O', 'ł': 'l', 'Ł': 'L', 'ß': 'ss', 'æ': 'ae', 'Æ': 'Ae', 'œ': 'oe', 'Œ': 'Oe', 'đ': 'd', 'Đ': 'D', 'þ': 'th', 'Þ': 'Th'})  # F208: letters NFKD does not split ('Nesbø', 'Lem' with ł, 'Strauß')


def unesc668(s):
    """F668 (review300_g25 B0HNKKYNB5 'Javier Stac\\xedo'): a literal escaped byte in a name ('\\xed', '\\u00ed') -> the letter. Only
    escapes that decode to a letter; any other text unchanged."""
    s = str(s or '')
    if '\\' not in s: return s
    dec_ = lambda m: (c_ if (c_ := chr(int(m.group(1) or m.group(2), 16))).isalpha() else m.group(0))
    return re.sub(r'\\x([0-9a-fA-F]{2})|\\u([0-9a-fA-F]{4})', dec_, s)


def _text_cache950(f):
    """F950: a pure function of ONE text answers a name it has seen from memory; every falsy value counts as '', long texts are not kept."""
    g = functools.lru_cache(maxsize=65536)(f)
    @functools.wraps(f)
    def h(s):
        s = str(s or '')
        return g(s) if len(s) < 400 else f(s)
    return h


def _desc_cache1041(f):
    """F1041: the same for the descriptions - pure functions of ONE long text, asked by up to nine passes of a run for the same 10,000 texts."""
    g = functools.lru_cache(maxsize=40000)(f)
    @functools.wraps(f)
    def h(s): return g(s) if type(s) is str else f(s)
    return h


@_text_cache950
def fold_accents(s):
    """'Kurmaić' -> 'Kurmaic' (F668: an escaped byte '\\xed' first decoded - both spellings of a name fold alike)"""
    return "".join(c for c in unicodedata.normalize("NFKD", unesc668(s).translate(_FOLD_EXTRA)) if not unicodedata.combining(c))


def marks2134(n):
    """F2134: the letters with an accent ('Kay Elúvian' 1); a broken text ('Renã©e', 'Ã©') has none that count."""
    n = str(n or '')
    if re.search(r'[ÃÂ�]|ã[^\W\d_]*[©¨³¼¶]', n): return 0
    return sum(c in 'øØłŁđĐ' or any(map(unicodedata.combining, unicodedata.normalize('NFKD', c))) for c in unicodedata.normalize('NFC', n) if c.isalpha())


def accents2134(name, forms=(), part=None):
    """F2134 ('Kay Elúvian' on the publisher's page of 'Super Powereds: Year One', 'Kay Eluvian' 58 times on others: the majority took the accent off): an accent is information, leaving it out is habit. Of the forms that differ from
    the name ONLY by accents (every other letter, word and stop the same) the one with the most accents wins, however often the plain one is used; on a tie the most used one. The authors have had this since find_author_fixes.
    part (review): one source's accent must not go over the library ('Sean Barrett', the English reader of 12 books here, is 'Seán Barrett' on 9 of Audible's 77 pages and 'Seån' on 2): it needs a <part>-th of the plain form's books, and two books against two or more.
    forms: {spelling: books} or names. A form without letters lost says nothing. -> name or the richer form"""
    plain = lambda x: fold_accents(x).lower(); n = plain(name); c = forms if hasattr(forms, 'get') else dict.fromkeys(forms, 1)
    same = [x for x in c if isinstance(x, str) and plain(x) == n and marks2134(x) > marks2134(name)]
    if part:
        top = lambda x: max([c[y] for y in c if isinstance(y, str) and plain(y) == n and marks2134(y) < marks2134(x)] or [0]); same = [x for x in same if c[x] * part >= top(x) and c[x] >= min(2, top(x))]
    return max(same, key=lambda x: (marks2134(x), c[x], x)) if same else name


# F2714 ('Ms Kim Mai Guest', Audible): the word of address in front of a full name. Not Dr's rule: 'Mrs. Humphry Ward' is an author's name, so authors lose it only when the book or its other edition has the plain name
RE_MS2714 = re.compile(r'^\s*(?:Ms|Mr|Mrs|Miss)\.?\s+(?=[^\W\d_a-z]\S*\s+\S)')


def name_key(x):
    """Comparable person key: letters only, accents folded ('J.R.R. Tolkien' = 'JRR Tolkien'). A name in another script ('花澤香菜',
    'Иван') keeps its own characters - code loop 2026-11-30 (F96/F97): it folded to '' and matched every other such name."""
    t = RE_DR994.sub('', RE_MS2714.sub('', str(x or '')))  # F2714; F1243: 'Dr. Elen Feuerriegel' at Audible is our 'Elen Feuerriegel'
    k = re.sub(r'[^a-z]', '', fold_accents(t).lower()) or re.sub(r'\s+', '', t).lower()
    return NAME_TYPO909.get(k, k)


NAME_TYPO909 = {}  # F909 review: {person key of a known misspelling: key of the right name} - Audible's 'Jonanthan Davis' and the library's 'Jonathan Davis' are one person in every comparison


def set_typos909(m):
    """The misspellings of the spelling map (F790) for name_key. Without it the corrected book no longer shares its only narrator with Audible's product:
    no 'same recording' any more, and every run logged Audible's spelling as a change."""
    global NAME_TYPO909
    letters = lambda v: re.sub(r'[^a-z]', '', fold_accents(str(v or '')).lower())
    NAME_TYPO909 = {re.sub(r'[^a-z]', '', k): letters(v) for k, v in ((m or {}).get('narrators') or {}).items() if spell_key790(v) != k and letters(v)}

def is_latin(name):
    return not any(c.isalpha() and "LATIN" not in unicodedata.name(c, "") for c in (name or ""))  # letters only: "86—EIGHTY-SIX" (em dash) is Latin

FOREIGN_WORDS = {'les', 'le', 'la', 'du', 'aux', 'et', 'une', 'un', 'el', 'los', 'las', 'del', 'y', 'il', 'gli', 'degli', 'della', 'dei', 'delle', 'di', 'os', 'dos', 'het', 'een',
                 'de', 'des', 'livre', 'tome', 'chroniques', 'cronache', 'crónicas', 'cronicas', 'ciclo', 'cycle de', 'saga de', 'trilogie', 'trilogia', 'kronikka', 'och', 'av'}
ENDE_WORDS = {'the', 'of', 'and', 'a', 'an', 'der', 'die', 'das', 'und', 'von', 'vom', 'im', 'zum', 'zur', 'ein', 'eine', 'in', 'to', 'for'}

GERMAN_WORDS = {'der', 'die', 'das', 'dem', 'den', 'des', 'und', 'von', 'vom', 'zum', 'zur', 'im', 'unter', 'einer', 'eines', 'zweiten', 'vergessenen', 'chroniken'}

def foreign_for_book(name, book_lang):
    """Series name that does not fit the BOOK's language: not English/German at all (foreign_series_name, Nordic letters å ø æ), or a
    German name on an English book ('Das Spiel der Götter' on Gardens of the Moon). An English name on a German book is fine."""
    if foreign_series_name(name) or re.search(r'[åøæÅØÆ]', name or ''): return True
    lang = str(book_lang or '').strip().lower()
    if lang in ('english', 'eng', 'en'):
        w = re.findall(r"[a-zäöüß]+", (name or '').lower())
        strong = GERMAN_WORDS - {'die', 'den', 'des', 'im'}  # 'Die Hard', 'Den of Thieves' are English
        return (any(x in strong for x in w) or sum(x in GERMAN_WORDS for x in w) >= 2) and not any(x in ('the', 'of', 'and', 'a', 'an') for x in w)
    return False

def foreign_series_name(name):
    """A series name that is neither English nor German: non-Latin script ('四畳半シリーズ') or two or more French/Spanish/Italian/...
    function words and none of English/German ('Les Annales de la Compagnie Noire' on English Black Company books)."""
    if not is_latin(name): return True
    w = re.findall(r"[a-zà-ÿ]+", (name or '').lower())
    f, e = sum(x in FOREIGN_WORDS for x in w), sum(x in ENDE_WORDS for x in w)
    if re.search(r"(?:^|\s)[ld]['’][a-zà-ÿ]", (name or '').lower()):  # French elision: "L'Assassin royal", "d'Arkadie"
        # F254 (parallel review round 4): "Louis L'Amour's Lost Treasures", "The D'Artagnan Romances" are English - an English word or
        # possessive makes the elision count once only
        f += 1 if (e or re.search(r"['’]s\b", (name or '').lower())) else 2
    return f >= 2 and f > e  # 'Il Ciclo di The Cosmere' (2 vs 1) is foreign; 'The Fall of La Ciudad' is not

RE_SPLIT_PART675 = re.compile(r'(?i)(?:\s+(?:teil|part|pt|folge|cd|disc)\s+\d{1,2}|\s+\d{1,2}\s+(?:of|von)\s+\d{1,2})(?:\s+(?:of|von)\s+\d{1,2})?$')
def split_part_stem675(t):
    """F675: a normalized title without its trailing split-part label ('sie suchen menschen teil 3' -> 'sie suchen menschen'); a title that
    is only the label stays."""
    t = str(t or '').strip()
    s = RE_SPLIT_PART675.sub('', t).strip()
    return s if s else t

RE_SPLIT_RAW675 = re.compile(r"(?i)(?:[\s,:;–—-]*\(?\b(?:teil|part|pt\.?|folge|cd|disc)\s*\d{1,2}(?:\s*(?:of|von)\s*\d{1,2})?\)?|\s*\(\d{1,2}\s+(?:of|von)\s+\d{1,2}\))\s*$")
def split_part_raw675(t):
    """F675: a raw title without its trailing split-part label ('Sie suchen Menschen, Teil 3' -> 'Sie suchen Menschen', 'Victory Conditions
    (1 of 2)' -> 'Victory Conditions'); a title that is only the label stays."""
    t = str(t or '')
    s = RE_SPLIT_RAW675.sub('', t).strip()
    return s if s else t

def distinct_works(titles):
    """How many different WORKS a set of normalized titles names: a title contained in another is the same work
    ('mistborn', 'the final empire', 'mistborn the final empire' = 1)."""
    groups = []
    # F675 (review300_g44 M2): split parts of one volume ('Sie suchen Menschen, Teil 1-4' all Perry Rhodan Silber Edition #89, 'X, Part 2',
    # 'X (1 of 3)') are ONE work - they legitimately share the volume number
    titles = {split_part_stem675(t) for t in titles if t}
    for t in sorted({t for t in titles if t}, key=len, reverse=True):
        if not any(t in g or g in t for g in groups): groups.append(t)
    return len(groups)

LATIN_LANGS = {'english', 'eng', 'en', 'german', 'deu', 'ger', 'de', 'deutsch', '', None}
def latin_books(g):
    """The books of a merge group are English/German (or have no language): their series names must be Latin."""
    return all((str(r.get('language') or '').strip().lower() or None) in LATIN_LANGS for s in g for r, _ in s.entries)

def plausible_same_person(a, b):
    """Could two author names be ONE person written differently? Same surname, the same name parts in another order
    ('Baba Okina'), a near-identical spelling, or one of them in a non-Latin script (romanisation). A translator and the
    author ('Caitlin Kelly' / 'Okina Baba') are not: an Audible author record seen behind both is no proof then."""
    if not a or not b: return False
    if not is_latin(a) or not is_latin(b): return True
    ta = [t for t in re.sub(r'[^a-z ]', ' ', fold_accents(a).lower()).split() if len(t) > 1]
    tb = [t for t in re.sub(r'[^a-z ]', ' ', fold_accents(b).lower()).split() if len(t) > 1]
    if not ta or not tb: return False
    if ta[-1] == tb[-1] or set(ta) == set(tb): return True
    return difflib.SequenceMatcher(None, ' '.join(ta), ' '.join(tb)).ratio() >= 0.85

@_text_cache950
def author_key(name):
    """'Chambers, Becky' / 'Becky Chambers' / 'J.M. Clarke' / 'JM Clarke' / 'Kurmaić' -> comparable key (accents ignored)."""
    n = fold_accents(name).lower().strip()
    if ',' in n:
        last, first = [x.strip() for x in n.split(',', 1)]
        n = f"{first} {last}"
    n = re.sub(r'\b([a-z])\.\s*(?=[a-z]\b)', r'\1', n)  # J. R. R. / J.R.R. -> jrr (initials joined)
    n = re.sub(r'\b([a-z])\.\s*', r'\1 ', n)              # ... but kept apart from the last name
    return ' '.join(re.sub(r'[^\w\s]', ' ', n).split())


class Series:
    def __init__(self, name):
        self.name = name
        self.key = series_key(name)
        self.variant = series_variant(name)
        self.entries = []  # (record, seq_string)

    @property
    def seqs(self): return [s for s in (parse_seq(q) for _, q in self.entries) if s is not None]

    @property
    def item_ids(self): return {r['id'] for r, _ in self.entries}

    @property
    def authors(self): return {author_key(a) for r, _ in self.entries for a in r['authors']}


_NUM663 = re.compile(r'(?:\d+(?:\.\d+)?|[ivx]{1,5}|eins|zwei|drei|vier|fünf|one|two|three|four|five|first|second|third|erste[nrs]?|zweite[nrs]?|dritte[nrs]?)$')
_VOLW663 = frozenset({'staffel', 'teil', 'band', 'season', 'seasons', 'vol', 'volume', 'book', 'buch', 'folge', 'part', 'episode', 'tome', 'tomo',
                      'chapter', 'kapitel', 'collection', 'sammelband', 'box', 'set'})


def word_diff663(ka, kb):
    """F663 (corpus g21-g23, series_merge): why two series keys of a fuzzy pair ('similar' / loosely 'spelling') are NOT one series, else
    None. 'number' = the words that differ are only numbers / volume words with a different number ('KIBU – Staffel 2' vs 'KIBU – Staffel
    1': a different season is a different series); 'word' = a whole content word was swapped for another word that is no spelling variant
    of it ('Die Abenteuer des jungen Sherlock Holmes' vs '... des alten ...'). Spelling variants stay similar ('Realm' / 'Realms', 'Tesla_' /
    'Tesla'). Inserted words alone are no reason here (the loose path needs interleaving numbers)."""
    wa, wb = ka.split(), kb.split()
    for op, i1, i2, j1, j2 in difflib.SequenceMatcher(None, wa, wb, autojunk=False).get_opcodes():
        if op == 'equal': continue
        da, db = wa[i1:i2], wb[j1:j2]
        nums_a = [w for w in da if _NUM663.match(w)]; nums_b = [w for w in db if _NUM663.match(w)]
        if (nums_a or nums_b) and nums_a != nums_b and all(_NUM663.match(w) or w in _VOLW663 for w in da + db): return 'number'
        if op == 'replace':
            x, y = ' '.join(da), ' '.join(db)
            if len(da) == len(db):
                if any(difflib.SequenceMatcher(None, u, v).ratio() < 0.75 and not ((u.startswith(v) or v.startswith(u)) and min(len(u), len(v)) >= 4)
                       for u, v in zip(da, db)): return 'word'
            elif difflib.SequenceMatcher(None, x, y).ratio() < 0.75: return 'word'
    return None


def name_relation(a, b):
    """How strongly two series names match: 'exact' (same after removing articles, generic words like
    'Series'/'Saga' and format labels like 'Light Novel') or 'similar' (spelling variant, e.g.
    'Realm'/'Realms'). A name that merely contains the other ('Dune' / 'Dune, les origines',
    'Discworld' / 'Discworld: Witches') is a sub-series and never matches."""
    if not a.key or not b.key: return None
    if a.key == b.key: return 'exact'
    # Similar: only spelling differences, same number of words (no extra word = no sub-series)
    if _name950(a.key)[0] == _name950(b.key)[0]:
        # I16: the length bound first (same answers, no matcher for pairs that can never reach the ratio)
        la_, lb_ = len(a.key), len(b.key)
        if 2 * min(la_, lb_) / (la_ + lb_) < FUZZY_NAME_RATIO: return None
        if _quick950(a.key, b.key) >= FUZZY_NAME_RATIO and difflib.SequenceMatcher(None, a.key, b.key).ratio() >= FUZZY_NAME_RATIO and not word_diff663(a.key, b.key): return 'similar'
    return None


LOOSE_NAME_RATIO = 0.8  # names this similar (or one inside the other) merge only with interleaving book numbers


_BITS950, _NEXT950 = {}, itertools.count()  # (letter, how often it came before in the name) -> its bit


@functools.lru_cache(maxsize=65536)
def _name950(key):
    """F950: (number of words, the words, the letters as bits) of a series key. The common bits of two names are the common letters SequenceMatcher.quick_ratio
    counts - without a matcher for each of 650,000 pairs."""
    n, b = defaultdict(int), 0
    for c in key: b |= 1 << (_BITS950.get((c, n[c])) if (c, n[c]) in _BITS950 else _BITS950.setdefault((c, n[c]), next(_NEXT950))); n[c] += 1
    w = key.split()
    return len(w), frozenset(w), b


def _quick950(a, b):
    """= difflib.SequenceMatcher(None, a, b).quick_ratio()"""
    return 2.0 * (_name950(a)[2] & _name950(b)[2]).bit_count() / (len(a) + len(b))


@functools.lru_cache(maxsize=65536)
def _web950(name): return bool(re.search(r'(?i)\(web(?: ?novel| version| serial)?\)\s*$', name))


def loosely_similar(a, b):
    """'spelling' = names only loosely alike (ratio >= 0.8), 'contained' = all words of one inside the other (a sub-series like
    'Discworld: Witches' / 'Discworld' - normally never merged), None = not similar."""
    if not a.key or not b.key: return None
    wa, wb = _name950(a.key)[1], _name950(b.key)[1]
    # improvement 2026-12-01 (I7): 218 000 pairs per series task - real_quick_ratio / quick_ratio are upper bounds of ratio(), so a pair
    # below the threshold there can never reach it: the same answers, the expensive ratio() only for the few close pairs (12 s of 36 s)
    la_, lb_ = len(a.key), len(b.key)
    if 2 * min(la_, lb_) / (la_ + lb_) >= LOOSE_NAME_RATIO:  # I16: = real_quick_ratio without building the matcher
        if _quick950(a.key, b.key) >= LOOSE_NAME_RATIO and difflib.SequenceMatcher(None, a.key, b.key).ratio() >= LOOSE_NAME_RATIO and not word_diff663(a.key, b.key): return 'spelling'
    if (wa <= wb or wb <= wa) and max(len(w) for w in (wa & wb or {''})) >= 4: return 'contained'
    return None


def interleaved(g_seqs, c_seqs):
    """Strong evidence for one series (user rule 2026-11-04): both sides have >= 2 numbers, together they form ONE gapless run, and the
    sides alternate at least twice (1-3,7-8,10 | 4-6,9,11-13). Whole numbers only."""
    g = {int(x) for x in g_seqs if float(x).is_integer()}; c = {int(x) for x in c_seqs if float(x).is_integer()}
    if len(g) < 2 or len(c) < 2 or g & c: return False
    u = sorted(g | c)
    if u[-1] - u[0] + 1 != len(u): return False
    side = ['g' if x in g else 'c' for x in u]
    return sum(1 for i in range(1, len(side)) if side[i] != side[i - 1]) >= 2


UNCERTAIN = ('not enough numbered books', "numbers don't complement", 'matches more than one series', "numbers don't interleave", 'contains book(s) with lock_series',
             'same name except punctuation')  # -> review list

def series_info(s):
    """Titles (with number) and authors of a Series object, for the web UI."""
    return {'titles': [f"#{q} {r['title']}" if q else r['title'] for r, q in sorted(s.entries, key=lambda e: parse_seq(e[1]) or 0)][:15],
            'authors': sorted({a for r, _ in s.entries for a in r['authors']})[:4]}


def pair_info(a, b):
    ia, ib = series_info(a), series_info(b)
    return {'series_books': fmt_seqs(a.seqs), 'other_books': fmt_seqs(b.seqs), 'series_titles': ia['titles'], 'other_titles': ib['titles'],
            'series_authors': ia['authors'], 'other_authors': ib['authors']}


def merge_id(kind, lib, member, target): return f"{kind}|{lib}|{member}->{target}"


def kept_apart(decisions, kind, lib, a, b):
    """F178 (parallel review 2026-12-02): 'keep separate' / 'undone' holds in BOTH directions - the id names member->target, and which side is
    the target (more books) can flip when new books arrive; the merge then came back against your decision."""
    d = decisions or {}
    return any(d.get(merge_id(kind, lib, x, y), {}).get('action') in ('keep', 'undone') for x, y in ((a, b), (b, a)))

OUTLIER_GENRES = {'youngadult', 'teen', 'teenyoungadult', 'childrensaudiobooks', 'children', 'kinder', 'jugend', 'kinderundjugendliche'}
OUTLIER_TAGS = {'tiein'}


def series_outliers(records, decisions=None, ladders=None):
    """Review list 'Other' (user 2026-12-01, 'The Fifth Realm': Audible files it under 'Teen & Young Adult > Movie, TV & Video Game Tie-ins'
    -> Young Adult / Tie-In on ONE volume of a military LitRPG): an audience genre (Young Adult, Children's) or the Tie-In tag that only this
    volume of a series has while at least 3 other volumes never have it. Nothing is changed automatically; you decide (remove - it is
    never added again - or keep)."""
    decisions = decisions or {}
    by = defaultdict(dict)
    for r in records:
        for s in r['series']:
            if s.get('name'): by[(r['lib'], series_key(s['name']))].setdefault(r['id'], (r, s['name']))
    out, seen_mid = [], set()
    for (lib, _k), books in by.items():
        if len(books) < 4: continue
        for rid, (r, sname) in books.items():
            vals = [('genres', g) for g in r.get('genres') or [] if isinstance(g, str) and genre_key(g) in OUTLIER_GENRES]
            vals += [('tags', t) for t in r.get('tags') or [] if isinstance(t, str) and genre_key(t) in OUTLIER_TAGS]
            for field, v in vals:
                if r['tags'] & {'lock_all', 'lock_metadata', 'lock_genres' if field == 'genres' else 'lock_tags'}: continue
                others = [o for oid, (o, _) in books.items() if oid != rid]
                if any(genre_key(v) in {genre_key(x) for x in (o.get(field) or []) if isinstance(x, str)} for o in others): continue
                lad_ = (ladders or {}).get(f'{lib}_{rid}')
                if RL.attested_audience(field, v, lad_.get('ladders') if isinstance(lad_, dict) else lad_, audience_unnamed, tag_theme, genre_key): continue  # F1117 (F626)
                mid = f"outlier|{lib}|{rid}|{genre_key(v)}"
                if decisions.get(mid, {}).get('action') in ('keep', 'removed') or mid in seen_mid: continue  # F359: once (umbrella + sub-series)
                seen_mid.add(mid)
                out.append({'id': mid, 'kind': 'outlier', 'lib': lib, 'key': f"{lib}_{rid}", 'item': rid, 'title': r['title'], 'series': sname,
                            'field': field, 'value': v, 'others': len(others), 'authors': r['authors'][:2]})
    return sorted(out, key=lambda x: (x['series'].lower(), x['title'].lower()))


def foreign_series_books(records, decisions=None, products=None):
    """Review list 'Other': a book in a series (>= 3 books) whose authors share NOBODY with the other books, while those all share the
    series' main author ('Bury Our Bones in the Midnight Soil' (Schwab) in 'The Age of Madness' (Abercrombie)). Often a wrong series - or
    the narrator stands as author. Nothing is changed automatically; you decide (remove the series from the book / keep)."""
    decisions = decisions or {}
    by = defaultdict(list)
    for r in records:
        for s in r['series']: by[(r['lib'], s['name'])].append((r, s.get('sequence')))
    out = []
    for (lib, name), books in by.items():
        if len(books) < 3: continue
        cnt = defaultdict(int)
        for r, _ in books:
            for a in {author_key(x) for x in r['authors']}: cnt[a] += 1
        for r, seq in books:
            if r['tags'] & {'lock_series', 'lock_all', 'lock_metadata'}: continue  # F359: you confirmed this book's series
            mine = {author_key(x) for x in r['authors']}
            others = [b for b, _ in books if b is not r]
            if not mine or any(mine & {author_key(x) for x in b['authors']} for b in others): continue
            if not all(any(cnt[author_key(x)] >= 0.8 * len(others) for x in b['authors']) for b in others): continue  # the rest has ONE main author
            p_ = (products or {}).get(f"{lib}_{r['id']}")
            if p_ and p_[0] == r.get('asin') and RL.attested_series({'series': name, 'sequence': seq}, p_[1]): continue  # F1117
            main = max((a for b in others for a in b['authors']), key=lambda a: cnt[author_key(a)])
            mid = f"other|{lib}|{r['id']}|{name}"
            if decisions.get(mid, {}).get('action') in ('keep', 'removed'): continue
            # F359: a decision under an older spelling of the series (merge / tidy renamed it) still holds
            if any(k_.startswith(f"other|{lib}|{r['id']}|") and series_key(k_.split('|', 3)[3]) == series_key(name) and v_.get('action') in ('keep', 'removed')
                   for k_, v_ in decisions.items() if isinstance(v_, dict) and k_.count('|') >= 3): continue
            reason = ('the book\'s authors look like its narrators' if mine <= {author_key(x) for x in r.get('narrators') or []} else 'book of another author in this series')
            out.append({'id': mid, 'kind': 'other', 'lib': lib, 'key': f"{lib}_{r['id']}", 'item': r['id'], 'title': r['title'], 'series': name, 'sequence': seq,
                        'authors': r['authors'], 'main_author': main, 'reason': reason, 'series_books': len(books)})
    return sorted(out, key=lambda x: (x['series'].lower(), x['title'].lower()))

_KIND2032 = {'saga': 'saga', 'cycle': 'cycle', 'zyklus': 'cycle'}


def kind_clash2032(a, b):
    """F2032 ('Daughter of the Empire' became 'Riftwar Saga' #6, 2026-12-25): 'Riftwar Cycle [Chronological Order]' (more than 30 books) and 'Riftwar Saga' (4) have one series_key, the kind words count as empty. One name ends in Saga, the other in Cycle / Zyklus:
    two series. Not 'Trilogy': 'The Bloodsworn Trilogy' and 'The Bloodsworn Saga' are the same three books, and files call Paolini's 'The Inheritance Cycle' 'Inheritance Trilogy' (F858)."""
    def k(n):
        ws = re.findall(r'[^\W_]+', re.sub(r'\s*[\[(][^\[\]()]*[\])]', ' ', str(n or '')).lower())
        while ws and ws[-1] in GENERIC_WORDS and ws[-1] not in ('saga', 'cycle', 'zyklus', 'trilogy', 'trilogie'): ws.pop()
        return _KIND2032.get(ws[-1]) if len(ws) > 1 else None
    x, y = k(a), k(b)
    return bool(x and y and x != y)


def merge_check(group, cand, decisions=None):
    """Can 'cand' be merged into 'group' (list of Series, first = target)? Returns (ok, relation, reason).
    Your decisions from the web UI (merge / keep separate / undone) win over the rules."""
    target = group[0]
    rel = name_relation(target, cand)
    dec = decisions.get(merge_id('series', getattr(cand, 'lib', ''), cand.name, target.name), {}).get('action') if decisions else None
    # F341 (parallel review round 9): your decisions against ANY series of the group - a decision names the target of its day, which can be a
    # member now (a bigger series appeared): 'The Foo' kept apart from 'Foo' was merged with it into 'Foo Saga'
    lib_ = getattr(cand, 'lib', '')
    if decisions and (dec in ('keep', 'undone') or any(kept_apart(decisions, 'series', lib_, cand.name, g.name) for g in group)):
        return False, rel or 'manual', 'kept separate (your decision)'
    # F207 (parallel review round 2): a 'merge' decision saved the other way round (the bigger series swapped since) counts too
    if decisions and (dec == 'merge' or any((decisions or {}).get(merge_id('series', lib_, x, y), {}).get('action') == 'merge'
                             for g in group for x, y in ((cand.name, g.name), (g.name, cand.name)))):
        return True, 'your decision', 'ok'
    web_ = lambda s_: _web950(str(s_.name or ''))
    if any(web_(g) != web_(cand) for g in group): return False, None, 'the web version of the story is a series of its own'  # F861: 1-2, 5 and (Web) 3-4 would interleave
    if any(kind_clash2032(g.name, cand.name) for g in group): return False, None, 'Saga and Cycle are different series'  # F2032
    loose = False
    if not rel:
        loose = loosely_similar(target, cand)
        if not loose: return False, None, 'names not similar'
        rel = 'similar (numbers interleave)'
    if target.variant != cand.variant:
        return False, rel, f"different edition ({', '.join(sorted(target.variant)) or 'plain'} vs {', '.join(sorted(cand.variant)) or 'plain'})"
    g_authors = set().union(*(s.authors for s in group))
    if not (g_authors & cand.authors):
        # audit 2026-11-28 ('Space Marine Conquests - Warhammer 40,000' / ': Warhammer 40,000', one author per book): the SAME name up to
        # punctuation is one series of a shared world - never merged automatically, but shown for your decision (merge review)
        strict = lambda n: re.sub(r'[^a-z0-9]', '', fold_accents(n or '').lower())
        g_q = {parse_seq(q) for s_ in group for _, q in s_.entries if parse_seq(q) is not None}
        c_q = {parse_seq(q) for _, q in cand.entries if parse_seq(q) is not None}
        if strict(target.name) and strict(target.name) == strict(cand.name) and not (g_q & c_q):
            return False, rel, 'same name except punctuation, other authors (one series of a shared world?)'
        return False, rel, 'no shared author'
    # A manually locked book means the user decided on this series name: don't touch the series
    # (on EITHER side: a book you locked in the target series also means 'don't touch these names')
    # User rule 2026-11-08: lock_series protects the BOOK. If all locked books sit in ONE series of the group, that series becomes
    # the target and only unlocked books move (find_merges swaps the target). Locked books in two or more series -> review list.
    with_locks = [s for s in group + [cand] if any('lock_series' in r['tags'] for r, _ in s.entries)]
    locked = [r['title'] for s in with_locks for r, _ in s.entries if 'lock_series' in r['tags']] if len(with_locks) > 1 else []
    lock_msg = f"contains book(s) with lock_series: {', '.join(locked[:3])}" if locked else ''  # only a merge that is OTHERWISE allowed becomes a review case
    # Every single book of the smaller series must share an author with the target
    foreign = [r['title'] for r, _ in cand.entries if not ({author_key(a) for a in r['authors']} & g_authors)]
    if foreign: return False, rel, f"book(s) by other authors: {', '.join(foreign[:3])}"
    # Books that are in both series (duplicate entries) don't count as conflicts
    g_ids = set().union(*(s.item_ids for s in group))
    g_seqs = {parse_seq(q) for s in group for r, q in s.entries if parse_seq(q) is not None and r['id'] not in cand.item_ids}
    c_seqs = {parse_seq(q) for r, q in cand.entries if parse_seq(q) is not None and r['id'] not in g_ids}
    if overlap := g_seqs & c_seqs:
        return False, rel, f"book numbers overlap ({fmt_seqs(overlap)})"
    if loose:  # only loosely similar names: the numbers must interleave into one gapless run, otherwise it goes to the review list
        if not interleaved(g_seqs, c_seqs):
            # a sub-series (name inside the other) or a side without own numbers is no doubt case, it simply stays separate;
            # only spelling variants with numbers on both sides go to the review list
            if loose == 'contained' or len(g_seqs) < 2 or len(c_seqs) < 2:
                return False, None, f"sub-series or no number evidence ({fmt_seqs(g_seqs)} vs {fmt_seqs(c_seqs)})"
            return False, rel, f"numbers don't interleave ({fmt_seqs(g_seqs)} vs {fmt_seqs(c_seqs)}) and the names are only loosely similar"
        return (False, rel, lock_msg) if locked else (True, rel, 'ok')
    if rel != 'exact':
        # Fuzzy names need the book numbers to complement each other (fill gaps or continue the series)
        if not c_seqs or not g_seqs: return False, rel, 'not enough numbered books to prove it is the same series'
        lo, hi = min(g_seqs), max(g_seqs)
        fills = any(lo < x < hi or x == hi + 1 or x == lo - 1 for x in c_seqs)
        if not fills: return False, rel, f"numbers don't complement ({fmt_seqs(g_seqs)} vs {fmt_seqs(c_seqs)})"
    return (False, rel, lock_msg) if locked else (True, rel, 'ok')


def load_full_items(sess, url, items, workers=3):
    """[(listing item, full item or None, error)] in listing order. user 2026-11-24 (library tasks slow): ABS hands out 500 full items
    per request (POST /api/items/batch/get, what its own web client uses) - 2,435 books in ~3 s instead of ~60 s one by one. Items a
    batch does not return (or a failed batch) are fetched one by one as before."""
    full = {}
    for i in range(0, len(items), 500):
        chunk = [it['id'] for it in items[i:i + 500]]
        try:
            r = sess.post(f"{url}/api/items/batch/get", json={'libraryItemIds': chunk}, timeout=120)
            got = r.json().get('libraryItems') if r.status_code == 200 else None
        except Exception: got = None
        for d in got or []:
            if isinstance(d, dict) and d.get('id'): full[d['id']] = d
    rest = [it for it in items if it['id'] not in full]
    if rest:
        from concurrent.futures import ThreadPoolExecutor
        def _get(it):
            try: return it['id'], sess.get(f"{url}/api/items/{it['id']}").json(), None
            except Exception as e: return it['id'], None, e
        with ThreadPoolExecutor(max_workers=workers) as ex_:
            single = {i: (d, e) for i, d, e in ex_.map(_get, rest)}
    else: single = {}
    return [(it, full[it['id']], None) if it['id'] in full else (it, *single.get(it['id'], (None, 'not loaded'))) for it in items]


def record_of(lib, d):
    """The series task's record of one fully loaded item."""
    media = d.get('media') or {}
    md = media.get('metadata') or {}
    raw_tags = (d.get('tags') or []) + (media.get('tags') or []) + (md.get('tags') or [])
    return {
        'id': d['id'], 'lib': lib, 'title': md.get('title') or '?', 'path': d.get('relPath') or '',
        'authors': [a.get('name') if isinstance(a, dict) else a for a in (md.get('authors') or []) if a],
        'narrators': md.get('narrators') or [], 'asin': md.get('asin'), 'isbn': md.get('isbn'), 'publisher': md.get('publisher'), 'year': md.get('publishedYear'), 'subtitle': md.get('subtitle'),
        'series': [{'name': s.get('name'), 'sequence': s.get('sequence')} for s in (md.get('series') or []) if s.get('name')],
        'media_tags': list(media.get('tags') or []), 'tags': expand_locks({t.strip() for t in raw_tags if isinstance(t, str)}),
        'description': md.get('description') or '', 'language': md.get('language'), 'genres': md.get('genres') or [],
        'cover': media.get('coverPath'), 'duration': media.get('duration'), 'added': d.get('addedAt'),
        # F692: the audio files' subtitle tag (ABS puts it back into an emptied subtitle at every scan)
        'tag_subtitle': next((str(((f or {}).get('metaTags') or {}).get('tagSubtitle') or '').strip() for f in media.get('audioFiles') or []
                              if str(((f or {}).get('metaTags') or {}).get('tagSubtitle') or '').strip()), ''),
    }


def collect_records(ctx):
    """Load every book of the configured libraries with full metadata (ABS only)."""
    sess, url = ctx['session'], ctx['abs_url']
    # F951 review: never from a kept listing - a book deleted since then does not load below, and that stops the whole task
    if callable(f_ := getattr(sess, 'lists_forget', None)): f_()
    records = []
    for lib in ctx['library_ids']:
        try:
            r_ = sess.get(f"{url}/api/libraries/{lib}/items")
            if getattr(r_, 'status_code', 200) == 404:  # F232: deleted in ABS - no load failure
                logging.warning(f"Series task: library {lib} does not exist in ABS any more - left out"); continue
            items = r_.json()['results']
        except Exception as e:
            logging.error(f"Series task: cannot load library {lib}: {e}"); ctx['_load_failed'] = lib; continue
        logging.info(f"   Loading {len(items)} items of library {lib} ...")
        loaded = load_full_items(sess, url, items, int(ctx.get('load_workers') or 3))
        for it, d, err in loaded:
            if err is not None or not isinstance(d, dict):
                # code loop 2026-12-01 (F158): a book that did not load was simply missing - the index, review lists, outliers and the
                # report were rebuilt from a PARTIAL library (like F150 for a whole library): same stop, next run retries
                logging.warning(f"   Could not load item {it.get('id')}: {err}"); ctx['_load_failed'] = f"{lib} (item {it.get('id')})"; continue
            if d.get('mediaType', 'book') == 'book':
                records.append(record_of(lib, d))
                if ctx.get('full3384'): ctx['full3384'](lib, d)  # F3384: the chapters stand in no record
    return records


def _make_target(g, new):
    """Make 'new' the merge target of group g. The old target becomes a member and takes over the relation of the new one
    (the relation is symmetric). Without this a swapped target had no .relation and the whole series task crashed (2026-11-07)."""
    old = g[0]
    g.remove(new); g.insert(0, new)
    old.relation = getattr(new, 'relation', None) or 'name'

_MINOR629 = frozenset({'a', 'an', 'the', 'and', 'or', 'nor', 'but', 'of', 'in', 'on', 'at', 'to', 'for', 'by', 'with', 'from', 'as', 'into',
                       'vs', 'vs.', 'de', 'von', 'der', 'die', 'das', 'und'})
_CASE629 = [None, {}]


def case_rename629(ser, preferred_names, series_map):
    """F629 (pre-embed check 2026-12-08, 'Instrument Of Omens' / Audible 'Instrument of Omens'): a series with no other spelling in the
    library whose name differs from exactly one Audible series name ONLY in the case of minor words ('of', 'the', 'and' ...) inside the
    name, Audible writing them in lower case, takes
    Audible's form for the whole series - the merge step's case path (books leave the old spelling first: ABS matches names case-blind).
    Not with lock_series books. Returns the target Series or None."""
    if _CASE629[0] is not preferred_names:
        _CASE629[0], _CASE629[1] = preferred_names, {}
        for p in preferred_names or ():
            if isinstance(p, str) and p.strip(): _CASE629[1].setdefault(p.strip().lower(), set()).add(p.strip())
    nm = (ser.name or '').strip()
    hits = _CASE629[1].get(nm.lower()) or set()
    if not nm or nm in hits or len(hits) != 1 or any('lock_series' in r['tags'] for r, _ in ser.entries): return None
    new = next(iter(hits))
    a, b = nm.split(), new.split()
    # only towards Audible's lower-case minor word inside the name ('The Bound and the Broken' never becomes Audible's 'and The Broken')
    if len(a) != len(b) or any(x != y and (i == 0 or x.lower() not in _MINOR629 or not y.islower()) for i, (x, y) in enumerate(zip(a, b))): return None
    if any(s is not ser and (s.name or '').strip().lower() == nm.lower() for s in series_map.values()): return None
    tgt = Series(new); tgt.lib = getattr(ser, 'lib', None); ser.relation = 'case'
    return tgt


def merge_target901(g, preferred, aliases, known, chosen=None):
    """F901 ('The Bound and The Broken' of ONE new book renamed 7 volumes, 'A Mistress of the Art of Death Novel' the established series, trial 2026-12-22):
    the name a merge group gets. The name YOU gave the series (chosen: web page, review list) comes first. Shop wording ('A ... Novel', clean_series818) and wrong capitals (series_small899) never win; then the target of an existing
    alias, then a name the library held before (known: the names of the last series index), the most volumes, and only on a tie Audible's own spelling.
    Without known (no index yet) Audible's exact name still counts more than the number of volumes."""
    import ebook_meta as E
    lang = {str(r.get('language') or '').strip().lower() for s in g for r, _ in s.entries} - {''}
    shop = lambda n: E.clean_series818(n, [r.get('title') for s in g for r, _ in s.entries]) != E.RE_ORDER818.sub('', n).strip()
    caps = lambda n: bool(lang) and lang <= {'english', 'en', 'eng'} and E.series_small899(n) != n
    names = {s.name for s in g}; hits = [s for s in g if s.name in (preferred or ())]
    aim = {v for k, v in (aliases or {}).items() if k in names and v in names and k != v}
    aud = lambda s: len(hits) == 1 and s is hits[0]
    rank = lambda s: (s.name not in (chosen or ()), shop(s.name), caps(s.name), s.name not in aim, bool(known) and s.name not in known, not known and not aud(s), -len(s.entries), not aud(s))
    return min(g, key=rank)  # a tie: the order of the group (more volumes, then the alphabet)


def find_merges(records, decisions=None, preferred_names=None, aliases=None, known=None, chosen=None):
    """Returns (merges, rejected). merges: list of dicts {lib, target, members:[Series], evidence}.
    preferred_names: exact series titles used by Audible; aliases: series_aliases.json; known: {library: names of the last series index}, chosen: {library: names you gave} (merge_target901)."""
    merges, rejected = [], []
    by_lib = defaultdict(dict)
    for r in records:
        for s in r['series']:
            if franchise_series692(s['name']): continue  # F692: franchise series names are set by franchise_books692 (no merge ping-pong)
            ser = by_lib[r['lib']].setdefault(s['name'], Series(s['name']))
            ser.lib = r['lib']
            ser.entries.append((r, s.get('sequence')))
    for lib, series_map in by_lib.items():
        # Largest series first: they become merge targets ("the series that had more entries")
        ordered = sorted(series_map.values(), key=lambda s: (-len(s.entries), s.name.lower()))
        groups = []  # list of [target, member, member ...]
        for ser in ordered:
            fits, related = [], []
            dec950_ = decisions if any(str(ser.name) in str(k_) for k_ in decisions or ()) else None  # F950: every id looked up names this series - without one in the file nothing can be found
            _, w1_, b1_ = _name950(ser.key); l1_ = len(ser.key)
            for g in groups:
                if not dec950_:  # F1044: too few common letters and no name inside the other = merge_check finds no relation (650,000 calls a run)
                    _, w2_, b2_ = _name950(g[0].key)
                    if 2.0 * (b1_ & b2_).bit_count() < LOOSE_NAME_RATIO * (l1_ + len(g[0].key)) - 1e-6 and not (w1_ <= w2_ or w2_ <= w1_): continue
                ok, rel, reason = merge_check(g, ser, dec950_)
                if ok: fits.append((g, rel))
                elif rel: related.append((g[0], reason))
            if len(fits) > 1 and any(r == 'your decision' for _, r in fits):  # your choice resolves ambiguity
                fits = [f for f in fits if f[1] == 'your decision'][:1]
            if len(fits) == 1:
                fits[0][0].append(ser)
                ser.relation = fits[0][1]
            else:
                if len(fits) > 1:
                    for g, _ in fits:  # one review entry per possible target
                        rejected.append({'lib': lib, 'series': ser.name, 'other': g[0].name, 'reason': 'matches more than one series (ambiguous)',
                                         **pair_info(ser, g[0])})
                for tgt, reason in related:
                    rejected.append({'lib': lib, 'series': ser.name, 'other': tgt.name, 'reason': reason, **pair_info(ser, tgt)})
                groups.append([ser])
        for g in groups:
            if len(g) > 1:
                if (t901_ := merge_target901(g, preferred_names, (aliases or {}).get(lib), (known or {}).get(lib), (chosen or {}).get(lib))) is not g[0]: _make_target(g, t901_)  # F901
                # the name YOU chose in the review list ('merge as ...') wins over everything
                wanted = {d.get('target') for k, d in (decisions or {}).items() if d.get('action') == 'merge' and d.get('target') and k.startswith(f'series|{lib}|')}
                mine = [s for s in g if s.name in wanted]
                if len(mine) == 1 and mine[0] is not g[0]: _make_target(g, mine[0])
                # a clean spelling beats the same name with stray spaces ('The Titan ' -> 'The Titan')
                if g[0].name != g[0].name.strip() and (clean := [s for s in g[1:] if s.name == g[0].name.strip()]): _make_target(g, clean[0])
                # the series that holds the lock_series books is the target: locked books are never moved (wins over everything)
                lk = [s for s in g if any('lock_series' in r['tags'] for r, _ in s.entries)]
                if len(lk) == 1 and lk[0] is not g[0]: _make_target(g, lk[0])
                # user rule 2026-11-08: English/German books never end up in a series with a Japanese/Korean/... name
                # (Konosuba: the locked books sat in the Japanese-named series and the merge moved the fixed books back into it)
                if not is_latin(g[0].name) and any(is_latin(x.name) for x in g[1:]) and latin_books(g):
                    if g[0] in lk:
                        for x in g[1:]:
                            rejected.append({'lib': lib, 'series': x.name, 'other': g[0].name, 'reason': 'contains book(s) with lock_series: '
                                             'the locked books sit in a series with a non-Latin name', **pair_info(x, g[0])})
                        continue
                    _make_target(g, max((x for x in g[1:] if is_latin(x.name)), key=lambda x: len(x.entries)))
                # ABS finds series names case-insensitively: 'The Beginning after the End' cannot be written as 'The Beginning After
                # the End' while both exist. The apply step empties such a spelling first (ABS deletes the empty series), then writes
                # the target name. That only works if no other spelling of the same name keeps books (locked ones) -> review list.
                low = g[0].name.strip().lower()
                stay = [x for x in series_map.values() if x is not g[0] and x.name.strip().lower() == low and x.name.strip() != g[0].name.strip()
                        and (x not in g or any('lock_series' in r['tags'] for r, _ in x.entries))]
                if stay:
                    for x in g[1:]:
                        rejected.append({'lib': lib, 'series': x.name, 'other': g[0].name, 'reason': 'contains book(s) with lock_series: ABS treats '
                                         f"names that differ only in upper/lower case as ONE name and '{stay[0].name}' keeps locked books", **pair_info(x, g[0])})
                    continue
                merges.append({'lib': lib, 'target': g[0], 'members': g[1:]})
            elif (cr629 := case_rename629(g[0], preferred_names, series_map)):  # F629: 'Instrument Of Omens' -> Audible's 'Instrument of Omens'
                merges.append({'lib': lib, 'target': cr629, 'members': [g[0]]})
    return merges, rejected


def apply_merges(ctx, merges):
    """Rename the merged series on every book and lock the series field of the whole group."""
    abs_update, dry, lock = ctx['abs_update'], ctx['dry_run'], ctx.get('lock_after_merge', False)
    aliases = ctx.setdefault('aliases', {})
    changed = 0
    for m in merges:
        tgt = m['target']; au_ = [x.get('name') if isinstance(x, dict) else x for r, _ in tgt.entries for x in r.get('authors') or []]; fix_ = __import__('franchise_place').fixed3240(tgt.name, au_)
        if fix_ and fix_ != tgt.name and (s_ := next((s for s in m['members'] if s.name == fix_), None)):  # F3240: the name the owner decided is the one that stays
            tgt.relation = getattr(tgt, 'relation', None) or s_.relation; m = {**m, 'target': s_, 'members': [tgt, *(s for s in m['members'] if s is not s_)]}; tgt = s_
        all_seqs = tgt.seqs + [x for s in m['members'] for x in s.seqs]
        logging.info(f"   🔗 MERGE{' (DRY_RUN)' if dry else ''}: into '{tgt.name}' ({len(tgt.entries)} books, #{fmt_seqs(tgt.seqs)})")
        for s in m['members']:
            logging.info(f"        <- '{s.name}' ({len(s.entries)} books, #{fmt_seqs(s.seqs)}) [name: {s.relation}, shared author, no number conflict]")
        logging.info(f"        => '{tgt.name}' afterwards: #{fmt_seqs(all_seqs)}"
                     f"{' (alias saved)' if not dry else ''}")
        member_names = {s.name for s in m['members']}
        mid_of = {s.name: merge_id('series', m['lib'], s.name, tgt.name) for s in m['members']}
        record_merge(ctx, 'series', m['lib'], tgt.name, [(s.name, fmt_seqs(s.seqs), len(s.entries), s.relation, series_info(s)) for s in m['members']],
                     fmt_seqs(tgt.seqs), series_info(tgt))
        if not dry:
            al_ = aliases.setdefault(m['lib'], {})
            for n in member_names: al_[n] = tgt.name; ctx.setdefault('aliases_added', set()).add(n)  # (F240)
            # F341: no cycle / dead chain when a merge direction flips ('Reborn to Master the Blade ...' <-> '... Light Novel' in the live file)
            al_.pop(tgt.name, None)
            for k_ in [k_ for k_, v_ in al_.items() if v_ in member_names]: al_[k_] = tgt.name
        group_records = {r['id']: r for s in [tgt] + m['members'] for r, _ in s.entries}
        # spellings that differ from the target only in upper/lower case: empty them first (see find_merges)
        case_names = {s.name for s in m['members'] if s.name.strip().lower() == tgt.name.strip().lower()}
        orig_ = {}  # F341: the book's series BEFORE the case step - the merge step builds on it, its journal 'old' is the case step's result
        for rid, r in group_records.items():
            if 'lock_series' in r['tags'] or not any(x['name'] in case_names for x in r['series']): continue
            first = [x for x in r['series'] if x['name'] not in case_names]
            logging.info(f"        ✏️ '{r['title']}': leaves '{next(x['name'] for x in r['series'] if x['name'] in case_names)}' first (ABS ignores upper/lower case in names)")
            mid = next((mid_of[x['name']] for x in r['series'] if x['name'] in mid_of), None)
            if abs_update(r['id'], f"{r['lib']}_{rid}", r['title'], {'series': first}, {'series': r['series'], 'authors': [x if isinstance(x, dict) else {'name': x} for x in r.get('authors') or []]}, 'series_merge',
                          extra={'merge_id': mid} if mid else None) or dry:
                orig_[rid] = r['series']; r['series'] = first  # F341: write 2 journaled old=orig -> an applied dry run dropped the book
        for rid, r in group_records.items():
            key = f"{r['lib']}_{rid}"
            if 'lock_series' in r['tags'] and any(x['name'] in member_names for x in r['series']):
                logging.info(f"        🔒 '{r['title']}' has lock_series, not changed")
                continue
            new_series, seen = [], {}
            for x in orig_.get(rid, r['series']):  # F341
                name = tgt.name if x['name'] in member_names else x['name']
                if name in seen:  # Same series twice after renaming: keep the entry with a number
                    if not new_series[seen[name]]['sequence'] and x.get('sequence'): new_series[seen[name]]['sequence'] = x['sequence']
                    continue
                seen[name] = len(new_series); new_series.append({'name': name, 'sequence': x.get('sequence')})
            updates = {}
            if new_series != r['series']:
                updates['series'] = new_series
            new_tags = None
            if lock and 'lock_series' not in r['tags']:
                new_tags = sorted(set(r['media_tags']) | {'lock_series'})
            if not updates and new_tags is None: continue
            what = []
            if updates: what.append(f"series: {', '.join(x['name'] + (' #' + str(x['sequence']) if x['sequence'] else '') for x in new_series)}")
            if new_tags is not None: what.append("+tag lock_series")
            logging.info(f"        ✏️ '{r['title']}': {' | '.join(what)}")
            mid = next((mid_of[x['name']] for x in r['series'] if x['name'] in mid_of), None)
            if abs_update(r['id'], key, r['title'], updates, {'series': r['series'], 'authors': [x if isinstance(x, dict) else {'name': x} for x in r.get('authors') or []]}, 'series_merge',
                          tags=new_tags, old_tags=r['media_tags'] if new_tags is not None else None,
                          extra={'merge_id': mid} if mid else None, **({'written': (w1900_ := {})} if ctx.get('written') else {})):
                if ctx.get('written'):  # F1900: held back by a rule = not merged
                    if not w1900_ and new_tags is None: continue
                    new_series = w1900_.get('series', r['series'])
                changed += 1
                # F177 (parallel review 2026-12-02): later steps (tidy, duplicates, folder numbers, review lists) built on the OLD names and
                # wrote the merge back - the book flipped in every run
                if updates.get('series'): r['series'] = new_series
                if new_tags is not None: r['media_tags'] = new_tags; r['tags'] = r['tags'] | {'lock_series'}
    return changed


def record_merge(ctx, kind, lib, target, members, target_books, target_info=None):
    """merges.json: every automatic or decided merge (web UI review list). members: (name, books, count, relation[, info]);
    info / target_info: {'titles': [...], 'authors': [...]} so the UI can show which books are meant."""
    hist, dec, now = ctx.setdefault('merge_history', {}), ctx.setdefault('decisions', {}), datetime.now().strftime('%Y-%m-%d %H:%M')
    for m_ in members:
        name, books, count, relation = m_[:4]; info = m_[4] if len(m_) > 4 else {}
        mid = merge_id(kind, lib, name, target)
        old = hist.get(mid)
        if old and old.get('member_books') != books and dec.get(mid, {}).get('action') == 'confirmed' and not ctx['dry_run']:
            dec.pop(mid, None)  # new books were merged: show it again
        hist[mid] = {'id': mid, 'kind': kind, 'lib': lib, 'target': target, 'member': name, 'member_books': books,
                     'member_count': count, 'target_books': target_books, 'relation': relation,
                     'member_titles': info.get('titles', []), 'member_authors': info.get('authors', []),
                     'target_titles': (target_info or {}).get('titles', []), 'target_authors': (target_info or {}).get('authors', []),
                     'status': 'planned' if ctx['dry_run'] and (not old or old.get('status') == 'planned') else 'applied',
                     'first_seen': (old or {}).get('first_seen', now), 'last_seen': now}


# ================= AUTHORS =================

RE_CORP676 = re.compile(r"(?i)(?:ltd|limited|inc|incorporated|llc|l\.l\.c|co|corp|corporation|plc|gmbh|ag|pty(?:\s+ltd)?|s\.?a|b\.?v)\.?")


def corp_join676(names):
    """F676 (review300_g47 B0D7M56G1L: Audible's authors 'Cottage Door Press', 'Ltd.' -> the book's only author became 'Ltd.'): a bare
    company suffix ('Ltd.', 'Inc.', 'LLC', 'Co.', 'GmbH') is no name of its own - it joins the name before it ('Cottage Door Press, Ltd.')."""
    out = []
    for n_ in names or []:
        if isinstance(n_, str) and out and RE_CORP676.fullmatch(n_.strip()): out[-1] = f"{out[-1]}, {n_.strip()}"
        else: out.append(n_)
    return out


def letter_variant676(a, b):
    """F676 (review300_g49 B002V0PWC8 'The Snow Queen': 'Hans Christian Andersen' -> 'Hans Christian Anderson' after Audible's misspelt
    credit on 'Thumbelina' behind the same author record): two spellings whose letters differ (not only dots, spacing, case or accents)
    by one or two letters in the same words - a typo on one side, and which side is unknown."""
    wa, wb = (re.findall(r"[a-z0-9]+", fold_accents(str(x or '')).lower()) for x in (a, b))
    if ''.join(wa) == ''.join(wb) or len(wa) != len(wb) or not wa: return False
    d_ = 0
    for x, y in zip(wa, wb):
        if x == y: continue
        if abs(len(x) - len(y)) > 1 or len(x) < 3 or len(y) < 3: return False
        p_ = list(range(len(y) + 1))
        for i, cx in enumerate(x, 1):
            c_ = [i]
            for j, cy in enumerate(y, 1): c_.append(min(p_[j] + 1, c_[j - 1] + 1, p_[j - 1] + (cx != cy)))
            p_ = c_
        d_ += p_[-1]
    return 0 < d_ <= 2


def mid_key1370(k):
    """author_key without single letters in the middle ('kerrie l hughes' -> 'kerrie hughes')."""
    w = k.split(); return ' '.join(x for i, x in enumerate(w) if not (len(x) == 1 and 0 < i < len(w) - 1))


def works_row3400(name, authors):
    """F3400 ('The Yoru Sumino Collection': a fantasy, two love stories and a school novel lent each other 'Fantasy' and 'Contemporary Romance'): a row named after its author and 'Collection', 'Works' or 'Library' is no story in volumes, its books share no genres.
    Not 'The Invisible Library' or 'The Library Trilogy' (no author in the name)."""
    n = " " + author_key(re.sub(r"(?i)[\u2019']s?(?=\s)", "", str(name or ""))) + " "
    return any(f' {w} ' in n for w in ('collection', 'collected', 'works', 'library')) and any(f' {k} ' in n for a in authors or () if isinstance(a, str) and len((k := author_key(a)).split()) > 1)


def find_author_fixes(records, decisions=None, links=None, role_names=(), initials=False, seed=None, others=()):
    """Spelling variants of the same author ('R. A. Salvatore' / 'R.A. Salvatore'): a spelling with accents wins over the same name
    without them, otherwise the spelling used by more books (tie: alphabetical). Returns ({variant: canonical}, counts, review list).
    Uncertain pairs ('J. Smith' / 'John Smith') go to the review list; your decisions win."""
    decisions = decisions or {}
    count = defaultdict(lambda: defaultdict(int))
    for r in records:
        for a in r['authors']: count[author_key(a)][a] += 1
    # F769 (user 2026-12-21 'keine Dopplungen durch ähnliche Reihen, Autoren'; 24 authors were spelled one way on the audiobooks and another
    # way on the e-books: 'CasualFarmer' / 'Casualfarmer', 'XKarnation' / 'Xkarnation'): seed = {spelling: weight} of the OTHER libraries -
    # both sides choose the same spelling. Only spellings of this library's books are renamed
    own_ = {a for r in records for a in r['authors']}
    for a_, n_ in (seed or {}).items():
        if author_key(a_) in count: count[author_key(a_)][a_] += n_
    fixes = {}
    # F662B (review300_g20 #209 B0HPNBKDSB: three books with Audible's escaped 'Mark O&#39;Neill' outvoted 'Mark O'Neill' behind the same
    # Audible author record): a spelling with an HTML entity is never the canonical one - it becomes the plain spelling
    esc_ = lambda sp: isinstance(sp, str) and '&' in sp and bool(re.search(r'&(?:#\d{1,6}|#[xX][0-9a-fA-F]{1,6}|[A-Za-z]{2,8});', sp)) and html.unescape(sp) != sp
    for key, spellings in list(count.items()):
        for sp in spellings:
            pl_ = html.unescape(html.unescape(sp)).strip()  # escaped twice: 'O&amp;#39;Farrell'
            if esc_(sp) and len(pl_) >= 2 and not kept_apart(decisions, 'author', '', sp, pl_):
                fixes[sp] = pl_
    # a credit word glued to the name ('By: Anthony J. Melchiorri', 2026-11-25 from an outside ABS match): the name without it
    for key, spellings in count.items():
        for sp in spellings:
            # F693 (user 2026-12-15, Audible's 'Daniel José  Older'): inner double spaces collapse
            if isinstance(sp, str) and re.search(r'\s{2,}', sp.strip()) and sp not in fixes and not kept_apart(decisions, 'author', '', sp, ' '.join(sp.split())):
                fixes[sp] = ' '.join(sp.split())
            bare = CREDIT_PREFIX_RE.sub('', sp).strip()
            # F659b (regress merge batches 10/11 'Dr Tom Smith'): NOT here - this is the library-wide author rename; the titles
            # ('Dr') go in main_fields.plain_names994 (F994 / F1243).
            if bare != sp and len(bare.split()) >= 2 and not kept_apart(decisions, 'author', '', sp, bare):
                fixes[sp] = bare
    for key, spellings in count.items():
        if len(spellings) < 2: continue
        # the spelling WITH accents wins over the accent-less one ('Gablé' over 'Gable': the accent is information), then the most used one
        # F659 (review300_g11 #50, 'TheFirstDefier' -> 'Thefirstdefier'): a CamelCase pen name wins over its flattened case-only twin
        # ('Thefirstdefier' = the same word with the inner capitals lost) - the capitals are information like accents
        flat_ = lambda sp: not re.search(r'[a-z][A-Z]', sp) and any(o_ != sp and o_.lower() == sp.lower() and re.search(r'[a-z][A-Z]', o_) and sum(c.isupper() for c in o_) > sum(c.isupper() for c in sp)
                               for o_ in spellings)
        # F671 (review300_g36 B0HHYQJGMT 'Marlowe Paul' -> 'Marlowe PAul', 1:1): on a count tie a word with two capitals before its lower-case
        # rest ('PAul') loses to the normal capitalisation (acronym-like starts 'TJ', 'DeVito', 'McCabe', 'MacDonald' are no such typo)
        typo_ = lambda sp: any(re.fullmatch(r"[A-Z]{2}[a-z]{2,}", w_) for w_ in re.split(r"[\s.'’-]+", sp))
        canon = sorted(spellings.items(), key=lambda x: (1 if esc_(x[0]) else 0, 0 if fold_accents(x[0]) != x[0] else 1, 1 if flat_(x[0]) else 0, -x[1],
                                                         1 if typo_(x[0]) else 0, x[0]))[0][0]
        for sp in spellings:
            if sp != canon and sp not in fixes and not kept_apart(decisions, 'author', '', sp, canon):
                fixes[sp] = canon
    # F782 (user 2026-12-21, 'Anthony J Melchiorri' seen twice; the check of all e-book authors found three pairs no rule merged): the same letters
    # with other gaps ('J R R Tolkien', 'Ravens Dagger' / 'RavensDagger'), and one or two letters apart WITHIN the same series ('Ikuto
    # Yameshita' / 'Ikuto Yamashita' on Neon Genesis Evangelion: ANIMA) -> the spelling of more books. A tie stays as it is
    if seed is not None:
        tot_ = {k: sum(v.values()) for k, v in count.items()}; glued_ = defaultdict(list); ser2_ = defaultdict(set)
        for r in records:
            for a in r['authors']:
                for x in r.get('series') or []: ser2_[author_key(a)].add(str((x.get('name') if isinstance(x, dict) else x) or '').strip().lower())
        roles2_ = {author_key(x) for x in role_names or ()}; pairs_ = []
        for k in count: glued_[re.sub(r'[^a-z0-9]', '', k)].append(k)
        for g_, ks in glued_.items():
            if len(ks) > 1 and len(g_) >= 8: big = max(ks, key=lambda k: (tot_[k], k)); pairs_ += [(k, big) for k in ks if k != big]
        by1_ = defaultdict(list)
        for k in count:
            if len(k.split()) >= 2: by1_[k.split()[0]].append(k)
        for ks in by1_.values():
            for i, a in enumerate(ks):
                for b in ks[i + 1:]:
                    if tot_[a] != tot_[b] and (ser2_[a] & ser2_[b]) - {''} and len(a.split()[-1]) >= 6 and letter_variant676(a, b) \
                            and not any({a, b} <= {author_key(x) for x in r['authors']} for r in records):
                        pairs_.append((a, b) if tot_[a] < tot_[b] else (b, a))
        for small, big in pairs_:
            if small in roles2_ or big in roles2_: continue
            canon = max(count[big], key=lambda n: (n not in fixes, count[big][n], n))
            for sp in count[small]:
                if not kept_apart(decisions, 'author', '', sp, canon): fixes[sp] = canon; logging.info(f"   Same author, other spelling: '{sp}' -> '{canon}'")
    # Proof 1: the same Audible author record (author ASIN) was seen behind both spellings (single-author books only, see abs_ratings.note_author_links).
    by_asin = defaultdict(set)
    for name, asins in (links or {}).items():
        for a in asins: by_asin[a].add(name)
    for asin, group in by_asin.items():
        present = [n for n in group if n in {sp for sps in count.values() for sp in sps}]
        if len({author_key(n) for n in present}) < 2: continue
        canon = max(present, key=lambda n: (not esc_(n), fold_accents(n) != n, sum(count[author_key(n)].values()) if author_key(n) in count else 0, n))  # F662B
        roles = {author_key(x) for x in role_names or ()}
        for n in present:
            if letter_variant676(n, canon):  # F676: 'Andersen' / 'Anderson' - which one is the typo is unknown, each book keeps its own
                logging.info(f"   Audible author record {asin} behind '{n}' and '{canon}', but they differ by a letter (a misspelt credit?): not merged")
                continue
            if not plausible_same_person(n, canon) or author_key(n) in roles or author_key(canon) in roles:
                logging.info(f"   Audible author record {asin} behind '{n}' and '{canon}', but they do not look like one person (translator?): not merged")
                continue
            if author_key(n) != author_key(canon) and n not in fixes and not kept_apart(decisions, 'author', '', n, canon):  # F206
                fixes[n] = canon
                logging.info(f"   Same Audible author record ({asin}): '{n}' -> '{canon}'")
    # Proof 3 (loop 2026-11-29: 'Michael T Anderle' on 7 and 'Michael Anderle' on 4 Animus books - all co-written, so Proof 1 never saw
    # one Audible author record): two spellings that differ only by a middle initial AND appear in the same series are one person ->
    # the spelling of more books. Never with a role name.
    # F1370 ('Paranormal Payback': Jim Butcher + Kerrie L. Hughes, 'Heroic Hearts': Jim Butcher + Kerrie Hughes): the same co-author on two books proves
    # it like a series. Both are role names (Audible: '- editor') - one of them alone (a translator) still blocks; on a tie the form with the initial
    # stays, it says more. Two different initials are two people (father and son), and so are two names on one book.
    if initials:
        mid_ = mid_key1370
        ser_ = defaultdict(set); co_ = defaultdict(set)
        for r in records:
            ks_ = {author_key(a) for a in r['authors']}
            for a in ks_: co_[a] |= ks_ - {a}
        for r in records:
            for a in r['authors']:
                for x in r.get('series') or []: ser_[author_key(a)].add(str((x or {}).get('name') or '').strip().lower())
        # F3399 ('Robert R. McCammon' on seven books, 'Robert McCammon' on 'The Hunter from the Woods' of 'Michael Gallatin': the one book of that series with the initial is a drama): the other libraries' books are a proof, too; renamed are only this one's
        for as_, ss_ in others or ():
            ks_ = {author_key(a) for a in as_}
            for a in ks_: co_[a] |= ks_ - {a}; ser_[a] |= {str(x).strip().lower() for x in ss_}
        roles_ = {author_key(x) for x in role_names or ()}
        by_mid = defaultdict(list)
        for k in count:
            if len(k.split()) >= 2: by_mid[mid_(k)].append(k)
        for m_, ks in by_mid.items():
            if len(ks) < 2 or any(k in roles_ for k in ks) and not all(k in roles_ for k in ks): continue
            if len({k for k in ks if k != m_}) > 1: continue  # 'John A Smith' / 'John B Smith'
            big = max(ks, key=lambda k: (sum(count[k].values()), k != m_, k))
            canon = max(count[big], key=count[big].get)
            for k in ks:
                if k == big or k in co_[big] or not (co_[k] & co_[big] or not roles_ & {k, big} and (ser_[k] & ser_[big]) - {''}): continue
                for sp in count[k]:
                    if sp not in fixes and not kept_apart(decisions, 'author', '', sp, canon):  # F206
                        fixes[sp] = canon; logging.info(f"   Middle initial, same series / co-author: '{sp}' -> '{canon}'")
    # Proof 2: author in another script (e.g. Japanese) <-> Latin-script author: only if both have a book with the IDENTICAL title and a shared narrator
    # (the same work credited under two spellings). Sharing a series is NOT enough (series can have several real authors).
    by_author = defaultdict(list)
    for r in records:
        for a in r['authors']: by_author[a].append(r)
    tkey = lambda t: re.sub(r'[^a-z0-9]+', ' ', fold_accents(t or '').lower()).strip()
    for a in sorted(n for n in by_author if not is_latin(n)):
        if a in fixes: continue
        found = set()
        for b in by_author:
            if b == a or not is_latin(b): continue
            for ra in by_author[a]:
                # F675 (review300_g44 B0CH3KCHCX: 宮沢 賢治, 間宮 芳生, 谷川 雁 -> 'C.W.nicol', the book's own co-author): the identical title must be
                # ANOTHER book - a co-author of the same book is no second spelling
                if b not in ra['authors'] and any(rb is not ra and rb.get('id', id(rb)) != ra.get('id', id(ra)) and tkey(rb['title']) == tkey(ra['title'])
                                                  and set(rb.get('narrators') or []) & set(ra.get('narrators') or []) for rb in by_author[b]):
                    found.add(b)
        if len({author_key(b) for b in found}) == 1:
            canon = max(found, key=lambda b: sum(count[author_key(b)].values()))
            if not kept_apart(decisions, 'author', '', a, canon):  # F206
                fixes[a] = canon
                logging.info(f"   Author in another script: '{a}' -> '{canon}' (identical title + shared narrator)")
    # Review: same last name, first name written out vs. initial ('J. Smith' / 'John Smith')
    total = {k: sum(v.values()) for k, v in count.items()}
    by_last = defaultdict(list)
    for k in count:
        parts = k.split()
        if len(parts) >= 2: by_last[parts[-1]].append(k)
    review = []
    for last, keys in by_last.items():
        for i, a in enumerate(keys):
            for b in keys[i + 1:]:
                fa, fb = a.split()[0], b.split()[0]
                if len(fa) == len(fb) or not (fa[0] == fb[0] and (len(fa) <= 2 or len(fb) <= 2)): continue
                if len(a.split()) != len(b.split()): continue
                big, small = (a, b) if total[a] >= total[b] else (b, a)
                canon = max(count[big], key=count[big].get); variant = max(count[small], key=count[small].get)
                mid = merge_id('author', '', variant, canon)
                act = decisions.get(mid, {}).get('action')
                rev_ = decisions.get(merge_id('author', '', canon, variant), {})
                if not act and rev_.get('action') == 'merge' and rev_.get('target') in (None, variant):
                    # F207: 'merge' saved for the other direction (canon -> variant): the spelling it chose wins
                    for sp in count[big]: fixes[sp] = variant
                    continue
                if not act and rev_.get('action') == 'merge' and rev_.get('target') == canon:
                    # F527 (round 65): 'merge as <canon>' saved before the book counts swapped - still decided
                    for sp in count[small]: fixes[sp] = canon
                    continue
                if act == 'merge' and decisions[mid].get('target') == variant:  # 'merge as <variant>': the other direction
                    for sp in count[big]: fixes[sp] = variant
                elif act == 'merge':
                    for sp in count[small]: fixes[sp] = canon
                elif act not in ('keep', 'undone') and not kept_apart(decisions, 'author', '', variant, canon):
                    review.append({'id': mid, 'kind': 'author', 'lib': '', 'series': variant, 'other': canon,
                                   'reason': 'first name vs. initial', 'series_books': total[small], 'other_books': total[big],
                                   'series_titles': sorted({r['title'] for r in records if variant in r['authors']})[:15],
                                   'other_titles': sorted({r['title'] for r in records if canon in r['authors']})[:15]})
    # F481 (round 41, Eternal Frontier 2026-11-25): a target that is itself fixed ('By: Anthony J. Melchiorri' -> 'Anthony J. Melchiorri')
    # is followed to its final spelling - the book got the 'By:' credit written, the next run took it back
    for v in list(fixes):
        c, seen = fixes[v], {v}
        while c in fixes and c not in seen: seen.add(c); c = fixes[c]
        if c == v: del fixes[v]
        else: fixes[v] = c
    review = [r for r in review if r["series"] not in fixes]  # already resolved by proof
    if seed: fixes = {a_: c_ for a_, c_ in fixes.items() if a_ in own_}
    return fixes, count, review


def merge_case_variant_authors(ctx, fixes, records=None):
    """Spellings that differ only in case ('XKarnation' / 'Xkarnation') are two ABS author entries, but a book update with the other
    spelling is matched to the same entry: the per-book fix was written again in every run (check 2026-11-15, 6 runs). The entry is
    renamed instead - ABS then merges it into the existing one. Returns the variants handled this way."""
    case_only = {v: c for v, c in fixes.items() if v != c and v.lower() == c.lower()}
    # F251 (parallel review round 4): the entry rename changes EVERY book of that spelling - also locked ones, unjournaled. A spelling held by
    # a book with lock_authors / lock_all / lock_metadata is left to the per-book fix (which respects locks and is journaled)
    locked_ = {a for r in (records or []) if r['tags'] & {'lock_authors', 'lock_all', 'lock_metadata'} for a in r['authors']}
    for v in [v for v in case_only if v in locked_]: fixes.pop(v, None)  # F289: a per-book fix of a case-only spelling flips back (ABS matches case-blind)
    case_only = {v: c for v, c in case_only.items() if v not in locked_}
    for v in list(case_only):  # F3597: asked once for all its books; refused = as with a lock, no fix book by book either
        if not __import__('decide358').rename(__import__('abs_ratings'), 'authors', [v], case_only[v], [f"{r['lib']}_{r['id']}" for r in records or [] if v in r['authors'] and r.get('lib') and r.get('id')], 'author_normalize'): case_only.pop(v); fixes.pop(v, None)
    if not case_only or ctx['dry_run'] or not ctx.get('session'): return set()  # test run: the per-book plan shows it as before
    done = set()
    for lib in ctx.get('library_ids') or []:
        __import__('one_write').flush(None, 'before an author is renamed', lib=lib)  # F3593
        try: lst = ctx['session'].get(f"{ctx['abs_url']}/api/libraries/{lib}/authors", timeout=60).json().get('authors') or []
        except Exception as e:
            logging.warning(f"   Author list of {lib} not loaded: {e}"); continue
        for a in lst:
            if a.get('name') in case_only:
                try:
                    r = ctx['session'].patch(f"{ctx['abs_url']}/api/authors/{a['id']}", json={'name': case_only[a['name']]}, timeout=60)
                    if r.ok: __import__('one_write').renamed('authors', a['name'], case_only[a['name']], lib); done.add(a['name']); logging.info(f"   ✍️ AUTHOR entry '{a['name']}' renamed to '{case_only[a['name']]}' (only the case differed: ABS merges both)")
                    else: logging.warning(f"   Author entry '{a['name']}' not renamed (HTTP {r.status_code})")
                except Exception as e: logging.warning(f"   Author entry '{a['name']}' not renamed: {e}")
    return done


def apply_author_fixes(ctx, records, fixes, count):
    abs_update, dry = ctx['abs_update'], ctx['dry_run']
    changed = 0
    merged_ = merge_case_variant_authors(ctx, fixes, records)
    if merged_:
        for r in records: r['authors'] = [fixes[a] if a in merged_ else a for a in r['authors']]
        fixes = {v: c for v, c in fixes.items() if v not in merged_}
    for variant, canon in sorted(fixes.items()):
        logging.info(f"   ✍️ AUTHOR{' (DRY_RUN)' if dry else ''}: '{variant}' ({count[author_key(variant)][variant]} books) -> '{canon}' ({count[author_key(canon)][canon]} books)")
        titles = lambda n: sorted({r['title'] for r in records if n in r['authors']})[:15]
        record_merge(ctx, 'author', '', canon, [(variant, '', count[author_key(variant)][variant], 'spelling', {'titles': titles(variant)})], '', {'titles': titles(canon)})
    for r in records:
        if not any(a in fixes for a in r['authors']): continue
        if 'lock_authors' in r['tags']:
            logging.info(f"        🔒 '{r['title']}' has lock_authors, not changed"); continue
        new_auth = []
        for a in r['authors']:
            a = fixes.get(a, a)
            if a not in new_auth: new_auth.append(a)
        logging.info(f"        ✏️ '{r['title']}': authors {r['authors']} -> {new_auth}")
        mid = next((merge_id('author', '', a, fixes[a]) for a in r['authors'] if a in fixes), None)
        if abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'authors': [{'name': a} for a in new_auth]},
                      {'authors': [{'name': a} for a in r['authors']]}, 'author_normalize', extra={'merge_id': mid}):
            changed += 1
            r['authors'] = new_auth  # later steps (role credits) must build on the fixed names, not overwrite them
    return changed




# ================= AUTHOR CLEAN-UP (user rules 2026-11-04) =================

def role_base(name):
    """'You Shiina - illustrator' -> 'You Shiina'."""
    return ROLE_CREDIT_RE.sub('', name or '').strip()


# F650 (corpus batch 5, review300_g2 #215 'Malcolm Gladwell -Contributor', #229 'Tom Hanks (introduction)'): role text in Audible's NARRATOR
# names that ROLE_CREDIT_RE does not read (it needs ' - ' with spaces on both sides) - a dash glued to the role word, or the role in brackets
NARR_ROLE650 = re.compile(r"(?i)(?:\s+[-–—]\s*|\s*\(\s*)(?:contributor|introduction|intro|foreword|afterword|preface|prologue|epilogue|"
                          r"translator|editor|host|vorwort|nachwort|einleitung|(?:ü|ue)bersetz(?:er|ung|erin))\s*\)?\s*$")


# F651 (corpus batch 6, review300_g3 outside the sample: 'featuring-Jacob Morgan', 'featuring-Shane East'): a 'featuring' prefix glued on
NARR_FEAT651 = re.compile(r"(?i)^\s*(?:featuring|feat\.|ft\.)\s*[-–:]\s*(?=[^\W\d_])|^\s*featuring\s+(?=[A-ZÄÖÜ])")


def narr_label651(name, publisher):
    """F651 (corpus batch 6, review300_g3 #3 'Harper Audio' on a HarperCollins book): the narrator is the publisher's audio label - '<word>
    Audio / Audiobooks / Studios / Hörbuch(verlag) / Hörbücher' whose word starts the publisher's name ('Harper' of 'HarperCollins'). Names
    nobody (dropped like 'uncredited'). Without a publisher nothing is judged."""
    m = re.fullmatch(r"(?i)\s*([^\W\d_][\w'’&.-]*)\s+(?:audio|audiobooks?|audio\s+books|studios?|h(?:ö|oe)rbuch(?:verlag)?|h(?:ö|oe)rb(?:ü|ue)cher)\s*", str(name or ''))
    if not m or not publisher or len(m.group(1)) < 3: return False
    return plain_key(publisher).startswith(plain_key(m.group(1)))


_INTRO1825 = re.compile(r'(?i)[-–—(]\s*(?:introduction|intro|foreword|afterword|preface|introducer|vorwort|nachwort|einleitung)(?:\s*(?:,|/|&|\b(?:and|und)\b)\s*(?:introduction|foreword|afterword|preface|notes?|vorwort|nachwort|einleitung))*(?:\s+(?:by|von))?\s*\)?\s*$')


def heard1825(raw):
    """F1825 ('Dreadnaught': Audible's narrators are 'Christian Rummel' and 'Jack Campbell - introduction'; 'Childhood's End', 'The Man Who Mistook His Wife for a Hat'): who only speaks an introduction, a foreword or an afterword is not the
    reader of the book, as long as Audible names one without such a role. A person listed twice, once without the role, stays. -> the list"""
    L = [n for n in raw or [] if isinstance(n, str) and n.strip()]; plain = [n for n in L if not _INTRO1825.search(n)]
    return plain if plain and any(not is_role_credit(n) for n in plain) else L


# F2550: the words in front of a reader's name ('Narrated by', 'Performed by', 'Gelesen von', 'Sprecher:', 'Featuring', 'With'). 'With' only in front of a first and a last name, 'mit' only in small letters: 'Mit Shah' is a person
RE_SAID2550 = re.compile(r"(?i)^\W*(?:(?:also|and|with|und|mit)\s+)?(?:(?:additional|special|guest)\s+)?(?:(?:narrated|narration|performed|performances?|read|voiced|voices?|spoken|told|vorgelesen|gelesen|gesprochen|erzählt|vorgetragen)\s+(?:by|von)\b\s*:?\s*"
                         r"|(?:narrators?|readers?|performers?|sprecher(?:in|innen)?|erzähler(?:in|innen)?|vorleser(?:in|innen)?)\s*:\s*|(?:featuring|starring|feat\.|ft\.)\s*[-–:]?\s*(?=[^\W\d_])|(?:with|(?-i:mit))\s+(?=(?-i:[A-ZÄÖÜ])[\w.'’-]*\s+(?-i:[A-ZÄÖÜ])))")


def reader_name2550(name):
    """F2550 ('Narrated by Michael John Casey' beside 'Michael John Casey', 'Featuring Yasmin Tuazon', 'Additional performances by Scott McCormick'): the name behind such words. What follows has to be a name: 'Read by the author' stays as it is, 'Read by a full cast' is 'Full Cast'."""
    s = n = str(name or '').strip()
    if re.fullmatch(r'(?i)full[\s-]*cast(?:\W+full[\s-]*cast)+', n): return 'Full Cast'  # F3290 ('Herc', Audible itself: 'Full Cast Full Cast'). No other name said twice: 'Asato Asato' is the pen name of the author of '86'
    for _ in range(3):
        if (c := RE_SAID2550.sub('', n, count=1)) == n: break
        c = c.strip(' ,;:')  # not the full stop: 'Doug Tisdale Jr.'
        if re.fullmatch(r'(?i)(?:(?:an?|the)\s+)?full[\s-]*cast', c): return 'Full Cast'
        if len(re.sub(r'[\W\d_]', '', c)) < 2 or not (c[0].isupper() or c[0].isalpha() and c[0].lower() == c[0].upper()): break
        n = c
    return n if n != s else name


def narr_role650(name):
    """F650: a narrator name without such a role (the name unchanged when it has none or nothing would be left). F2550: nor the words in front of it."""
    name = reader_name2550(name); s = str(name or '')
    c = NARR_FEAT651.sub('', NARR_ROLE650.sub('', s)).strip()  # F651: 'featuring-' in front
    if c == s.strip() or len(re.sub(r'\W', '', c)) < 2 or (c.count('(') != c.count(')')): return name
    return c


def genre_key(g):
    """'Post Apocalyptic' = 'Post-Apocalyptic' = 'PostApocalyptic', 'Science fiction' = 'Science Fiction': one genre."""
    # code loop 2026-11-30 (F98): a genre in another script ('歴史', '軍事' from file tags) folded to '' - every such genre was 'the same'
    return plain_key(g)


def plain_key(x):
    """Letters + digits, accents folded, lower case ('Tor Books' = 'TOR-Books'); a name in another script keeps its own characters
    (F98 / F99: it folded to '' - two different Japanese publishers or genres were 'the same')."""
    return _plain_key_str(str(x or ''))


@functools.lru_cache(maxsize=65536)
def _plain_key_str(t):
    # improvement 2026-12-01 (I6): the series task called this 6.7 million times for a few hundred genre names (42 of 80 s)
    return re.sub(r'[^a-z0-9]', '', fold_accents(t).lower()) or re.sub(r'[\W_]+', '', t).lower()


# genre loop 2026-11-15 (user: one name per genre): synonyms -> one name (Audible's where it has one). '-' = no genre at all.
_GENRE_SYN = {
    # user 2026-11-15: one name per genre, no '&' names (except the established 'Sword & Sorcery'), no umbrella categories
    'Humorous': ['Humor', 'Humour', 'comedy', 'Comedy & Humor', 'Humorous Fiction', 'Humour fiction', 'Humor & Satire'],  # 'Humor & Satire': 'Space 1969' 2026-11-27
    'Science Fiction': ['Science fiction', 'Sci-fi', 'Sci-Fi', 'SciFi', 'Science-Fiction'],
    'Military Science Fiction': ['Military Sci-Fi', 'Military SciFi', 'Military Sci Fi'],  # F301
    'LitRPG': ['litrpg', 'LitRpg', 'Lit RPG', 'GameLit', 'gamelit', 'Fantasy LitRPG', 'Role Playing Games'],  # F626: 'Role Playing Games' (user 2026-12-08)
    'Young Adult': ['Young Adult Fiction', 'Teen & Young Adult', 'Young adult fantasy', 'teen', 'YA', 'Jugendliche & Heranwachsende'],
    'Dystopian': ['Dystopia', 'Dystopias'],
    'Post Apocalyptic': ['Apocalyptic & Post-Apocalyptic', 'Post-apocalyptic fiction', 'Apocalyptic'],
    'Light Novel': ['light-novels', 'Light Novels'],
    'Short Stories': ['Short stories', 'Anthologies', 'Collections', 'Anthology', 'Anthologies & Short Stories'],
    'Thriller': ['Thrillers & Suspense', 'Thriller & Suspense', 'Suspense', 'Thrillers', 'Crime Thrillers'],
    'Graphic Novel': ['Comics', 'Graphic novels', 'Comix', 'Comics & Graphic Novels'],
    'Military': ['Military Fiction', 'War & Military'],
    'Fantasy Romance': ['Fantasy romance', 'Romantasy'],
    'Fantasy': ['Fantasy fiction', 'Fantasy Fiction', 'Fantasy & Magic', 'Fantasy & Magie'],
    'Epic Fantasy': ['Fantasy - Epic', 'Epische Fantasy'],
    'Urban Fantasy': ['Urban', 'Paranormal & Urban', 'Zeitgenössische Fantasy'],
    'Romance': ['Liebesromane', 'M F Romance', 'M/F Romance'],
    'Sword & Sorcery': ['Schwerter & Magie'],
    'Adventure': ['Action & Adventure', 'Action', 'Action and Adventure', 'Sea Adventures', 'Action & Abenteuer'],
    'Mystery': ['Mysteries', 'Detective and mystery stories', 'International Mystery & Crime'],
    'Paranormal': ['Paranormal & Supernatural'],
    'Espionage': ['Spies & Politics', 'Spionage', 'Politik & Spionage'],  # F622: audible.de's names (GENRE_LANGUAGE en; Dreifach)
    'Police Procedurals': ['Polizei'], 'Political': ['Politik'],  # F622: audible.de's 'Krimis > Polizei', 'Politik & Spionage > Politik'
    'Fairy Tales': ['Fairy Tales, Folk Tales & Myths'],
    "Children's Audiobooks": ['childrens', "Children's", 'Juvenile Fiction', 'Middle Grade', 'Juvenile Literature', 'Kinder-Hörbücher'],
    'Anime & Manga': ['anime'],
    'Slice of Life': [],  # F626 (user 2026-12-08): the canonical case ('Slice of life' on 39 books)
    'Mythology': ['Greek & Roman', 'Norse'],
    'Dramatized': ['Dramatizations', 'Audio Performances & Dramatizations', 'Hörspiele & Dramatisierungen', 'Dramatisierungen'],  # F640
    'Ancient': ['Ancient World'],  # F628 (genres loop GC7: Anathem had both)
    'Military & War': ['Military & Wars'], 'Crime Fiction': ['Crime'], 'Biology': ['Biological Sciences'], 'Education': ['Education & Learning'],  # F983 (user 2026-12-23): two names of one genre (4 books had both of the last pair)
    # F639 (import check 2026-12-11): audible.de leaf names GENRE_MAP_DE did not know (genres are English) - Der Trafikant 'Psychologie',
    # Käpt'n Blaubär 'Literatur des Absurden', Eine Billion Dollar 'Großstadtleben', Das Jesus-Video 'Übernatürliches'; the library's names
    'Psychological': ['Psychologie'], 'Absurdist': ['Literatur des Absurden'], 'City Life': ['Großstadtleben'], 'Supernatural': ['Übernatürliches'],
    'Historical Mystery': ['Historische Krimis'], 'Hard-Boiled': ['Für Hartgesottene'], 'Medieval': ['Mittelalter'],  # F640 (import check 2026-12-11)
    'Biographies & Memoirs': ['Biographies', 'Biografien'],  # F648 (corpus review h2 #99 / #195): Audible's 'Islam > Biographies', 'Teen & Young Adult > Biographies' = the main genre's name
    'Australia, New Zealand & Oceania': ['Australia & Oceania'],  # F648 (review h2 #216): History's and Travel's name of one region (Sydney walk had both)
    'Drama': ['Drama & Plays'],  # F646 (corpus review 2026-12-11, Ivanov): Audible's 'Literature & Fiction > Drama & Plays' (.de 'Schauspiel & Theater') - the library's name
    '-': ['Exploration & Discoveries', 'adult', 'Amazon', 'Book Club', 'smut', 'Large type books', 'Unfinished', 'Science Fiction & Fantasy', 'Sci-Fi & Fantasy', 'Literature & Fiction',
          'Fiction', 'Novels', 'Literature', 'Fiction & Literature', 'Genre Fiction', 'Social & Life Skills', 'Growing Up & Facts of Life', 'Death & Dying',
          'Physical & Emotional Abuse', 'Difficult Situations', 'Family Life', 'Emotions & Feelings', 'Explore the World', 'Self Esteem & Self Image',
          'Clean & Wholesome', 'Small Town & Rural', 'Asian American & Pacific Islander', 'Arts & Entertainment',
          'Metaphysical & Visionary', 'Family', 'Bullying', 'Belletristik', 'Literatur & Belletristik', 'Mystery, Thriller & Suspense', 'Holidays', 'Modern', 'Dark', 'second chance', 'Multicultural', 'European', 'Southern',
          'Literary History & Criticism', 'Politics & Government', 'Roman',
          # F664 (review300_g24 #128 B0HR9K8463): 'Writing & Publishing' / 'Words, Language & Grammar' (Education & Learning) are genres of
          # non-fiction books again (0 of 18 kept); on a novel the non-fiction topic rule removes them, beside a Language Learning ladder
          # 'Words, Language & Grammar' goes (writing_ladders664)
          # genre loop 2026-11-16: origin / format / audience topics are no genres ('German literature' on Tad Williams)
          'Japanese literature', 'German literature', 'World Literature', 'Asian', 'African American', 'Indigenous', 'Japan', 'Novella', 'Web',
          'Adaptations', 'Violence',  # audit 2026-11-16: no fiction genres ('History': F646 history_ok646 - only on books Audible files under History)
          'Mash-Ups',  # F646 (corpus review 2026-12-11: Around the World in 80 Days): Audible's shelf for parody crossovers, no genre of the book
          # F639 (import check 2026-12-11, The Lion Women of Tehran 'Emotionally Gripping', 'Heartfelt' from ABS's own match): Audible's
          # MOOD tags say how a book feels, not what it is - never a genre
          'Emotionally Gripping', 'Heartfelt', 'Heartwarming', 'Thought-Provoking', 'Suspenseful', 'Inspiring', 'Uplifting', 'Feel-Good',
          'Lighthearted', 'Light-Hearted', 'Gripping', 'Funny', 'Witty', 'Fast-Paced', 'Hopeful', 'Emotional', 'Bittersweet', 'Mind-Bending'],
}
MOOD639 = {genre_key(x) for x in _GENRE_SYN['-'][_GENRE_SYN['-'].index('Emotionally Gripping'):]}  # F639: the mood tags above
# themes are no genres (user 2026-11-15: 'Dragons & Mythical Creatures' is a tag) -> an English tag
_THEME_TAG = {
    'Dragons & Mythical Creatures': 'Dragons', 'Drachen & Fabelwesen': 'Dragons', 'Zeitreisen': 'Time Travel', 'Mit Videospiel-, Film- & Fernsehbezug': 'Tie-In', 'Mit Videospiel-': 'Tie-In',
    'Film- & Fernsehbezug': 'Tie-In',
    'dragons': 'Dragons', 'Dragons': 'Dragons', 'Magic': 'Magic', 'Time Travel': 'Time Travel',
    'First Contact': 'First Contact', 'Aliens': 'Aliens', 'Ghosts': 'Ghosts', 'Movie, TV & Video Game Tie-Ins': 'Tie-In', 'Movie, TV & Video Game Tie-ins': 'Tie-In',
    'Vampires': 'Vampires', 'Elves': 'Elves', 'Monsters': 'Monsters', 'demons': 'Demons', 'Shapeshifters': 'Shapeshifters', 'Cats': 'Cats',
    'Animals': 'Animals', 'Mice, Hamsters, Guinea Pigs & Squirrels': 'Animals',  # F627 (genres loop GC3: Outcast of Redwall, an Audible topic leaf)
    'Superhero': 'Superheroes', 'Superheroes': 'Superheroes', 'Martial arts': 'Martial Arts', 'Genetic Engineering': 'Genetic Engineering',
    'Artificial Intelligence': 'Artificial Intelligence', 'Space Exploration': 'Space Exploration', 'Coming of Age': 'Coming of Age', 'LGBTQ': 'LGBTQ',
    'Lgbt': 'LGBTQ', 'LGBTQ+': 'LGBTQ', 'Queer': 'LGBTQ', 'Gay': 'LGBTQ', 'Lesbian': 'LGBTQ', 'Cozy': 'Cozy', 'cozy fantasy': 'Cozy', 'Cozy Fantasy': 'Cozy',
    'Cosy': 'Cozy', 'Harem': 'Harem', 'Friendship': 'Friendship', 'Medieval': 'Medieval', 'Forgotten Realms': 'Forgotten Realms',
    'Dungeons and dragons': 'Dungeons & Dragons', 'Star wars': 'Star Wars', 'gods': 'Gods', 'fae': 'Fae', 'Pirates': 'Pirates', 'Spicy': 'Spicy', 'Space': 'Space', 'Books & Libraries': 'Books & Libraries', '40k': 'Warhammer 40k', 'Found Family': 'Found Family',
}
_GENRE_CANON = {genre_key(v): k for k, vs in _GENRE_SYN.items() for v in vs}
_GENRE_SYN_KEYS = {genre_key(k): k for k in _GENRE_SYN if k != '-'}  # canonical key -> its spelling
_THEME_KEYS = {genre_key(k): v for k, v in _THEME_TAG.items()}
MAIN_GENRES = {genre_key(x) for x in ('Fantasy', 'Science Fiction', 'Horror', 'Mystery', 'Thriller', 'Romance', 'Historical Fiction', 'Literary Fiction',
                                       'Classics', 'Humorous', 'Crime', 'Westerns', 'Poetry')}
AUDIENCE_GENRES = {genre_key(x) for x in ('Young Adult', "Children's Audiobooks", 'New adult')}
BROAD_GENRES = {genre_key(x) for x in ('Adventure', 'Contemporary', 'Historical')}  # on most books: only for places left over


# genre rework 2026-11-16 (user: 'Adventure' on nearly every book, 'Science Fiction' on fantasy, few genres): Audible's categories are
# ladders ('Science Fiction & Fantasy > Fantasy > Epic'); only the leaf was taken, without its context
GENERIC_GENRES = {genre_key(x) for x in ('Adventure', 'Epic', 'Contemporary', 'Historical', 'Military')}  # say nothing without context
GENRE_CTX = {  # (parent, leaf) -> genre; None = no genre ('Fantasy > Action & Adventure' says no more than 'Fantasy')
    ('Historical Fiction', 'Exploration & Discoveries'): None,  # F364: a topic (How to Train Your Dragon)
    ('Fantasy', 'Epic'): 'Epic Fantasy', ('Fantasy', 'Historical'): 'Historical Fantasy', ('Fantasy', 'Military'): 'Military Fantasy',
    ('Science Fiction', 'Military'): 'Military Science Fiction', ('Paranormal & Urban', 'Contemporary'): 'Contemporary Fantasy',
    ('Paranormal & Urban', 'Urban'): 'Urban Fantasy', ('Fantasy', 'Action & Adventure'): None, ('Science Fiction', 'Adventure'): None,
    ('Science Fiction', 'Action & Adventure'): None, ('Romance', 'Fantasy'): 'Fantasy Romance', ('Romance', 'Paranormal'): 'Paranormal Romance',
    # F398 (round 32): the bare 'Contemporary' / 'Historical' leaf names a sub-genre of its parent ('Fantasy > Contemporary' on Akata Warrior)
    ('Fantasy', 'Contemporary'): 'Contemporary Fantasy', ('Romance', 'Contemporary'): 'Contemporary Romance', ('Romance', 'Historical'): 'Historical Romance',
    ('Mystery', 'Historical'): 'Historical Mystery', ('Thriller & Suspense', 'Historical'): 'Historical Thriller',
    ('Teen & Young Adult', 'Literature & Fiction'): None,
    ('Genre Fiction', 'Urban'): None,  # F423
    ('Erotica', 'Romantic'): 'Romance',  # F646 (corpus review 2026-12-11, Love Language): 'Erotica > Literature & Fiction > Romantic' = erotic romance
    ('Philosophy', 'Greek & Roman'): None,  # F661B (review300_g17 Plato 'Phaedrus'): ancient philosophy, no Mythology
}
GENRE_TOP = {'Teen & Young Adult': 'Young Adult', "Children's Audiobooks": "Children's Audiobooks",
             'Jugendliche & Heranwachsende': 'Young Adult', 'Kinder-Hörbücher': "Children's Audiobooks"}  # audience roots (F424: Audible.de's too)
F626_CANON = {'roleplayinggames', 'sliceoflife'}  # F626: synonyms / spellings rebuild_genres writes in their canonical form
F626_CANON |= {genre_key(x) for x in ('Psychologie', 'Literatur des Absurden', 'Großstadtleben', 'Übernatürliches')}  # F639: audible.de leaves in English
RENAMED983 = frozenset(genre_key(x) for x in ('M F Romance', 'Military & Wars', 'Crime', 'Biological Sciences', 'Education & Learning'))
F626_CANON |= RENAMED983


def audience_unnamed(ladders):
    """F626 (user 2026-12-08): the audience genre keys (Young Adult, Children's Audiobooks, New Adult) THIS product's Audible ladders do
    not name - no root of that audience (GENRE_TOP: 'Teen & Young Adult' / 'Jugendliche & Heranwachsende', "Children's Audiobooks" /
    'Kinder-Hörbücher') and no ladder step of that name. Such an audience genre (legacy series majority / old file tags) goes. No
    ladders (unknown product) -> empty set: nothing is judged."""
    lads_ = [l_ for l_ in ladders or [] if l_]
    if not lads_: return set()
    named_ = {genre_key(GENRE_TOP.get(str(l_[0] or '').strip(), '')) for l_ in lads_} \
        | {genre_key(canonical_genre(str(x_ or '').strip()) or str(x_ or '')) for l_ in lads_ for x_ in l_ if str(x_ or '').strip()}
    return set(AUDIENCE_GENRES) - named_


def unnamed_all3352(products):
    """F3352 ('The Sword and the Flame', The Dragon King Trilogy 3: the e-book's "Children's Books" is one reading of the file's 'Juvenile Fiction', its drama took it over; Audible files all three dramas under Fantasy alone): the audience genre keys that no Audible product of this very work names (F626, user 2026-12-08), the
    e-book's name of the children's genre included. products: the ladders of each; one without ladders says nothing, no ladders at all judge nothing."""
    un = [audience_unnamed(L) for L in products or [] if any(L or [])]
    if not un: return set()
    un = set.intersection(*un); return un | KIDS845 if "childrensaudiobooks" in un else un


FORMAT_GENRES = {genre_key(x) for x in ('Manga', 'Graphic Novel')}
# Audible files these under Science Fiction, but they are as common in fantasy: no evidence that a book IS science fiction (genre loop
# 2026-11-16: 'Blood over Bright Haven', 'Second Chance Swordsman' are fantasy) - the genre itself stays
WEAK_SF_LEAVES = {genre_key(x) for x in ('Steampunk', 'Alternate History')}  # Temeraire: 'Science Fiction > Alternate History'
# Audible has no LitRPG category: publishers file LitRPG under these - on a LitRPG book they are no evidence for science fiction
LITRPG_SF_PROXIES = {genre_key(x) for x in ('Cyberpunk', 'Dystopian', 'Post Apocalyptic')}
# F420 (user 2026-12-03: ABS stops reading the audio file tags - LitRPG on 662 and Light Novel on 217 library books came only from them):
# these two come from Audible's text, Hardcover's reader votes, the publisher (light novels) and the series instead
HINT_TEXT_RE = {'LitRPG': re.compile(r'(?i)\b(?:lit[\s-]?rpgs?|game[\s-]?lit)\b'), 'Light Novel': re.compile(r'(?i)\blight[\s-]?novels?\b')}
HINT_VOTE_KEYS = {'LitRPG': ('litrpg', 'gamelit'), 'Light Novel': ('lightnovel',)}  # in Hardcover's tags 'LitRPG (Literary Role-Playing Game)', 'sci-fi; gamelit'
HINT_KEYS = {genre_key(g): g for g in HINT_VOTE_KEYS}
# light-novel publishers (library 2026-12-03: Seven Seas, One Peace, J-Novel Club books are all light novels); Yen also publishes general
# Japanese fiction (Namiya, Tezcatlipoca): Yen Audio / Yen Press only for a volume (Vol. N or an Audible series: Sword Art Online 3), Yen On
# (its light-novel imprint) always
LN_PUBLISHER_RE = re.compile(r'(?i)^\s*(?:j-?novel club|one peace|seven seas|cross infinite world|airship|hanashi media|yen on)\b')
LN_YEN_RE = re.compile(r'(?i)^\s*yen\s+(?:audio|press)\b')
LN_VOLUME_RE = re.compile(r'(?i)\b(?:vol\.?|volume)\s*\d')


def hint_votes(votes):
    """F421: Hardcover's genre votes [(tag, count)] -> {'LitRPG': n, 'Light Novel': m}, summed over every tag that names it
    (Dungeon Crawler Carl: 'LitRPG' 28 + 'GameLit' 7 = 35)."""
    out = {}
    for t, c in votes or []:
        k = genre_key(t)
        for g, keys in HINT_VOTE_KEYS.items():
            if any(x in k for x in keys):
                try: out[g] = out.get(g, 0) + int(c or 0)
                except (TypeError, ValueError): pass
    return out


def litrpg_standin(ladders, cur=None):
    """F420: Audible's LitRPG stand-in - a 'Science Fiction > Cyberpunk / Post-Apocalyptic / Dystopian' ladder on a book Audible (or the
    book itself) also files under Fantasy. Only a second hint, never evidence on its own."""
    sf_ = any(len(c_) >= 2 and genre_key(canonical_genre(c_[0]) or '') == 'sciencefiction' and genre_key(canonical_genre(c_[-1]) or c_[-1]) in LITRPG_SF_PROXIES
              for c_ in (_core(l_) for l_ in ladders or [] if l_))
    return sf_ and (big_named(ladders, 'fantasy') or 'fantasy' in {genre_key(g) for g in cur or [] if isinstance(g, str)})


def genre_hints(titles=(), summary=None, publisher=None, hc=None, ladders=None, cur=None, series=(), numbered=False):
    """F420 (user rules 2026-12-03): the hint genres this book's evidence establishes.
    LitRPG: the titles / series names / summary say LitRPG or GameLit, or Hardcover's readers vote it (LitRPG + GameLit summed) >= 2 times,
    or once together with a second hint (that text, Audible's stand-in ladders next to Fantasy, the series having it).
    Light Novel: the text says 'light novel' or a light-novel publisher, or Hardcover >= 2 votes, or one vote with a second hint.
    titles: title / subtitle / series names (Audible's and ABS's); hc: hint_votes() or a stored Hardcover 'gv' dict; series: genre keys
    the book's series has; numbered: Audible lists the book in a series."""
    t_ = ' | '.join(str(x) for x in titles or () if x)
    full_ = t_ + ' | ' + str(summary or '')
    out = []
    for g in HINT_VOTE_KEYS:
        try: n_ = int((hc or {}).get(g) or 0) if isinstance(hc, dict) else 0
        except (TypeError, ValueError): n_ = 0
        said_ = bool(HINT_TEXT_RE[g].search(full_))
        if g == 'Light Novel':
            pub_ = str(publisher or '')
            said_ = said_ or bool(LN_PUBLISHER_RE.search(pub_)) or bool(LN_YEN_RE.search(pub_) and (numbered or LN_VOLUME_RE.search(t_)))
            second_ = said_ or genre_key(g) in set(series or ())
        else:
            second_ = said_ or genre_key(g) in set(series or ()) or litrpg_standin(ladders, cur)
        if said_ or n_ >= 2 or (n_ == 1 and second_): out.append(g)
    # F648 (corpus review h2 #237, G. F. Unger's 'Texas-Marshal' = 'Thriller; Historical Fiction'): Audible.de has no Western shelf for
    # novels (only 'Liebesromane > Western') - the titles say it ('G. F. Unger Western 3', 'A Classic Western Adventure'). Only on a book
    # with a fiction ladder ('The Making of Tombstone: ... the Classic Modern Western' is film history); 'Western Front' / 'Western World' never.
    if WESTERN_TEXT648.search(t_) and any(fiction_ladder646(l_) for l_ in ladders or [] if l_): out.append('Westerns')
    return out
WESTERN_TEXT648 = re.compile(r"(?i)(?<![\w-])westerns?(?=\s*(?:$|[\d|:;,.!(\[–-]|(?:adventures?|novels?|novellas?|romances?|roman[ea]?|series|reihe|"
                             r"collections?|classics?|klassiker|sagas?|stor(?:y|ies)|thrillers?|books?|band|folge|edition|sammelband|doppelband|"
                             r"bestseller|tales?|mystery|mysteries)\b))")
UMBRELLA_NODES = {'Science Fiction & Fantasy', 'Literature & Fiction', 'Genre Fiction', 'Teen & Young Adult', "Children's Audiobooks",
                  'Mystery, Thriller & Suspense', 'Comedy & Humor', 'Science-Fiction & Fantasy', 'Literatur & Belletristik'}
# sub-genres of one big genre: wrong on a book Audible files only under the other one ('Epic Fantasy' on Dune, 'Space Opera' on pure fantasy)
FANTASY_SUBGENRES = {genre_key(x) for x in ('Epic Fantasy', 'High Fantasy', 'Dark Fantasy', 'Historical Fantasy', 'Military Fantasy', 'Contemporary Fantasy',
                                            'Urban Fantasy', 'Sword & Sorcery', 'Fantasy Romance', 'Grimdark', 'Gaslamp', 'Fairy Tales')}
SF_SUBGENRES = {genre_key(x) for x in ('Space Opera', 'Cyberpunk', 'Hard Science Fiction', 'Military Science Fiction', 'Space Exploration',
                                       'First Contact', 'Galactic Empire', 'Alien Invasion', 'Colonization', 'Genetic Engineering')}  # wrong next to 'Light Novel' on an audiobook


NF_ROOTS = {'Arts & Entertainment', 'Sports & Outdoors', 'Relationships, Parenting & Personal Development', 'Education & Learning', 'Health & Wellness',
            'Business & Careers', 'Money & Finance', 'Politics & Social Sciences', 'Religion & Spirituality', 'Science & Engineering', 'Computers & Technology',
            'Home & Garden', 'Travel & Tourism', 'History', 'Biographies & Memoirs', 'Language Learning'}
TOPIC_PARENTS = {'Animals & Nature', 'Animals', 'Difficult Situations', 'Family & Relationships', '20th Century', '19th Century', 'World Literature',
                 'Fairy Tales, Folk Tales & Myths', 'Geography & Cultures', 'Social Issues', 'People & Places'}

# F646 (corpus test 2026-12-11, review of 300 fresh imports): non-fiction ladders
# - NF_MAIN646: History and Biographies & Memoirs are the MAIN genre of a non-fiction book Audible files there ('History > Asia' gave only
#   'Asia', 'Biographies & Memoirs > Military & War > World War I' only 'World War I'): the root joins like a fiction main genre.
# - VAGUE_LEAF646: a non-fiction leaf that is only an adjective / a catch-all says nothing without its parent ('Philosophy > Eastern',
#   'Economics > Theory', 'Public Policy > Social', 'United States > State & Local', 'History > World') -> the parent instead.
# - fiction_ladder646: an audience root over a non-fiction shelf ('Teen & Young Adult > Sports & Outdoors') is no fiction ladder - it made
#   every other non-fiction leaf a 'topic' (a football book kept only 'Young Adult').
# - Audible's Erotica root is the main genre of its books too ('Erotica > Literature & Fiction > Romantic' is Romance now, GENRE_CTX - the
#   book stays Erotica; before, 'Erotica' came only from the F643 nothing-left fallback).
NF_MAIN646 = ('History', 'Biographies & Memoirs')
VAGUE_LEAF646 = {'Eastern', 'Western', 'Theory', 'Social', 'Economic', 'Environmental', 'Corporate', 'Public', 'Modern', 'Society', 'International',
                 'Comparative', 'Systematic', 'Historical', 'Political', 'Sexual', 'Business Aspects', 'State & Local', 'World', 'General', 'Other',
                 'History'}  # a 'History' LEAF is the history of its parent topic ('Christianity > History', 'Law > History'); History as a genre: root only
# F648 (corpus batch 3): 'Literature & Fiction > Literary History & Criticism' is a NON-fiction shelf (books about books: 'The Physics of
# Superheroes', 'Poststructuralism', 'What We See When We Read') - as a fiction ladder it made every other non-fiction leaf a 'topic' and
# the book ended with root names only ('Politics & Social Sciences; Social Sciences'). Its leaf stays no genre ('-').
NF_SHELF648 = {'Literary History & Criticism'}
# F649 (corpus batch 4, review300_f1 #25 Zweig's memoir 'Die Welt von gestern': 'Biographies & Memoirs > Art & Literature > Authors' +
# 'Literature & Fiction > Essays' ended as 'Essays' only - the Essays shelf counted as fiction, so Biographies & Memoirs was no main genre):
# Audible's essay and memoir / letters shelves under Literature & Fiction are non-fiction too. Their leaves stay genres ('Essays').
NF_SHELF648 |= {'Essays', 'Memoirs, Diaries & Correspondence'}
# F657 (corpus batch 12, review300_g9 #133 'Dating Guide for Gay Men', #139 Hilton Als 'I Don't Remember: An Autobiography'): Audible's
# LGBTQ+ root (Audible.de 'LGBT', mapped) is a THEME root over fiction AND non-fiction shelves - 'LGBTQ+ > Parenting & Families' /
# '> Biographies & Memoirs' / '> LGBTQ+ Studies' counted as a FICTION ladder and made every other non-fiction ladder a 'topic' (both books
# ended as 'Parenting & Families' only, '1200+ Affirmations for Gay Men' as 'Biographies & Memoirs; Short Stories'). Its non-fiction
# shelves are non-fiction ladders now; 'LGBTQ+ > Literature & Fiction / Romance / Mystery ... / Science Fiction & Fantasy' stay fiction.
THEME_ROOTS657 = frozenset({'LGBTQ+'})
THEME_NF657 = frozenset({'Biographies & Memoirs', 'LGBTQ+ Studies', 'Parenting & Families', 'History'})
# F648 (review h2 #119, 'A Children's History of India': 'Children's Audiobooks > Science & Technology > Mystery & Wonders' counted as
# FICTION, so History was no main genre): the non-fiction shelves under Audible's audience roots that are no NF_ROOTS name
AUDIENCE_NF648 = {'Biographies', 'Geography & Cultures', 'Science & Technology', 'Religions', 'History & Culture', 'Politics, Society & Current Events',
                  'Health, Lifestyle & Relationships', 'Religion & Spirituality',
                  'Education & Learning'}  # F671 (review300_g37): 'Teen & Young Adult > Education & Learning' is no fiction


def fiction_ladder646(lad):
    """F646: a fiction ladder - its root is no non-fiction root, and an audience root (Teen / Children) does not sit over a non-fiction shelf."""
    n = [str(x or '').strip() for x in lad or [] if str(x or '').strip()]
    if not n or n[0] in NF_ROOTS: return False
    if len(n) >= 2 and n[0] == 'Literature & Fiction' and n[1] in NF_SHELF648: return False  # F648: literary criticism is non-fiction
    if len(n) >= 2 and n[0] in THEME_ROOTS657 and (n[1] in NF_ROOTS or n[1] in THEME_NF657): return False  # F657: 'LGBTQ+ > Parenting & Families'
    if n[0] in GENRE_TOP:
        core = [x for x in n if x not in UMBRELLA_NODES and x not in GENRE_TOP]
        return not (core and (core[0] in NF_ROOTS or core[0] in AUDIENCE_NF648))  # F648: the audience roots' own non-fiction shelves
    return True


def history_ok646(ladders):
    """F646: 'History' is a genre only on a book Audible files under the History ROOT ('History > Europe', also under an audience root:
    "Children's Audiobooks > History > Europe"); on fiction (old file tags, readers' votes) and as the leaf of another topic ('Computers &
    Technology > History & Culture > History' on an internet-culture book) it stays no genre. Unknown ladders -> False (as before F646:
    'History' was blocked everywhere)."""
    if isinstance(ladders, dict): ladders = ladders.get('ladders')
    for l_ in ladders or []:
        if not isinstance(l_, list): continue
        core = [x for x in (str(y or '').strip() for y in l_) if x and x not in UMBRELLA_NODES and x not in GENRE_TOP]
        if core and core[0] == 'History': return True
    return False


def history_ok1103(ladders, nonfiction):
    """F1103 ('Stalingrad', 'D-Day', 'Rubicon', recordings Audible does not sell): without any category of Audible the non-fiction library is the proof F646 asks for - no novel stands there."""
    if isinstance(ladders, dict): ladders = ladders.get('ladders')
    return history_ok646(ladders) if ladders else bool(nonfiction)


_SER_WORD1103 = re.compile(r'(?i)(?:\s+(?:series|canon|universe|saga))+$')


def series_as_genre1103(g, series):
    """F1103 ('Star Wars Canon', 'Star Wars Legends Series', from the file): the name of the book's own series is no genre - only with a word like Series / Canon behind it: a series
    may be called like a genre."""
    a = _SER_WORD1103.sub('', str(g or '').strip()); k = genre_key(a)
    return bool(k) and a != str(g).strip() and genre_key(g) not in _GENRE_SYN_KEYS and genre_key(g) not in _GENRE_CANON \
        and any(k == genre_key(_SER_WORD1103.sub('', str((s.get('name') if isinstance(s, dict) else s) or '').strip())) for s in series or ())


def vague_leaf_parent646(core):
    """F646: the parent genre of a vague non-fiction leaf (VAGUE_LEAF646), '' = none usable (a '&' shelf name), None = the leaf is not vague."""
    if len(core) < 2 or core[-1] not in VAGUE_LEAF646: return None
    p = canonical_genre(core[-2])
    return p if p and ('&' not in p or genre_key(p) in _GENRE_SYN_KEYS or p in NF_MAIN646) else ''


# F648 (corpus batch 3 genres, review h2 #295 'A Brief History of Leather'): Audible's bare one-level 'History' / 'Biographies & Memoirs'
# ladder was skipped like every bare root - the book ended as 'Computers & Technology; History & Culture'. Corpus check (30,000 books):
# the bare non-fiction root is often a cross-listing of its own (bare 'History' on 'Talking to Strangers', a travel-tips book; bare
# 'Biographies & Memoirs' on self-help) - it counts only when the book confirms it: another ladder names History / Historical (resp. a
# Biographies / Memoirs node), or - Biographies & Memoirs - the title / subtitle says memoir / autobiography ('A Memoir', 'Erinnerungen').
MEMOIR_TEXT648 = re.compile(r"(?i)\b(?:memoirs?|autobiogra\w*|biogra\w*|erinnerungen|lebenserinnerungen|tageb(?:u|ü)ch\w*|diar(?:y|ies))\b")


def bare_nf_main648(root, ladders, text=''):
    """F648: may the bare non-fiction main root (NF_MAIN646) join the book's ladders? ladders = its other ladders (English names)."""
    nodes = [str(x or '') for l_ in ladders or [] for x in l_ or []]
    if root == 'History': return any(re.search(r'\bHistor(?:y|ical)\b', n) for n in nodes)
    if root == 'Biographies & Memoirs':
        return any(re.search(r'\b(?:Biograph\w*|Memoirs?)\b', n) for n in nodes) or bool(MEMOIR_TEXT648.search(str(text or '')))
    return False


def single_step_genre(lad):
    """F423 (user 2026-12-03): the genre of a ladder whose ONLY real step is its leaf ('Comedy & Humor > Literature & Fiction > Satire' =
    Satire, 'Literature & Fiction > Genre Fiction > Sagas'), else None. Never a main / generic / audience genre, a theme, a topic or a
    non-fiction category (they have their own rules), no '&' name the synonym table does not know, not 'Genre Fiction > Urban'."""
    n = [str(x or '').strip() for x in lad or [] if str(x or '').strip()]
    core = [x for x in n if x not in UMBRELLA_NODES]
    if len(core) != 1 or n[-1] != core[0] or n[0] in NF_ROOTS or core[0] in TOPIC_PARENTS or theme_tag(core[0]): return None
    if GENRE_CTX.get((n[-2] if len(n) >= 2 else '', n[-1]), '?') is None: return None
    g = canonical_genre(core[0])
    if not g or genre_key(g) in MAIN_GENRES | GENERIC_GENRES | AUDIENCE_GENRES or ('&' in core[0] and core[0] in NF_MAIN646) \
            or ('&' in g and genre_key(g) not in _GENRE_SYN_KEYS): return None  # F648: 'Comedy & Humor > Biographies & Memoirs' as before ('Biographies' -> the synonym)
    return g


# F470 (main-library dry run 2026-12-03): single-step leaves that are shop shelves, topics or general fiction - 'Women's Fiction' (The
# Priory of the Orange Tree, Anathem), 'Medical' (The Vastalimi Gambit), the children's shelf 'Scary Stories' (Shadow and Bone, Percy
# Jackson) never; 'Sagas' (Gamer for Love, The Road), 'Contemporary Fiction' (The Familiar, Outcast of Redwall), 'Psychological'
# (The Magicians) and 'Political' (Tower Lord) not on a fantasy / science fiction / LitRPG book; 'Magical Realism' not on a LitRPG /
# light novel (Judicator Jane, Sovereign Mage). Satire, Animal Fiction, Religious Fiction, Crime Fiction, Sports ... stay.
SINGLE_STEP_NEVER = {genre_key(x) for x in ("Women's Fiction", 'Medical', 'Scary Stories')}
SINGLE_STEP_NOT_SPECULATIVE = {genre_key(x) for x in ('Sagas', 'Contemporary Fiction', 'Psychological', 'Political')}
SINGLE_STEP_NOT_HINT = {genre_key(x) for x in ('Magical Realism',)}


def single_step_ok(g, keys):
    """F470: may the single-step leaf g join a book whose other genre keys are keys? (see SINGLE_STEP_NEVER ...)"""
    k, keys = genre_key(g), set(keys or ())
    spec_ = {'fantasy', 'sciencefiction'} | set(HINT_KEYS) | FANTASY_SUBGENRES | SF_SUBGENRES
    if k in SINGLE_STEP_NEVER: return False
    if k in SINGLE_STEP_NOT_SPECULATIVE and keys & spec_: return False
    return not (k in SINGLE_STEP_NOT_HINT and keys & set(HINT_KEYS))


# F471 (main-library dry run 2026-12-03): Audible's 'Fantasy > Epic' is its catch-all - not ADDED to a book that already has another fantasy
# sub-genre or is cozy (The Shepherd's Crown: Sword & Sorcery, Bookshops & Bonedust: Gaslamp, Mushoku Tensei 23: High Fantasy), nor next to
# humour from anywhere (Discworld / Tiffany Aching: Humorous, Satire); an Epic Fantasy the book has stays. LitRPG / light novels keep
# Audible's Epic Fantasy (Defiance of the Fall, the genre rework's tests)
EPIC_BLOCKERS = (FANTASY_SUBGENRES - {genre_key(x) for x in ('Epic Fantasy', 'Fairy Tales', 'Fantasy Romance')}) | {genre_key(x) for x in ('High Fantasy', 'Cozy')}
EPIC_HUMOUR = {genre_key(x) for x in ('Humorous', 'Satire', 'Dark Humor', 'Absurdist')}


def ladder_leaf_genre(lad):
    """F381 (review round 27): the genre the LAST step of an Audible ladder names, read in context like genres_from_audible does
    ('Fantasy > Epic' = Epic Fantasy, 'Fantasy > Historical' = Historical Fantasy, 'Paranormal & Urban > Contemporary' = Contemporary Fantasy) -
    the bare leaf ('Epic', 'Contemporary') is no sub-genre name on its own."""
    core = [x for x in (str(y or '').strip() for y in lad or []) if x and x not in UMBRELLA_NODES]
    if not core: return None
    if len(core) >= 2:
        ctx = GENRE_CTX.get((core[-2], core[-1]), '?')
        if ctx != '?': return ctx
    return canonical_genre(core[-1])


HC_SF_ZERO688 = 4  # F688: Hardcover's Science Fiction votes that beat ONE real Fantasy ladder when the readers never vote Fantasy


def genres_from_audible(ladders, cur=None, hc=None):
    """Audible's category ladders -> (main genres, specific genres, genres to drop) with context; themes are left to theme_tag().
    User 2026-11-16: no 'Science Fiction' on fantasy books that have nothing to do with it - publishers add one off-genre category
    ('Science Fiction > Dystopian' on The Faithful and the Fallen, 'Science Fiction > Cyberpunk' on LitRPG: Audible has no LitRPG category,
    'Science Fiction > Adventure' on Overlord). Between Fantasy and Science Fiction:
    (a) one with only generic / bare ladders goes when the other has a real sub-category,
    (b) one with a single ladder goes when the other has 2+ (with its sub-category),
    (c) Science Fiction whose only sub-category is Cyberpunk goes on a LitRPG book."""
    spec, lad_main, mcount = [], [], {}
    fiction_ = any(fiction_ladder646(lad) for lad in ladders or [] if lad)  # F316; F646: an audience root over a non-fiction shelf is no fiction
    lit_ = 'litrpg' in {genre_key(g) for g in cur or [] if isinstance(g, str)}
    # F474 (main-library dry run 2026-12-03, Mockingjay): Audible's children's shelf is no audience next to its Teen & Young Adult shelf -
    # the narrower audience (Young Adult) is the book's
    ya_root_ = any(GENRE_TOP.get(str((l_ or [''])[0] or '').strip()) == 'Young Adult' for l_ in ladders or [] if l_)
    for lad in ladders or []:
        n = [str(x or '').strip() for x in lad if str(x or '').strip()]
        if not n: continue
        # genre loop 2026-11-16: the main genre of a ladder is its FIRST real level; a deeper 'Fantasy' ('Teen & Young Adult > Romance >
        # Science Fiction & Fantasy > Fantasy' on Scythe) is a sub-genre of that ladder, no main genre of the book
        core = [x for x in n if x not in UMBRELLA_NODES]
        # F316: a bare 'Children's Audiobooks > Literature & Fiction' is no audience proof (Mushoku Tensei 18/22/24/25); F324: Young Adult stays
        if n[0] in GENRE_TOP and ([x for x in core if x not in GENRE_TOP] or GENRE_TOP[n[0]] != "Children's Audiobooks") \
                and not (ya_root_ and GENRE_TOP[n[0]] == "Children's Audiobooks"): spec.append(GENRE_TOP[n[0]])  # F424, F474
        if not core: continue
        c0 = canonical_genre(core[0])
        main_here = c0 if c0 and genre_key(c0) in MAIN_GENRES else None
        if main_here: mcount[main_here] = mcount.get(main_here, 0) + 1
        if (not fiction_ and n[0] in NF_MAIN646) or n[0] == 'Erotica': mcount[n[0]] = mcount.get(n[0], 0) + 1  # F646: History / Biographies & Memoirs / Erotica as main genre
        elif not fiction_ and n[0] in GENRE_TOP and canonical_genre(core[0]) in NF_MAIN646:  # F648: "Children's Audiobooks > History > Asia" too
            mcount[canonical_genre(core[0])] = mcount.get(canonical_genre(core[0]), 0) + 1
        leaf_g = None
        if len(core) >= 2:
            ctx = GENRE_CTX.get((core[-2], core[-1]), '?')
            leaf_g = None if ctx is None else (ctx if ctx != '?' else canonical_genre(core[-1]))
            if ctx == '?' and not fiction_ladder646(n) and (vp_ := vague_leaf_parent646(core)) is not None: leaf_g = vp_ or None  # F646: 'Philosophy > Eastern' = Philosophy
            # F316 (parallel review round 6): a TOPIC leaf is no genre ('World War II & Holocaust' on The Pale Horseman, 'Rabbits' on Loamhedge,
            # 'Music' on Snow Crash, 'Dating & Sex' on The Raven Boys): unmapped leaves under a topic node or a non-fiction root of a fiction book
            if ctx == '?' and ((core[-2] in TOPIC_PARENTS and genre_key(leaf_g or '') != 'mythology') or (n[0] in NF_ROOTS and fiction_)): leaf_g = None  # F337: only Mythology passes ('African', 'Arthurian' did)
            if leaf_g and genre_key(leaf_g) in MAIN_GENRES and leaf_g != main_here and main_here:
                leaf_g = None if genre_key(leaf_g) in ('fantasy', 'sciencefiction') else leaf_g  # nested big genre: no own main genre
        elif single_step_genre(n):
            # F423 (user 2026-12-03, no file tags): the leaf is the only real step - 'Comedy & Humor > Literature & Fiction > Satire' gave
            # nothing (Discworld lost Satire); the rebuild puts these after the book's own genres (they only fill free places)
            leaf_g = single_step_genre(n)
        real = (bool(leaf_g) and genre_key(leaf_g) not in GENERIC_GENRES and leaf_g != main_here or theme_tag(core[-1]) is not None) \
            and not (main_here == 'Science Fiction' and leaf_g and genre_key(leaf_g) in WEAK_SF_LEAVES) \
            and not (lit_ and main_here == 'Science Fiction' and leaf_g and genre_key(leaf_g) in LITRPG_SF_PROXIES)  # LitRPG stand-ins
        if leaf_g and genre_key(leaf_g) not in MAIN_GENRES: spec.append(leaf_g)
        elif leaf_g and leaf_g != main_here: mcount[leaf_g] = mcount.get(leaf_g, 0) + 1  # 'Fantasy > Humorous'
        lad_main.append((main_here, real, leaf_g if leaf_g and genre_key(leaf_g) not in MAIN_GENRES else None))
    # main genres by weight: a main genre of a single stray ladder next to one with many does not count (Scythe: 'Thriller' once)
    top_ = max(mcount.values() or [0])
    mains = [m for m, c in mcount.items() if c * 3 >= top_ or genre_key(m) in ('fantasy', 'sciencefiction')]
    drop = set()
    F, SF = 'Fantasy', 'Science Fiction'
    if F in mains and SF in mains:
        nr = {m: sum(1 for mh, r, _ in lad_main if mh == m and r) for m in (F, SF)}
        leaves = {m: {genre_key(l) for mh, _, l in lad_main if mh == m and l} for m in (F, SF)}
        minor = None
        # genre loop 2026-11-16: Fantasy is never dropped when Audible names it at all (Time War, Hollow City: 'Fantasy' bare next to
        # 'Science Fiction > Time Travel'); only an off-genre Science Fiction goes
        if nr[F] and not nr[SF]: minor = SF
        elif nr[F] >= 2 and nr[SF] == 1: minor = SF
        # never the other way round (user 2026-11-16, Fantasy library): 'Fantasy > Epic' next to 'Science Fiction > Cyberpunk / First
        # Contact' is LitRPG (Defiance of the Fall) - Fantasy only goes when Audible names it without any sub-category (rule above)
        elif leaves[SF] <= LITRPG_SF_PROXIES and 'litrpg' in {genre_key(g) for g in cur or [] if isinstance(g, str)}: minor = SF
        # Hardcover's readers as arbiter, only when clear (>= 5 votes and twice the other): Audible files Children of Dune under 'Fantasy >
        # Epic' too (SF 23 : Fantasy 0), Operation Bounce House (SF 6 : 3)
        if not minor and hc:
            hf, hs = int(hc.get('Fantasy') or 0), int(hc.get('Science Fiction') or 0)
            if hs >= 5 and hs >= 2 * hf: minor = F
            elif hf >= 5 and hf >= 2 * hs: minor = SF
        # F688 (live import 'Parable of the Talents': 'Fantasy > Paranormal & Urban > Contemporary' as the only real Fantasy ladder next to a
        # bare 'Science Fiction' - rule (a) dropped the Science Fiction; Hardcover's readers: Science Fiction 4, Fantasy 0): ONE real Fantasy
        # ladder against a Science Fiction that Hardcover's readers vote HC_SF_ZERO688+ times and Fantasy never -> the Fantasy is the cross-listing
        if minor == SF and hc and not lit_ and nr[F] <= 1:
            hf, hs = int(hc.get('Fantasy') or 0), int(hc.get('Science Fiction') or 0)
            if hf == 0 and hs >= HC_SF_ZERO688: minor = F
        if minor:
            drop = {genre_key(minor)} | (leaves[minor] - leaves[F if minor == SF else SF] - WEAK_SF_LEAVES - ({'postapocalyptic'} if lit_ else set()))
            mains = [m for m in mains if m != minor]
            spec = [g for g in spec if genre_key(g) not in drop]
    return mains, spec, drop


def _core(lad):
    return [str(x or '').strip() for x in lad if str(x or '').strip() and str(x or '').strip() not in UMBRELLA_NODES]


def big_named(ladders, big):
    """Audible files the book under Fantasy / Science Fiction anywhere in a ladder ('Romance > Fantasy' too)."""
    return any(genre_key(canonical_genre(x) or '') == big for lad in ladders or [] for x in _core(lad))


def big_evidence(ladders, big, litrpg=False):
    """Audible files the book under Fantasy / Science Fiction WITH a real sub-category ('Fantasy > Epic' = Epic Fantasy, 'Romance > Fantasy'
    = Fantasy Romance) - not bare, not 'Fantasy > Action & Adventure'."""
    for lad in ladders or []:
        core = _core(lad)
        for i, x in enumerate(core):
            if genre_key(canonical_genre(x) or '') != big: continue
            if i > 0: return True  # nested under another genre: 'Romance > Fantasy'
            if len(core) > i + 1:
                ctx = GENRE_CTX.get((core[-2], core[-1]), '?')
                leaf = None if ctx is None else (ctx if ctx != '?' else canonical_genre(core[-1]))
                # F362 (parallel review round 16): 'First Contact' / 'Space Exploration' are SF sub-genres (themes, no canonical genre name) -
                # 'Science Fiction > First Contact' was no evidence: The Left Hand of Darkness lost Science Fiction, the series step set it back
                if not leaf and ctx == '?' and big == 'sciencefiction' and not litrpg and genre_key(core[-1]) == 'firstcontact': return True  # F363: only First Contact (Space Exploration / Genetic Engineering stand in for LitRPG)
                if leaf and genre_key(leaf) not in GENERIC_GENRES | WEAK_SF_LEAVES \
                        and not (litrpg and big == 'sciencefiction' and genre_key(leaf) in LITRPG_SF_PROXIES): return True
    return False


def light_novel_rule(genres):
    """'Light Novel' stays; 'Manga' / 'Graphic Novel' next to it are the wrong format for an audiobook (user 2026-11-16)."""
    keys = {genre_key(g) for g in genres if isinstance(g, str)}
    if 'lightnovel' not in keys: return list(genres)
    return [g for g in genres if not (isinstance(g, str) and genre_key(g) in FORMAT_GENRES)]


KIDS845 = frozenset(genre_key(x) for x in ("Children's Audiobooks", "Children's Books", "Children's", 'Children'))


def kids_litrpg845(genres):
    """F845 (2026-12-22: Dungeon World, The Path of Ascension 3, Mark of the Crijik ... 13 audiobooks and their e-books): LitRPG is written for
    adults - Audible's children's shelf on such a book is a wrong filing, also taken over by the e-book ("Children's Books")."""
    k_ = lambda g: genre_key(g) if isinstance(g, str) else ''
    if 'litrpg' not in {k_(g) for g in genres or []}: return genres
    return [g for g in genres if k_(g) not in KIDS845]


def genre_dups693(genres):
    """F693 (user 2026-12-15, Lonesome Dove got 'Westerns' AND 'Western'): audible.com's 'Western' is History > Europe > Western (F641) -
    next to the fiction genre 'Westerns' it is the same word twice -> 'Western' goes; alone it stays."""
    genres = kids_litrpg845(genres)
    ks_ = {genre_key(g) for g in genres or () if isinstance(g, str)}
    if not {'western', 'westerns'} <= ks_: return list(genres or [])
    return [g for g in genres if not (isinstance(g, str) and genre_key(g) == 'western')]


PLACES1245 = frozenset(genre_key(x) for x in ('United States', 'Great Britain', 'Ireland', 'Russia', 'Europe', 'France', 'Germany', 'Italy', 'Spain', 'Greece', 'Austria', 'Poland', 'Scandinavia', 'China', 'Japan', 'India', 'Asia', 'Africa', 'Egypt',
                                              'Americas', 'South America', 'Latin America', 'Canada', 'Mexico', 'Middle East', 'Israel & Palestine', 'Australia', 'Australia, New Zealand & Oceania', 'World'))


def only_places1245(genres):
    """F1245 ('King Noir' only 'United States', 'Flying Colours' only 'Great Britain'): a country or continent says where a book plays, alone it is no genre."""
    g = [x for x in genres or [] if isinstance(x, str)]
    return bool(g) and all(genre_key(x) in PLACES1245 for x in g)



FORMS1460 = frozenset(genre_key(x) for x in ('Light Novel', 'Short Stories', 'Anthologies', 'Anthologies & Short Stories'))


def only_forms1460(genres):
    """F1460 ('How a Realist Hero Rebuilt the Kingdom: Volume 20', only 'Light Novel' left when F1454 took the children's genre off): the form of a book says nothing about what it tells. Not 'Classics', 'Poetry' (Audible's
    own and only word for many books), not 'LitRPG' (a kind of story), not an audience."""
    g = [x for x in genres or [] if isinstance(x, str)]
    return any(genre_key(x) in FORMS1460 for x in g) and all(genre_key(x) in FORMS1460 | PLACES1245 for x in g)


def main_first3174(genres):
    """F3174 ('Hunting Party': Space Opera, Science Fiction, Adventure; 'Malice': Adventure, Epic Fantasy, Fantasy, the alphabet of a file's tags): Fantasy / Science Fiction stands in front of its own sub-genres. Nothing comes, nothing goes, the rest keeps its order."""
    g = list(genres or []); ks = [genre_key(x) if isinstance(x, str) else '' for x in g]
    for big, subs in (('fantasy', FANTASY_SUBGENRES), ('sciencefiction', SF_SUBGENRES)):
        i = ks.index(big) if big in ks else 0; j = next((n for n, k in enumerate(ks[:i]) if k in subs), None)
        if j is not None: g.insert(j, g.pop(i)); ks.insert(j, ks.pop(i))
    g = GO.forms3243(g); return g if g != list(genres or []) else genres


LEAF3214 = {'fantasy': 'Contemporary Fantasy', 'romance': 'Contemporary Romance'}


def leaf3214(genres, n=6, drop=()):
    """F3214 (Dante Valentine: 'Contemporary', 'Fantasy' of the file's 'Fiction / Fantasy / Contemporary'; "Messenger's Legacy": only 'Epic Fantasy', 'Against the Odds': only 'Space Opera'): 'Contemporary' beside Fantasy or Romance, not both, is the shelf below it;
    a list that begins with a sub-genre of Fantasy / Science Fiction and nowhere has the main genre gets it in front. Then main_first3174. drop: the genres you or an earlier step took off (key or name in lower case); none of them is added."""
    drop = {str(x).lower() for x in drop or ()}; may = lambda x: genre_key(x) not in drop and x.lower() not in drop
    g = list(genres or []); ks = [genre_key(x) if isinstance(x, str) else '' for x in g]; up = [k for k in LEAF3214 if k in ks]
    if 'contemporary' in ks and len(up) == 1 and may(LEAF3214[up[0]]):
        i = ks.index('contemporary'); x = LEAF3214[up[0]]
        if genre_key(x) in ks: del g[i]
        else: g[i] = x
        ks = [genre_key(x) if isinstance(x, str) else '' for x in g]; j = ks.index(up[0]); i = ks.index(genre_key(LEAF3214[up[0]]))
        if i < j: g.insert(i, g.pop(j)); ks.insert(i, ks.pop(j))
    for big, name, subs in (('fantasy', 'Fantasy', FANTASY_SUBGENRES - {'fairytales', 'fantasyromance'}), ('sciencefiction', 'Science Fiction', SF_SUBGENRES)):
        if ks and ks[0] in subs and big not in ks and may(name): g = [name, *g][:max(n, len(g))]; break
    g = main_first3174(g); return g if g != list(genres or []) else genres


def places_last1245(genres):
    """F1245 ('Great Britain', 'Historical Fiction'): the first genre says what kind of book it is, a place stands behind the others. Only when one is in front: nothing else changes its order."""
    genres = main_first3174(genres); g = list(genres or []); p = [x for x in g if only_places1245([x])]
    return [x for x in g if x not in p] + p if p and g[0] in p and len(p) < len(g) else genres


NO_SHELF3259 = 'fantasyshelf3259'  # among the marks of a book: Audible's shelf 'Fantasy' is refuted (other_kind3259)


def rebuild_genres(cur, ladders, gmax=6, extra_drop=None, hc=None, names=()):
    """See _rebuild_genres_core. F643: plus the 'nothing left' fallback (keep_dropped_genre643). names (F2458): the book's series and title."""
    first_ = next((genre_key(g) for g in cur or [] if isinstance(g, str)), '')
    if NO_SHELF3259 in {str(x) for x in extra_drop or ()}: ladders = [l for l in ladders or [] if not (isinstance(l, (list, tuple)) and 'Fantasy' in map(str, l))] or ladders  # refuted for this book: it may not push Science Fiction out, either
    res = _rebuild_genres_core(cur, ladders, gmax, extra_drop, hc)
    res = glued_genres664(res, ladders)  # F664: a glued entry the rebuild kept next to the genres Audible gave
    if any(g in _SENT664_BACK for g in res or [] if isinstance(g, str)): res = [_SENT664_BACK.get(g, g) if isinstance(g, str) else g for g in res]
    if only_places1245(res) or not [g for g in res or [] if not (isinstance(g, str) and genre_key(g) in PLACEHOLDER_GENRES643)]:
        fb_ = keep_dropped_genre643(writing_ladders664(ladders), extra_drop)  # F664: the writing leaves as the core saw them
        if fb_ and only_places1245([fb_]): fb_ = keep_dropped_genre643(writing_ladders664(ladders), PLACES1245 | {str(x).lower() for x in extra_drop or ()}) or fb_
        if fb_: return [fb_]
    if 'sciencefiction' not in {str(x).lower() for x in extra_drop or ()}: res = GO.universe(res, names, gmax)
    res = GO.period(res) if 'historicalfiction' not in {genre_key(g) for g in cur or [] if isinstance(g, str)} else res  # F2638: one that stands there is judged with the readers' votes
    res = leaf3214(res, gmax or 6, extra_drop)  # before the comparison: else Audible's order would stand over the readers' one
    if sorted(map(str, res)) == sorted(map(str, cur or [])): return list(cur)  # F2639: the same genres - their order is judged with the readers' votes (normalize_genres), Audible's comes back in no run
    if first_ not in GO.LATER: res = GO.order(res)  # F2457: Audible's order puts it in front again; a book that has it there is judged with the readers' votes (normalize_genres)
    return places_last1245(res)


def keep_dropped_genre643(ladders, extra_drop=None):
    """F643 (corpus test 2026-12-11: ~150 .com + ~74 .de new books ended with only 'Audiobook'): every Audible genre of the book was dropped
    by the existing rules (Women's Fiction never alone, '-' entries Family Life / Friendship / Holidays / 'Words, Language & Grammar').
    Then the best dropped one stays: the most specific ladder leaf that is a genre name (canonical_genre), else the nearest real genre
    above a leaf, else a generic one ('Contemporary'), else - last resort - the block-listed leaf itself. Never a theme (a tag), an
    umbrella node, a placeholder or a genre removed on purpose (extra_drop: F87 Classics, your drops). None = nothing usable."""
    drop_ = {str(x).lower() for x in extra_drop or ()}
    lads_ = sorted(([str(x or '').strip() for x in l_ or [] if str(x or '').strip()] for l_ in ladders or [] if l_), key=len, reverse=True)
    ok_ = lambda g: bool(g) and genre_key(g) not in drop_ and genre_key(g) not in PLACEHOLDER_GENRES643 and not theme_tag(g) \
        and g not in UMBRELLA_NODES and genre_key(g) not in MOOD639
    tiers = ([], [], [], [], [])
    for l_ in lads_:
        if not l_: continue
        leaf = l_[-1]
        ctx_ = GENRE_CTX.get((l_[-2], leaf), "?") if len(l_) >= 2 else "?"
        c_ = None if ctx_ is None else (ctx_ if ctx_ != "?" else canonical_genre(leaf))  # in context: "Genre Fiction > Urban" is no Urban Fantasy (F423)
        if c_ and ok_(c_): tiers[2 if genre_key(c_) in GENERIC_GENRES else 0].append(c_)
        for up_ in reversed(l_[:-1]):
            cu_ = canonical_genre(up_)
            if cu_ and ok_(cu_) and genre_key(cu_) not in GENERIC_GENRES: tiers[1].append(cu_); break
        if c_ is None and ctx_ is not None and ok_(leaf): tiers[3].append(leaf)
        # F650 (corpus batch 5, review300_g2 #134: the only ladder 'Literatur & Belletristik > Belletristik > Freundschaft' left no genre at
        # all; 'Literature & Fiction > Classics' with Classics dropped on purpose, F87): a fiction ladder that gave nothing else gives the root's
        # own genre, Literary Fiction - the very last resort; not for a leaf the context blocks ('Genre Fiction > Urban' = no Urban Fantasy,
        # F423: stays without)
        if str(l_[0]).strip() == 'Literature & Fiction' and ctx_ is not None and ok_('Literary Fiction'): tiers[4].append('Literary Fiction')
    return next((t_[0] for t_ in tiers if t_), None)


_FIC_SHELF651 = frozenset({'Science Fiction & Fantasy', 'Mystery, Thriller & Suspense', 'Romance'})  # not Comedy & Humor / Erotica: they hold non-fiction too


def nf_publisher651(ladders, publisher):
    """F651 (corpus batch 6, review300_g3 #189 Kaltenegger 'Alien Earths', publisher 'argon Sachhörbuch': 'Science & Engineering > Science' +
    'Science Fiction & Fantasy > Science Fiction > Space Exploration' ended as 'Science Fiction'): the publisher names itself a NON-FICTION
    imprint ('Sachbuch' / 'Sachhörbuch' / 'Nonfiction') - its book's SINGLE fiction ladder on a genre shelf next to a non-fiction ladder is
    a cross-listing (the mirror of memoir_majority650; a 'Literature & Fiction' ladder and an audience root keep the old reading). The
    ladders as given otherwise."""
    pub = publisher.get('name') if isinstance(publisher, dict) else publisher
    if not ladders or not re.search(r'(?i)sach(?:h(?:ö|oe)r)?(?:buch|b(?:ü|ue)cher)|\bnon-?fiction\b', str(pub or '')): return ladders
    lads = [l_ for l_ in ladders if l_]
    fic = [l_ for l_ in lads if fiction_ladder646(l_)]
    if len(fic) == 1 and len(lads) > len(fic) and 'Literature & Fiction' not in [str(x or '').strip() for x in fic[0]] \
            and str(fic[0][0] or '').strip() in _FIC_SHELF651:
        return [l_ for l_ in ladders if not (l_ and fiction_ladder646(l_))]
    return ladders


def memoir_majority650(ladders):
    """F650 (corpus batch 5, review300_g2 #130 'Aschennutte': 3 ladders 'Biografien & Erinnerungen > True Crime / Frauen' + 1 'Krimis &
    Thriller > Thriller' ended as 'Thriller' only - the one fiction ladder made every memoir ladder a 'topic'): a book with 2+ Biographies &
    Memoirs ladders and a SINGLE fiction ladder on a GENRE shelf (Mystery / Thriller, Romance, SF & Fantasy ...) is a memoir; that fiction
    ladder is a cross-listing and is left out. A true-crime novel has one Biographies ladder at most. A 'Literature & Fiction' ladder
    (historical / biographical novels: 'Becoming Benedict Arnold', B&M x2 + 'Literature & Fiction > Historical Fiction') and an audience
    root ('Children's Audiobooks > Literature & Fiction') keep the old reading."""
    lads = [l_ for l_ in ladders or [] if l_]
    bm = [l_ for l_ in lads if str(l_[0] or '').strip() == 'Biographies & Memoirs']
    fic = [l_ for l_ in lads if fiction_ladder646(l_)]
    if len(bm) >= 2 and len(fic) == 1 and 'Literature & Fiction' not in [str(x or '').strip() for x in fic[0]] \
            and str(fic[0][0] or '').strip() not in GENRE_TOP:
        return [l_ for l_ in ladders if not (l_ and fiction_ladder646(l_))]
    return ladders


_AUD_ROOTS656 = frozenset({"Children's Audiobooks", 'Teen & Young Adult'})


_NOVEL_SUM657 = {'en': re.compile(r"(?i)\b(?:a|an|this)\s+(?:[\w'’-]+\s+){0,3}?novel(?:la)?s?\b"),
                  'de': re.compile(r"(?i)\b(?:\w+roman|roman|romane|erz(?:ä|ae)hlung(?:en)?|novelle)\b")}
_TOPIC_ROOTS657 = frozenset({'History', 'Religion & Spirituality', 'Politics & Social Sciences'})


def novel_summary657(summary, lang=''):
    """F657: Audible's summary calls the book a novel - English 'a / an / this (<= 3 words) novel / novella' ('Spring is a deeply moving
    novel'; 'Eco's first novel', 'another important novel' are about OTHER books), German 'Roman' / '-roman' / 'Erzählung' / 'Novelle'
    (German books only: 'Roman Empire')."""
    k = 'de' if str(lang or '').lower().startswith(('german', 'deutsch', 'de')) else 'en'
    return bool(_NOVEL_SUM657[k].search(re.sub(r'<[^>]+>', ' ', str(summary or ''))))


def nf_majority656(ladders, text='', summary='', lang='', subtitle=None):
    """F656 (corpus batch 11, review300_g8 #83 'The Monk Who Sold His Ferrari': Meditation x2, Personal Success, Stress Management + ONE
    'Literature & Fiction > Poetry' ended as 'Poetry' only - one fiction ladder made every non-fiction ladder a topic): memoir_majority650 for
    any non-fiction majority - 3+ DIFFERENT non-fiction ladders from 2+ roots and a SINGLE fiction ladder -> that fiction ladder is a
    cross-listing and is left out ('Erotica > Sex Instruction' on sex-advice books, 'Literature & Fiction > Short Stories / Drama' on Herodotus
    / Nietzsche). The old reading stays for an audience root ('Children's Audiobooks', 'Teen & Young Adult'), a genre shelf (Science Fiction
    & Fantasy, Mystery / Thriller, Romance: 'An Liebe führt kein Weg vorbei' #3 is a romance novel whatever KDP's other shelves say), a
    historical / biographical novel (F650: 'A Time for Swords' #1 + History / Crafts / Travel shelves) and a fiction ladder whose words or a
    novel / romance / mystery / thriller word the title / subtitle (text) names ('True Scary Cryptid Encounter Horror Stories', 'The Dream
    Haunters: A Metaphysical Mystery of Magick'). (#56 Rumi poems: 2+ Poetry ladders and ONE genre-shelf ladder - 'Mystery, Thriller &
    Suspense > Mystery > Private Investigators' - that shelf ladder goes.) Applied where the product's ladders are read (abs_ratings.
    audible_result). The ladders as given otherwise."""
    lads = [l_ for l_ in ladders or [] if l_]
    fic = [l_ for l_ in lads if fiction_ladder646(l_)]
    # F657 (review300_g9 F656 check, Knausgaard's novel 'Spring' lost 'Literary Fiction'): a BARE root ladder ('Biographies & Memoirs' alone,
    # no shelf under it) is no non-fiction vote
    # F657: the LGBTQ+ catch-all shelf ('LGBTQ+ > Parenting & Families', see theme_last657) is no vote either ('David Sedaris: Live at
    # Carnegie Hall' kept its 'Comedy & Humor > Performing Arts')
    nf = {t_ for t_ in (tuple(x for x in (str(y or '').strip() for y in l_) if x) for l_ in lads if not fiction_ladder646(l_)) if len(t_) >= 2
          and not (t_[0] in THEME_ROOTS657 and t_[1] == 'Parenting & Families')}
    nodes_ = lambda l_: [x for x in (str(y or '').strip() for y in l_) if x and x not in UMBRELLA_NODES and x != 'Literature & Fiction']
    named_ = lambda l_: any(re.search(rf"(?i)\b{re.escape(x)}\b", str(text or '')) for x in nodes_(l_)) \
        or re.search(r"(?i)\b(?:novel|novella|romance|mystery|thriller|krimi|roman|liebesroman)\b", str(text or '')) is not None \
        or ('Poetry' in nodes_(l_) and re.search(r"(?i)\bpoems?\b", str(text or '')) is not None)  # F677: 'Wild Currents: Poems on …' keeps Poetry
    if len(fic) == 1 and len(nf) >= 3 and len({l_[0] for l_ in nf}) >= 2 and str(fic[0][0] or '').strip() not in _AUD_ROOTS656 | _FIC_SHELF651 \
            and not {'Historical Fiction', 'Biographical Fiction'} & set(nodes_(fic[0])) and not named_(fic[0]) \
            and not novel_summary657(summary, lang) and not novel_shelf657(fic[0], nf, subtitle):
        return [l_ for l_ in ladders if not (l_ and fiction_ladder646(l_))]
    shelf = [l_ for l_ in lads if str(l_[0] or '').strip() in _FIC_SHELF651]
    if len(shelf) == 1 and sum(1 for l_ in lads if 'Poetry' in [str(x or '').strip() for x in l_]) >= 2 \
            and not any(re.search(rf"(?i)\b{re.escape(x)}\b", str(text or '')) for x in nodes_(shelf[0])):
        return [l_ for l_ in ladders if l_ is not shelf[0]]
    return ladders


# F659 (corpus batch 14, review300_g11 #181 'Dog Training Book Bundle for Pack Leaders': "Children's Audiobooks > Animals & Nature > Animals >
# Dogs" first, then three ADULT non-fiction ladders - Home & Garden > Pets & Animal Care, Science > Animals, Outdoors & Nature - ended as
# 'Children's Audiobooks' only): the children's FICTION shelf as the book's only fiction ladder made every adult ladder a topic. With 3+ adult
# non-fiction ladders and no child word in title / subtitle the children's shelf is a cross-listing and is left out. Real children's books
# name their audience ('Baseball IQ for Kids and Teens') or have one adult ladder at most ('Earth in Flames').
RE_KID_WORDS659 = re.compile(r"(?i)\b(?:kids?|children'?s?|child|kinder[n]?|kinderbuch|jugend\w*|teens?|teenager[s]?|toddlers?|bab(?:y|ies)|preschool\w*|"
                             r"kindergarten|bedtime|picture\s+books?|ages?\s+\d|ab\s+\d+\s+jahren?|grades?\s+\d|boys?|girls?|m(?:ä|ae)dchen|jungen)\b")

_KIDS_XLIST659 = frozenset({'Relationships, Parenting & Personal Development', 'Parenting & Families', 'Education & Learning'})

def kids_xlist659(ladders, text=''):
    lads = [l_ for l_ in ladders or [] if l_]
    fic = [l_ for l_ in lads if fiction_ladder646(l_)]
    if len(fic) != 1 or GENRE_TOP.get(str(fic[0][0] or '').strip()) != "Children's Audiobooks": return ladders
    # the parenting / relationships shelf is where children's books are cross-listed ('Wenn die Wut brüllt': Kinder im Schulalter, Beziehungen)
    nf = [l_ for l_ in lads if not fiction_ladder646(l_) and len([x for x in l_ if str(x or '').strip()]) >= 2 and str(l_[0] or '').strip() not in GENRE_TOP
          and str(l_[0] or '').strip() not in _KIDS_XLIST659]
    # F662B (review300_g19 5.2, 1469076837 'Buyer Personas': three 'Business & Careers > Marketing & Sales' ladders + "Children's > Fairy
    # Tales" -> 'Children's Audiobooks' only): 3+ adult ladders of ONE root count too
    if len(nf) < 3 or RE_KID_WORDS659.search(str(text or '')): return ladders
    return [l_ for l_ in ladders if l_ is not fic[0]]


def kids_adult660(ladders, text=''):
    """F660B (review300_g13 #280 'Ulysses' (Penguin Classics): "Children's Audiobooks > Action & Adventure" first, then five adult
    'Literature & Fiction' ladders - kept 'Children's Audiobooks'; F659's kids_xlist659 only reads adult NON-fiction majorities): ONE
    children's ladder next to 4+ adult 'Literature & Fiction' ladders (and nothing else) on a book that names no child audience is a
    cross-listing -> left out."""
    lads = [l_ for l_ in ladders or [] if l_]
    kid = [l_ for l_ in lads if GENRE_TOP.get(str(l_[0] or '').strip()) == "Children's Audiobooks"]
    # F661B (review300_g16 outside the sample, 1549157043 Connelly 'Fair Warning': one 'Children's > Fairy Tales' ladder next to 4 'Mystery,
    # Thriller & Suspense' ladders): every adult FICTION root counts (Literature & Fiction, Mystery / Thriller, SF & Fantasy, Romance)
    adult = [l_ for l_ in lads if str(l_[0] or '').strip() == 'Literature & Fiction' or str(l_[0] or '').strip() in _FIC_SHELF651]  # (library: 'Blackmist' keeps it)
    if len(kid) != 1 or 'Classics' in kid[0] or len(adult) < 4 or len(adult) + 1 != len(lads) or RE_KID_WORDS659.search(str(text or '')): return ladders
    # the genre-shelf roots only when the children's ladder names another kind (Connelly's 'Fairy Tales' under Mystery shelves; 'Blackmist'
    # "Children's > Science Fiction & Fantasy" next to SF & Fantasy ladders keeps it - library check)
    if sum(1 for l_ in adult if str(l_[0] or '').strip() == 'Literature & Fiction') < 4 \
            and set(_nodes661(kid[0])[1:]) & {x for l_ in adult for x in _nodes661(l_)}: return ladders
    return [l_ for l_ in ladders if l_ is not kid[0]]


# F661B (corpus batch 16 part B, review300_g17 #299 + 5.2, g15 5.2/5.3, g16 #110): the mirror of fic_rescue660 and two fiction-rescue gaps
# - a fiction ladder that is only a FORMAT / topic shelf ('Literature & Fiction > Drama & Plays', '> Anthologies & Short Stories', '> World
#   Literature > <region>', '> Ancient, Classical & Medieval Literature > Collections') on a how-to / course / philosophy book, or ONE fiction
#   ladder on a book whose title / subtitle says memoir / true story, is a cross-listing (nf_rescue661);
# - a summary that calls the book a thriller / novel, and a 'Genre Fiction > Medical' leaf as the only genre, let fic_rescue660 act
FORMAT_SHELF661 = frozenset({'Drama & Plays', 'Anthologies & Short Stories', 'World Literature'})
HOWTO_LEAF661 = frozenset({'Acting & Auditioning', 'Language Learning', 'Words, Language & Grammar', 'Philosophy', 'Study Guides & Test Prep',
                           'Writing & Publishing', 'Music', 'Instruction & Technique', 'Public Speaking', 'Self-Help', 'Teaching'})
RE_TRUE661 = re.compile(r"(?i)\b(?:(?:a|an|my|the)\s+(?:[\w'’-]+\s+){0,3}?memoir|autobiography|based\s+on\s+(?:a\s+|the\s+)?true\s+(?:events?|story|stories)|an?\s+(?:[\w'’-]+\s+){0,3}?true\s+story)\b")
RE_FICTEXT661 = re.compile(r"(?i)\b(?:novel(?:la)?s?|roman|fiction|fictional|fictionali[sz]ed|a\s+story\s+inspired)\b")


def _nodes661(l_): return [str(x or '').strip() for x in l_ or [] if str(x or '').strip()]


def format_shelf661(l_):
    """F661B: a 'Literature & Fiction' ladder that names only a format / region shelf (no kind of fiction)."""
    n = _nodes661(l_)
    if len(n) < 2 or n[0] != 'Literature & Fiction': return False
    if n[1] == 'Ancient, Classical & Medieval Literature': return n[-1] == 'Collections'
    return n[1] in FORMAT_SHELF661 and (n[1] != 'Anthologies & Short Stories' or len(n) == 2 or n[-1] in ('Short Stories', 'Anthologies'))


def nf_rescue661(ladders, text='', summary=''):
    """F661B -> the ladders without the fiction cross-listing(s), else as given. (a) memoir / true story: the title / subtitle (text) says 'A
    Memoir' / 'Memoirs' / 'Based on True Events' / 'a true story' and names no novel / fiction, ONE fiction ladder (no historical /
    biographical fiction) next to 2+ non-fiction ladders -> that fiction ladder goes ('Chosen by a Horse: A Memoir' Mystery > Women Sleuths,
    'A Foster Care Story Based on True Events' Thriller > Psychological). (b) how-to / course / philosophy: the fiction ladders are format
    shelves (format_shelf661) plus at most a 'Classics' shelf, 2+ non-fiction ladders (more than the format shelves) of which one names a
    how-to / course leaf (HOWTO_LEAF661: 'Acting & Auditioning', 'Language Learning', 'Philosophy') -> the format shelves go ('Voiceover
    Narration' Drama & Plays, Plato's 'Phaedrus' - its Classics shelf too, else it made the philosophy ladders topics -, a Chinese course's
    Short Stories). Never with an audience root (Children's / Teen)."""
    lads = [l_ for l_ in ladders or [] if l_]
    if not lads or any(str(l_[0] or '').strip() in GENRE_TOP for l_ in lads): return ladders
    fic = [l_ for l_ in lads if fiction_ladder646(l_)]
    nf = [l_ for l_ in lads if not fiction_ladder646(l_) and len(_nodes661(l_)) >= 2]
    t = str(text or '')
    sm = re.sub(r'<[^>]+>', ' ', str(summary or '')).strip()
    # F678 (review300_g54 B01CIJ8FNE Verne 'The Mutineers of the Bounty is a short story by Jules Verne … based on a true story'): a summary
    # that calls the book a short story / novel keeps its fiction shelves (also against a Language Learning ladder)
    if RE_STORYBY678.search(sm[:400]):  # its Education / Language Learning ladders are no genre source then (an English classic)
        if not re.search(r'(?:short\s+story|novel(?:la)?)\s+by\s+[A-Z]', sm[:400]) or RE_LANG676.search(t) or re.search(r'(?i)\breader\b', t): return ladders
        kept_ = [l_ for l_ in ladders if not (l_ and _nodes661(l_)[0] == 'Education & Learning')]  # + Audible's general fiction shelf (a
        return kept_ + [['Literature & Fiction', 'Literary Fiction']] if fic and len(kept_) < len(ladders) else ladders  # Classics / region shelf gives none)
    # F662B: the new signals never drop 'Erotica > Sex Instruction' (a non-fiction shelf under that root: 'The Mistress Manual', 'How to Talk Dirty')
    # nor on horror 'true stories' ('True Scary Camping Horror Stories' - told as true, read as fiction)
    new_ = bool(fic) and _nodes661(fic[0])[0] != 'Erotica' and bool(RE_NF662.search(t) or RE_NFSUB662.search(t.partition(' | ')[2])) \
        and not re.search(r'(?i)\b(?:horror|scary|creepy|creepypasta|spooky)\b', t)
    if len(fic) == 1 and len(nf) >= 2 and (RE_TRUE661.search(t) or new_) and not RE_FICTEXT661.search(t) \
            and not {'Historical Fiction', 'Biographical Fiction'} & set(_nodes661(fic[0])) and _nodes661(fic[0])[0] != 'Comedy & Humor':  # comedy_memoir658's shelf
        return [l_ for l_ in ladders if l_ is not fic[0]]
    fmt = [l_ for l_ in fic if format_shelf661(l_)]
    if fmt and all(format_shelf661(l_) or _nodes661(l_) == ['Literature & Fiction', 'Classics'] for l_ in fic) and len(nf) >= 2 and len(nf) > len(fmt) \
            and any(set(_nodes661(l_)) & HOWTO_LEAF661 for l_ in nf):
        return [l_ for l_ in ladders if not any(l_ is f_ for f_ in fic)]
    # F678 (review300_g53 B075GZLNP2 Plato 'Symposium' -> 'Short Stories'): ONE Philosophy ladder is enough against a classical 'Collections'
    # shelf (+ Classics) when title / summary name a philosopher / philosophy / dialogue
    if fmt and all(format_shelf661(l_) or _nodes661(l_) == ['Literature & Fiction', 'Classics'] for l_ in fic) and len(nf) == 1 \
            and 'Philosophy' in _nodes661(nf[0]) and any(_nodes661(l_)[-1] == 'Collections' for l_ in fmt) and RE_PHIL678.search(f"{t} | {sm[:600]}"):
        return [l_ for l_ in ladders if not any(l_ is f_ for f_ in fic)]
    return ladders


RE_STORYBY678 = re.compile(r"(?i)\bis\s+an?\s+(?:[\w'’-]+\s+){0,2}?(?:short\s+story|novel(?:la)?)\b(?!\s+(?:approach|way|idea|method|look|take))")
RE_PHIL678 = re.compile(r"(?i)\b(?:plato|aristotle|socrates|socratic|philosoph\w*|dialogues?)\b")


# F662B (review300_g19 / g20 5.2): more non-fiction signals of nf_rescue661 - a handbook, an 'N-in-1' bundle, 'true documented' / 'the real
# case', 'true ... stories / adventures' ('The Neville Goddard Handbook' Christian Fiction, 'Beyond Life 2-in-1' Historical Mystery, 'Devil in
# the House: A True Documented Terror ... the Real Case' Suspense); 'a / the ... guide to / for' only in the subtitle (a title 'The
# Hitchhiker's Guide to the Galaxy' is a novel)
RE_NF662 = re.compile(r"(?i)\bhandbook\b|\b\d+[- ]in[- ](?:1|one)\b|\btrue[\s-]+documented\b|\bthe\s+real\s+case\b|\btrue\s+(?:[\w'’-]+\s+){0,3}?(?:stories|adventures|accounts|cases)\b")
RE_NFSUB662 = re.compile(r"(?i)\b(?:a|an|the|your)\s+(?:[\w'’-]+\s+){0,3}?guide\s+(?:to|for)\b")
RE_FICW662 = re.compile(r"(?i)\b(?:novel(?:la)?s?|romance|liebesroman|love\s+story|a\s+story\s+of\s+love)\b|(?:^|\|\s*)(?:ein(?:e)?\s+(?:[\w-]+\s+){0,3})?roman\s*$")
RE_TRUECR662 = re.compile(r"(?i)\btrue[- ]crime\s+(?:story|book|account)\b|\b(?:first[- ]person|true|eyewitness)\s+(?:[\w'’-]+\s+){0,2}?accounts?\b|\b(?:this|a)\s+true\s+story\b")
RE_HOWTO662 = re.compile(r"(?i)\bhow\s+to\b|\bguide\b|\bhandbook\b|\bwrit(?:e|ing)\b|\bcraft\s+of\b|\bworkbook\b")
_SUM_NOVEL662 = re.compile(r"(?i)\b(?:a|an|this)\s+(?:[\w'’-]+\s+){0,3}?(?:novel(?:la)?|love\s+story|romance)\b")


def _fic_genres662(lads):
    """True when the genres the ladders alone give hold a fiction genre (one that no non-fiction / topic node gives)."""
    fic = [l_ for l_ in lads if fiction_ladder646(l_)]
    nf = [l_ for l_ in lads if not fiction_ladder646(l_)]
    nfk_ = {genre_key(canonical_genre(x) or x) for l_ in nf for x in l_ if str(x or '').strip()}
    nfk_ |= {genre_key(canonical_genre(l_[i + 1]) or l_[i + 1]) for l_ in fic for i in range(len(l_) - 1) if str(l_[i] or '').strip() in TOPIC_PARENTS}
    res_ = [g for g in rebuild_genres(['Audiobook'], lads, 6, None) if isinstance(g, str) and genre_key(g) not in PLACEHOLDER_GENRES643]
    return any(genre_key(g) not in nfk_ for g in res_)


def genre_fix662(ladders, text='', summary=''):
    """F662B (corpus batch 17 part B, reviews review300_g18 / g19 / g20) -> the ladders, changed only in these shapes (no audience root):
    (a) fiction rescue for weak fiction shelves: a fiction ladder whose leaves give no fiction genre ('Genre Fiction > Urban', bare 'World
        Literature') and the non-fiction ladders win ('Second Chance Professor: A Secret Child, Surprise Pregnancy Romance' -> 'Parenting &
        Families'): the title / subtitle says novel / romance / 'Ein ... Roman' or the summary 'a / this ... novel / romance / love story', no
        memoir ladder, no how-to / writing book -> the fiction ladders + 'Romance > Contemporary' (romance) or 'Literary Fiction';
    (b) true crime: a 'True Crime' ladder, more non-fiction than fiction ladders (2+), no novel / fiction word in title, subtitle or
        summary and no mystery / thriller / cozy word in title / subtitle ('A Murder of Crows' cozy mystery keeps its shelves); a CRIME
        fiction shelf (Mystery / Thriller roots, Crime Fiction, Legal, Police Procedurals) goes only with a non-fiction word ('true ...
        adventures', 'a first-person account', 'true crime story') - Audible files crime novels under True Crime too ('The Edge of Guilt') -> the fiction ladders go (Caitlin Rother 'I'll Take Care of You' -> only 'Westerns', 'Legally Dead' -> only
        'Classics', 'Warden Force: ... True Game Warden Adventures' -> 'Police Procedurals');
    (c) a classics / literary-fiction shelf pair on a history / social-science work: the fiction ladders are only 'Classics' / 'Genre Fiction
        > Literary Fiction', 3+ non-fiction ladders (twice as many), 2+ of them History / social sciences, no fiction
        word -> they go (Mayhew 'London Labour and the London Poor' -> only 'Literary Fiction');
    (d) a novella / novel without any fiction ladder: the subtitle is 'A / An / Ein ... Novel(la) / Roman' or only 'Novel' / 'Roman' -> 'Literary Fiction' only
        ('The Promise: A Short Christmas Novella' -> Pets & Animal Care; Spirituality; Equestrian Sports)."""
    lads = [l_ for l_ in ladders or [] if l_]
    if not lads or any(str(l_[0] or '').strip() in GENRE_TOP for l_ in lads): return ladders
    fic = [l_ for l_ in lads if fiction_ladder646(l_)]
    nf = [l_ for l_ in lads if not fiction_ladder646(l_) and len(_nodes661(l_)) >= 1]
    t, sm = str(text or ''), re.sub(r'<[^>]+>', ' ', str(summary or ''))
    sub = t.partition(' | ')[2].strip()
    ficw_ = bool(RE_FICW662.search(t) or RE_FICTEXT661.search(t) or RE_FICTEXT661.search(sm))
    # (d)
    if not fic and nf and re.fullmatch(r"(?i)(?:an?|ein(?:e)?)\s+(?:[\w'’-]+\s+){0,4}(?:novel(?:la)?|roman)|novel(?:la)?|roman", sub) \
            and not any('Biographies & Memoirs' in l_ for l_ in nf):
        return [['Literature & Fiction', 'Literary Fiction']]
    if not fic or not nf: return ladders
    # (b)
    crime_ = lambda l_: _nodes661(l_)[0] == 'Mystery, Thriller & Suspense' or bool(set(_nodes661(l_)) & {'Crime Fiction', 'Crime', 'Legal', 'Police Procedurals', 'Noir', 'Serial Killers'})
    if any('True Crime' in _nodes661(l_) for l_ in nf) and len(nf) >= 2 and len(nf) > len(fic) and not ficw_ \
            and not re.search(r'(?i)\b(?:cozy|cosy|myster(?:y|ies)|thrillers?|krimis?|detective|whodunn?it)\b', t) \
            and (not any(crime_(l_) for l_ in fic) or RE_TRUE661.search(t) or RE_NF662.search(t) or RE_TRUECR662.search(f"{t} | {sm}")
                 or RE_TRUECR663S.search(sm) or RE_TRUECR663T.search(t)) \
            and not any({'Historical Fiction', 'Biographical Fiction'} & set(_nodes661(l_)) for l_ in fic):
        return [l_ for l_ in ladders if not any(l_ is f_ for f_ in fic)]
    # (c)
    cl_ = lambda l_: _nodes661(l_) in (['Literature & Fiction', 'Classics'], ['Literature & Fiction', 'Genre Fiction', 'Literary Fiction'])  # not 'World Literature > Asian' (its region genre)
    if all(cl_(l_) for l_ in fic) and len(nf) >= 3 and len(nf) >= 2 * len(fic) and not ficw_ \
            and sum(1 for l_ in nf if _nodes661(l_)[0] in ('History', 'Politics & Social Sciences')) >= 2:
        return [l_ for l_ in ladders if not any(l_ is f_ for f_ in fic)]
    # (a)
    if not any('Biographies & Memoirs' in l_ for l_ in nf) and not RE_HOWTO662.search(t) and not any(set(_nodes661(l_)) & HOWTO_LEAF661 for l_ in nf) \
            and (RE_FICW662.search(t) or _SUM_NOVEL662.search(sm) or _SUM_FIC661.search(sm)) and not _fic_genres662(lads):
        # 'Romance' - not for '<subject> Romance' ('The Invisible Heart: An Economic Romance' is an economics novel -> Literary Fiction)
        rom_ = re.search(r'(?i)\bromance\b', t) and not re.search(r'(?i)\b(?:economic|financial|scientific|mathematical|philosophical|historical|statistical)\s+romance\b', t)
        return fic + ([['Romance', 'Contemporary']] if rom_ else [['Literature & Fiction', 'Literary Fiction']])
    return ladders


# F663 (corpus g22 #72 B01INL59R6 'Similar Transactions' - summary 'a gripping memoir about …'; #96 B0FKZKJZ15 'Serial Killers of the American
# Heartland' - 'a gripping exploration of true crime'; B0HSXB8LYQ '10 Domestic Crimes That Shattered …'): more non-fiction words of genre_fix662 (b) -
# 'true crime' / 'memoir' in the summary, 'Serial Killers' / '<N> … Crimes / Murders' in the title / subtitle
RE_TRUECR663S = re.compile(r"(?i)\btrue[- ]crime\b|\b(?:a|an|this|her|his|my)\s+(?:[\w'’-]+\s+){0,3}?memoir\b")
RE_TRUECR663T = re.compile(r"(?i)\bserial\s+killers?\b|\b\d{1,3}\s+(?:[\w'’-]+\s+){0,3}?(?:crimes|murders|killings|killers|cases)\b")
BIO663 = re.compile(r"(?i)\b(?:die\s+)?biogra(?:f|ph)(?:ie|y)\b|\bautobiogra\w+|\bmemoirs?\b|\berinnerungen\b|\ba\s+life\b|\blebensgeschichte\b")
NAMED_FIC663 = frozenset({"Women's Fiction", 'Coming of Age'})


def genre_fix663(ladders, text='', summary=''):
    """F663 (corpus batch 18, reviews review300_g21 / g22 / g23) -> the ladders, changed only in these shapes (no audience root):
    (a) a biography: 'Biographies & Memoirs' ladder(s) + ONE fiction ladder that is only 'Poetry' / 'Classics' / 'Drama & Plays' / 'Literary
        Fiction', the title / subtitle says biography / autobiography / memoir ('Ingeborg Bachmann. Die Biografie') and no novel -> the fiction
        ladder goes (it made the B&M ladder a topic: only 'Poetry' was left);
    (b) a novel filed under a NAMED fiction shelf ('Literature & Fiction > Women's Fiction', 'Genre Fiction > Coming of Age') whose genres come
        out non-fiction only ('Juliette' / 'Dressage at Dawn' -> 'Pets & Animal Care', '22 Bahnen' -> 'Parenting & Families'): no memoir ladder,
        no how-to / guide / second-person summary, as many fiction as non-fiction ladders or a summary that tells a story -> the fiction ladders +
        'Literary Fiction'."""
    lads = [l_ for l_ in ladders or [] if l_]
    if not lads or any(str(l_[0] or '').strip() in GENRE_TOP for l_ in lads): return ladders
    fic = [l_ for l_ in lads if fiction_ladder646(l_)]
    nf = [l_ for l_ in lads if not fiction_ladder646(l_) and len(_nodes661(l_)) >= 1]
    t, sm = str(text or ''), re.sub(r'<[^>]+>', ' ', str(summary or ''))
    if not fic or not nf: return ladders
    bio_ = [l_ for l_ in nf if _nodes661(l_)[0] == 'Biographies & Memoirs']
    # (a)
    if bio_ and len(fic) == 1 and _nodes661(fic[0])[-1] in ('Poetry', 'Classics', 'Drama & Plays', 'Literary Fiction') and BIO663.search(t) \
            and not RE_FICTEXT661.search(t) and not RE_FICW662.search(t):
        return [l_ for l_ in ladders if l_ is not fic[0]]
    # (b)
    if not bio_ and any(set(_nodes661(l_)) & NAMED_FIC663 for l_ in fic) and not _fic_genres662(lads) and not RE_HOWTO662.search(t) \
            and not any(set(_nodes661(l_)) & HOWTO_LEAF661 for l_ in nf) and not RE_TRUE661.search(t) and not RE_TRUE661.search(sm) \
            and not re.search(r"(?i)\b(?:ratgeber|guide|tipps|tips|how\s+to|workbook|handbook|self-help)\b", f"{t} | {sm}") \
            and (len(fic) >= len(nf) or (not re.search(r"\b(?:[Yy]ou|[Yy]our|[Dd]u|[Dd]ein\w*|[Dd]ich|[Dd]ir)\b", sm) and "?" not in sm[:300]
                                         and not re.search(r"(?i)\|\s*(?:how|why|what|wie|warum|was)\b", t))) and len(sm.split()) >= 15:
        return fic + [['Literature & Fiction', 'Literary Fiction']]
    return ladders


# F668 (review300_g26 #117 B0HL77GCG5 'The Biography of Stephen King': 'Biographies & Memoirs > Art & Literature > Authors' + 'Literature &
# Fiction > Horror > Occult' ended as 'Horror; Occult'): a title that IS a biography ('The Biography of …', 'The Life of …', 'The Life and Times
# of …', '… Die Biografie', 'Biografie von …') - the subject's own genre is no genre of the book
RE_BIO_TITLE668 = re.compile(r"(?i)^\s*(?:the\s+)?(?:(?:unauthori[sz]ed|illustrated|definitive|complete)\s+)?(?:biography|life(?:\s+and\s+(?:times|work|works|death))?)\s+of\s+\S"
                             r"|^\s*(?:die\s+)?biogra(?:f|ph)ie\s+(?:von|über)\s+\S|[.:–—-]\s*(?:die|eine|the|a)\s+biogra(?:f|ph)(?:ie|y)\s*$")


def genre_fix668(ladders, text=''):
    """F668 -> the ladders without the ONE fiction ladder of a biography whose TITLE says biography (RE_BIO_TITLE668) and that has a
    'Biographies & Memoirs' ladder; no novel / fiction word in title / subtitle ('The Life of Pi' has no B&M ladder anyway). Else as given."""
    lads = [l_ for l_ in ladders or [] if l_]
    if not lads or any(str(l_[0] or '').strip() in GENRE_TOP for l_ in lads): return ladders
    fic = [l_ for l_ in lads if fiction_ladder646(l_)]
    bio_ = [l_ for l_ in lads if not fiction_ladder646(l_) and _nodes661(l_) and _nodes661(l_)[0] == 'Biographies & Memoirs']
    t = str(text or '')
    if bio_ and len(fic) == 1 and RE_BIO_TITLE668.search(t.partition(' | ')[0]) and not RE_FICTEXT661.search(t) and not RE_FICW662.search(t):
        return [l_ for l_ in ladders if l_ is not fic[0]]
    return ladders


# F668 (review300_g26 H b: B0HQDQ2VN6 'Horsepower' - 'a gripping equestrian romance', ladders Pets & Animal Care / bare 'Romance' / Equestrian
# Sports; B0HNNDM5P7 'The Winter Market Promise' - Love, Dating & Attraction / bare 'Romance'): the bare fiction root was skipped (F643 / F646
# keep it only next to a fiction ladder or when nothing else gives a genre), only the non-fiction leaves were left
_ROOT_WORDS668 = {'romance': r"romances?|love\s+story|liebesroman\w*", 'mystery': r"myster(?:y|ies)|krimis?|whodunn?it|sleuth", 'thriller': r"thrillers?",
                  'horror': r"horror", 'fantasy': r"fantasy", 'sciencefiction': r"science\s+fiction|sci-fi"}


def bare_fic_root668(genre, text='', summary='', other_ladders=()):
    """F668: a bare FICTION main root (Romance, Mystery, Thriller, Horror, Fantasy, Science Fiction) on a book with no fiction ladder stays when
    the title / subtitle / summary names it ('a gripping equestrian romance') or calls the book a novel / romance, or the summary tells a story
    (15+ words, no 'you' / 'your', no question at the start, no how-to word); never next to a memoir / how-to ladder or with a memoir / true /
    how-to text."""
    g = genre_key(canonical_genre(genre) or genre or '')
    t, sm = str(text or ''), re.sub(r'<[^>]+>', ' ', str(summary or ''))
    if g not in _ROOT_WORDS668 or not fiction_ladder646([genre]): return False
    L = [l_ for l_ in other_ladders or [] if l_]
    if any(_nodes661(l_) and _nodes661(l_)[0] == 'Biographies & Memoirs' or set(_nodes661(l_)) & HOWTO_LEAF661 for l_ in L): return False
    if RE_TRUE661.search(t) or RE_TRUE661.search(sm) or RE_HOWTO662.search(t) \
            or re.search(r"(?i)\b(?:ratgeber|guide|tipps|tips|how\s+to|workbook|handbook|self-help|step[- ]by[- ]step)\b", f"{t} | {sm}"): return False
    # F669 (review300_g30 B0HMTPHT38 'Familiarity VS Compatibility: The Patterns I Learned in Childhood Followed Me Into Love', ladders
    # Personal Development / Abuse / bare 'Romance' -> 'Romance' only): a first-person title (I / Me / My) is the author's own story and a
    # 'Relationships, Parenting & Personal Development' ladder a self-help shelf - there only a novel / genre word in the text keeps the root
    fp_ = bool(re.search(r"\b(?:I|Me|My|Ich|Mich|Mir|Mein\w*)\b", t.partition(' | ')[0]))
    rp_ = any(_nodes661(l_) and _nodes661(l_)[0] in ('Relationships, Parenting & Personal Development', 'Beziehungen, Elternschaft & persönliche Entwicklung',
                                                     ) for l_ in L)
    if RE_FICW662.search(t) or _SUM_NOVEL662.search(sm) or _SUM_FIC661.search(sm): return True
    if fp_: return False
    if re.search(rf"(?i)\b(?:{_ROOT_WORDS668[g]})\b", f"{t} | {sm}"): return True
    if rp_: return False
    # a told story - not the author's own life ('Karibik mit Affe': 'Die Autorin lebte drei Jahre …' is a travel memoir, B0DGWL5NYR)
    return len(sm.split()) >= 15 and not re.search(r"\b(?:[Yy]ou|[Yy]our|[Dd]u|[Dd]ein\w*|[Dd]ich|[Dd]ir|I|[Mm]y|[Ii]ch|[Mm]ein\w*|[Ww]e|[Ww]ir)\b", sm) \
        and not re.search(r"(?i)\b(?:the\s+author|authors?'s?|autor(?:in)?|erinnerung\w*|memories|reise\w*|travel\w*|journey)\b", sm) and '?' not in sm[:300]




# F670 (batch 25, reviews review300_g32 #59 / #185 + 5.2, g34 #100 / #212 + 5.2): a non-fiction book left with ONE fiction genre. Audible's
# bare 'Literature & Fiction' root counted as a second fiction ladder (F661B / F662B need exactly one / more non-fiction than fiction ladders),
# and a lone genre-shelf ladder ('Romance > Paranormal') next to three self-help ladders of ONE root passed F656 (it wants 2+ roots).
# (a) true crime: a 'True Crime' ladder, at most two crime / mystery fiction ladders (bare 'Literature & Fiction' not counted), the title /
#     subtitle / summary says true stories / true crime / serial killers / unsolved cases / a hypothesis evaluation and names no novel and
#     no '<a ...> mystery' / cozy / whodunit / thriller ('The Murderer Next Door: … True Stories of Hidden Killers', 'Serial Killers: Ted Bundy')
#     -> the fiction ladders go. Crime novels cross-listed under True Crime keep theirs ('All Killers Aboard … murder mystery', 4 fiction
#     ladders; 'Deadlocked' 4 fiction ladders, no true-crime words).
# (b) memoir: a 'Biographies & Memoirs' ladder (bare too), ONE fiction ladder besides a bare 'Literature & Fiction', 2+ non-fiction
#     ladders, the title / subtitle / summary says memoir / true story and no novel -> the fiction ladders go ('The Sins of the Man I Called
#     Dad' - 'the unforgettable memoir of …' -> not 'Crime Fiction').
# (c) self-help: ONE fiction ladder (besides a bare 'Literature & Fiction') next to 3+ 'Relationships, Parenting & Personal Development' /
#     'Health & Wellness' ladders, the title / subtitle says essays / self-therapy / motivation / self-help / advice and names no novel /
#     romance / story -> the fiction ladders go ('WHY … LOVE ITSELF IS SO ILLOGICAL?!: abstract motivation / essays. self-therapy sessions').
RE_TC670 = re.compile(r"(?i)\btrue[- ]crime\b|\bunsolved\s+(?:and\s+unexplained|myster(?:y|ies)|cases?|crimes?|murders?|killings?)\b|\bhypothes[ie]s\b"
                      r"|\breal[- ]life\s+(?:cases?|crimes?|murders?|killers?|stories)\b|\bactual\s+cases\b|\bcase\s+files?\b"
                      r"|\bunsolved\s+homicides?\b|\bmissing\s+persons?['’]?\s+cases?\b")  # F671 (review300_g35 #103 B0HCDC3PVS)
# F671 (review300_g35 #103, g37 5.2 Forensic Mysteries): a criminology / forensic science / violence-in-society ladder counts like 'True
# Crime' when the text describes real cases (RE_TC670 / true-crime words - never the plain 'true stories' of (a))
_TC_LIKE671 = frozenset({'Criminology', 'Violence in Society', 'Forensic Science'})
# F671 (review300_g36 5.2, g37 H2 - 16 books): (d) a study / essay / investigation of a real subject with ONE stray fiction ladder
_STUDY_ROOTS671 = frozenset({'History', 'Religion & Spirituality', 'Politics & Social Sciences', 'Arts & Entertainment', 'Money & Finance',
                             'Computers & Technology', 'Science & Engineering', 'Business & Careers'})
RE_STUDY671 = re.compile(r"(?i)\b(?:comprehensive\s+(?:account|investigation|study|history|analysis)|(?:historical|psychological|scholarly|in[- ]depth)\s+exploration"
                         r"|an?\s+exploration|investigation\s+into|unrav(?:e)?ll?ing\s+the\s+(?:legend|myth|history|truth|mystery)|an?\s+account\s+of"
                         r"|(?:this|a|an|the)\s+(?:[\w'’-]+\s+){0,2}?study\b|this\s+(?:book|work|volume)\s+(?:explores|investigates|examines)"
                         r"|\b(?:explores|investigates|examines)\s+(?:one\s+of|the\s+(?:history|truth|origins?|question|legend|role|evidence)|who|why|how)\b"
                         r"|(?:reflections|meditations)\b|a\s+quick\s+read|essays?\s+on|exploring\s+(?:the\s+)?\w+|conspiracy\s+theor(?:y|ies)"
                         r"|top\s+\d+\s+(?:films|movies)|(?:a|the)\s+(?:brief\s+|short\s+|concise\s+)?history\s+of)")
_AA_LEAF671 = frozenset({'African American', 'Latino American'})
# F673 (batch 27, review300_g38 H2 / g39 H2a-c / g40 H2): more study shapes. Title / subtitle only: 'Explained', "(A Complete) Beginner's
# Guide", 'The (Fabulous) Story of', 'The History of', a haunted-places guide ('Haunted Hotels and Forbidden Stays'); the summary's opening:
# 'invites you into the heart of'. A Food & Wine and a Travel ladder count as study ladders ('The Fabioulous Story of Pizza' -> not
# 'Historical Fiction'; 'The Forbidden City' -> not 'Thriller')
RE_STUDY_T673 = re.compile(r"(?i)\bexplained\b|\bbeginner['’]?s['’]?\s+guide\b|\bcomplete\s+guide\b|\bthe\s+(?:[\w'’-]+\s+){0,2}?(?<!love\s)story\s+of\b"
                           r"|\bthe\s+history\s+of\b|\bhaunted\s+(?:hotels?|places|sites|locations|castles|inns|pubs)\b")
RE_STUDY_S673 = re.compile(r"(?i)\binvites\s+you\s+(?:in)?to\s+(?:explore|discover|the\s+heart\s+of)\b")
# F673 (b): the summary's opening in the author's own voice ('… is part of my story') counts as a memoir word
RE_MYSTORY673 = re.compile(r"(?i)\bmy\s+(?:own\s+)?(?:true\s+)?(?:life\s+)?story\b")
# F673 (a): 'The Psychology of Serial Killers' - a forensic / criminology study by its title
RE_TC_T673 = re.compile(r"(?i)\bserial\s+killers\b|\bpsychology\s+of\b")
# F673 (e): a non-fiction voice in the title / subtitle / summary opening (questions to the reader, 'Discover the truth behind', myth / history)
RE_NFVOICE673 = re.compile(r"(?i)\bhave\s+you\s+ever\s+(?:wondered|asked)\b|\bdiscover\s+the\b|\btruth\s+behind\b|\bmyths?\b|\bhistory\b|\bhistorians?\b"
                           r"|\barchaeolog\w+|\bmy\s+(?:reality|life|journey|experiences?)\b|\bunsanitized\b|\breal\s+(?:viking|history|story)\b|\bthis\s+book\b")
# F673 (e) / rescue: a novel signal beyond RE_FICW662 / _SUM_NOVEL662 - commas between the adjectives ('a soulful, empowering novel'),
# a tale / saga / installment, a named series book
_SUM_NOVEL673 = re.compile(r"(?i)\b(?:a|an|this)\s+(?:[\w'’-]+,?\s+){0,4}?(?:novel(?:la)?|love\s+story|romance)\b")
RE_NOVELW673 = re.compile(r"(?i)\b(?:tales?|saga|novel(?:la)?s?|install?ments?|protagonist|heroine)\b")


def study_lad673(l_):
    """F673: a non-fiction ladder that names a study subject - a study root (F671) or Food & Wine / Travel."""
    n_ = _nodes661(l_)
    return bool(n_) and (n_[0] in _STUDY_ROOTS671 or n_[0] == 'Travel & Tourism' or (n_[0] == 'Home & Garden' and 'Food & Wine' in n_))
RE_TC_NOVEL670 = re.compile(r"(?i)\b(?:cozy|cosy|thrillers?|krimis?|detective|whodunn?it|murder\s+mystery|(?:a|an|the)\s+(?:[\w'’-]+\s+){0,3}?mystery)\b")
RE_SELFHELP670 = re.compile(r"(?i)\b(?:essays?|self[- ](?:therapy|help|care|love|worth|esteem)|motivation(?:al)?|advice|affirmations?|workbook|guide|how\s+to)\b")
_SELFHELP_ROOTS670 = frozenset({'Relationships, Parenting & Personal Development', 'Health & Wellness'})


def genre_fix670(ladders, text='', summary=''):
    """F670 -> the ladders without the fiction cross-listing(s) in the shapes (a) - (c) above, else as given (never with an audience root)."""
    lads = [l_ for l_ in ladders or [] if l_]
    if not lads or any(str(l_[0] or '').strip() in GENRE_TOP for l_ in lads): return ladders
    bare_lf_ = lambda l_: _nodes661(l_) == ['Literature & Fiction']
    fic = [l_ for l_ in lads if fiction_ladder646(l_) and not bare_lf_(l_)]
    nf = [l_ for l_ in lads if not fiction_ladder646(l_) and _nodes661(l_)]
    nf2 = [l_ for l_ in nf if len(_nodes661(l_)) >= 2]
    if not fic or not nf: return ladders
    t, sm = str(text or ''), re.sub(r'<[^>]+>', ' ', str(summary or ''))
    novel_ = bool(RE_FICW662.search(t) or RE_FICTEXT661.search(t) or _SUM_NOVEL662.search(sm) or _SUM_FIC661.search(sm))
    drop_ = lambda: [l_ for l_ in ladders if not (l_ and fiction_ladder646(l_))]
    # (d) F671: a study / essay / account with ONE fiction ladder - the study word in the title / subtitle (a historical / biographical
    # fiction ladder: only there) or the summary's opening, a 2+ level ladder of a study root, no novel / mystery / thriller / horror word
    st_t_ = RE_STUDY671.search(t) or RE_STUDY_T673.search(t)  # F673: more title shapes
    # F673 (review300_g38 B0FC87278M 'The Lost Voices of Pompeii': "ancient historian, archaeologist … re-creates"): a historian /
    # archaeologist author in the summary's opening is a study signal even next to a historical-fiction ladder - with 3+ study ladders
    cred_ = bool(re.search(r"(?i)\b(?:historian|archaeologist)\b", sm[:200])) and sum(1 for l_ in nf2 if study_lad673(l_)) >= 3 \
        and not RE_NOVELW673.search(f"{t} | {sm}") and not _SUM_NOVEL673.search(sm)
    if len(fic) == 1 and not novel_ and any(study_lad673(l_) for l_ in nf2) \
            and (st_t_ or cred_ or ((RE_STUDY671.search(sm[:300]) or RE_STUDY_S673.search(sm[:300])) and not {'Historical Fiction', 'Biographical Fiction'} & set(_nodes661(fic[0])))) \
            and not RE_TC_NOVEL670.search(t) and not re.search(r"(?i)\b(?:novel(?:la)?|roman|romance|fiction|thriller|terror|a\s+tale\b|stories\s+of\s+(?:love|horror))", t) \
            and not RE_NAMED676.search(sm[:400]) \
            and _nodes661(fic[0])[0] != 'Comedy & Humor' and not {'Poetry', 'Essays', 'Drama & Plays', 'Classics'} & set(_nodes661(fic[0])):
        return drop_()
    # (e) F673 (review300_g38 B0FMQKLJ6B, g39 #171 / #184 + B0F7FGP74Y / B0H4WCBBVY): ONE genre-shelf fiction ladder WITHOUT a sub-genre
    # ('Mystery, Thriller & Suspense > Mystery', 'Science Fiction & Fantasy > Fantasy') against 2+ non-fiction ladders of 2+ levels (one of
    # them 3+ levels, or 3 of them), a non-fiction voice in the title / subtitle / summary opening and no novel / tale / saga word -> the
    # non-fiction ladders win ('Reincarnation: A Universal Gift …' -> not 'Fantasy'; 'Child of the Universe', "apocalyptic tale", stays)
    fn_ = _nodes661(fic[0]) if len(fic) == 1 else []
    if len(fn_) == 2 and fn_[0] in ('Mystery, Thriller & Suspense', 'Science Fiction & Fantasy') \
            and fn_[1] in ('Mystery', 'Thriller & Suspense', 'Fantasy', 'Science Fiction') and not novel_ \
            and len(nf2) >= 2 and (len(nf2) >= 3 or any(len(_nodes661(l_)) >= 3 for l_ in nf2)) \
            and RE_NFVOICE673.search(f"{t} | {sm[:400]}") and not RE_NOVELW673.search(f"{t} | {sm}") and not _SUM_NOVEL673.search(sm) \
            and not RE_TC_NOVEL670.search(t) and not re.search(r"(?i)\b(?:fiction|thriller|horror|romance)\b", t):
        return drop_()
    if any({'Historical Fiction', 'Biographical Fiction'} & set(_nodes661(l_)) for l_ in fic): return ladders
    crime_ = lambda l_: _nodes661(l_)[0] == 'Mystery, Thriller & Suspense' or bool(set(_nodes661(l_)) & {'Crime Fiction', 'Crime', 'Legal', 'Police Procedurals', 'Noir'})
    # (a) (F671: or a criminology / forensic / violence ladder with a real-cases text)
    tc_like_ = any(set(_nodes661(l_)) & _TC_LIKE671 for l_ in nf2) and bool(RE_TC670.search(f"{t} | {sm}") or RE_TRUECR663S.search(sm) or RE_TC_T673.search(t))
    if (any('True Crime' in _nodes661(l_) for l_ in nf2) or tc_like_) and len(fic) <= 2 and all(crime_(l_) for l_ in fic) and not novel_ \
            and not RE_TC_NOVEL670.search(t) and not re.search(r'(?i)\b(?:horror|scary|creepy|spooky)\b', t) \
            and (RE_NF662.search(t) or RE_TRUECR662.search(f"{t} | {sm}") or RE_TRUECR663T.search(t) or RE_TC670.search(f"{t} | {sm}")
                 or RE_TRUECR663S.search(sm) or (tc_like_ and RE_TC_T673.search(t))):
        return drop_()
    # (b) - the bare 'Biographies & Memoirs' root was already skipped next to a fiction ladder: a memoir word in the title / subtitle / the
    # summary's opening ('the unforgettable memoir of …') counts as that ladder and brings it back
    bio_ = any(_nodes661(l_)[0] == 'Biographies & Memoirs' for l_ in nf)
    memo_ = re.search(r"(?i)\b(?:(?:a|an|the|this|her|his|my|their)\s+(?:[\w'’-]+\s+){0,3}?memoir|autobiography)\b", f"{t} | {sm[:400]}") \
        or (RE_MYSTORY673.search(sm[:200]) and not RE_NOVELW673.search(f"{t} | {sm}"))  # F673 (review300_g39 B0FSSTLY51 'part of my story')
    # F673 (review300_g39 #44 'Visions: A Supernatural Memoir'): 'Memoir' in the title / subtitle is enough with ONE non-fiction ladder
    memo_t_ = re.search(r"(?i)\bmemoir\b", t) and not RE_FICW662.search(t)
    if len(fic) == 1 and (len(nf2) >= 2 or (memo_t_ and nf2)) and (bio_ or memo_) and not novel_ and (RE_TRUE661.search(t) or RE_TRUE661.search(sm) or memo_) \
            and _nodes661(fic[0])[0] != 'Comedy & Humor':
        return drop_() + ([] if bio_ else [['Biographies & Memoirs']])
    # (c)
    if len(fic) == 1 and len(nf2) >= 3 and all(_nodes661(l_)[0] in _SELFHELP_ROOTS670 for l_ in nf2) and not novel_ \
            and RE_SELFHELP670.search(t) and not re.search(r"(?i)\b(?:story|stories|tale|saga)\b", t):
        return drop_()
    # F671 (review300_g36 B0GX7S2PKR 'What Love Leaves Behind', summary 'AFRICAN AMERICAN FICTION'): Audible's only fiction ladder is the
    # origin shelf 'Literature & Fiction > African American / Latino American' (no genre) - Audible's general fiction shelf is added
    # (only with a fiction / novel word in the text, no biography / criticism / essays ladder: 'The Sisterhood', 'The Devil Finds Work')
    if fic and all(_nodes661(l_)[0] == 'Literature & Fiction' and len(_nodes661(l_)) == 2 and _nodes661(l_)[1] in _AA_LEAF671 for l_ in fic) \
            and re.search(r"(?i)(?<![\w-])(?:fiction|novel)\b", f"{t} | {sm}") and not re.search(r"(?i)\bnon-?fiction\b", f"{t} | {sm}") \
            and not any(_nodes661(l_)[0] == 'Biographies & Memoirs' or set(_nodes661(l_)) & (NF_SHELF648 | {'Essays'}) for l_ in lads):
        return list(ladders) + [['Literature & Fiction', 'Literary Fiction']]
    return ladders


def genre_fix673(ladders, text='', summary=''):
    """F673 (batch 27, review300_g39 #78 'Lost Illusion', B0F7XG39GJ 'Med school Teens – 2nd year', g40 H3 'Ruthie and the Quilt …', 'The
    Stitch Witches of Maple Street', 'The Templar and the Mystic'): a novel whose fiction ladders are Audible's 'Literature & Fiction > Genre
    Fiction > <theme>' shelves (Small Town & Rural, Friendship, Family Life, Metaphysical & Visionary, Medical - no genre of their own) ended
    with non-fiction genres only. With a novel signal - 'a soulful, empowering novel' (commas), 'the second installment', 'A Cozy Story of
    Friendship' / 'A Mystical Tale' in the title / subtitle, 'A cozy … quilting story' as the summary's opening - and no memoir / how-to
    sign the fiction ladders stay and Audible's general fiction shelf 'Literature & Fiction > Literary Fiction' is added (the F662B (a)
    rescue with a wider novel signal). Ladders as given otherwise."""
    lads = [l_ for l_ in ladders or [] if l_]
    if not lads or any(str(l_[0] or '').strip() in GENRE_TOP for l_ in lads): return ladders
    fic = [l_ for l_ in lads if fiction_ladder646(l_)]
    nf = [l_ for l_ in lads if not fiction_ladder646(l_) and _nodes661(l_)]
    gf_ = [l_ for l_ in fic if _nodes661(l_)[:2] == ['Literature & Fiction', 'Genre Fiction'] and len(_nodes661(l_)) >= 3]
    if not gf_ or len(gf_) < len(fic) or not nf or _fic_genres662(lads): return ladders  # only theme shelves (no Short Stories shelf)
    t, sm = str(text or ''), re.sub(r'<[^>]+>', ' ', str(summary or '')).strip()
    if any('Biographies & Memoirs' in _nodes661(l_) for l_ in lads) or RE_HOWTO662.search(t) or any(set(_nodes661(l_)) & HOWTO_LEAF661 for l_ in nf) \
            or re.search(r"(?i)\b(?:memoir|autobiograph\w*|true\s+(?:story|stories|crime)|non-?fiction|self[- ]help|workbook)\b", f"{t} | {sm}"):
        return ladders
    story_ = r"(?:story|tale)\b(?!\s+(?:of\s+)?(?:how|why)\b)"
    sig_ = RE_FICW662.search(t) or _SUM_NOVEL673.search(sm) or _SUM_FIC661.search(sm) \
        or re.search(r"(?i)\binstall?ment\b", sm) \
        or re.search(rf"(?i)(?:^|\|\s*)(?:an?\s+)(?:[\w'’-]+,?\s+){{0,3}}?{story_}", t) \
        or re.search(rf"(?i)^\W*(?:an?|this)\s+(?:[\w'’-]+,?\s+){{0,4}}?{story_}", sm)
    # F676 (review300_g48 B0GC91GCM9 'Discovering Diamonds: A Story of Compassionate Divorce'): ONE theme shelf against 3+ non-fiction
    # ladders - a bare 'A Story of' subtitle is no novel signal there
    if len(fic) == 1 and sum(1 for l_ in nf if len(_nodes661(l_)) >= 2) >= 3 and not novel_strong676(t, sm): return ladders
    if not sig_: return ladders
    return fic + [['Literature & Fiction', 'Literary Fiction']]


# F674 (batch 28, review300_g41 H3 / g42 H3 - B0F7GMNJKW 'The Dressage Puzzle', B0F23G41NQ 'Hoofbeats and Heartbreaks', B0953RT7KZ 'Good
# Things Come', B0BZSZPSRK, B0CKVNVNYP, B07H5S18YY 'Tetch', B0DS1FY5LW, B0CY7CN1VW; live 2026-12-14 'Im Westen nichts Neues' -> 'History'):
# a novel whose only fiction ladders are theme shelves that give no genre (Genre Fiction > Animals / Holidays / Metaphysical & Visionary /
# War & Military ..., Women's Fiction, Christian Fiction > *, LGBTQ+ > Literature & Fiction; a Classics ladder may stand next to them) -
# or whose theme shelf an earlier step dropped as a cross-listing - ended with non-fiction genres only. A novel signal wider than F673's:
# a named character in the summary ('Elise Thornton's life revolves', 'Donald had it all', 'follows the romantic misadventures of Kain
# Sanson'), a prequel / sequel / 'Book Four' / 'Series fans' note, a saga / drama / tale word, a series volume label in the subtitle.
_NAME_STOP674 = (r"(?:The|This|That|These|Those|What|When|Where|Who|How|Why|It|He|She|They|We|You|I|In|On|At|As|But|And|If|After|Before|For|From|"
                 r"With|A|An|One|Not|Now|Our|Your|My|His|Her|Their|There|Here|Every|Some|Discover|Learn|Explore|Step|Join|Meet|Get|Find|Life|Love|"
                 r"God|Jesus|Christ|America|England|Britain|History|Nature|Science|Today|Everyone|Nobody|Someone|Each|All|No|Yes|Do|Does|Did|Can)")
RE_NAMED674 = re.compile(rf"(?:^|[.!?…|]\s+)(?!{_NAME_STOP674}\b)[A-Z][a-z]+(?:\s+[A-Z][a-z]+)?"
                         r"(?:['’]s\s+(?:life|world|heart|days?|farm|dream|past|future|plans?|marriage|family)\b"
                         r"|\s+(?:had|has|was|is|never|always|ever|thought|knew|wanted|felt|finds|discovers|must|returns|arrives|lives|lived)\b)")
RE_FOLLOWS674 = re.compile(r"(?i)\bfollows\s+(?:the\s+)?(?:[\w'’-]+\s+){0,3}?(?:of\s+)?[A-Z][a-z]+\s+[A-Z][a-z]+|\bthe\s+last\s+thing\s+[A-Z][a-z]+\s+ever\b")
RE_SERNOTE674 = re.compile(r"(?i)\b(?:prequel|sequel)\s+to\b|\bseries\s+fans\b|\bbook\s+(?:one|two|three|four|five|six|seven|eight|nine|ten|\d+)\b"
                           r"|\b(?:volume|vol\.)\s*\d+\b|\b(?:drama|saga)\b")


def theme_shelf674(l_):
    """F674: a fiction ladder that is only a theme shelf (gives no genre of its own)."""
    n_ = _nodes661(l_)
    return (n_[:2] == ['Literature & Fiction', 'Genre Fiction'] and len(n_) >= 3) or n_ == ['Literature & Fiction', "Women's Fiction"] \
        or n_[:2] == ['Literature & Fiction', 'Christian Fiction'] or n_ == ['LGBTQ+', 'Literature & Fiction']


def told_story674(sm):
    """F674: the F668 'told story' summary - 15+ words, no reader / first person, no author / memory / travel words, no opening question."""
    return len(sm.split()) >= 15 and not re.search(r"\b(?:[Yy]ou|[Yy]our|[Dd]u|[Dd]ein\w*|[Dd]ich|[Dd]ir|I|[Mm]y|[Ii]ch|[Mm]ein\w*|[Ww]e|[Ww]ir)\b", sm) \
        and not re.search(r"(?i)\b(?:the\s+author|authors?'s?|autor(?:in)?|erinnerung\w*|memories|reise\w*|travel\w*|journey|psycholog\w*|experiments?"
                          r"|research\w*|study|studies|profiles?|dr\.)", sm) and '?' not in sm[:300]


def novel_sig674(text, summary):
    """F674: a novel signal for the theme-shelf rescue (see above)."""
    t, sm = str(text or ''), re.sub(r'<[^>]+>', ' ', str(summary or '')).strip()
    return bool(RE_FICW662.search(t) or _SUM_NOVEL673.search(sm) or _SUM_FIC661.search(sm) or RE_NOVELW673.search(f"{t} | {sm}")
                or RE_NAMED674.search(sm[:400]) or RE_FOLLOWS674.search(sm[:400]) or RE_SERNOTE674.search(f"{t} | {sm[:400]}"))


def nf_sign674(lads, text, summary):
    """F674: a memoir / how-to / true-story sign that blocks every F674 fiction rescue."""
    t, sm = str(text or ''), re.sub(r'<[^>]+>', ' ', str(summary or ''))
    return bool(any(_nodes661(l_) and _nodes661(l_)[0] == 'Biographies & Memoirs' or set(_nodes661(l_)) & HOWTO_LEAF661 for l_ in lads or [] if l_)
                or RE_HOWTO662.search(t) or RE_TRUE661.search(t) or RE_TRUE661.search(sm)
                or re.search(r"(?i)\b(?:memoir|autobiograph\w*|true\s+(?:story|stories|crime)|non-?fiction|self[- ]help|workbook|guide|tips|how\s+to)\b", f"{t} | {sm}"))


RE_DOCS677 = re.compile(r"(?i)\b(?:actual|original|historical|court|official)\s+(?:trial\s+|court\s+)?(?:documents|records|transcripts)\b|\bnews\s+reports\b"
                        r"|\b(?:general|historical|narrative|creative)\s+non-?fiction\b")


def genre_fix674(ladders, text='', summary='', raw=None):
    """F674 -> the ladders with the book's theme fiction shelves (also ones an earlier step dropped: `raw` = Audible's ladders before
    the steps) + 'Literature & Fiction > Literary Fiction' for a novel left without a fiction genre; else as given."""
    lads = [l_ for l_ in ladders or [] if l_]
    if not lads or any(str(l_[0] or '').strip() in GENRE_TOP for l_ in lads): return ladders
    raw_ = [l_ for l_ in raw or lads if l_]
    if any(str(l_[0] or '').strip() in GENRE_TOP for l_ in raw_): return ladders
    cls_ = lambda l_: _nodes661(l_) == ['Literature & Fiction', 'Classics']
    if _fic_genres662([l_ for l_ in lads if not cls_(l_)]): return ladders
    rfic_ = [l_ for l_ in raw_ if fiction_ladder646(l_) and _nodes661(l_) != ['Literature & Fiction']]
    th_ = [l_ for l_ in rfic_ if theme_shelf674(l_)]
    if not th_ or len(th_) + sum(1 for l_ in rfic_ if cls_(l_)) < len(rfic_): return ladders
    if not [l_ for l_ in lads if not fiction_ladder646(l_) and _nodes661(l_)]: return ladders
    if nf_sign674(raw_, text, summary): return ladders
    sm = re.sub(r'<[^>]+>', ' ', str(summary or '')).strip()
    # the bare told-story summary only for the LGBTQ+ fiction shelf Audible kept (B0CY7CN1VW); a first-person title ('I Am Enough', a single
    # parents' self-help book on 'Genre Fiction > Family Life') needs a novel word
    # F677 (review300_g50 B00N4DDNNG 'Pirate Trials' - 'from news reports of the day and actual trial documents'): a source-document line
    # against 3+ non-fiction ladders is no novel
    if RE_DOCS677.search(sm[:600]) and sum(1 for l_ in lads if not fiction_ladder646(l_) and len(_nodes661(l_)) >= 2) >= 3: return ladders
    lgb_ = all(l_ in lads and _nodes661(l_) == ['LGBTQ+', 'Literature & Fiction'] for l_ in th_)
    if re.search(r"\b(?:I|Me|My)\b", str(text or '').partition(' | ')[0]) and not (RE_FICW662.search(str(text or '')) or _SUM_NOVEL673.search(sm)): return ladders
    if not (novel_sig675(text, summary) or any(cls_(l_) for l_ in rfic_) or (lgb_ and told_story674(sm))): return ladders
    out_ = [l_ for l_ in lads if not fiction_ladder646(l_)] + [l_ for l_ in rfic_ if l_ not in lads or fiction_ladder646(l_)]
    out_ = [l_ for i_, l_ in enumerate(out_) if l_ not in out_[:i_]]
    return out_ + ([['Literature & Fiction', 'Literary Fiction']] if not _fic_genres662([l_ for l_ in out_ if not cls_(l_)]) else [])


# F674 (review300_g41 H2 #239 B0H5PM6J7N, B09PZDV6VX, B0F3WWBZRZ; g42 H2 1528857054, B00B788FP6, B096N3XWLG, B0CH3RVBV5): a non-fiction
# book left with fiction genres only. (A) a True Crime ladder + 2 more non-fiction ladders beat ONE crime-fiction ladder ('Unmaking A
# Murder: The Mysterious Death of …'); (B) 'A Field Guide to', 'True … Stories', 'Real <x>', 'accounts of real' with 2+ three-level
# non-fiction ladders beat every fiction ladder (also Teen ones); (C) ONE fiction ladder (with a sub-genre too, or the bare Teen 'Literature
# & Fiction' shelf) against History / Biographies / Philosophy / Religion / health-industry ladders and a non-fiction voice: haunted places,
# 'When I was …', a teacher's / philosopher's teachings, 'based on his 40 years of …', "What They Don't Teach" (or the F673 voice with 2+
# such ladders). Never with a novel / tale / saga word or a historical / biographical fiction ladder.
RE_NFSIG674 = re.compile(r"(?i)\ba\s+field\s+guide\s+to\b|\btrue\s+(?:[\w'’&-]+\s+){0,2}?stories\b|(?<![\w'’])real\s+(?!life\b|love\b|deal\b|world\b|men\b|women\b|man\b|thing\b)[A-Z]?[\w'’-]+\s+(?:exorcisms?|cases?|hauntings?|encounters?|accounts?)\b|\baccounts?\s+of\s+real\b")
RE_VOICE674 = re.compile(r"(?i)\bhaunted\s+(?:locations?|places?|sites?|castles?|fortress(?:es)?|houses?\s+in)\b|\btakes\s+you\s+deep\s+into\b"
                         r"|(?:^|[.!?|]\s*)when\s+i\s+was\b|\bmy\s+(?:previous|past)\s+li(?:fe|ves)\b|\b(?:his|her)\s+philosophy\b|\bstoicism\b|\bteachings\b"
                         r"|\bbased\s+on\s+(?:his|her|my|their)\s+(?:\d+|many|decades)\b|\bwhat\s+they\s+don['’]t\s+teach\b")
_NF_ROOTS674 = frozenset({'History', 'Biographies & Memoirs', 'Religion & Spirituality', 'Health & Wellness'})


def nf_rescue674(ladders, text='', summary=''):
    """F674 -> the ladders without the fiction cross-listings in the shapes (A) - (C) above, else as given."""
    lads = [l_ for l_ in ladders or [] if l_]
    if not lads: return ladders
    top_ = lambda l_: str(l_[0] or '').strip() in GENRE_TOP
    fic = [l_ for l_ in lads if fiction_ladder646(l_) and _nodes661(l_) != ['Literature & Fiction']]
    nf2 = [l_ for l_ in lads if not fiction_ladder646(l_) and not top_(l_) and len(_nodes661(l_)) >= 2]
    if not fic or not nf2: return ladders
    t, sm = str(text or ''), re.sub(r'<[^>]+>', ' ', str(summary or '')).strip()
    if RE_FICW662.search(t) or _SUM_NOVEL662.search(sm) or _SUM_FIC661.search(sm) or _SUM_NOVEL673.search(sm) or RE_NOVELW673.search(f"{t} | {sm}") \
            or RE_TC_NOVEL670.search(t) or any({'Historical Fiction', 'Biographical Fiction'} & set(_nodes661(l_)) for l_ in fic) \
            or RE_FUTURE676.search(sm[:200]): return ladders  # F676: 'In a future city, …' (B0HKTZDF9J)
    drop_ = lambda: [l_ for l_ in ladders if not (l_ and fiction_ladder646(l_))] or ladders
    crime_ = lambda l_: _nodes661(l_)[0] == 'Mystery, Thriller & Suspense' or bool(set(_nodes661(l_)) & {'Crime Fiction', 'Crime', 'Legal', 'Noir'})
    # F678 (review300_g55 B0CSGBSRFS 'London Bridge Is Falling Down' (The Hollow Man Series, Book 2), 'Doc and Zita are the most original
    # characters'): a 'True Crime > Espionage' ladder is a spy-topic shelf, no real crime case; never on a series cue with a couple / characters blurb
    tc_ = any('True Crime' in _nodes661(l_) and _nodes661(l_)[-1] != 'Espionage' for l_ in nf2)
    ser_ = RE_SERCUE677.search(f"{t} | {sm[:400]}") and (RE_PAIR677.search(sm[:300]) or re.search(r"(?i)\bcharacters\b", sm[:800]))
    if len(fic) == 1 and crime_(fic[0]) and not top_(fic[0]) and tc_ and len(nf2) >= 3 and not ser_: return drop_()  # (A)
    if RE_NFSIG674.search(t) or RE_NFSIG674.search(sm[:400]):  # (B)
        if sum(1 for l_ in nf2 if len(_nodes661(l_)) >= 3) >= 2: return drop_()
    nfr_ = [l_ for l_ in nf2 if _nodes661(l_)[0] in _NF_ROOTS674 or 'Philosophy' in _nodes661(l_)]
    one_ = len(fic) == 1 and (not top_(fic[0]) or _nodes661(fic[0]) == ['Teen & Young Adult', 'Literature & Fiction'])
    if one_ and nfr_ and (RE_VOICE674.search(f"{t} | {sm[:400]}") or (len(nfr_) >= 2 and RE_NFVOICE673.search(f"{t} | {sm[:400]}"))):  # (C)
        return drop_()
    return ladders


# F675 (review300_g44 / g45 / g46 H2: 'You Can Compound', 'Stop Selling! Start Serving', 'Goddess with a Thousand Faces', 'A World Erased:
# Rediscovering Tartaria', 'What Did We Do?', 'Fairies & Fae: A Writer's Complete Guide', 'The museum of ... the emotional', 'Understanding a
# Theory of Natural Philosophy', 'The Shrigley Abduction'): ONE fiction ladder (or only theme shelves) beat 2+ equally deep non-fiction ladders.
# Without a novel signal and with a non-fiction signal - a reader / rhetorical question, instructional, theory / exploration, essay or
# real-case wording - the fiction ladders are cross-listings. One deep non-fiction ladder is enough when the title / subtitle itself says it.
# A True Crime ladder outweighs a Historical Fiction one on a real case ('This is the story of the notorious abduction in 1826').
RE_NFSIG675 = re.compile(r"(?i)\b(?:learn(?:ing)?|implement\w*|strateg(?:y|ies)|techniques?|principles|practical|step[- ]by[- ]step|lessons|tips|exercises"
                         r"|essays?|self[- ]therapy|exploration|explor(?:es?|ing)\s+(?:the|how|why)|understanding|theor(?:y|ies)|introduction\s+to"
                         r"|(?:complete|practical|essential|ultimate|writer['’]s)\s+guide|eyewitness|first[- ]hand\s+accounts|investigations?"
                         r"|rediscover\w*|notorious|real[- ]life\s+(?:cases?|events?)|this\s+is\s+the\s+(?:true\s+)?story\s+of\s+the|investing|sales\s+approach"
                         r"|servant\s+leadership|what\s+it\s+was\s+like|abuse\s+we\s+suffered|sachbuch|ratgeber|alles\s+(?:über|was\s+sie))\b")
RE_NFQ675 = re.compile(r"(?i)^\W*(?:are|do|did|does|have|has|what|why|how|is|was|were|can|could|ever|wer|was|warum|wie|ist|sind|kann|gibt\s+es)\b[^.!?]{3,160}\?")
_FICSIG675 = re.compile(r"(?i)\b(?:feel[- ]good\s+(?:read|novel|story|romance)|escapist\s+read|unputdownable|page[- ]turner|heroine|hero\b|protagonist"
                        r"|horror|transforms?\s+the\s+real|reimagin\w+|editorial\s+review"
                        r"|(?:warm|uplifting|heart-?warming|cos[yi]|feel-?good|escapist|gripping|emotional)(?:[\s,]+[\w-]+){0,3}[\s,]+read\b"
                        r"|(?:retired|former|young|rookie)\s+(?:[\w-]+\s+){0,2}(?:detective|cop|agent|officer|soldier|marine)\s+[A-Z][a-z]+)")


def novel_sig675(text, summary):
    """F675: the F674 novel signal + a few blurb words ('A warm, escapist, feel-good read', 'unputdownable')."""
    return novel_sig674(text, summary) or bool(_FICSIG675.search(f"{text or ''} | {re.sub(r'<[^>]+>', ' ', str(summary or ''))[:600]}"))


_SEXI_ROOTS675 = frozenset({'Relationships, Parenting & Personal Development', 'Health & Wellness', 'Religion & Spirituality'})


def sex_instruction675(ladders):
    """F675 (review300_g45 #70 'Teen Sex' by The National Parenting Center, B0D7MJ84DC 'Overcoming MASTURBATION ADDICTION'): Audible's
    'Erotica > Sex Instruction' next to a Relationships / Parenting / Health / Religion ladder (and no other fiction ladder) is an advice
    shelf - it becomes 'Relationships, Parenting & Personal Development > Sex Instruction' (last): no 'Erotica' root that turns the other
    ladders into topics."""
    lads = [l_ for l_ in ladders or [] if l_]
    sx_ = [l_ for l_ in lads if _nodes661(l_) == ['Erotica', 'Sex Instruction']]
    if not sx_ or not any(_nodes661(l_)[:1] and _nodes661(l_)[0] in _SEXI_ROOTS675 for l_ in lads) \
            or any(fiction_ladder646(l_) and l_ not in sx_ for l_ in lads): return ladders
    return [l_ for l_ in ladders if l_ not in sx_] + [['Relationships, Parenting & Personal Development', 'Sex Instruction']]


def nf_rescue675(ladders, text='', summary=''):
    """F675 -> the ladders without the fiction cross-listing(s) in the shapes above, else as given."""
    ladders = sex_instruction675(ladders)
    lads = [l_ for l_ in ladders or [] if l_]
    if not lads or any(str(l_[0] or '').strip() in GENRE_TOP for l_ in lads): return ladders
    # a 'Comedy & Humor' ladder is no fiction vote here (Leslie Jordan's essays: 'Comedy & Humor > Biographies & Memoirs')
    fic = [l_ for l_ in lads if fiction_ladder646(l_) and _nodes661(l_) != ['Literature & Fiction'] and _nodes661(l_)[0] != 'Comedy & Humor']
    if not fic or len(fic) < sum(1 for l_ in lads if fiction_ladder646(l_) and _nodes661(l_) != ['Literature & Fiction']): return ladders
    t, sm = str(text or ''), re.sub(r'<[^>]+>', ' ', str(summary or '')).strip()
    if RE_FICW662.search(t) or _SUM_NOVEL662.search(sm) or _SUM_FIC661.search(sm) or _SUM_NOVEL673.search(sm) or RE_NOVELW673.search(f"{t} | {sm}") \
            or RE_TC_NOVEL670.search(t) or RE_FOLLOWS674.search(sm[:400]) or RE_NAMED674.search(sm[:400]) or _FICSIG675.search(f"{t} | {sm[:600]}") \
            or re.search(r"(?i)\b(?:prequel|sequel|series|saga|book\s+(?:one|two|three|\d+)|volume\s+\d+)\b", f"{t} | {sm[:400]}"):
        return ladders
    nf = [l_ for l_ in lads if not fiction_ladder646(l_) and len(_nodes661(l_)) >= 2]
    tc_ = any('True Crime' in _nodes661(l_) for l_ in nf)
    if any({'Historical Fiction', 'Biographical Fiction'} & set(_nodes661(l_)) for l_ in fic) and not tc_: return ladders
    dep_ = max(len(_nodes661(l_)) for l_ in fic)
    deep_ = [l_ for l_ in nf if len(_nodes661(l_)) >= min(dep_, 3)]
    sig_t = bool(RE_NFSIG675.search(t) or RE_NFQ675.search(t.partition(' | ')[0]) or RE_HOWTO662.search(t))
    sig_s = bool(RE_NFSIG675.search(sm[:500]))  # a reader question alone is no signal - novel blurbs open with one too ('Do you love someone enough …?')
    theme_ = all(theme_shelf674(l_) for l_ in fic)
    if not (len(fic) == 1 or theme_) or not (sig_t or sig_s): return ladders
    # F677: theme shelves fall only to at least as many deep non-fiction ladders, never on a told-story blurb ('A sweeping story …
    # about a group of longtime friends … one dramatic summer' - 1528856155 'Swallowtail Summer')
    if theme_ and len(fic) > 1 and len(deep_) < len(fic) and not sig_t: return ladders  # a title signal still decides ('Understanding a Theory of …')
    if RE_STORY677.search(sm[:400]): return ladders
    many_ = len({x.lower() for x in RE_NFSIG675.findall(sm[:500])}) >= 2  # 'to learn, implement … strategies'
    if len(deep_) >= 2 or (deep_ and (sig_t or theme_ or tc_ or (many_ and len(nf) >= 2))) or (len(nf) >= 3 and len({_nodes661(l_)[0] for l_ in nf}) >= 2) \
            or (nf and sig_t and RE_HOWTO662.search(t)):  # 'A Writer's Complete Guide to the Fae'
        return [l_ for l_ in ladders if not (l_ and fiction_ladder646(l_))] or ladders
    return ladders


# F675 (review300_g44 #135 'Tell Me About It' -> 'City Life' only, B0HQHKFDBC 'OUR CONDELENCES' -> 'Parenting & Families', B0FBGX4NNF
# 'Ultimatum' (Genre Fiction > War & Military) -> 'Engineering', B0CYCQQJN7 / B0FQ7HLZ4Q 'Genre Fiction > Urban' -> placeholder 'Audiobook'):
# a book whose fiction ladders are ALL theme shelves (Genre Fiction > *, Women's Fiction, 'Literature & Fiction > African American / Latino
# American') and at least as many as its non-fiction ladders gets 'Literature & Fiction > Literary Fiction' - its theme leaves give no
# genre. Never with a memoir / how-to / true sign or a F675 non-fiction signal.
def genre_fix675(ladders, text='', summary=''):
    lads = [l_ for l_ in ladders or [] if l_]
    if not lads or any(str(l_[0] or '').strip() in GENRE_TOP for l_ in lads): return ladders
    cls_ = lambda l_: _nodes661(l_) == ['Literature & Fiction', 'Classics']
    if _fic_genres662([l_ for l_ in lads if not cls_(l_)]): return ladders
    th_ = lambda l_: theme_shelf674(l_) or (_nodes661(l_)[:1] == ['Literature & Fiction'] and len(_nodes661(l_)) == 2 and _nodes661(l_)[1] in _AA_LEAF671)
    fic = [l_ for l_ in lads if fiction_ladder646(l_) and _nodes661(l_) != ['Literature & Fiction']]
    if not fic or not all(th_(l_) for l_ in fic): return ladders
    nf = [l_ for l_ in lads if not fiction_ladder646(l_) and len(_nodes661(l_)) >= 2 and not (_nodes661(l_)[0] in THEME_ROOTS657 and _nodes661(l_)[1] == 'Parenting & Families')]
    if len(nf) > len(fic) or nf_sign674(lads, text, summary): return ladders
    t, sm = str(text or ''), re.sub(r'<[^>]+>', ' ', str(summary or '')).strip()
    # as many non-fiction as fiction ladders: the summary must tell a story ('He loved them all. He told them all a different story.')
    if len(nf) == len(fic) and not (novel_sig675(t, sm) or RE_NAMED676.search(sm[:400]) or told_story674(sm)): return ladders
    if (RE_NFSIG675.search(t) or RE_NFSIG675.search(sm[:500]) or RE_NFQ675.search(sm[:300])) and not (novel_sig675(t, sm) or RE_NAMED676.search(sm[:400])): return ladders
    if re.search(r"\b(?:I|Me|My)\b", t.partition(' | ')[0]) and not novel_sig675(t, sm): return ladders
    return list(ladders) + [['Literature & Fiction', 'Literary Fiction']]



# F676 (batch 30, review300_g47 / g48 / g49 H2: 'The Truth about Tall Tales' (Great Courses), 'Thonis-Heracleion', 'Discovering Diamonds',
# 'Socialism: The Walking Dead', 'Survival Uses For Toilet Paper', 'The Taos Hum', 'The Way to Wealth', 'UFOs: UAPs', 'Italian: Learn
# Italian for Beginners', 'The Whale Warriors', 'Terrorist Attack'): the lone fiction ladder still won against a non-fiction majority -
# nf_rescue675 needs a non-fiction signal and equally deep ladders. Here (no strong novel signal: 'a novel', a named character, a
# blurb word, a series note): 3+ non-fiction ladders, or 2+ DEEPER ones, beat ONE fiction ladder without any signal; one equally deep
# non-fiction ladder is enough with a title signal ('Unraveling', 'Investigations', 'Why You Should', 'True Documented', 'Learn Italian')
# or a first-person sighting opening ('I had seen a UFO'); fiction FORM shelves only (Poetry, Classics, Anthologies, World Literature)
# fall to 2+ non-fiction ladders with a signal ('this essay audiobook', 'Learn Italian'). The weak novel words ('Tales', 'The Mystery')
# do not count when the text carries a non-fiction signal. A historical / biographical fiction ladder needs a signal and 2+ deeper ones.
RE_NFSIG676 = re.compile(r"(?i)\b(?:examines?|examining|explores?|exploring|unravel+ing|investigations?|lectures?|presenter|essays?"
                         r"|uncovers?\s+the\s+(?:[\w'’-]+\s+){0,3}?(?:story|history)\s+of|true\s+documented|the\s+true\s+story|why\s+you\s+should"
                         r"|learn\s+(?:to\s+speak\s+)?(?:italian|spanish|french|german|japanese|chinese|mandarin|korean|portuguese|russian|arabic|greek"
                         r"|hebrew|latin|dutch|swedish|norwegian|polish|turkish|hindi|english)|language\s+learning)\b")
RE_LANG676 = re.compile(r"\b[Ll]earn\s+(?:to\s+[Ss]peak\s+)?(?!The\b|How\b|To\b)[A-Z][a-z]+\b|\b[Ll]anguage\s+[Ll]earning\b|\b[Ff]or\s+[Bb]eginners\b")
RE_ACCOUNT676 = re.compile(r"^\W*I\s+(?:had|have)\s+(?:seen|witnessed)\b|^\W*I\s+(?:saw|witnessed)\s+(?:an?|the|my|it|them|something)\b")
# a named character's story with more verbs than RE_NAMED674 ('Misti loves her life', 'In White Oblivion Netty wakes up', ', Dani must now
# lead his elite unit')
RE_NAMED676 = re.compile(rf"(?:^|[.!?…|]\s+|,\s+|\b(?:In|When|After|As)\s+(?:[A-Z][\w'’-]*\s+){{1,3}})(?!{_NAME_STOP674}\b)[A-Z][a-z]+(?:\s+[A-Z][a-z]+)?"
                         r"(?:['’]s\s+(?:[\w-]+\s+){0,2}(?:life|world|heart|family|marriage|son|daughter|husband|wife|plans?|dreams?)\b|"
                         r"\s+(?:loves|adores|wakes|awakens|learns|faces|hopes|dreams|wants|needs|believes|hates|owns|meets|decides|struggles"
                         r"|must|has\s+always|can['’]t|doesn['’]t|didn['’]t|isn['’]t|wasn['’]t)\b)")
RE_FUTURE676 = re.compile(r"(?i)^\W*in\s+(?:a|the)\s+(?:near[- ]|distant[- ]|not[- ]too[- ]distant[- ])?future\b")
# 'a work of fiction and satire' (Utopia), 'The extraordinary novel', 'The stories in … explore' - a fiction word anywhere in the opening
RE_FICSUM676 = re.compile(r"(?i)\b(?:novels?|novellas?|poems?|poetry|verses|(?<!non-)(?<!non)fiction(?:al)?|satire|short\s+stories|stories\s+(?:in|take)\b|(?:these|nine|ten|\w+teen)\s+stories)\b")
# a German summary: the English signals above do not read it ('Edith und Ashley sind schon immer beste Freundinnen')
RE_DE676 = re.compile(r"(?i)\b(?:und|der|die|das|ist|sind|nicht|eine?|mit|sich|auf)\b")
_FORM676 = frozenset({'Poetry', 'Classics', 'Anthologies & Short Stories', 'Anthologies', 'Short Stories', 'World Literature', 'Essays', 'Drama & Plays'})
# F678 (review300_g54 B01C3B6LNI 'Orthodoxy by G.K. Chesterton is a book … which explores the reasoning', B0GL4ZM1TC 'paranormal
# investigator', B016QT40B8 'a short guide … tips and advice', g55 B083F6CZ6C 'help you become familiar with'): an author's initials
# ('by G.K. Chesterton is') are no sentence start of a named character; more non-fiction signals - with one of them TWO equally deep
# non-fiction ladders outweigh the one fiction ladder ('Welcome to the … realm of' only before a lower-case topic, never 'realm of Eldoria')
RE_INITIALS678 = re.compile(r"(\b(?:by|of|from|author|writer|and|with)\s+)(?:[A-Z]\.\s?){1,3}(?=[A-Z][a-z])")
RE_NFSIG678 = re.compile(r"(?i)\bexplores?\s+the\s+reasoning\b|\bis\s+a\s+book\s+from\s+the\b|\ba\s+(?:short|quick|practical|simple)\s+guide\b"
                         r"|\btips\s+(?:and|&)\s+advice\b|\breal\s+advice\b|\bparanormal\s+investigator\b|(?<!based on )\b(?:his|her)\s+(?:own\s+)?true\s+story\b"
                         r"|\bhelps?\s+you\s+(?:to\s+)?become\s+familiar\s+with\b|\bwelcome\s+to\s+the\s+(?:[\w'’-]+\s+){0,3}?realm\s+of\s+(?-i:[a-z])"
                         r"|\bone\s+man['’]s\s+journey\b")


# F677 (batch 31, reviews review300_g50 / g51 / g52): guards for the F675 / F676 non-fiction rescues (see nf_rescue675 / nf_rescue676)
RE_STORY677 = re.compile(r"(?i)\ba\s+(?:[\w'’-]+\s+){0,2}?(?:sweeping|moving|poignant|heart-?warming|captivating|enchanting|gripping|compelling)\s+(?:story|tale|saga)\b"
                         r"|\babout\s+a\s+group\s+of\s+(?:[\w'’-]+\s+){0,2}?(?:friends|women|sisters|brothers|families|strangers|neighbo[u]?rs)\b")
RE_SERCUE677 = re.compile(r"(?i)\b(?:prequel|sequel|series|saga|book\s+(?:one|two|three|four|five|\d+)|volume\s+\d+|part\s+(?:\d+|one|two|three|four|five))\b")
RE_PAIR677 = re.compile(r"(?:^|[.!?…]\s+)[A-Z][a-z]+\s+and\s+[A-Z][a-z]+\s+(?:have|had|are|were|must|share|meet|met|face|find)\b")
# a Romance shelf is a real genre vote ('Romance > Clean & Wholesome'); Mystery / Thriller / SF&F shelves stay cross-listings here - the
# F676 targets 'Secret Military Bases Worldwide' (Mystery > Historical), 'How Star Wars Conquered the Universe' (Fantasy) carry them
_GENRE_ROOT677 = frozenset({'Romance'})
RE_STORIES677 = re.compile(r"(?i)(?<!true\s)(?<!real\s)(?<!real-life\s)\bstories\b")
RE_BIO677 = re.compile(r"\b[A-Z][a-z]+(?:\s+[A-Z][a-z]+)?\s+(?:was\s+(?:born|married|raised|orphaned|adopted|widowed)|grew\s+up)\b")


def novel_strong676(text, summary):
    """F676: a novel signal that outweighs a non-fiction majority - 'a novel', a named character's story, a blurb word, a series note."""
    t, sm = str(text or ''), re.sub(r'<[^>]+>', ' ', str(summary or '')).strip()
    return bool(RE_FICW662.search(t) or _SUM_NOVEL662.search(sm) or _SUM_FIC661.search(sm) or _SUM_NOVEL673.search(sm)
                or RE_FOLLOWS674.search(sm[:400]) or RE_NAMED674.search(sm[:400]) or RE_NAMED676.search(sm[:400]) or RE_FUTURE676.search(sm[:200])
                or _FICSIG675.search(f"{t} | {sm[:600]}") or RE_SERNOTE674.search(f"{t} | {sm[:400]}")
                or re.search(r"(?i)\b(?:prequel|sequel|series|saga|fiction|thriller|horror|romance|poems?|poetry)\b", t)
                or RE_FICSUM676.search(sm[:600]))


def nf_rescue676(ladders, text='', summary=''):
    """F676 -> the ladders without the fiction cross-listing(s) in the shapes above, else as given (never with an audience root)."""
    lads = [l_ for l_ in ladders or [] if l_]
    if not lads or any(str(l_[0] or '').strip() in GENRE_TOP for l_ in lads): return ladders
    fic = [l_ for l_ in lads if fiction_ladder646(l_) and _nodes661(l_) != ['Literature & Fiction'] and _nodes661(l_)[0] != 'Comedy & Humor']
    if not fic or len(fic) < sum(1 for l_ in lads if fiction_ladder646(l_) and _nodes661(l_) != ['Literature & Fiction']): return ladders
    nf = [l_ for l_ in lads if not fiction_ladder646(l_) and len(_nodes661(l_)) >= 2]
    if not nf: return ladders
    t, sm = str(text or ''), re.sub(r'<[^>]+>', ' ', str(summary or '')).strip()
    # F677 (review300_g51 B00FRILM70 'Pink Sari Revolution': 'Sampat Pal was married at twelve'): a named person with a biographical past
    # verb is no novel signal against 4+ non-fiction ladders (present-tense character blurbs - 'Netty wakes up' - still are)
    # F677 (review300_g50 B0DP6CR4VX 'finalist for General and Historical Nonfiction', B0HJ69K27H): the summary calls the book non-fiction
    if len(fic) == 1 and RE_DOCS677.search(sm[:800]) and not RE_FICW662.search(t) and not RE_FICSUM676.search(sm[:800]): return [l_ for l_ in ladders if not (l_ and fiction_ladder646(l_))] or ladders
    sm_ = RE_BIO677.sub(' ', sm) if len(nf) >= 4 and RE_BIO677.search(sm[:400]) and not RE_FICSUM676.search(sm[:600]) else sm
    if novel_strong676(t, RE_INITIALS678.sub(r"\1", sm_)): return ladders  # F678: initials
    if len(RE_DE676.findall(sm[:300])) >= 4 or len(RE_DE676.findall(t)) >= 2: return ladders
    sig_t = bool(RE_NFSIG676.search(t) or RE_NFSIG675.search(t))
    sig678_ = bool(RE_NFSIG678.search(t) or RE_NFSIG678.search(sm[:600]))  # F678
    sig = sig_t or sig678_ or bool(RE_NFSIG676.search(sm[:500]) or RE_NFSIG675.search(sm[:500]) or RE_ACCOUNT676.search(sm)) or sm_ is not sm  # F677: biographical opener
    if not sig and (RE_NOVELW673.search(f"{t} | {sm}") or RE_TC_NOVEL670.search(t)): return ladders
    drop_ = lambda: [l_ for l_ in ladders if not (l_ and fiction_ladder646(l_))] or ladders
    form_ = all(_nodes661(l_)[0] == 'Literature & Fiction' and set(_nodes661(l_)[1:2]) & _FORM676 for l_ in fic)
    if len(fic) > 1:
        if RE_STORIES677.search(t) and any({'Short Stories', 'Anthologies & Short Stories'} & set(_nodes661(l_)) for l_ in fic): return ladders  # F677
        poem_ = any('Poetry' in _nodes661(l_) for l_ in fic)  # a poetry shelf falls only to a language course (Gibran's poems + essays stay)
        return drop_() if form_ and sig and len(nf) >= 2 and (not poem_ or RE_LANG676.search(t) or any('Language Learning' in _nodes661(l_) for l_ in nf)) else ladders
    fn_ = _nodes661(fic[0])
    dep_ = len(fn_)
    deeper_ = [l_ for l_ in nf if len(_nodes661(l_)) > dep_]
    geq_ = [l_ for l_ in nf if len(_nodes661(l_)) >= dep_]
    if {'Historical Fiction', 'Biographical Fiction'} & set(fn_):
        return drop_() if sig and len(deeper_) >= 2 else ladders
    if len(nf) >= 3 or len(deeper_) >= 2:
        # F677 (review300_g52 B0CXD4GQJT 'The Elijah Mandate: Part 2', B0DCGJFCRP 'Remember Beloved'): without a non-fiction signal never
        # on a series cue ('part 2 of this … series') or a 'X and Y have …' couple opening; a Romance shelf (Thriller & Suspense,
        # Mystery, SF&F stay droppable - see _GENRE_ROOT677) needs 4+ non-fiction ladders then
        if sig or not (RE_SERCUE677.search(f"{t} | {sm[:400]}") or RE_PAIR677.search(sm[:300]) or (fn_[0] in _GENRE_ROOT677 and len(nf) < 4)):
            return drop_()
        return ladders
    if (form_ and sig and len(nf) >= 2 and ('Poetry' not in fn_ or RE_LANG676.search(t) or any('Language Learning' in _nodes661(l_) for l_ in nf))) or (geq_ and sig_t) or (len(nf) >= 2 and RE_ACCOUNT676.search(sm)): return drop_()
    if sig678_ and len(geq_) >= 2: return drop_()  # F678: two equally deep non-fiction ladders + an F678 signal ('paranormal investigator')
    return ladders


# F677 (review300_g51 B00FBPGE86 'A Year in the South: 1865 - The True Story of Four Ordinary People …' (1 History vs 3 SF ladders),
# B00B2T3KAU 'Priceless: The Case That Brought Down the Visa/MasterCard Bank Cartel'; g52 B0CJY8K9K6 'The Maya Book of Creation: The
# Sacred Text of the Maya', B0HNZJPF52 'The Oni, a Japanese Reader'; g50 B0H6BBG2YD 'The Trojan War for Middle School Students'): a
# strong non-fiction title / subtitle beats ANY number of fiction cross-listings when a non-fiction ladder of 2+ levels stands next to
# them - never with a novel word, 'based on' / 'inspired by', a novel / thriller summary opening; 'Translation of' never on a fiction
# form shelf (Classics / Poetry: 'The Iliad: A New Translation of …').
_LANGS677 = (r"(?:italian|spanish|french|german|japanese|chinese|mandarin|korean|portuguese|russian|arabic|greek|hebrew|latin|dutch|swedish"
             r"|norwegian|polish|turkish|hindi|english)")
RE_NFTITLE677 = re.compile(r"(?i)\bthe\s+true\s+story\s+of\b|\bthe\s+case\s+that\b|\bsacred\s+texts?\b|\bfor\s+(?:middle|high|elementary)\s+school\s+(?:students|kids)\b"
                           rf"|\ban?\s+{_LANGS677}\s+reader\b(?!['’])|\blearn\s+(?:to\s+speak\s+)?{_LANGS677}\b")
RE_NFTITLE678 = re.compile(r"(?i)^\W*mythology\s*:|\bfolklore\s+and\b|\bthe\s+dark\s+world\s+of\b|\bthe\s+mystery\s+of\s+(?:[\w'’&-]+\s+){1,6}?revealed\b")  # F678 (g55 B083F6CZ6C, B0F496YX94, B0H5KV47KZ)
RE_TRANSL677 = re.compile(r"(?i)\btranslation\s+of\b")


def nf_title677(ladders, text='', summary=''):
    """F677 -> the ladders without their fiction ladders in the shape above, else as given (never with an audience root)."""
    lads = [l_ for l_ in ladders or [] if l_]
    if not lads or any(str(l_[0] or '').strip() in GENRE_TOP for l_ in lads): return ladders
    fic = [l_ for l_ in lads if fiction_ladder646(l_) and _nodes661(l_) != ['Literature & Fiction']]
    nf = [l_ for l_ in lads if not fiction_ladder646(l_) and len(_nodes661(l_)) >= 2]
    t, sm = str(text or ''), re.sub(r'<[^>]+>', ' ', str(summary or '')).strip()
    if not fic or not nf: return ladders
    form_ = any(set(_nodes661(l_)[1:2]) & _FORM676 for l_ in fic)
    if not (RE_NFTITLE677.search(t) or RE_NFTITLE678.search(t) or (RE_TRANSL677.search(t) and not form_)): return ladders
    if RE_FICW662.search(t) or re.search(r"(?i)\b(?:based\s+on|inspired\s+by|true\s+documented)\b", f"{t} | {sm[:400]}") or _SUM_NOVEL662.search(sm) \
            or re.search(r"(?i)\b(?:editorial\s+review|unputdownable|page[- ]turner)\b", sm[:600]) or RE_SERCUE677.search(sm[:400]) \
            or _SUM_FIC661.search(sm) or RE_FICSUM676.search(sm[:600]): return ladders
    return [l_ for l_ in ladders if not (l_ and fiction_ladder646(l_))] or ladders


# F678 (batch 32, reviews review300_g53 / g54 / g55): a lone fiction / form shelf beat real non-fiction ladders - see genre_fix678
RE_OWNTRUE678 = re.compile(r"(?i)\bthis\s+is\s+(?:his|her|my|their)\s+(?:own\s+)?true\s+story\b")
RE_ADVICE678 = re.compile(r"(?i)\btips\b|\badvice\b|\bhow\s+to\b|\ban?\s+(?:[\w'’-]+\s+){0,2}?guide\b|\b101\b")
RE_PARODY678 = re.compile(r"(?i)\bparod\w*|\bsatiric\w*|\btongue[- ]in[- ]cheek\b|\bspoof\b|\bshould\s+not\s+count\b")
RE_THEATRE678 = re.compile(r"(?i)\btheat(?:er|re)\s+studies\b|\bactress\b|\bactors?\b|\bbiography\b|\bon\s+tour\b|\bhistory\s+of\s+the\s+theat(?:er|re)\b"
                           r"|\bdiscusses\b|\bexamines\b|\bperformer\b")
RE_PLAY678 = re.compile(r"(?i)\b(?:a|this|the)\s+(?:[\w'’-]+\s+){0,2}?(?:play|radio\s+play|stage\s+play)\b(?!\s*(?:wright|ers?|house))|\bplays\b|\bfull[- ]cast\b"
                        r"|\bdramati[sz]\w*|\bin\s+(?:one|two|three|four|five|\d)\s+acts\b|\bepisodes?\b|\bscript\b|\bcomedy\b|\btragedy\b|\bis\s+a\s+story\s+of\b")
RE_HISTFIC678 = re.compile(r"(?i)\bhistorical\s+fiction\b|^\W*(?:an?|this)\s+(?:[\w'’-]+\s+){0,3}?novel\b")
RE_STORYIS678 = re.compile(r"(?i)\bthis\s+story\s+is\s+about\b")
RE_SUBSER678 = re.compile(r"\((?:[^()]*\s)?\d+\)\s*$|\b(?:[Ss]eries|[Bb]ook\s+\d+)\b")


def _ficword678(sm):
    """F678: a fiction / poems word in the summary opening - 'satire' alone is none (a humorous advice book)."""
    return bool(RE_FICSUM676.search(re.sub(r'(?i)\bsatire\b', ' ', str(sm or '')[:800])))


def genre_fix678(ladders, text='', summary=''):
    """F678 -> the ladders in the shapes below, else as given (never with an audience root).
    (a) 'This is his true story' (B0881LXLPD 'My Life in Ladies' Knickers: An Outrageously Funny Comedy Confession') against 3+ non-fiction
        ladders (more than the fiction ones) and no fiction word -> every fiction ladder goes (also the Satire shelf).
    (b) a Comedy & Humor > … > Satire leaf (no parody word) as the only fiction vote on a tips / advice / guide book (B016QT40B8 'Online Dating Tips & Advice',
        B017JB8P5Y 'The Sh!t No One Tells You About Toddlers' "real advice for parents") -> the Satire shelf goes.
    (c) a book ABOUT theatre (B0178NAQ8C 'Starring Madame Modjeska' (actress), B00886RDV2 'The Theatrical Event' (theater studies)): its
        Drama / World Literature shelves next to a Theater / Acting ladder go when an Entertainment biography ladder or an about-theatre word stands and
        nothing says it is a play ('Drama' alone stays for real plays: radio plays, 'Easy Church Holiday Plays').
    (d) a World Literature shelf as the only fiction ladder of a book whose summary says historical fiction / opens 'A … novel' (B0HSVCDQ8H
        'Sons of the Covenant') -> + 'Literature & Fiction > Historical Fiction' (or Literary Fiction), stray RPPD ladders go.
    (e) a numbered series in the subtitle + 'this story is about' (B01848OJ6A 'Shan Hai Jing … (Catalog of Human Souls 5)'): of 2+
        Biographies ladders only one stays, so memoir_majority650 keeps the book's one fiction genre shelf."""
    lads = [l_ for l_ in ladders or [] if l_]
    if not lads or any(str(l_[0] or '').strip() in GENRE_TOP for l_ in lads): return ladders
    fic = [l_ for l_ in lads if fiction_ladder646(l_) and _nodes661(l_) != ['Literature & Fiction']]
    nf = [l_ for l_ in lads if not fiction_ladder646(l_) and len(_nodes661(l_)) >= 2]
    if not fic or not nf: return ladders
    t, sm = str(text or ''), re.sub(r'<[^>]+>', ' ', str(summary or '')).strip()
    fw_ = bool(RE_FICW662.search(t)) or _ficword678(sm)
    drop_ = lambda pred: [l_ for l_ in ladders if not (l_ and pred(l_))] or ladders
    if RE_OWNTRUE678.search(sm[:800]) and not fw_ and len(nf) >= 3 and len(nf) > len(fic): return drop_(fiction_ladder646)  # (a)
    sat_ = lambda l_: _nodes661(l_)[0] == 'Comedy & Humor' and _nodes661(l_)[-1] == 'Satire'
    if all(sat_(l_) for l_ in fic) and not fw_ and (re.search(r'(?i)\b(?:tips|advice)\b', t) or RE_ADVICE678.search(sm[:400])) and not RE_PARODY678.search(f"{t} | {sm[:600]}") \
            and not RE_NOVELW673.search(f"{t} | {sm[:400]}"): return drop_(lambda l_: any(l_ is f_ for f_ in fic))  # (b)
    dra_ = lambda l_: _nodes661(l_)[0] == 'Literature & Fiction' and ('Drama & Plays' in _nodes661(l_) or _nodes661(l_)[-1] == 'Drama'
                                                                     or _nodes661(l_)[1:2] == ['World Literature'])
    if all(dra_(l_) for l_ in fic) and any(not _nodes661(l_)[1:2] == ['World Literature'] for l_ in fic) \
            and any({'Theater', 'Acting & Auditioning'} & set(_nodes661(l_)) for l_ in nf) \
            and (any(_nodes661(l_)[:2] == ['Biographies & Memoirs', 'Entertainment & Celebrities'] for l_ in nf) or RE_THEATRE678.search(f"{t} | {sm[:600]}")) \
            and not RE_PLAY678.search(f"{t} | {sm[:600]}") and not RE_FICW662.search(t): return drop_(lambda l_: any(l_ is f_ for f_ in fic))  # (c)
    if len(fic) == 1 and _nodes661(fic[0])[1:2] == ['World Literature'] and RE_HISTFIC678.search(sm[:300]) and not nf_sign674(lads, t, ''):  # (d)
        add_ = ['Literature & Fiction', 'Historical Fiction'] if re.search(r'(?i)\bhistorical\s+fiction\b', sm[:300]) else ['Literature & Fiction', 'Genre Fiction', 'Literary Fiction']
        return [l_ for l_ in ladders if not (l_ and _nodes661(l_)[0] == 'Relationships, Parenting & Personal Development')] + [add_]
    bm_ = [l_ for l_ in nf if _nodes661(l_)[0] == 'Biographies & Memoirs']
    if len(fic) == 1 and _nodes661(fic[0])[0] in _FIC_SHELF651 and len(bm_) >= 2 and len(bm_) == len(nf) and RE_STORYIS678.search(sm[:300]) \
            and RE_SUBSER678.search(t.partition(' | ')[2]):  # (e)
        keep_ = next((l_ for l_ in bm_ if 'True Crime' not in _nodes661(l_)), bm_[0])
        return [l_ for l_ in ladders if not (l_ and any(l_ is b_ for b_ in bm_) and l_ is not keep_)]
    return ladders


# F678 (review300_g53 B07ZL217H3 'Keto for Women' -> Children's only, g55 B01NAO6P5G 'Puppy Training'): Children's shelves on an adult
# book - an adult cue in the title with as many adult ladders, or a lone Children's > Animals & Nature shelf next to Home & Garden > Pets &
# Animal Care with no child word in title or summary - are cross-listings. 'Puppy Training for Kids' (B0CXK8G1XP) stays a children's book.
RE_ADULTCUE678 = re.compile(r"(?i)\bfor\s+(?:women|men|adults|seniors|busy\s+(?:people|professionals|moms|parents))\b|\bweight\s+loss\b|\blosing\s+weight\b"
                            r"|\bketo(?:genic)?\b|\bbeginner['’]?s\s+guide\b|\bmenopause\b")


def kids_adult678(ladders, text='', summary=''):
    """F678 -> the ladders without the Children's ones in the shapes above, else as given."""
    lads = [l_ for l_ in ladders or [] if l_]
    kid = [l_ for l_ in lads if str(l_[0] or '').strip() == "Children's Audiobooks"]
    adult = [l_ for l_ in lads if str(l_[0] or '').strip() not in GENRE_TOP and len(_nodes661(l_)) >= 2]
    if not kid or not adult or len(kid) + len(adult) != len(lads): return ladders
    t, sm = str(text or ''), re.sub(r'<[^>]+>', ' ', str(summary or '')).strip()
    if RE_KID_WORDS659.search(t): return ladders
    if RE_ADULTCUE678.search(t) and len(adult) >= len(kid) and not any(fiction_ladder646(l_) for l_ in adult):
        return [l_ for l_ in ladders if not (l_ and str(l_[0] or '').strip() == "Children's Audiobooks")]
    if len(kid) == 1 and _nodes661(kid[0])[1:2] == ['Animals & Nature'] and any(_nodes661(l_)[:2] == ['Home & Garden', 'Pets & Animal Care'] for l_ in adult) \
            and not RE_KID_WORDS659.search(sm[:600]):
        return [l_ for l_ in ladders if l_ is not kid[0]]
    return ladders


_THEME_G676 = frozenset({'citylife', 'urban', 'urbanlife', 'familylife', 'friendship', 'smalltownrural', 'holidays', 'medical', 'comingofage', 'mashups', 'epistolary', 'latinoamerican'})  # F677: + Mash-Ups / Epistolary / Latino American
# F677 (review300_g51 'The Personal Shopper: A laugh-out-loud romantic comedy', 'Wagging Tails …: The start of an uplifting series'; g50
# 'Off Menu: A Novel', 'The Fire and the Vulture: A Novel of the Mexican Army'): more novel words for genre_fix676
RE_NOVEL677 = re.compile(r"(?i)\bromantic\s+comed(?:y|ies)\b|\brom-?coms?\b|\buplifting\s+(?:series|story|novel|read)\b|\bfeel[- ]good\b"
                         r"|\bdebut\s+novel\b|\b(?:an?|this)\s+(?:[\w'’,-]+\s+){0,4}?novel\b")


def genre_fix676(ladders, text='', summary=''):
    """F676 (review300_g49 B0C46TGWHX 'The Memory of You: An uplifting novel' -> 'City Life' only): a novel whose fiction ladders are all
    theme shelves and give only theme genres (City Life, Urban, Family Life ...) gets 'Literature & Fiction > Literary Fiction' - with a
    novel word in the title / subtitle or a named character's story, never with a memoir / how-to / true sign."""
    lads = [l_ for l_ in ladders or [] if l_]
    if not lads or any(str(l_[0] or '').strip() in GENRE_TOP for l_ in lads): return ladders
    fic = [l_ for l_ in lads if fiction_ladder646(l_) and _nodes661(l_) != ['Literature & Fiction']]
    th_ = lambda l_: theme_shelf674(l_) or _nodes661(l_) == ['Comedy & Humor', 'Literature & Fiction'] \
        or (_nodes661(l_)[0] == 'Literature & Fiction' and _nodes661(l_)[-1] in _AA_LEAF671)  # F677: World Lit > … > Latino American, humour shelf
    if not fic or not all(th_(l_) for l_ in fic) or any(_nodes661(l_)[:2] == ['Literature & Fiction', 'Literary Fiction'] for l_ in lads): return ladders
    nfk_ = {genre_key(canonical_genre(x) or x) for l_ in lads if not fiction_ladder646(l_) for x in l_ if str(x or "").strip()}
    fg_ = [genre_key(g) for g in rebuild_genres(["Audiobook"], lads, 6, None) if isinstance(g, str) and genre_key(g) not in PLACEHOLDER_GENRES643]
    if not fg_ or any(g not in _THEME_G676 and g not in nfk_ for g in fg_) or not any(g in _THEME_G676 for g in fg_): return ladders
    t, sm = str(text or ''), re.sub(r'<[^>]+>', ' ', str(summary or '')).strip()
    # F677: an explicit 'A Novel' subtitle outweighs a 'how to' in the blurb ('Off Menu: A Novel' - 'how to laminate pastry')
    if (nf_sign674(lads, t, sm) and not re.search(r"(?i)\|\s*an?\s+(?:[\w'’-]+\s+){0,2}?novel\b", t)) or not (RE_FICW662.search(t) or RE_NAMED674.search(sm[:400]) or RE_NAMED676.search(sm[:400])
                                       or RE_NOVEL677.search(f"{t} | {sm[:400]}")): return ladders
    return list(ladders) + [['Literature & Fiction', 'Literary Fiction']]

def bare_romance674(genre, text, summary, other_ladders):
    """F674 (review300_g41 B0F3PQHWGQ / B0F65ZC33L, g42 B0DS1D97PY): a bare 'Romance' root on a book without a fiction ladder stays when the
    summary tells a named character's story ('Paige's life is at a crossroads', 'Donald had it all', 'follows the romantic misadventures of
    Kain Sanson') - F668 refused them for the reader question / the Relationships ladder. Never with a memoir / how-to / true sign or a
    first-person title."""
    if genre_key(canonical_genre(genre) or genre or '') != 'romance': return False
    t, sm = str(text or ''), re.sub(r'<[^>]+>', ' ', str(summary or '')).strip()
    if nf_sign674(other_ladders, t, sm) or re.search(r"\b(?:I|Me|My)\b", t.partition(' | ')[0]): return False
    return bool(RE_NAMED674.search(sm[:400]) or RE_FOLLOWS674.search(sm[:400]) or RE_NAMED676.search(sm[:400]))  # F676: 'Misti loves her life'


# 'this riveting thriller' anywhere; 'novel' only as the summary's opening ('A novel inspired by ...') - 'this unparalleled novel' in a study guide is about another book
_SUM_FIC661 = re.compile(r"(?i)\b(?:a|an|this)\s+(?:[\w'’-]+\s+){0,3}?thriller\b|^\W*(?:an?)\s+(?:[\w'’-]+\s+){0,3}?novel(?:la)?\b")


def fic_rescue660(ladders, summary=''):
    """F660B (corpus batch 15 part B, review300_g14 #43 'Maja & Natascha' -> 'Parenting & Families', 'Der kleine Garten am Meer' -> 'Religion &
    Spirituality', 'Arapaho Revenge' -> 'History; Americas', 'The Reading List' -> 'United States'): a book with 2+ and MORE fiction ladders than
    non-fiction ones (none of them a memoir ladder) whose genres (from its ladders alone) hold no fiction genre - its fiction leaves are themes (tags: Coming of Age, Family
    Life, Friendship) or topics ('World Literature > United States') - gets the fiction ladders only plus 'Literature & Fiction > Literary
    Fiction' (Audible's general fiction shelf). Ladders as given otherwise."""
    lads = [l_ for l_ in ladders or [] if l_]
    fic = [l_ for l_ in lads if fiction_ladder646(l_)]
    nf = [l_ for l_ in lads if not fiction_ladder646(l_)]
    # F661B (review300_g15 5.2 B0HPG7V7PN 'Schreiber's Secret': 'World Literature > Middle Eastern' + 2 non-fiction ladders, summary 'this
    # riveting thriller'): the summary calling the book a novel / thriller stands for the fiction majority
    sum_ = bool(fic) and bool(_SUM_FIC661.search(re.sub(r'<[^>]+>', ' ', str(summary or ''))))
    if (len(fic) < 2 or len(fic) <= len(nf)) and not sum_ or any(str(l_[0] or '').strip() in GENRE_TOP for l_ in lads) \
            or any('Biographies & Memoirs' in l_ for l_ in nf): return ladders  # no audience shelf, no memoir ladder; one fiction ladder is a cross-listing
    nodes_ = lambda L: {genre_key(canonical_genre(x) or x) for l_ in L for x in l_ if str(x or '').strip()}
    topic_ = {genre_key(canonical_genre(l_[i + 1]) or l_[i + 1]) for l_ in fic for i in range(len(l_) - 1) if str(l_[i] or '').strip() in TOPIC_PARENTS}
    # F661B (review300_g15 5.3 'Die Ruhe nach dem Sturm', 'Valentinstag', 'Zauberberg 2', g16 #110 'The Queen of Hearts'): the novel shelf
    # 'Genre Fiction > Medical' reads like a non-fiction genre - as the only genre it is a topic too
    topic_ |= {genre_key('Medical') for l_ in fic if _nodes661(l_)[-2:] == ['Genre Fiction', 'Medical']}
    topic_ |= {genre_key(canonical_genre(x) or x) for l_ in fic if 'World Literature' in l_ for x in l_[l_.index('World Literature') + 1:]}  # F1245: 'United States > Asian American & Pacific Islander'
    nfk_ = nodes_(nf) | topic_
    res_ = [g for g in rebuild_genres(['Audiobook'], lads, 6, None) if isinstance(g, str) and genre_key(g) not in PLACEHOLDER_GENRES643]
    if not res_ or any(genre_key(g) not in nfk_ for g in res_): return ladders
    return fic + [['Literature & Fiction', 'Literary Fiction']]


def theme_last657(ladders):
    """F657: the theme root's 'LGBTQ+ > Parenting & Families' ladder (Audible's catch-all for LGBTQ+ self-help: dating guides,
    affirmations, detransition guides) goes behind the book's other ladders, so their leaves only fill free places ('Dating Guide for Gay Men': Self-Esteem; Love,
    Dating & Attraction first). Order only; nothing is dropped."""
    if not ladders: return ladders
    th_ = lambda l_: len(l_ or []) >= 2 and str(l_[0] or '').strip() in THEME_ROOTS657 and str(l_[1] or '').strip() == 'Parenting & Families'
    return [l_ for l_ in ladders if not th_(l_)] + [l_ for l_ in ladders if th_(l_)]


def novel_shelf657(fic, nf, subtitle=None):
    """F657 (review300_g9 F656 check, Tom Saller's novel 'Ein neues Blau': 'Literatur & Belletristik > Belletristik > Saga' + History >
    Military, History > Neuere, Religion > Judentum ended as 'History; Military; Judaism'): a novel shelf ('Genre Fiction > <kind>') on a book
    WITHOUT a subtitle whose non-fiction ladders are only topic roots (History, Religion & Spirituality, Politics & Social Sciences - the
    setting / theme of a historical novel) is the book's genre. Self-help / memoirs with a stray Literary Fiction shelf ('Master the Art of
    Critical Thinking', 'Hatemonger', 'The Eden Express: A Memoir of Insanity') have a subtitle or other non-fiction roots and lose it as before.
    subtitle None = unknown (no protection)."""
    nodes = [str(x or '').strip() for x in fic or []]
    return subtitle is not None and not str(subtitle).strip() and 'Genre Fiction' in nodes and bool(nf) \
        and all(t_[0] in _TOPIC_ROOTS657 for t_ in nf)


def comedy_memoir658(ladders):
    """F658 (corpus batch 13, review300_g10 #20 Roseanne Barr / #98 Ralphie May, g9 #196 / #267: comedian memoirs ended as 'Performing Arts'
    only): the stand-up shelf 'Comedy & Humor > Performing Arts' counts as a FICTION ladder and made 'Biographies & Memoirs > ...' a topic.
    When the book has a 'Biographies & Memoirs' ladder and no other fiction ladder, that shelf is read as the non-fiction shelf 'Arts &
    Entertainment > Performing Arts' (same leaf) behind the others. A romance / short-story / fantasy book with the shelf keeps the old
    reading (measured: 'Snowed in with My Fake Date Boss' lost Romance when the shelf was non-fiction everywhere). Ladders as given otherwise."""
    if not ladders: return ladders
    pa_ = lambda l_: [str(x or '').strip() for x in l_ or [] if str(x or '').strip()] == ['Comedy & Humor', 'Performing Arts']
    orig_ = ladders
    # F659 (review300_g11 F658 check, 'Lucky Loser'): Audible's 'Comedy & Humor > Biographies & Memoirs' shelf next to the stand-up shelf is the
    # memoir ladder (read as the bare root); a bare root ladder (audible_result keeps it next to the stand-up shelf, F659) counts as well
    cbm_ = lambda l_: [str(x or '').strip() for x in l_ or [] if str(x or '').strip()] == ['Comedy & Humor', 'Biographies & Memoirs']
    if sum(1 for l_ in ladders if pa_(l_)) == 1 and any(cbm_(l_) for l_ in ladders): ladders = [['Biographies & Memoirs'] if cbm_(l_) else l_ for l_ in ladders]
    pas = [l_ for l_ in ladders if pa_(l_)]
    rest = [l_ for l_ in ladders if l_ and not pa_(l_)]
    if len(pas) != 1 or not any(str(l_[0] or '').strip() == 'Biographies & Memoirs' for l_ in rest) or any(fiction_ladder646(l_) for l_ in rest):
        return orig_
    return rest + [['Arts & Entertainment', 'Performing Arts']]


# F664: Audible's real category names with a comma (categories_com.json / categories_de.json of the corpus, 2026-12) - no glued genre
AUDIBLE_COMMA_CATS664 = frozenset([
    'Abenteurer, Entdecker & Survival', 'Adventurers, Explorers & Survival', 'Ancient, Classical & Medieval',
    'Ancient, Classical & Medieval Literature', 'Andere Religionen, Praktiken & heilige Texte', 'Antike, Klassik & Mittelalter',
    'Artists, Architects & Photographers', 'Australia, New Zealand & Oceania', 'Australien, Neuseeland & Ozeanien',
    'Beauty, Grooming & Style', 'Beauty, Pflege & Styling', 'Beziehungen, Elternschaft & persönliche Entwicklung',
    'Con Artists, Hoaxes & Deceptions', 'Diets, Nutrition & Healthy Eating', 'Diäten, Ernährung & gesunde Ernährung',
    'Erinnerungen, Tagebücher & Korrespondenzen', 'Fairy Tales, Folk Tales & Myths', 'Fitness, Diet & Nutrition',
    'Fitness, Diät & Ernährung', 'Health, Lifestyle & Relationships', 'Journalisten, Redakteure & Verleger',
    'Journalists, Editors & Publishers', 'Künstler, Architekten & Fotografen', 'Liebe, Partnersuche & Attraktivität',
    'Love, Dating & Attraction', 'Memoirs, Diaries & Correspondence', 'Mit Videospiel-, Film- & Fernsehbezug',
    'Movie, TV & Video Game Tie-Ins', 'Movie, TV & Video Game Tie-ins', 'Mystery, Thriller & Suspense', 'Nord-, Mittel- & Südamerika',
    'Other Religions, Practices & Sacred Texts', 'Politics, Society & Current Events', 'Politik, Gesellschaft & Zeitgeschehen',
    'Relationships, Parenting & Personal Development', 'Sprache, Vokabeln & Grammatik', 'Trickbetrüger, Hoaxes & Betrugsfälle',
    'Words, Language & Grammar',])


@functools.lru_cache(maxsize=1)
def _known_genres950():
    """The keys of all genre names of the tables (built for each of 47,000 calls before F950)."""
    return frozenset(_GENRE_CANON) | set(_THEME_KEYS) | set(_GENRE_SYN_KEYS) | {genre_key(x) for x in UMBRELLA_NODES} \
        | {genre_key(x) for pair_ in GENRE_CTX for x in pair_ if isinstance(x, str)} \
        | {genre_key(x) for set_ in (MAIN_GENRES, FANTASY_SUBGENRES, SF_SUBGENRES, GENERIC_GENRES, BROAD_GENRES) for x in set_ if isinstance(x, str)}


def glued_genres664(cur, ladders=None):
    """F664 (import check: 'Suspense, Family Life, Literature & Fiction' stayed beside the real genres Audible added - it is no Audible
    category name): a comma list in ONE genre entry that is no known genre name ('Adventurers, Explorers & Survival' is one) -> its parts
    when every part is a known name (each judged by canonical_genre: 'Family Life' / 'Literature & Fiction' go), else dropped when the
    book has other genres (normalize_genres' F499 rule, now also in the per-book rebuild - it kept the entry), else kept. Only a list with
    2+ known parts is glued: a name of the book's own ladders or one whose parts are no genres ('Revolutions, Uprisings & Rebellions',
    'Death, Grief & Loss') is Audible's."""
    if not any(isinstance(g, str) and ', ' in g for g in cur or []): return cur  # F950: nothing glued
    known_ = _known_genres950()
    real_ = {genre_key(x) for x in AUDIBLE_COMMA_CATS664} | {genre_key(x) for l_ in ladders or [] for x in l_ or [] if isinstance(x, str)}
    out = []
    for g in cur or []:
        ps_ = [p.strip() for p in g.split(', ') if p.strip()] if isinstance(g, str) else []
        if len(ps_) < 2 or genre_key(g) in known_ | real_ or sum(1 for p in ps_ if genre_key(p) in known_) < 2:
            out.append(g); continue
        if ps_ and all(genre_key(p) in known_ for p in ps_):
            out += [c for c in (canonical_genre(p) for p in ps_) if c]
        elif not any(isinstance(o, str) and o is not g and genre_key(o) not in ('audiobook', 'audiobooks', 'general', 'unknown') for o in cur):
            out.append(g)
    return list(dict.fromkeys(out)) if out != list(cur or []) else cur


_WRITING664 = ('Writing & Publishing', 'Words, Language & Grammar', 'Schreiben & Veröffentlichen', 'Sprache, Vokabeln & Grammatik')  # + audible.de
# the leaf of a book NOT about writing becomes a stand-in that is no genre ('-') and a how-to leaf - every rule sees it as before F664,
# when both names were '-' (the German classics 'Der Untertan' / 'Die Panne' keep their old 'Education & Learning')
_SENT664 = {'Writing & Publishing': 'Writing & Publishing (no genre here)', 'Words, Language & Grammar': 'Words, Language & Grammar (no genre here)',
            'Schreiben & Veröffentlichen': 'Schreiben & Veröffentlichen (no genre here)', 'Sprache, Vokabeln & Grammatik': 'Sprache, Vokabeln & Grammatik (no genre here)'}
_GENRE_CANON.update({genre_key(v_): '-' for v_ in _SENT664.values()})
HOWTO_LEAF661 = HOWTO_LEAF661 | frozenset(_SENT664.values())
_SENT664_BACK = {v_: k_ for k_, v_ in _SENT664.items()}  # a last-resort leaf (keep_dropped_genre643) under its real name


def writing_ladders664(ladders):
    """F664: the Education & Learning writing leaves ('Writing & Publishing', 'Words, Language & Grammar') are genres only of a book ABOUT
    writing: at least half of its ladders are such leaves, no fiction ladder (Literature & Fiction / Klassiker / any fiction_ladder646), no
    'Language Learning', no History and no Biographies & Memoirs ladder other than 'Authors' / 'Journalists, Editors & Publishers' ('Make
    your Words Count', 'How to Write Best-Selling Fiction', screenwriting guides). Elsewhere the leaf is the stand-in _SENT664 (old result)."""
    L = [[str(x).strip() for x in l] for l in ladders or [] if l]
    w = sum(1 for l in L if l[-1] in _WRITING664)
    if not w: return ladders
    # F668 (review300_g25 B0HPHB8HXL 'Teachers Pay Teachers Marketing': Words, Language & Grammar + Money & Finance > E-Commerce): a grammar
    # leaf (not 'Writing & Publishing') beside as many money / business ladders is a marketing book, no writing book
    biz668_ = sum(1 for l in L if l[-1] not in _WRITING664 and l[0] in ('Money & Finance', 'Business & Careers', 'Geld & Finanzen', 'Wirtschaft & Karriere'))
    gram668_ = all(l[-1] in ('Words, Language & Grammar', 'Sprache, Vokabeln & Grammatik') for l in L if l[-1] in _WRITING664)
    if w * 2 >= len(L) and not (gram668_ and biz668_ >= w) and not any('Language Learning' in l or 'Sprachen lernen' in l for l in L) \
            and not any(l[0] in ('Literature & Fiction', 'Literatur & Belletristik') or fiction_ladder646(l) for l in L if l[-1] not in _WRITING664) \
            and not any(l[0] in ('History', 'Geschichte') or l[0] in ('Biographies & Memoirs', 'Biografien & Erinnerungen')
                        and l[-1] not in ('Authors', 'Journalists, Editors & Publishers', 'Autoren', 'Journalisten, Redakteure & Verleger') for l in L):
        return ladders
    return [(list(l[:-1]) + [_SENT664[str(l[-1]).strip()]] if l and str(l[-1]).strip() in _WRITING664 else l) for l in ladders or []]


def _rebuild_genres_core(cur, ladders, gmax=6, extra_drop=None, hc=None):
    """The book's genres from a VERIFIED Audible product: Audible's main genres (others go - 'Science Fiction' on a fantasy book came
    from old data), Audible's specific genres with context, then the existing specific genres (LitRPG, Dark Fantasy, Light Novel ... from
    earlier sources, the series fill or Hardcover). Generic ones (Adventure, Epic ...) only when Audible itself gives them. Themes are
    no genres. Idempotent: rebuild_genres(rebuild_genres(x)) == rebuild_genres(x) (no ping-pong with the series task)."""
    ladders = memoir_majority650(ladders)  # F650
    ladders = comedy_memoir658(ladders)  # F658
    ladders = writing_ladders664(ladders)  # F664
    # F421: LitRPG / Light Novel from Hardcover's votes ('gv' keeps them) join first - a LitRPG book then judges Audible's 'Science Fiction >
    # Cyberpunk' as the stand-in it is; a genre you removed (extra_drop) never comes back
    hint_ = [g for g in genre_hints(hc=hc, ladders=ladders, cur=cur)
             if genre_key(g) not in {genre_key(x) for x in cur or [] if isinstance(x, str)} | {str(x).lower() for x in extra_drop or ()}]
    if hint_: cur = hint_ + list(cur or [])
    cur = glued_genres664(cur, ladders)  # F664
    # F626 (user 2026-12-08): an audience genre stays only where THIS product's Audible ladders name that audience (its root) - the
    # 356 'Young Adult' / 'New adult' and Robots and Empire / Metro 2035 / Axiom / Dragonsong 'Children's Audiobooks' came from the
    # legacy series majority (F366). Covers F622 (a) (Children's next to a Teen & Young Adult root only). Without ladders nothing goes
    aud_x_ = audience_unnamed(ladders)
    if aud_x_: cur = [g for g in cur or [] if not (isinstance(g, str) and genre_key(canonical_genre(g) or g) in aud_x_)]
    if ladders and not history_ok646(ladders):  # F646: 'History' only where Audible files the book under History (non-fiction)
        cur = [g for g in cur or [] if not (isinstance(g, str) and genre_key(g) == 'history')]
    mains, spec, drop = genres_from_audible(ladders, cur, hc)
    # F358: a topic leaf of THIS book's ladders (F316) also goes from the existing genres ('Rabbits' on Loamhedge stayed, only moved back)
    fic_ = any(fiction_ladder646(l_) for l_ in ladders or [] if l_)  # F646: like genres_from_audible
    topic_ = set()
    for l_ in ladders or []:
        c_ = [str(x or '').strip() for x in l_ or [] if str(x or '').strip() and str(x or '').strip() not in UMBRELLA_NODES]
        if len(c_) >= 2 and GENRE_CTX.get((c_[-2], c_[-1]), '?') == '?' and ((c_[-2] in TOPIC_PARENTS and genre_key(canonical_genre(c_[-1]) or '') != 'mythology')
                                                                             or (str(l_[0]).strip() in NF_ROOTS and fic_)):
            topic_.add(genre_key(canonical_genre(c_[-1]) or c_[-1]))
    if topic_:
        cur_f = [g for g in cur or [] if not (isinstance(g, str) and genre_key(g) in topic_)]
        cur = cur_f if (cur_f or mains or spec) else cur  # F360/F361: never empty (King Noir) - but gone when Audible gives real genres (idempotent)
    if not mains and not spec:
        # loop 2026-11-29 ('On Writing': genres ['Audiobook'], Audible only non-fiction ladders - Education & Learning > Writing & Publishing):
        # a book whose genres are only placeholders gets Audible's category names (the ladders' first two steps)
        # F424 (user 2026-12-03, no file tags): also for an EMPTY list - a new import has no genre at all
        if all(isinstance(g, str) and genre_key(g) in ('audiobook', 'audiobooks', 'general', 'unknown', 'horbuch', 'hoerbuch') for g in cur or []):
            # (only names the genre cleanup keeps - canonical_genre: 'Writing & Publishing' would go there one scan later)
            nf_ = [c_ for c_ in dict.fromkeys(canonical_genre(n) for lad in ladders or [] for n in (lad or [])[:2] if n) if c_ and genre_key(c_) not in ('audiobook', 'general')]
            if nf_: return nf_[:gmax]
        return [g for g in cur or [] if not (isinstance(g, str) and genre_key(g) in set(extra_drop or ()))]
    if extra_drop:  # dropped by the series check (a volume off its series' big genre)
        drop = set(drop) | set(extra_drop)
        mains = [m for m in mains if genre_key(m) not in drop]; spec = [g for g in spec if genre_key(g) not in drop]
    am = {genre_key(m) for m in mains}
    lit_cur = 'litrpg' in {genre_key(x) for x in cur or [] if isinstance(x, str)}
    keep, old_mains, big_old = [], [], []
    # F622 (genres loop round 1: Eragon 1+2 German, Die unendliche Geschichte, The Kill Order) - an old 'Children's Audiobooks' next to a
    # Teen & Young Adult root without a Children's root: now part of F626 above ('Young Adult' comes from Audible's audience genre in spec)
    for g in cur or []:
        if not isinstance(g, str): continue
        k = genre_key(g)
        if k in GENERIC_GENRES or k in drop: continue  # drop: the off-genre category ('Dystopian' from 'Science Fiction > Dystopian')
        if k in MAIN_GENRES:
            # genre loop 2026-11-16: an existing main genre goes only when Audible contradicts it - Fantasy when Audible files the book
            # under Science Fiction and not Fantasy (Hunger Games), Science Fiction the other way round (Discworld). Otherwise it stays
            # (Piranesi, The Song of Achilles, Earthsea: Audible names only Literary Fiction / Classics)
            if k == 'fantasy' and 'sciencefiction' in am and 'fantasy' not in am and big_evidence(ladders, 'sciencefiction', lit_cur): continue
            if k == 'sciencefiction' and 'sciencefiction' not in am: continue  # old 'Science Fiction' (Earthsea, Kingkiller, Drizzt): only with Audible
            if k not in am: (big_old if k in ('fantasy', 'sciencefiction') else old_mains).append(g)
            continue
        keep.append(g)
    cur_k_ = {genre_key(x) for x in cur or [] if isinstance(x, str)}
    if 'epicfantasy' not in cur_k_ and (cur_k_ & EPIC_BLOCKERS or (cur_k_ | am | {genre_key(g) for g in spec}) & EPIC_HUMOUR):
        spec = [g for g in spec if genre_key(g) != 'epicfantasy']  # F471: Audible's catch-all next to an own sub-genre / humour
    if 'childrensaudiobooks' not in cur_k_ and 'youngadult' in cur_k_:
        spec = [g for g in spec if genre_key(g) != 'childrensaudiobooks']  # F474: no children's shelf added to a Young Adult book
    fm = am | {genre_key(g) for g in old_mains + big_old}
    if {'fantasy', 'sciencefiction'} <= fm and not big_evidence(ladders, 'sciencefiction', lit_cur) \
            and not ('fantasy' in am and 'sciencefiction' in am and not big_evidence(ladders, 'fantasy', lit_cur)
                     and 'sciencefiction' in {genre_key(g) for g in cur or [] if isinstance(g, str)}):  # F406: both bare - the book's own SF stays (review: never added)
        # Fantasy (old or Audible) next to a Science Fiction without real evidence ('Science Fiction > Steampunk' on Second Chance Swordsman,
        # bare 'Science Fiction'): the science fiction goes
        mains = [m for m in mains if genre_key(m) != 'sciencefiction']; big_old = [g for g in big_old if genre_key(g) != 'sciencefiction']
        fm = fm - {'sciencefiction'}
    def ok(g):
        k = genre_key(g)
        if 'sciencefiction' in fm and 'fantasy' not in fm and k in FANTASY_SUBGENRES: return False  # 'Epic Fantasy' on Dune (old 'Epic')
        if 'fantasy' in fm and 'sciencefiction' not in fm and k in SF_SUBGENRES: return False      # 'Space Opera' on pure fantasy
        return True
    # Fantasy / Science Fiction always in front (an old 'Fantasy' cut off at the end came back in front one run later: ping-pong)
    out = list(mains) + big_old
    if 'fantasy' not in fm and 'sciencefiction' not in fm and 'fantasy' not in {str(x).lower() for x in extra_drop or ()} and any(genre_key(g) in FANTASY_SUBGENRES for g in spec + keep):
        out.append('Fantasy'); fm = fm | {'fantasy'}  # F3231: not when it was taken off this book; F252 (parallel review round 4): ok() saw no Fantasy yet - 'Space Opera' went one pass later
    one_ = {genre_key(g) for g in (single_step_genre(l_) for l_ in ladders or []) if g}  # F423
    out += [g for g in spec if ok(g) and genre_key(g) not in one_] + [g for g in keep if ok(g)] + old_mains
    # F470: a single-step leaf only where it fits the rest (no Sagas on a fantasy book, no shop shelf); one the book already has stays
    oth_k_ = {genre_key(g) for g in out if isinstance(g, str)} | cur_k_
    out += [g for g in spec if ok(g) and genre_key(g) in one_ and (genre_key(g) in cur_k_ or single_step_ok(g, oth_k_ - {genre_key(g)}))]
    seen, res = set(), []
    for g in out:
        k = genre_key(canonical_genre(g) or g) if isinstance(g, str) else genre_key(g)  # F360: 'Sci-Fi' next to 'Science Fiction' is one genre
        if not k or k in seen or theme_tag(g): continue
        if isinstance(g, str) and genre_key(g) in MOOD639: continue  # F639: an Audible mood tag ('Heartfelt') is no genre
        if isinstance(g, str) and genre_key(g) in F626_CANON: g = canonical_genre(g)  # F626: 'Role Playing Games' -> LitRPG, 'Slice of Life'
        seen.add(k); res.append(g)
    if {'epic', 'epicfantasy'} <= seen: res = [g for g in res if genre_key(g) != 'epic']
    if 'historical' in seen and {'historicalfiction', 'historicalfantasy', 'historicalromance', 'historicalmystery', 'historicalthriller'} & seen:
        res = [g for g in res if genre_key(g) != 'historical']  # F358: the F301 rule here too ('Historical' flipped in every run, 13 books)
    if 'military' in seen and {'militaryfantasy', 'militarysciencefiction'} & seen:
        res = [g for g in res if genre_key(g) != 'military']  # F368: 'Military' next to 'Military Fantasy' (The Blade Itself, 5 books)
    res = genre_dups693(light_novel_rule(res))
    # F420: a hint genre behind the cut stays; F427 (round 35): EVERY hint genre stays (LitRPG + Light Novel: the second one pushed the
    # first out - Spice and Wolf ladders), only non-hint genres are cut, the order is kept
    hk_ = {genre_key(g) for g in res if genre_key(g) in HINT_KEYS}
    if hk_ and any(genre_key(g) in hk_ for g in res[gmax:]):
        # F473 (main-library dry run 2026-12-03, The Haunted Bookstore 2 lost 'Young Adult' for Light Novel): an audience genre is no cut
        # candidate either - the last other genres go first
        prot_ = hk_ | (AUDIENCE_GENRES & {genre_key(g) for g in res})
        rest_ = [g for g in res if genre_key(g) not in prot_][:max(0, gmax - len(prot_))]
        return [g for g in res if g in rest_ or genre_key(g) in prot_][:gmax]
    return res[:gmax]


PLACEHOLDER_GENRES643 = {'audiobook', 'audiobooks', 'general', 'unknown', 'horbuch', 'hoerbuch'}  # F643: never a series genre


CLASSICS_CUTOFF = 2000  # user 2026-11-30: 'Classics' only for books first published before this year (Audible files Noobtown, Ravager ... under it)


def modern_book(year):
    """F87: the book was first published in CLASSICS_CUTOFF or later - Audible's 'Classics' is no genre for it."""
    m = re.match(r'\s*(\d{4})', str(year or ''))
    return bool(m and int(m.group(1)) >= CLASSICS_CUTOFF)


def cozy_classic706(year, hc_year=None):
    """F706 (user 2026-12-17, 'Evil Under the Sun hat Cozy als Tag? das klingt nicht richtig'): Audible files 2 of 37 Christie books under
    'Mystery > Cozy' - the mood tag 'Cozy' (modern cozy mysteries / cozy fantasy) is not given to a book first published before 1980 (Golden
    Age classics and their later collections like Poirot's Early Cases 1974; the label is a genre of the 1980s on). The earliest known year decides (the book's year or Hardcover's first release)."""
    ys_ = [int(m_.group()) for y_ in (year, hc_year) if (m_ := re.match(r'\s*(\d{4})', str(y_ or '')))]
    return bool(ys_) and min(ys_) < 1980


def tiein_litrpg823(tag, *genre_lists):
    """F823 (check 2026-12-22: 36 audiobooks / 30 e-books, 'Defiance of the Fall', 'The Primal Hunter', 'Dungeon Crafting'): Audible's 'Movie, TV &
    Video Game Tie-Ins' is used for LitRPG because the story has game rules - it belongs to no film or game. True = this tag goes."""
    return tag == 'Tie-In' and any(isinstance(g, str) and genre_key(g) in ('litrpg', 'gamelit') for gs in genre_lists for g in gs or [])


def classics_modern646(year, release=None, hc_year=None):
    """F646 (corpus review 2026-12-11, user decision: Tolstoy's Resurrection 'Thriller; Psychological', Chekhov's Ivanov, Verne lost Classics
    for the year of their NEW recording): F87 judged by the FIRST-PUBLICATION year only. year = the book's year, release = Audible's release
    of its recording, hc_year = Hardcover's first release (cache). True = a modern book ('Classics' goes):
    Hardcover knows the book -> its first release and the book's year are both 2000 or later; otherwise the book's year counts only when it
    is EARLIER than the recording's release (then it is no audiobook release year) - a year that only repeats the release keeps Classics.
    No release known (no Audible product) -> the year as before (F87)."""
    # live library check 2026-12-11 (before deploy): Audible files many MODERN books under 'Literature & Fiction > Classics' (Circe, Foundryside,
    # Mistborn, LitRPG - 61 library books) and their first edition often IS the audiobook - 'year = release' cannot tell a classic, so the
    # release-year exception is off: Hardcover's first-release year decides when known, else the book's year (F87 as before)
    if not modern_book(year): return False
    if re.match(r'\s*\d{4}', str(hc_year or '')): return modern_book(hc_year)
    return True


LONE984_PREFIX = 'lone984|'  # F984: genre_series_drops entry the e-book of the same folder follows (ebook_meta.genre_pass985)
_LONE984 = {'thriller': re.compile(r'(?i)thrill|suspens|crim|espion|spy|spies|myster|detect'), 'romance': re.compile(r'(?i)roman|love|liebe')}


def lone_genres984(r, others, lads, votes):
    """F984 (user 2026-12-23: The Ruby Knight, a fantasy of 1990, was 'Thriller' and 'Supernatural'): Audible files single volumes under Thriller / Romance as well. Such a genre goes when Audible files none of
    the other volumes of the same series and author (two or more with categories) there, none of them carries it, and Hardcover's readers (5+ votes) do not know it either - with the sub-genres that
    come only from those categories. Judged from Audible's fixed categories in every run, also when the book no longer carries it: nothing flips. Review: the readers must name a main genre at all (else their
    silence says nothing); 'Romance > Fantasy' alone made 'The Hollow' (Poirot) a fantasy - that goes with it. -> set of genre keys."""
    try: total = sum(int(v[1] or 0) for v in votes or [])
    except (TypeError, ValueError, IndexError): return set()
    if total < 5 or len(others) < 2 or not any(genre_key(canonical_genre(str(v[0])) or str(v[0])) in MAIN_GENRES for v in votes): return set()
    nodes = lambda L: {genre_key(canonical_genre(n) or n) for l_ in L or [] if isinstance(l_, list) for n in l_ if n and n != 'Mystery, Thriller & Suspense'}
    has = lambda o: {genre_key(g) for g in o.get('genres') or [] if isinstance(g, str)}
    out = set()
    for k, rx in _LONE984.items():
        if k not in nodes(lads.get(r['_k984'])) or any(rx.search(str(v[0])) for v in votes) or any(k in nodes(lads.get(o['_k984'])) or k in has(o) for o in others): continue
        in_ = [l_ for l_ in lads[r['_k984']] if k in nodes([l_])]; rest = nodes([l_ for l_ in lads[r['_k984']] if l_ not in in_])
        subs = {genre_key(g) for l_ in in_ if (g := ladder_leaf_genre(l_))} - MAIN_GENRES - rest
        if k == 'romance': subs |= {b for b, rb in (('fantasy', r'(?i)fantas'), ('sciencefiction', r'(?i)scien|sci-?fi|\bsf\b')) if b in nodes(in_) - rest and not any(re.search(rb, str(v[0])) for v in votes)
                                    and not any(b in nodes(lads.get(o['_k984'])) for o in others)}
        out |= {k} | {s for s in subs if not any(s in has(o) for o in others)}
    return out


AUDIBLE_NAMED1451 = True
# May the CHILDREN'S genre go although Audible's own shelves of this product name it? User 2026-12-24: yes, but only where the script can prove it alone; in doubt it stays (F1451, F1452). Until then everything Audible
# names stayed (F626, 2026-12-08); that still holds for Young Adult. False = the old answer; F1450 and F1454 do not depend on it.
AUD1450_PREFIX = 'aud1450|'  # F1450: genre_series_drops entry (audience genre keys) the e-book of the same folder follows (ebook_meta.genre_pass985)
TEENS1451 = 4  # F1451: readers with one and the same word for Young Adult on Hardcover that make them a witness
RE_KIDVOTE1450 = re.compile(r"(?i)child|kinder|juven|middle.?grade|jeunesse|infantil|picture.?book")
RE_TEENVOTE1450 = re.compile(r'(?i)young.?adult|\bteen|\bya\b|jugend')


def shelves1450(ladders):
    """F1450: Audible's ladders of one product by audience -> (children's, teen, adult, children's by topic). A bare "Children's Audiobooks > Literature & Fiction" beside another shelf says nothing (F316, Mushoku
    Tensei 18 / 22 / 24): it is not among the last number, which speaks for the other volumes."""
    k = t = a = named = 0
    for l_ in ladders or []:
        n = [str(x or '').strip() for x in l_ or [] if str(x or '').strip()] if isinstance(l_, (list, tuple)) else []
        if not n: continue
        top = GENRE_TOP.get(n[0])
        if top == 'Young Adult': t += 1
        elif top: k += 1; named += any(x not in UMBRELLA_NODES for x in n[1:])
        else: a += 1
    return k, t, a, named if t or a else k


def strict1450(name): return re.sub(r'[^a-z0-9]', '', fold_accents(str(name or '')).lower())  # F669: exactly this series name


def audience_off1450(own, others, votes=None, wide=()):
    """F1450 - F1454 (2026-12-24: 'Iron Fist' and 'Solo Command', X-Wing 6 and 7, were "Children's Audiobooks", the eight other volumes not): the audience genres this book does not have, by positive proof only. own =
    Audible's ladders of its own product, others = those of the other numbered volumes of ONE series by the same author (without a volume's shelf this rule refuted), wide = those of the volumes other
    writers gave to a series of exactly this name (X-Wing: Allston and Stackpole; not for F1451), votes = Hardcover's readers. -> set of genre keys.
    F1451 Audible files the book under teens AND children: Young Adult is the narrower one (F474 only kept the children's genre from being added). One of three proofs, and never when the readers say children more often than
          teens: (a) three teen shelves or more for each children's one ('Brisingr', 4 : 1) and two readers or more who say Young Adult with one word (F3298); (b) three or more other volumes, three quarters of those with shelves, have more teen shelves than children's ones ('The Hunger
          Games', 'Unsouled'); (c) at least as many teen shelves, and four readers or more say Young Adult with one word, at most a quarter as many children ('The Book Thief', 'Winter'). 2 : 1 or 4 : 2 alone is
          no proof: 'The Rithmatist' and 'Akata Witch' are read from ten years on.
    F1452 one children's shelf beside at least one for adults, and four or more other volumes with shelves: none for children, three quarters of them for adults ('Solo Command': 'Action & Adventure'; Mushoku Tensei 18 / 22
          / 24). A volume with children's shelves ONLY stays: a book for children inside a series for adults looks like that ('A Test of Courage', Star Wars).
    (F1453, the silence of Hardcover's readers alone, was taken out: 'The Old Man and the Sea' - 'Classics' is no genre for adults, a children's classic looks the same.)
    F1454 no ladders of its own: the genre was lent or stood in the file. It goes when three or more other volumes (and at least half of them) have ladders and none names that audience ('Iron Fist'; Young Adult on
          'The Dolphins of Pern', 0 of 19). One children's shelf beside two or more for adults says nothing about ANOTHER volume when three others for each such one are silent ('Solo Command' beside
          'Iron Fist', whether it keeps its own genre or not). Other writers' volumes of the same series are a doubt when they name the audience, and in a series for the young
          (more than a third for children or teens) neither genre goes: 'High Rhulain', Young Adult, among the children's books of 'Redwall'.
    F1451 and F1452 only with AUDIBLE_NAMED1451.
    A single vote for the audience is a doubt and keeps it (F1452, F1454). Young Adult that Audible names for this very product always stays (F626: 'The Vexed Generation', the one Magic 2.0 about the children)."""
    kid, teen = genre_key("Children's Audiobooks"), genre_key('Young Adult')
    vs = [(str(v[0]), int(v[1])) for v in votes or [] if isinstance(v, (list, tuple)) and len(v) > 1 and str(v[1]).isdigit()]
    vk, vt = (sum(c for t_, c in vs if rx.search(t_)) for rx in (RE_KIDVOTE1450, RE_TEENVOTE1450))
    k, t, a, _ = shelves1450(own); oth = [s for s in map(shelves1450, others or []) if s[0] or s[1] or s[2]]; n = len(oth)
    nk, nt = sum(1 for s in oth if s[3]), sum(1 for s in oth if s[1])
    if not (k or t or a):
        far = [s for s in map(shelves1450, wide or []) if s[0] or s[1] or s[2]]; faint = lambda s: s[3] and s[0] == 1 and not s[1] and s[2] >= 2; f_ = sum(1 for s in oth if faint(s))
        K_, T_ = nk - f_ + sum(1 for s in far if s[3] and not faint(s)), nt + sum(1 for s in far if s[1])
        if 2 * n < len(others or []): return set()
        return {g for g, v_, m, q in ((kid, vk, K_, n - f_), (teen, vt, T_, n)) if q >= 3 and q >= 3 * (n - q) and 3 * (K_ + T_) <= n and not v_ and not m}
    if not k or not AUDIBLE_NAMED1451: return set()
    if t:
        more_, say_ = sum(1 for s in oth if s[1] > s[0]), max((c for t_, c in vs if RE_TEENVOTE1450.search(t_)), default=0)
        return {kid} if vk <= vt and (t >= 3 * k and nk <= max(nt, more_) and say_ >= 2 or more_ >= 3 and 4 * more_ >= 3 * n or t >= k and say_ >= TEENS1451 and 4 * vk <= say_) else set()
    oth += [s for s in map(shelves1450, wide or []) if s[0] or s[1] or s[2]]; n = len(oth)
    if k > 1 or not a or vk or any('Growing Up & Facts of Life' in l_ for l_ in own or [] if l_): return set()
    return {kid} if n >= 4 and not any(s[3] for s in oth) and 4 * sum(1 for s in oth if s[2]) >= 3 * n else set()


def audience_judge1450(own, groups, votes=None, same=()):
    """audience_off1450 of one book. groups = one per numbered series of the book, {volume: (its ladders, by the same author?)}. EVERY series with other volumes has to say it (review: 'The Wee Free Men' is
    Discworld 30 and Tiffany Aching 1 - the novels for adults of the big series say nothing about the small one). same = the ladders of other editions of this very volume."""
    has = any(shelves1450(own)[:3]); two = lambda g: ([L for L, me in g.values() if me], [L for L, me in g.values() if not me])
    offs = [audience_off1450(own, two(g)[0], votes, two(g)[1]) for g in groups if any(me for _, me in g.values())] or ([audience_off1450(own, [], votes)] if has else [])
    if has: return set() if any(s[0] and not s[1] and not s[2] for s in map(shelves1450, same)) else set.intersection(*offs)  # another edition of it is for children only: a doubt
    named = {g for s in map(shelves1450, same) for g, n in ((genre_key("Children's Audiobooks"), s[0]), (genre_key('Young Adult'), s[1])) if n}
    return set.intersection(*offs) - named if offs else set()


def audience_marks1450(drops, key, ladders, rejudged=False):
    """What the mark 'aud1450|<key>' (made by the last series task) still takes off this book: never what Audible's shelves of the product name (F626) - the shelves may be younger than the mark (the book got its
    ASIN, was replaced, or the mark is from a run with AUDIBLE_NAMED1451). Only with that switch a children's shelf stays refuted, unless the caller judges it anew itself (rejudged)."""
    m = {str(x) for x in (drops or {}).get(AUD1450_PREFIX + key) or ()}; L = (ladders.get('ladders') if isinstance(ladders, dict) else ladders) or []
    named = set(AUDIENCE_GENRES) - audience_unnamed(L) if m and any(L) else set()
    return m - (named - {'childrensaudiobooks'} if AUDIBLE_NAMED1451 and not rejudged else named)


def big_votes3101(votes):
    """F3101: (readers' votes for Fantasy, for Science Fiction) out of 'gva' ([[name, n], ...]) or 'gv' ({name: n}): the highest of the names of each."""
    out = {'fantasy': 0, 'sciencefiction': 0}
    for v in (votes.items() if isinstance(votes, dict) else votes or ()):
        try: k, n = genre_key(canonical_genre(str(v[0])) or str(v[0])), int(v[1] or 0)
        except (TypeError, ValueError, IndexError): continue
        if k in out: out[k] = max(out[k], n)
    return out['fantasy'], out['sciencefiction']


def fantasy3101(genres, votes):
    """F3101 ('The Wonderful Wizard of Oz': Audible files its drama only under 'Science Fiction > Adventure / Dramatizations / First Contact', the readers say Fantasy 8 : 2): five or more votes for Fantasy and four times those for Science Fiction, the book
    has Science Fiction and no Fantasy -> its genres with Fantasy in that place, without the sub-genres of Science Fiction; None = as it is. Stock 2026-12-28: of 972 books with such votes 967 have Fantasy, 3 both, 2 were wrong (Oz, the e-book 'The Lord of the Rings').
    NOT the other way round: 'The Gunslinger' and 'Dragonflight' have 5 : 0 and 7 : 0 for Science Fiction and are filed under Fantasy by Audible, their series too."""
    f, s = big_votes3101(votes); ks = [genre_key(g) for g in genres or [] if isinstance(g, str)]
    if f < 5 or f < 4 * max(1, s) or 'sciencefiction' not in ks or 'fantasy' in ks: return None
    return list(dict.fromkeys('Fantasy' if genre_key(g) == 'sciencefiction' else g for g in genres if isinstance(g, str) and genre_key(g) not in SF_SUBGENRES))


RE_SPEC3135 = re.compile(r"(?i)scien\w* ?fict|sci-?fi|\bsf\b|speculative|dystop|utop|apocal|cyber|\w*punk\b|alternat|time.?travel|parallel|future|futur|space|planet|alien|robot|android|artificial intel|clone|fantas|magic|supernat|paranorm|horror|ghost|vampir|myth|satir|allegor|invention|inventor|\b(?:mars|galax\w*|laborator\w*|experiments?)\b")


SF_ALSO3135 = {'alternatehistory', 'dystopian', 'postapocalyptic', 'steampunk', 'timetravel'}


def mystery3135(genres, votes, text=''):
    """F3135 ('The Moonstone' of 1868: Audible files it under 'Classics' and 'Science Fiction > Alternate History', the readers say Mystery 4, Classics 4): Science Fiction only from Audible's shelf, and a genre of the real world is what the readers name most
    (Mystery, Historical Fiction or Romance, three votes, five in all), none of their names and no word of title and description speaks of anything beyond it -> that genre in its place, the sub-genres of Science Fiction go; None = as it is.
    That the readers do not NAME a genre proves nothing: of 26 other audiobooks here with Science Fiction or Alternate History and five votes without it nearly all are right ('1984', 'Animal Farm', 'The Stand', 'Firestarter'). Fantasy and Horror have no such rule ('Dracula', 'Coraline', 'Sharp Objects')."""
    ks = [genre_key(g) for g in genres or [] if isinstance(g, str)]
    if 'sciencefiction' not in ks or 'fantasy' in ks or 'horror' in ks or 'litrpg' in ks or RE_SPEC3135.search(re.sub(r'<[^>]+>', ' ', str(text or ''))): return None
    n, all_ = {}, 0
    for v in (votes.items() if isinstance(votes, dict) else votes or ()):
        try: name, c = str(v[0]), int(v[1] or 0)
        except (TypeError, ValueError, IndexError): continue
        if c > 0 and RE_SPEC3135.search(name): return None
        g = canonical_genre(name) or name; n[g] = max(n.get(g, 0), c); all_ += max(c, 0)
    top = [g for g in ('Mystery', 'Historical Fiction', 'Romance') if n.get(g, 0) >= 3 and n[g] == max(n.values())]
    if len(top) != 1 or all_ < 5: return None
    return list(dict.fromkeys(top[0] if genre_key(g) == 'sciencefiction' else g for g in genres if isinstance(g, str) and genre_key(g) not in SF_SUBGENRES | SF_ALSO3135))


RE_BEYOND3259 = re.compile(r"(?i)dragon|fair(?:y|ies)|\bfae\b|witch|wizard|sorcer|warlock|\bel(?:f|ves|ven)\b|dwar[fv]|goblin|troll|giant|folk|legend|epic|epos|demon|devil|angel|\bgods?\b|goddess|deit|monster|creature|werewol|wolves|shape.?shift|unicorn|mermaid|spirit|afterlife|reincarn|surreal|weird|uncanny|strange|occult|superhero|super.?power|wonder|enchant|spell|curse|prophe|immortal|undead|zombie|imagin|\bquest|sword|mystic|miracle|gothic|"
                            r"drache|hexe|m[äa]rchen|\bsagen?\b|zauber|d[äa]mon|engel|g[öo]tter|geist|[üu]bernat|wunder|conte|f[ée]e|merveil|cuento|hada|fant|魔|幻|神|ファンタ")
# said of a story beyond the real world, in the readers' own words; wide on purpose: a word too many only leaves a book as it is


def other_kind3259(genres, votes, ladders):
    """F3259: an audiobook with Fantasy and no Science Fiction, where two voices speak against the Fantasy. -> its genres without it, None = as it is.
    1. 'The Moon Is a Harsh Mistress': Audible files it under 'Fantasy > Epic' AND 'Science Fiction > Adventure', the readers say Science Fiction 3 : 1 -> Science Fiction in that place.
    2. 'The Secret Garden': the readers use eight names and more, 15 votes and more, and not one of them speaks of anything beyond the real world. Few names prove nothing ('Dracula': Horror 28; a manga's 'Fiction').
    3. 'Musashi': Fantasy came from the file's tags; Audible names nothing of the kind, the book is Historical Fiction and the readers say so more often than Fantasy (one vote at most)."""
    ks = [genre_key(g) for g in genres or [] if isinstance(g, str)]
    if 'fantasy' not in ks or 'sciencefiction' in ks or 'litrpg' in ks: return None
    f, s = big_votes3101(votes); lads = [[str(x) for x in l] for l in ladders or () if isinstance(l, (list, tuple)) and l]; v = {}
    for x in (votes.items() if isinstance(votes, dict) else votes or ()):
        try: v[str(x[0])] = int(x[1] or 0)
        except (TypeError, ValueError, IndexError): continue
    less = lambda new=None: list(dict.fromkeys(new if new and genre_key(g) == 'fantasy' else g for g in genres if isinstance(g, str) and genre_key(g) not in FANTASY_SUBGENRES and (new or genre_key(g) != 'fantasy')))
    if s >= 3 and s >= 3 * f and any(l[:2] == ['Science Fiction & Fantasy', 'Science Fiction'] for l in lads): return less('Science Fiction')
    beyond = any(RE_SPEC3135.search(x) or RE_BEYOND3259.search(x) for x in v)
    hist = max((n for x, n in v.items() if genre_key(canonical_genre(x) or x) == 'historicalfiction'), default=0)
    if len(v) >= 8 and sum(v.values()) >= 15 and not beyond or lads and hist > f <= 1 and hist >= 2 and 'historicalfiction' in ks and not any(RE_SPEC3135.search(x) or 'Occult' in x for l in lads for x in l) and not any(RE_SPEC3135.search(x) for x in v if genre_key(x) != 'fantasy'):
        return less() or None
    return None


NO_LADDER3272 = 'noladder3259'  # beside NO_SHELF3259: Audible named nothing beyond the real world either when the Fantasy went


def shelf_back3272(genres, votes, ladders, marks):
    """F3272: does what F3259 refuted hold no longer? Only a voice FOR the Fantasy brings it back, never fewer votes or a missing answer: 'The Moon Is a Harsh Mistress' (Science Fiction in its place) when two readers and more say Fantasy and Science Fiction
    has not twice as many; the others when a reader names something beyond the real world and F3259 would not decide so today, or when Audible names such a category that it did not name then ('Musashi')."""
    lads = [[str(x) for x in l] for l in ladders or () if isinstance(l, (list, tuple)) and l]; f, s = big_votes3101(votes); beyond = any(RE_SPEC3135.search(x) for l in lads for x in l)
    if 'sciencefiction' in {genre_key(g) for g in genres or [] if isinstance(g, str)}: return f >= 2 and s < 2 * f
    if NO_LADDER3272 in marks and beyond: return True
    names = [str(x[0]) for x in (votes.items() if isinstance(votes, dict) else votes or ()) if x]
    return any(RE_SPEC3135.search(x) or RE_BEYOND3259.search(x) for x in names) and (beyond or f > 1) and other_kind3259([*(genres or []), 'Fantasy'], votes, ladders) is None


NO_SF3101 = {'sciencefiction'} | SF_SUBGENRES
SF_THEMES3102 = ('First Contact', 'Genetic Engineering', 'Space Exploration')  # Audible's categories under Science Fiction


def hcfix3101(drops, key):
    """The genre keys F476 / F3101 refuted for this book for good."""
    return {str(x) for x in (drops or {}).get(HCFIX_PREFIX + str(key)) or ()}


def no_sf3102(drops, key, genres=()):
    """F3102: Science Fiction is refuted for this book (F3101's mark) and it does not carry it (you may have put it back): the tags that came from Audible's categories below it are, too."""
    return 'sciencefiction' in hcfix3101(drops, key) and 'sciencefiction' not in {genre_key(g) for g in genres or () if isinstance(g, str)}


def series_drops1450(drops, key, ladders, rejudged=False):
    """genre_series_drops of the book without the audience marks that do not count any more (audience_marks1450); what another rule put there (F476) stays."""
    old = {str(x) for x in (drops or {}).get(AUD1450_PREFIX + key) or ()} - audience_marks1450(drops, key, ladders, rejudged)
    return set((drops or {}).get(key) or ()) - (old - set((drops or {}).get(HCFIX_PREFIX + key) or ()))


def audience_wrong1450(records, lads, votes, key_):
    """audience_judge1450 for the whole library, judged from Audible's fixed ladders, never from the genres the books carry: nothing flips. First the volumes with ladders of their own (AUDIBLE_NAMED1451 only), then
    the ones without. -> {book key: genre keys}"""
    by = defaultdict(list); au = {id(r): {author_key(a) for a in r.get('authors') or [] if isinstance(a, str) and a.strip()} for r in records}
    num_ = lambda r: [(series_key(s['name']), str(s['sequence']).strip(), strict1450(s['name'])) for s in r.get('series') or [] if s.get('name') and str(s.get('sequence') or '').strip()]  # an umbrella ('Star Wars') has no numbers: adult and teen novels of one author
    for r in records:
        for sk, q, n_ in num_(r): by[(r['lib'], sk)].append((r, q, n_))
    of = lambda r: lads.get(key_(r)) or []; out = {}
    for own_ in (True, False) if AUDIBLE_NAMED1451 else (False,):
        for r in records:
            L = of(r)
            if bool(L) != own_ or own_ and not shelves1450(L)[0]: continue
            told = lambda o: [l_ for l_ in of(o) if own_ or key_(o) not in out or GENRE_TOP.get(str((l_ or [''])[0] or '').strip()) != "Children's Audiobooks"]
            groups, same = [], []
            for sk, q, n_ in num_(r):
                groups.append({id(o): (told(o), me) for o, q2, n2 in by[(r['lib'], sk)] if o is not r and q2 != q and ((me := bool(au[id(r)] & au[id(o)])) or n2 == n_)})
                same += [of(o) for o, q2, _ in by[(r['lib'], sk)] if o is not r and q2 == q and au[id(r)] & au[id(o)]]
            if off := audience_judge1450(L, groups, (votes or {}).get(key_(r)), same): out[key_(r)] = off
    return out


RE_SHORT1167 = re.compile(r'(?i)short.?stor|antholog|collection|kurzgesch|erz(?:ä|ae)hlung|novella|stories|vignette')


RE_TALES1222 = re.compile(r'(?i)\btales\b|\bof the year\b|\bm(?:ä|ae)rchen')

RE_PIECES1222 = re.compile(r'(?i)\bomnibus|\bcollected\s+(?:works?|fiction|tales|writings)|\bshort(?:er)?\s+(?:fictions?|works?|pieces?)\b|\b(?:\d+|six|seven|eight|nine|ten|eleven|twelve|\w+teen|twenty)\s+(?:\w+\s+)?tales\b')  # a collection told without the word 'stories'


def long_novel1222(r, lads, votes, total):
    """F1222 ('Dragonsteel Prime', 'The Way of Kings Prime', 'Cul-de-Sac Carnage', 'Pushing Ice', 'Protector', 'The Darkest Road', 'Blood of Elves' stayed 'Short Stories': under five readers, no categories, or Audible's
    cross-listing 'Anthologies & Short Stories' beside the shelf of the novel). Two ways, each with nothing about stories in title, subtitle and text: fifteen hours and more, two or more readers, none of them names stories, and
    at most the one cross-listing; or fifteen hours, one whole number in a series and ten readers or more of whom at most a tenth name any. And ten hours with twenty readers, none for stories, no such shelf ('collection' in the
    text may then speak of the author's other books). 'The Best Horror of the Year, Volume 4' (two shelves) and 'The Book of Lost Tales' stay. -> bool"""
    hours = (r.get('duration') or 0) / 3600; short = lambda x: bool(RE_SHORT1167.search(str(x)))
    try: told = sum(int(v[1] or 0) for v in votes or [] if short(v[0]))
    except (TypeError, ValueError, IndexError): return False
    shelves = [l_ for l_ in lads or [] if isinstance(l_, list) and any(map(short, l_))]; name = f"{r.get('title')} {r.get('subtitle')}"
    text = re.sub(r'<[^>]+>', ' ', f"{name} {r.get('description')}")
    if short(name): return False
    if hours >= 10 and total >= 20 and not told and lads and not shelves: return True
    if hours < 15 or short(text) or RE_PIECES1222.search(text): return False
    if total >= 2 and not told and (not shelves or len(shelves) == 1 and len(lads) > 1 and str(shelves[0][-1]).strip() == 'Anthologies & Short Stories'): return True
    return total >= 10 and 10 * told <= total and any(re.fullmatch(r'[1-9]\d*', str(x.get('sequence') or '')) for x in r.get('series') or [])


def no_shorts1167(r, lads, votes):
    """F1167 ('Extinction', 'Homeland', 'Elantris', 'The Great Hunt' were 'Short Stories', from the genres of their files): a book of ten hours and more is a novel when Audible files it, but under no shelf of stories, five or more of
    Hardcover's readers name genres and none of them stories, and neither its title, subtitle nor text speaks of any ('The Chronicles of Pern', 9 h, is a collection). All 10 hits among 114 audiobooks with this genre read. Judged without the genre
    itself: nothing flips. -> bool"""
    try: total = sum(int(v[1] or 0) for v in votes or [])
    except (TypeError, ValueError, IndexError): return False
    if RE_TALES1222.search(f"{r.get('title')} {r.get('subtitle')}"): return False
    if long_novel1222(r, lads, votes, total): return True
    if total < 5 or not lads or (r.get('duration') or 0) < 36000 or any(RE_SHORT1167.search(str(n)) for l_ in lads if isinstance(l_, list) for n in l_) or any(RE_SHORT1167.search(str(v[0])) for v in votes): return False
    return not RE_SHORT1167.search(re.sub(r'<[^>]+>', ' ', f"{r.get('title')} {r.get('subtitle')} {r.get('description')}"))


RE_HIST1016, RE_FAN1016 = re.compile(r'(?i)histor(?!.*fantas)'), re.compile(r'(?i)fantas|magic|sorcer|dragon|paranormal|supernatural')
RE_MYS1016, MYS1016 = re.compile(r'(?i)thrill|suspens|crim|espion|\bspy\b|spies|myster|detect|police|noir|murder'), frozenset(('mystery', 'thriller', 'crimefiction', 'suspense', 'historicalmystery', 'historicalthriller'))
FAN1016 = frozenset(('fantasy', 'epicfantasy', 'historicalfantasy', 'militaryfantasy'))


def hist_fantasy1016(records, lads, votes, key):
    """F1016 (Conn Iggulden: 'Empire of Silver', 'The Field of Swords' under Audible's 'Fantasy > Epic', the other Emperor volumes got 'Fantasy' from two of Hardcover's readers): the author writes historical
    novels - Audible files at most a third of his books (four or more with categories) under Fantasy, and Hardcover's readers name history three times as often as fantasy over all of them (ten
    votes or more). Then a book whose own readers name history more often than fantasy is none, unless most other volumes of its series are fantasy at Audible ('The Winter King' of Cornwell).
    The readers of one book are too few to judge by ('The Secret Garden', 'Musashi', 'Cloud Atlas' stay). From Audible's categories and the votes only, so nothing flips. All 4,443 audiobooks read: Iggulden
    is the one author, 6 books. Mystery / Thriller / Crime Fiction with their historical forms go the same way when the readers name history ten times as often over all his books (twenty votes or more: then their
    silence says something) and at most once on this book: Iggulden's Emperor, Cornwell's 'Death of Kings', 'The Lords of the North', 'War Lord' - all hits. -> {key of the book: genre keys that go}"""
    out, au, sr = {}, defaultdict(dict), defaultdict(dict)
    fan = lambda r: any('Fantasy' in l_ for l_ in lads.get(key(r)) or [] if isinstance(l_, list))
    def cnt(r):
        h = f = y = 0
        for v in votes.get(key(r)) or []:
            try: g, n = str(v[0]), int(v[1] or 0)
            except (TypeError, ValueError, IndexError): continue
            mys = bool(RE_MYS1016.search(g)); h += n * bool(not mys and RE_HIST1016.search(g)); f += n * bool(RE_FAN1016.search(g)); y += n * mys
        return h, f, y
    for r in records:
        if not lads.get(key(r)): continue
        for a in {author_key(a) for a in r.get('authors') or [] if isinstance(a, str)} - {''}: au[a][key(r)] = r
        for s in r.get('series') or []: sr[series_key(s.get('name') or '')][key(r)] = r
    for a, rs in au.items():
        if len(rs) < 4: continue
        c = {k: cnt(r) for k, r in rs.items()}; h, f, y = (sum(x[i] for x in c.values()) for i in (0, 1, 2))
        if h >= 20 and h >= 10 * y:
            for k in rs:
                if c[k][0] > 2 * c[k][2] and c[k][2] <= 1: out.setdefault(k, set()).update(MYS1016)
        if 3 * sum(map(fan, rs.values())) > len(rs) or h < 10 or h < 3 * f: continue
        for k, r in rs.items():
            oth = [o for s in r.get('series') or [] for q, o in sr[series_key(s.get('name') or '')].items() if q != k]
            if c[k][0] > c[k][1] and not 2 * sum(map(fan, oth)) > len(oth): out.setdefault(k, set()).update(FAN1016)
    return out


HCFIX_PREFIX = 'hcfix|'  # F476: genre_series_drops entry of a book whose only Audible genre F464 replaced


_FICG674 = frozenset(genre_key(x) for x in ('Crime Fiction', 'Paranormal', 'Urban Fantasy', 'Epic Fantasy', 'Contemporary Romance', 'Suspense',
                                              'Short Stories', 'Fairy Tales', 'Dystopian', 'Space Opera', "Women's Fiction", 'Adventure'))


def series_genre_bad674(old, new, lads, r, ctx):
    """F674 (review300_g41 H3 / H4: B0F7GMNJKW 'The Dressage Puzzle' -> 'Home & Garden', B0F23G41NQ -> 'Sports & Outdoors', g42 Tetch ->
    'Religion & Spirituality; Sports & Outdoors', B0B9QGL6N5 memoir 'Judicial Systems' -> 'Classics'): the series step's result on a NEW book
    (added within NEW_BOOK_DAYS) is not written when it leaves only bare top-level roots of the book's own ladders where the book had a
    deeper genre, or when it adds 'Classics' / a fiction genre to a book whose own genres and ladders hold no fiction."""
    try:
        if (time.time() - float(r.get('added') or 0) / 1000) > float(ctx.get('new_book_days') or 30) * 86400: return False
    except (TypeError, ValueError): return False
    L = [l_ for l_ in ((lads.get('ladders') if isinstance(lads, dict) else lads) or []) if isinstance(l_, list) and l_]
    if not L or not isinstance(new, list) or not isinstance(old, list): return False
    roots_ = {genre_key(str(l_[0]).strip()) for l_ in L if len([x for x in l_ if str(x or '').strip()]) >= 2}
    gk_ = lambda g_: genre_key(g_) if isinstance(g_, str) else ''
    if new and all(gk_(g_) in roots_ for g_ in new) and any(gk_(g_) and gk_(g_) not in roots_ for g_ in old): return True
    fic_ = lambda g_: isinstance(g_, str) and gk_(g_) in (MAIN_GENRES | _FICG674) - {'poetry', 'humorous'}  # poems / humour: formats ('London Baby' verse)
    if not any(fic_(g_) for g_ in old) and not any(fiction_ladder646(l_) for l_ in L) and any(fic_(g_) for g_ in new if g_ not in old): return True
    # 'Classics' (an earlier step's drop: modern release / lone cross-listing) never comes back by the series on a book without fiction
    if not any(fic_(g_) for g_ in old) and any(gk_(g_) == 'classics' for g_ in new if g_ not in old) and not classics_own681(L, r, ctx): return True
    return False


def classics_standin681(old, new, lads):
    """F681 (real-import replay b35: Treasure Island, Siddhartha, Schachnovelle - Audible's only ladder 'Literature & Fiction > Classics'):
    the book step judged the book modern by the recording's year and wrote 'Literary Fiction' for the Classics ladder; when the series step
    brings 'Classics' back, that stand-in goes again - only when none of the book's own ladders names 'Literary Fiction' and 'Classics' is
    new here. Returns the new list, or None (nothing to do)."""
    gk_ = lambda g_: genre_key(g_) if isinstance(g_, str) else ''
    L = [l_ for l_ in ((lads.get('ladders') if isinstance(lads, dict) else lads) or []) if isinstance(l_, list) and l_]
    if not L or not isinstance(new, list) or not isinstance(old, list) or any(gk_(g_) == 'classics' for g_ in old): return None
    if 'classics' not in {gk_(g_) for g_ in new} or 'literaryfiction' not in {gk_(g_) for g_ in new}: return None
    if any(genre_key(str(x_).strip()) == 'literaryfiction' for l_ in L for x_ in l_): return None
    out_ = [g_ for g_ in new if gk_(g_) != 'literaryfiction']
    return out_ if out_ != new else None


def classics_own681(lads, r, ctx):
    """F681 (real-import replay b35: The Call of the Wild 1903, The Wind in the Willows, Kim, Jo's Boys, White Fang, The Jungle Book, Cold
    Comfort Farm lost 'Classics' - the book step judged it with the recording's year 2018 before Hardcover's first release was written, the
    series step's rebuild brought it back and F674 blocked that on a book whose genres were only 'Children's Audiobooks' / 'Animal Fiction'
    / 'Humorous'): 'Classics' coming back is no junk when the book's OWN Audible ladders file it under '... > Classics' and its year is
    known and before CLASSICS_CUTOFF (the series step's F87 / F646 check runs before this and drops a modern one)."""
    if not any(isinstance(l_, list) and l_ and genre_key(str(l_[-1]).strip()) == 'classics' for l_ in lads or []): return False
    y_ = str((r or {}).get('year') or '').strip()
    return bool(re.match(r'\d{4}', y_)) and not modern_book(y_)


WAS2345_PREFIX = 'was2345|'  # what F2345 took off a book and gave back: the book still counts as a carrier
SINGLE2345_PREFIX = 'single2345|'  # F2345: genre_series_drops entry, audiobooks and e-books (abs_ratings.user_dropped reads it: no step brings such a genre back)
_CRIME2345 = r'myster|thrill|crim|detect|polic|sleuth|espion|suspens|noir|hardboil|investigat|legal|serialkill|heist|terroris|forensic'
_SINGLE2345 = {  # genre -> (genres of one kind with it: such a one on another volume, or on this book as well, keeps it; the words of Hardcover's readers for it)
    'literaryfiction': (r'litera|classics', r'literary|classic'), 'humorous': (r'humo|satir|absurd|comed|parod', r'humo|comed|comic|satir|funn|parod'), 'romance': (r'roman', r'roman|love|liebe'),
    'mystery': (_CRIME2345, r'myster|crim|detect|murder|whodun|krimi'), 'thriller': (_CRIME2345, r'thrill|suspens|crim|espion|spy|spies'), 'crimefiction': (_CRIME2345, r'myster|thrill|crim|detect|krimi'), 'horror': (r'horror|gothic|occult|darkfantasy|supernatural|ghost|vampir', r'horror|goth|ghost|dark|creep'),
    'war': (r'war(?!lock)|milit', r'\bwar|milit|battle'), 'adventure': (r'adventur', r'adventur|action'), 'historicalfiction': (r'histor|mediev|renaiss|ancient|sagas|war(?!lock)', r'histor'),
    'dystopian': (r'dystop|apocal|cyberpunk', r'dystop|apocal'), 'postapocalyptic': (r'dystop|apocal', r'dystop|apocal')}
_NAME2345 = {genre_key(n): n for n in ('Literary Fiction', 'Humorous', 'Romance', 'Mystery', 'Thriller', 'Crime Fiction', 'Horror', 'War', 'Adventure', 'Historical Fiction', 'Dystopian', 'Post Apocalyptic')}
RE_VARIED2345 = re.compile(r'(?i)universe|\bworlds?\b|verse\b|collection|projects?\b|\b(?:tales|stories|novels|novellas|romane|short|standalones?|anthology|saga of|library of)\b')  # their volumes are different books


def single_genres2345(vols):
    """F2345 (owner 2026-12-26: 'Literary Fiction' on one volume of a fantasy series): a genre that exactly ONE volume of a series carries goes, also when Audible names it for the product (F626 yields here; children's / young adult genres have their own
    rules). vols: [{'k': book, 'series': [(name, number)], 'authors': set of keys, 'genres': set of genre keys, 'votes': readers' votes, 'free': may be changed}]; 'genres' holds what the book carries AND what this rule took off it before: so every run
    judges the same, and when a later volume brings the genre there are two carriers: both keep it, the first one gets it back (settle2345). Needed: four numbered volumes with genres, all by one author, three quarters of them sharing a genre with this one; no shared universe, collection or
    author's 'series'; a whole volume (no novella 2.5, no prequel 0). Kept: a genre of the same kind on another volume or on the book itself ('Mystery' beside 'Police Procedurals'), one Hardcover's readers name for this volume ('Red Country': Westerns) or its own description speaks of ('Leviathan Wakes': 'Detective Miller is looking for a girl');
    apart from 'Literary Fiction' readers must have spoken at all (three votes). Only the genres of _SINGLE2345: a missing LitRPG, Classics or Slice of Life on the other volumes is no proof against this one. Never the last genre. -> {book: genre keys}"""
    ser, out = defaultdict(list), {}
    for v in vols:
        for n, q in v['series']:
            if n and not umbrella_series692(n) and not RE_PUB_COLLECTION659.match(n): ser[series_key(n)].append((v, str(q or '').strip(), n))
    num = lambda q: bool(re.fullmatch(r'\d+(?:\.\d+)?', q)); proven = {}
    for sk, rows in ser.items():
        with_ = [(v, q) for v, q, _ in rows if v['genres']]; vs_ = {float(q) for _, q in with_ if num(q)}
        if len(vs_) < 4 or RE_VARIED2345.search(' | '.join({n for *_, n in rows})) or not (one := set.intersection(*(v['authors'] for v, _ in with_))) or any(series_key(a) == sk for a in one): continue
        for v, q in with_:
            if not v['free'] or not re.fullmatch(r'0*[1-9]\d*(?:\.0)?', q): continue
            sib = [(w, p) for w, p in with_ if w['k'] != v['k'] and not (num(p) and float(p) == float(q))]; ns_ = {float(p) for w, p in sib if num(p) and w['genres'] & v['genres']}
            if len(ns_) * 4 < (len(vs_) - 1) * 3: continue
            proven.setdefault(v['k'], (v, set()))[1].update(g for g in v['genres'] & set(_SINGLE2345) if not any(re.search(_SINGLE2345[g][0], x) for w, _ in sib for x in w['genres']))
    for k, (v, gs) in proven.items():
        if any(RE_VARIED2345.search(n or '') for n, q in v['series'] if q and not umbrella_series692(n)): continue
        near = [w for n, q in v['series'] if n and q for w, p, _ in ser.get(series_key(n)) or () if w['k'] != k and w['authors'] & v['authors'] and p != str(q)]; votes = [x for x in v.get('votes') or [] if isinstance(x, (list, tuple)) and len(x) > 1]
        try: said = sum(int(x[1] or 0) for x in votes)
        except (TypeError, ValueError): said = 0
        for g in sorted(gs):
            kind, word = _SINGLE2345[g]
            if any(re.search(kind, x) for w in near for x in w['genres']) or any(x != g and re.search(kind, x) for x in v['genres']) or g != 'literaryfiction' and said < 3 or any(re.search('(?i)' + word, str(x[0])) for x in votes) or g != 'literaryfiction' and re.search('(?i)' + word, v.get('text') or ''): continue
            out.setdefault(k, set()).add(g)
        if k in out and not any(x not in out[k] and x not in AUDIENCE_GENRES | KIDS845 | GENERIC_GENRES | FORMAT_GENRES and x not in PLACEHOLDER_GENRES643 for x in v['genres']): del out[k]
    return out


def single_row2345(k, series, authors, genres, drops, votes, free, text=''):
    """One book for single_genres2345, with the marks this rule set before (drops: genre_series_drops)."""
    return {'k': k, 'series': [(str(n or ''), q) for n, q in series], 'authors': {author_key(a) for a in authors if isinstance(a, str) and a.strip()}, 'votes': votes, 'free': free, 'text': re.sub(r'<[^>]+>', ' ', str(text or '')),
            'genres': {genre_key(canonical_genre(g) or g) for g in genres or [] if isinstance(g, str)} | {str(x) for p_ in (SINGLE2345_PREFIX, WAS2345_PREFIX) for x in (drops or {}).get(p_ + k) or ()}}


def settle2345(drops, k, off):
    """The entries of one book after the judgement (off: genre keys that go) -> ({entry: keys}, names of the genres that come back now). Given back once, in the run that lifts the mark; the note that the book had it stays, else the later volume would be
    the only carrier in the next run and lose it."""
    old, was = ({str(x) for x in (drops or {}).get(p + k) or ()} for p in (SINGLE2345_PREFIX, WAS2345_PREFIX)); back = old - set(off); was = (was | back) - set(off)
    return {p + k: sorted(v) for p, v in ((SINGLE2345_PREFIX, set(off)), (WAS2345_PREFIX, was)) if v}, [_NAME2345[g] for g in sorted(back) if g in _NAME2345]


def series_genre_fill(ctx, records):
    """Fewer than GENRE_MAX genres -> the genres most books of the same series have (user 2026-11-16: volumes of one series share their
    genres; Hardcover's votes are too thin). Never a generic genre, a main genre only for a book without one, no Manga / Graphic Novel next
    to Light Novel, lock_genres respected. Runs after the genre cleanup."""
    from collections import Counter
    abs_update, dry = ctx['abs_update'], ctx['dry_run']
    gmax = int(ctx.get('genre_max') or 6)
    # F659: a publisher's collection ('Very Short Introductions': Cosmology, Ecology ... got 'Philosophy' from the collection's majority) is no
    # series whose volumes share genres
    by_series = defaultdict(list)
    # F669 (review300_g31 #191 B0HHPN7DTZ: Felicia Jedlicka's alien romance 'Destiny Series' got 'LitRPG' from Yrsillar's 'Destiny Cycle' -
    # both normalise to 'destiny'; series_merge refuses the pair, 'no shared author'): a volume counts for another one only when they share
    # an author or carry the SAME series name (up to case / punctuation: shared worlds 'A Jack Ryan Novel', 'Pern' by several writers)
    snames669 = defaultdict(set)
    _strict669 = lambda n_: re.sub(r'[^a-z0-9]', '', fold_accents(str(n_ or '')).lower())
    for r in records:
        for x in r['series']:
            if x.get('name') and not RE_PUB_COLLECTION659.match(str(x['name'])) and not works_row3400(x['name'], r.get('authors')):
                by_series[(r['lib'], series_key(x['name']))].append(r); snames669[(id(r), series_key(x['name']))].add(_strict669(x['name']))
    auk950_, old950_, big950_ = {}, {}, {}  # F950: asked 900,000 times - authors, dates and ladders do not change in here
    def _auk669(r_):
        if (v_ := auk950_.get(id(r_))) is None: v_ = auk950_[id(r_)] = {author_key(a_) for a_ in r_.get('authors') or [] if isinstance(a_, str) and a_.strip()}
        return v_
    def is_old950(r_):
        try: return (time.time() - float(r_.get('added') or 0) / 1000) > float(ctx.get('new_book_days') or 30) * 86400
        except (TypeError, ValueError): return True
    def sib_ok669(r_, o_, sk_):
        # gated (library check 2026-12-13: 1 existing book would lose a genre - The Awakened Kingdom 'Young Adult' from Paolini's
        # 'The Inheritance Cycle'): only books added within NEW_BOOK_DAYS - existing books keep the old fill until the user decides
        # (NEW_RULES_LIBRARY does not switch this one on)
        if (old_ := old950_.get(id(r_))) is None: old_ = old950_[id(r_)] = is_old950(r_)
        if old_: return True
        return bool(_auk669(r_) & _auk669(o_)) or bool(snames669.get((id(r_), sk_), set()) & snames669.get((id(o_), sk_), set()))
    changed, orig = 0, {id(r): list(r['genres']) if isinstance(r.get('genres'), list) else None for r in records}
    lads_all = ctx.get('genre_ladders') or {}
    def named950(r_, big_):
        """big_named of the book's ladders"""
        k_ = (id(r_), big_)
        if k_ not in big950_: big950_[k_] = big_named(lads_all[key_(r_)], big_)
        return big950_[k_]
    # F667 (6): genres below a 'Language Learning' node of any ladder here (Slavic Languages, Hebrew, Danish ...) - never from the series
    _ll667 = ('Language Learning', 'Sprachen lernen', 'Fremdsprachen lernen')
    lang_keys667 = {genre_key(canonical_genre(str(n_).strip()) or str(n_).strip()) for v_ in (lads_all.values() if isinstance(lads_all, dict) else [])
                    for l_ in (v_.get('ladders') if isinstance(v_, dict) else v_) or [] if isinstance(l_, list) and any(str(x_).strip() in _ll667 for x_ in l_)
                    for i_, n_ in enumerate(l_) if i_ > 0 and any(str(x_).strip() in _ll667 for x_ in l_[:i_])}
    drops = ctx.get('genre_drops') if isinstance(ctx.get('genre_drops'), dict) else None
    key_ = lambda r: f"{r['lib']}_{r['id']}"
    # 1) Fantasy / Science Fiction against the series (genre loop 2026-11-16): a volume that has one of them although at most a third of
    # the other volumes are filed under it by Audible, and only on weak evidence (old data, no Audible data, or Audible names it without a
    # sub-category), loses it with its sub-genres ('Science Fiction' on Malice / The Wise Man's Fear / Drizzt, 'Fantasy' on All Systems
    # Red). Judged from Audible's static data only (counting current genres made volumes flip each other) and remembered for the book step.
    sdrops = {k: {str(x).lower() for x in v} for k, v in (ctx.get('user_genre_drops') or {}).items() if v}  # F128: removed by you - never filled again
    # F476 (pre-deploy review 2026-12-03): the F464 fix of the book step (Hardcover's main genre instead of Audible's odd only genre) is kept
    # under 'hcfix|<key>' - the series drops below are rebuilt every run, these marks stay and block the genre like your own drops
    hcfix_ = {k[len(HCFIX_PREFIX):]: list(v) for k, v in (ctx.get('genre_series_drops') or {}).items()
              if isinstance(k, str) and k.startswith(HCFIX_PREFIX) and isinstance(v, (list, tuple, set))}
    for r in records if ctx.get('genre_votes1167') and isinstance(lads_all, dict) else ():  # F3272: the refuted Fantasy comes back by itself
        if NO_SHELF3259 not in (mk_ := {str(x) for x in hcfix_.get(key_(r)) or ()}) or not isinstance(r.get('genres'), list) or r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'}: continue
        l_ = lads_all.get(key_(r)); l_ = (l_.get('ladders') if isinstance(l_, dict) else l_) or []
        if shelf_back3272(r['genres'], ctx['genre_votes1167'].get(key_(r)), l_, mk_):
            hcfix_[key_(r)] = sorted(mk_ - {'fantasy', 'occult', 'paranormal', 'supernatural', NO_SHELF3259, NO_LADDER3272} - FANTASY_SUBGENRES)
            if not hcfix_[key_(r)]: del hcfix_[key_(r)]
            if 'fantasy' not in {genre_key(g) for g in r['genres'] if isinstance(g, str)} | sdrops.get(key_(r), set()): r['genres'] = [*r['genres'][:1], 'Fantasy', *r['genres'][1:]][:max(gmax, 1)]
        elif l_ and NO_LADDER3272 not in mk_ and not any(RE_SPEC3135.search(str(x)) for l in l_ if isinstance(l, (list, tuple)) for x in l): hcfix_[key_(r)] = sorted(mk_ | {NO_LADDER3272})
    for k_, v_ in hcfix_.items(): sdrops.setdefault(k_, set()).update(str(x).lower() for x in v_)
    # F2680 ('Circe', 2026-12-25: +Mythology from Hardcover's readers, -Mythology a minute later, at every look): 'Classics' of a modern book went only after the rebuild below, which had put it in from Audible's categories and pushed the last genre
    # of a full list out. The book step never counts it (classics_modern646), so it is no place in the list here either. Not when nothing else would be left (F87)
    for r in records:
        if isinstance(r.get('genres'), list) and any(isinstance(g, str) and genre_key(g) != 'classics' and genre_key(g) not in PLACEHOLDER_GENRES643 for g in r['genres']) and not r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'} \
                and classics_modern646(r.get('year'), *((ctx.get('classics_years646') or {}).get(key_(r)) or (None, None))): sdrops.setdefault(key_(r), set()).add('classics')
    # F688 (live rerun 2026-12-15: Second Foundation 'Thriller' / 'Technothrillers', One Word Kill / Dispel Illusion 'Romance', The Lost World
    # 'Short Stories' - written by this step's rebuild from Audible's cross-listings before the book step's filters dropped them, then kept
    # as 'existing' genres by both steps): the book step's mark (xlist_gone688, new books) blocks those genres like a series drop - unless
    # most other volumes of the series carry them without such a mark (xl688_effective). The marks stay like the hcfix ones.
    xl688_ = {k[len(XL688_PREFIX):]: {str(x).lower() for x in v} for k, v in (ctx.get('genre_series_drops') or {}).items()
              if isinstance(k, str) and k.startswith(XL688_PREFIX) and isinstance(v, (list, tuple, set))}
    if xl688_:
        for r in records:
            if key_(r) not in xl688_: continue
            sib688_ = list({id(o): o for x in r['series'] if x.get('name') for o in by_series[(r['lib'], series_key(x['name']))]
                            if o is not r and sib_ok669(r, o, series_key(x['name']))}.values())
            eff_ = xl688_effective(xl688_[key_(r)], r, sib688_, xl688_)
            if eff_: sdrops.setdefault(key_(r), set()).update(eff_)

    m3400_ = ctx.get('mod')
    for r in records if m3400_ and callable(getattr(m3400_, 'genre_history1092', None)) else ():  # F3400: what such a row has lent goes again, but for what Audible's categories of the book say themselves
        if not isinstance(r.get('genres'), list) or not r['series'] or not all(works_row3400(x.get('name'), r.get('authors')) for x in r['series']) or r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'} \
                or 'genres' in ((getattr(m3400_, 'MANUAL_FIELDS', None) or {}).get(key_(r)) or {}) or callable(getattr(m3400_, 'yours981', None)) and m3400_.yours981(key_(r), 'genres', r['genres']): continue
        l_ = lads_all.get(key_(r)) if isinstance(lads_all, dict) else None; l_ = l_.get('ladders') if isinstance(l_, dict) else l_
        if not l_ or not (off_ := set(m3400_.genre_history1092(key_(r)).get('lent') or ()) - {genre_key(g) for g in rebuild_genres([], l_, 99, None) or () if isinstance(g, str)}): continue
        left_ = [g for g in r['genres'] if not (isinstance(g, str) and genre_key(g) in off_)]
        if any(isinstance(g, str) and canonical_genre(g) for g in left_): r['genres'] = left_
    lone984_, lad984_ = {}, {k_: (v_.get('ladders') if isinstance(v_, dict) else v_) for k_, v_ in lads_all.items()} if isinstance(lads_all, dict) and ctx.get('genre_votes984') else {}
    for r in records if lad984_ else ():  # F984, before anything is filled: judged on what the books carry now
        if not isinstance(r.get('genres'), list) or not lad984_.get(key_(r)) or r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'}: continue
        oth_ = list({id(o): o for x in r['series'] if x.get('name') for o in by_series[(r['lib'], series_key(x['name']))] if o is not r and lad984_.get(key_(o)) and _auk669(r) & _auk669(o)}.values())
        for o in (r, *oth_): o['_k984'] = key_(o)
        v_ = ctx['genre_votes984'].get(key_(r)) or [v for v in (ctx.get('genre_votes1167') or {}).get(key_(r)) or [] if isinstance(v, (list, tuple)) and len(v) > 1]
        if key_(r) not in ctx['genre_votes984'] and max((int(v[1] or 0) for v in v_), default=0) < 2: v_ = None  # F1245 ('Thud!' was 'Romance'): its own entry has only the sums, the e-book's the names; single votes say nothing
        gone_ = lone_genres984(r, oth_, lad984_, v_)
        if gone_ and (not r['genres'] or any(isinstance(g, str) and genre_key(g) not in gone_ and canonical_genre(g) for g in r['genres'])): lone984_[key_(r)] = gone_  # never its only genre
    o3259_ = None
    for r in records if ctx.get('genre_votes1167') else ():  # F3101; the mark (as F476's) keeps the rebuild and the book step from bringing Audible's category back
        if not isinstance(r.get('genres'), list) or r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'} \
                or not (f_ := fantasy3101(r['genres'], ctx['genre_votes1167'].get(key_(r))) or (o3259_ := other_kind3259(r['genres'], ctx['genre_votes1167'].get(key_(r)), lad984_.get(key_(r)))) or mystery3135(r['genres'], ctx['genre_votes1167'].get(key_(r)), f"{r.get('title')} {r.get('subtitle') or ''} {r.get('description') or ''}")): continue
        # not in a series Audible files under Science Fiction rather than Fantasy: series_check below would take the Fantasy off again and leave neither
        oth_ = list({id(o): o for x in r['series'] if x.get('name') for o in by_series[(r['lib'], series_key(x['name']))] if o is not r and key_(o) in lads_all and sib_ok669(r, o, series_key(x['name']))}.values())
        if f_ is o3259_ and any(any(genre_key(g) == 'fantasy' for g in o.get('genres') or [] if isinstance(g, str)) for o in oth_): continue  # F3259: a row stays one kind ('Dragonsong')
        if f_ is not o3259_ and sum(1 for o in oth_ if named950(o, 'sciencefiction')) > sum(1 for o in oth_ if named950(o, 'fantasy')): continue
        mod_ = ctx.get('mod')
        if 'genres' in ((getattr(mod_, 'MANUAL_FIELDS', None) or {}).get(key_(r)) or {}) or mod_ and callable(getattr(mod_, 'yours981', None)) and mod_.yours981(key_(r), 'genres', r['genres']) or f_ is not o3259_ and {genre_key(g) for g in f_} - {genre_key(g) for g in r['genres'] if isinstance(g, str)} & set((ctx.get('genre_drops') or {}).get(key_(r)) or ()): continue
        if f_ is o3259_ and {genre_key(g) for g in f_} & sdrops.get(key_(r), set()): continue  # yours; 'genre_drops' only says that the book step chose Audible's other shelf ('The Moon Is a Harsh Mistress')
        off_ = ({'fantasy', 'occult', 'paranormal', 'supernatural', NO_SHELF3259} | FANTASY_SUBGENRES if f_ is o3259_ else NO_SF3101) | {genre_key(g) for g in r['genres'] if isinstance(g, str)} - {genre_key(g) for g in f_}
        if f_ is o3259_ and 'sciencefiction' not in {genre_key(g) for g in f_}: off_ |= {genre_key(g) for g in rebuild_genres([], lad984_.get(key_(r)) or [], 99, off_) if isinstance(g, str)} - {genre_key(g) for g in f_}  # nothing moves up into the free place: 'A Prayer for Owen Meany' got 'Occult'
        r['genres'] = f_; hcfix_[key_(r)] = sorted({str(x) for x in hcfix_.get(key_(r)) or ()} | off_); sdrops.setdefault(key_(r), set()).update(off_)
    # F1450: an audience genre that is proven wrong goes, and the mark keeps every step from bringing it back. Your own values, locks and decisions win
    aud1450_ = audience_wrong1450(records, {k_: (v_.get('ladders') if isinstance(v_, dict) else v_) for k_, v_ in lads_all.items()} if isinstance(lads_all, dict) else {}, ctx.get('genre_votes1167') or ctx.get('genre_votes984'), key_)
    for r in records if aud1450_ else ():
        if not (off_ := aud1450_.get(key_(r))): continue
        mod_ = ctx.get('mod'); kid_ = 'childrensaudiobooks' in off_
        if not isinstance(r.get('genres'), list) or r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'} or 'genres' in ((getattr(mod_, 'MANUAL_FIELDS', None) or {}).get(key_(r)) or {}) \
                or mod_ and callable(getattr(mod_, 'yours981', None)) and mod_.yours981(key_(r), 'genres', r['genres']) \
                or any((ctx.get('decisions') or {}).get(f"outlier|{r['lib']}|{r['id']}|{g_}", {}).get('action') == 'keep' for g_ in off_): del aud1450_[key_(r)]; continue
        gone_ = off_ | (KIDS845 if kid_ else set())
        left_ = [g for g in r['genres'] if not (isinstance(g, str) and genre_key(g) in gone_)]
        if r['genres'] and not left_: del aud1450_[key_(r)]; continue  # never its only genre
        r['genres'] = left_; sdrops.setdefault(key_(r), set()).update(off_)
    hist1016_ = hist_fantasy1016(records, lad984_, ctx['genre_votes984'], key_) if lad984_ else {}
    for r in records:
        if (g_ := hist1016_.get(key_(r))) and isinstance(r.get('genres'), list) and not r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'} and any(isinstance(g, str) and genre_key(g) not in g_ and canonical_genre(g) for g in r['genres']): lone984_[key_(r)] = lone984_.get(key_(r), set()) | g_
    for r in records if lad984_ else ():  # F1167
        if not isinstance(r.get('genres'), list) or r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'} or not any(isinstance(g, str) and genre_key(g) not in ('shortstories', 'anthologiesshortstories') and canonical_genre(g) for g in r['genres']): continue
        if no_shorts1167(r, lad984_.get(key_(r)), (ctx.get('genre_votes1167') or ctx['genre_votes984']).get(key_(r))): lone984_[key_(r)] = lone984_.get(key_(r), set()) | {'shortstories', 'anthologiesshortstories'}
    # F2345: a genre only one volume carries
    s2345_, mod_, gd_, e2345_ = {}, ctx.get('mod'), dict(ctx.get('genre_series_drops') or {}), {}; ks_ = {key_(r) for r in records}; judged_ = bool(ctx.get('genre_votes1167'))
    try:
        no_ = lambda r: r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'} or 'genres' in ((getattr(mod_, 'MANUAL_FIELDS', None) or {}).get(key_(r)) or {}) or mod_ and callable(getattr(mod_, 'yours981', None)) and mod_.yours981(key_(r), 'genres', r['genres'])
        for l_ in {r['lib'] for r in records} if judged_ else ():
            if mod_ and callable(getattr(mod_, 'library_fiction756', None)) and not mod_.library_fiction756(l_): continue  # volumes of a non-fiction series have different subjects
            s2345_.update(single_genres2345([single_row2345(key_(r), [(x.get('name'), x.get('sequence')) for x in r['series']], r.get('authors') or [], r['genres'], gd_, ctx['genre_votes1167'].get(key_(r)), not no_(r), r.get('description')) for r in records if r['lib'] == l_ and isinstance(r.get('genres'), list)]))
    except Exception as e: logging.warning(f"   🏷️ Genres of single volumes: failed ({type(e).__name__}: {e})"); judged_ = False
    e2345_.update({k_: v_ for k_, v_ in gd_.items() if str(k_).startswith((SINGLE2345_PREFIX, WAS2345_PREFIX)) and (not judged_ or k_.split('|', 1)[1] not in ks_)})  # the e-books' entries (ebook_meta.genre_pass985); a run without Hardcover's votes judges nothing
    for r in records:
        gone_, back_ = s2345_.get(key_(r)) or set(), []
        if judged_:
            new_, back_ = settle2345(gd_, key_(r), gone_); e2345_.update(new_)
        else: gone_ = set(gd_.get(SINGLE2345_PREFIX + key_(r)) or ())
        if gone_: sdrops.setdefault(key_(r), set()).update(gone_)
        if not (gone_ or back_) or not isinstance(r.get('genres'), list) or r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'}: continue
        have_ = {genre_key(g) for g in r['genres'] if isinstance(g, str)}; left_ = [g for g in r['genres'] if not (isinstance(g, str) and genre_key(g) in gone_)]
        left_ += [n for n in back_ if genre_key(n) not in have_ | sdrops.get(key_(r), set())][:max(0, gmax - len(left_))]
        if left_: r['genres'] = left_
    for r in records:
        if gone_ := lone984_.get(key_(r)):
            sdrops.setdefault(key_(r), set()).update(gone_)
            if isinstance(r.get('genres'), list) and not r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'} and (left_ := [g for g in r['genres'] if not (isinstance(g, str) and genre_key(g) in gone_)]):
                if 'historicalthriller' in hist1016_.get(key_(r), ()) and any(isinstance(g, str) and genre_key(g) in ('historicalthriller', 'historicalmystery') for g in r['genres']) and not any(isinstance(g, str) and genre_key(g) == 'historicalfiction' for g in left_):
                    left_ = ['Historical Fiction', *left_]  # F1016: 'Historical Thriller' on 'War Lord' was its only word for history
                r['genres'] = left_

    def series_check():
        """returns True when it removed something (re-run after each fill round: a book that just got 'LitRPG' from its series judges
        its 'Science Fiction > Post-Apocalyptic' as a LitRPG stand-in now - Saviors needed a second run before)"""
        moved_ = False
        for (_, sk_), grp in by_series.items():
            grp = list({id(o): o for o in grp}.values())
            if len(grp) < 3: continue
            big1044_ = [o for o in grp if key_(o) in lads_all and (named950(o, 'fantasy') or named950(o, 'sciencefiction'))]  # F1044: the same for every volume of the series
            if len(big1044_) < 2: continue
            for big, subs in (('fantasy', FANTASY_SUBGENRES), ('sciencefiction', SF_SUBGENRES)):
                for r in grp:
                    if not isinstance(r.get('genres'), list) or r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'}: continue
                    if big == 'fantasy' and no_sf3102({HCFIX_PREFIX + key_(r): hcfix_.get(key_(r))}, key_(r), r['genres']): continue  # F3101: the series grew since; it would have neither
                    if key_(r) not in lads_all: continue  # 2026-11-17: Audible's ladders of this book unknown -> nothing removed (partial runs flipped books)
                    # only volumes Audible files under Fantasy or Science Fiction at all count (German Eragon: only the umbrella category)
                    oth = [o for o in big1044_ if o is not r and sib_ok669(r, o, sk_)]
                    lit_ = 'litrpg' in {genre_key(g) for g in r['genres'] if isinstance(g, str)}
                    if len(oth) < 2 or sum(1 for o in oth if named950(o, big)) / len(oth) > 1 / 3 or big_evidence(lads_all.get(key_(r)), big, lit_): continue
                    other_big = 'sciencefiction' if big == 'fantasy' else 'fantasy'
                    if other_big not in {genre_key(g) for g in r['genres'] if isinstance(g, str)} and big_named(lads_all.get(key_(r)), big):
                        # log check 2026-11-16: never the LAST of the two when Audible names it (Mitosis, Sword Art Online 9/10 had neither).
                        # 2026-11-17: Audible names BOTH and the series says the other one ('The Toll' was left with Fantasy only in the
                        # Science Fiction series Arc of a Scythe) -> swapped, not removed
                        if big_named(lads_all.get(key_(r)), other_big):
                            name_ = 'Science Fiction' if other_big == 'sciencefiction' else 'Fantasy'
                            new_ = list(dict.fromkeys(name_ if (isinstance(g, str) and genre_key(g) == big) else g for g in r['genres']
                                                      if not (isinstance(g, str) and genre_key(g) in subs)))
                            drop_ = set(sdrops.get(key_(r)) or ()) | {big} | subs
                            # only when the rebuild from Audible's ladders keeps the swapped genre (Sword Art Online: Audible's 'Science
                            # Fiction' is only a LitRPG stand-in - the rebuild drops it again and the book would have neither)
                            if other_big in {genre_key(g) for g in rebuild_genres(new_, lads_all[key_(r)], gmax, drop_, (ctx.get('genre_hc') or {}).get(key_(r)), GO.names_of(r))
                                             if isinstance(g, str)}:
                                sdrops[key_(r)] = drop_
                                if new_ != r['genres']: r['genres'] = new_; moved_ = True
                        continue
                    sdrops.setdefault(key_(r), set()).update({big} | subs)
                    new_ = [g for g in r['genres'] if not (isinstance(g, str) and genre_key(g) in sdrops[key_(r)])]
                    if new_ and new_ != r['genres']: r['genres'] = new_; moved_ = True  # never leave a book without any genre
        # 'Classics' from old data that the series does not share (the LitRPG Castle of the Noobs): gone when Audible does not name it for
        # this book and at most a third of the other volumes with real genres have it (only ever removes - cannot flip)
        for (_, sk_), grp in by_series.items():
            grp = list({id(o): o for o in grp}.values())
            if len(grp) < 3: continue
            for r in grp:
                if not isinstance(r.get('genres'), list) or r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'}: continue
                if key_(r) not in lads_all: continue  # 2026-11-17: unknown whether Audible names 'Classics' for it -> kept
                if not any(isinstance(g, str) and genre_key(g) == 'classics' for g in r['genres']): continue  # F1044: nothing to judge (see below)
                oth = [o for o in grp if o is not r and isinstance(o.get('genres'), list) and sib_ok669(r, o, sk_)
                       and any(isinstance(x, str) and canonical_genre(x) == x for x in o['genres'])]  # volumes with real genres only
                if len(oth) < 2: continue
                for g in list(r['genres']):
                    k = genre_key(g) if isinstance(g, str) else ''
                    # only 'Classics' (junk from old data on LitRPG / modern series); Romance, Mystery, Thriller ... vary inside a series
                    # (Discworld's City Watch novels are mysteries) - the series majority is no measure for them
                    if k != 'classics' or big_named(lads_all.get(key_(r)), k): continue
                    if sum(1 for o in oth if k in {genre_key(x) for x in o['genres'] if isinstance(x, str)}) / max(1, len(oth)) > 1 / 3: continue
                    new_ = [x for x in r['genres'] if x != g]
                    if new_: r['genres'] = new_; sdrops.setdefault(key_(r), set()).add(k); moved_ = True
        if isinstance(ctx.get('genre_series_drops'), dict):
            ctx['genre_series_drops'].clear(); ctx['genre_series_drops'].update({k: sorted(v) for k, v in sdrops.items()})
            ctx['genre_series_drops'].update({HCFIX_PREFIX + k: sorted(v) for k, v in hcfix_.items()})  # F476: the marks stay
            ctx['genre_series_drops'].update({XL688_PREFIX + k: sorted(v) for k, v in xl688_.items()})  # F688: the marks stay
            ctx['genre_series_drops'].update({LONE984_PREFIX + k: sorted(v) for k, v in lone984_.items()})  # F984
            ctx['genre_series_drops'].update({AUD1450_PREFIX + k: sorted(v) for k, v in aud1450_.items()})  # F1450
            ctx['genre_series_drops'].update(e2345_)  # F2345
        return moved_

    series_check()

    def fill_one(r):
        """2) up to GENRE_MAX from the genres most other volumes of the series have."""
        if not isinstance(r.get('genres'), list) or len(r['genres']) >= gmax or r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'}: return False
        sib = {id(o): o for x in r['series'] if x.get('name') for o in by_series[(r['lib'], series_key(x['name']))]
               if o is not r and sib_ok669(r, o, series_key(x['name']))}  # F669
        if len(sib) < 2: return False
        cnt = Counter(genre_key(g) for o in sib.values() for g in dict.fromkeys(o['genres']) if isinstance(g, str))
        names = {}
        for o in sib.values():
            for g in o['genres']:
                if isinstance(g, str): names.setdefault(genre_key(g), g)
        have = {genre_key(g) for g in r['genres'] if isinstance(g, str)}
        blocked = set((ctx.get('genre_drops') or {}).get(key_(r)) or ()) | sdrops.get(key_(r), set())
        hv_ = (ctx.get('genre_hc') or {}).get(key_(r)) if isinstance(ctx.get('genre_hc'), dict) else None
        hv_ = hv_ if isinstance(hv_, dict) else {}
        has_main = bool(have & MAIN_GENRES)
        # a book with no real genre at all ('Literature & Fiction' only: Audible has nothing better) takes them from ONE other volume too
        need = 1 if not any(isinstance(g, str) and canonical_genre(g) == g for g in r['genres']) else max(2, (len(sib) + 1) // 2)
        # F643 (corpus test 2026-12-11): a placeholder ('Audiobook' of siblings Audible gave no genre - Great Expectations, Capri 2.5) is no
        # series genre; the genre cleanup removed it again in the next run (ping-pong)
        add = []
        for k, n in cnt.most_common():
            if len(r['genres']) + len(add) >= gmax: break
            # F422 (user 2026-12-03): LitRPG / Light Novel also from ONE other volume when Hardcover's readers vote it once for this book
            hint1_ = k in HINT_KEYS and n >= 1 and str(hv_.get(HINT_KEYS[k]) or 0).isdigit() and int(hv_.get(HINT_KEYS[k]) or 0) >= 1
            if (n < need and not hint1_) or k in have or k in blocked or k in GENERIC_GENRES or k in PLACEHOLDER_GENRES643 or theme_tag(names[k]): continue
            if canonical_genre(names[k]) is None or genre_key(canonical_genre(names[k])) != k: continue  # only clean genres
            if k in ('fantasy', 'sciencefiction') and have & {'fantasy', 'sciencefiction'}: continue  # never Fantasy <-> Science Fiction
            # F1450 ('Iron Fist', only 'Star Wars Audiobook' of its own, took "Children's Audiobooks" from ONE of seven volumes): an audience needs most of them, also for a book without any genre
            if k in AUDIENCE_GENRES and n < max(2, (len(sib) + 1) // 2): continue
            # F366 (parallel review round 18): an AUDIENCE is no series majority - 'Young Adult' from old file tags of Wayfarers 2/3 went to
            # 1 and 4 (188 adult books): only when this book's own Audible ladders name that audience (or it has none)
            if k in AUDIENCE_GENRES and (lads_ := lads_all.get(key_(r)) if isinstance(lads_all, dict) else None):
                top_ = dict(GENRE_TOP, **{'Jugendliche & Heranwachsende': 'Young Adult', 'Kinder-Hörbücher': "Children's Audiobooks"})  # F367: German roots
                if not any(k == genre_key(top_.get(str((l_ or [''])[0]).strip(), '')) for l_ in lads_ if l_): continue
            # a further main genre only for a book that had no real genre (Audible gave none, so the book step keeps it); otherwise the
            # book step would drop a main genre Audible does not name and this step would add it again (ping-pong)
            # Fantasy / Science Fiction may come from the series when the book has neither (Kingkiller novella with only 'Humorous'):
            # the book step only drops an existing Fantasy for real science fiction on Audible, so this does not flip
            big_ok = k in ('fantasy', 'sciencefiction') and not have & {'fantasy', 'sciencefiction'}
            if k in MAIN_GENRES and has_main and need != 1 and not big_ok: continue
            if k in FORMAT_GENRES and 'lightnovel' in have: continue
            if k in KIDS845 and 'litrpg' in have: continue  # F845: abs_update refuses it, the step would report it in every run
            if k == 'epic' and 'epicfantasy' in have: continue
            # F377 (parallel review round 25): the F301 / F368 rules here too - 'Historical' next to Historical Fiction was removed by the
            # cleanup and added back by this fill in every run (13 books)
            if k == 'historical' and have & {'historicalfiction', 'historicalfantasy', 'historicalromance', 'historicalmystery', 'historicalthriller'}: continue
            if k == 'military' and have & {'militaryfantasy', 'militarysciencefiction'}: continue
            if (k in SF_SUBGENRES and 'sciencefiction' not in have) or (k in FANTASY_SUBGENRES and 'fantasy' not in have): continue  # sub-genre needs its main
            # F375 (parallel review round 24): a FORMAT of single volumes ('Short Stories' from two novella siblings went onto 8 full novels -
            # Jade War) never comes from the series; and a book whose own Audible ladders name a fantasy sub-genre takes no further one from the
            # series ('Epic Fantasy' on 20 Urban Fantasy books - Monster Hunter, Alex Verus)
            if k in ('shortstories', 'anthologies', 'anthologiesshortstories'): continue
            if k == 'history' and not history_ok646(lads_all.get(key_(r)) if isinstance(lads_all, dict) else None): continue  # F646
            if not single_step_ok(names[k], have): continue  # F470: the same shelves / topics as the book step (Sagas on Darkhand from its series)
            own_l_ = [l_ for l_ in (lads_all.get(key_(r)) or [] if isinstance(lads_all, dict) else []) if isinstance(l_, list) and l_
                      and 'Fantasy' in [str(x_).strip() for x_ in l_] and str(l_[-1]).strip() not in ('Zeitgenössische Fantasy',)]
            if k in FANTASY_SUBGENRES and any(genre_key(canonical_genre(str(l_[-1]).strip()) or '') in FANTASY_SUBGENRES - {'fairytales'}
                                              for l_ in own_l_): continue  # F376: only a real 'Fantasy > X' ladder
            # F381 (review round 27): 'Epic' / 'High Fantasy' from the series also not when the book's own ladders name another fantasy
            # sub-genre IN CONTEXT ('Paranormal & Urban > Contemporary' = Contemporary Fantasy: Making Money, Monster Hunter Nemesis). Not counted:
            # Audible's catch-all 'Fantasy > Epic' and the romance placement 'Romance > Fantasy' (pre-deploy review: blocked Military / S&S adds)
            if k in ('epicfantasy', 'highfantasy') and any(genre_key(ladder_leaf_genre(l_) or '') in FANTASY_SUBGENRES - {'fairytales', 'fantasyromance', 'epicfantasy', 'highfantasy'}
                                                           for l_ in own_l_): continue
            # F667 (6) (review300_g28 #31 / #238: Czech / Slovak word lists got 'Southeast Asian Languages' from Thai / Vietnamese volumes of
            # the multi-language series 'Ich höre zu. Ich wiederhole. Ich spreche.'): a language genre is never taken from the series
            if k in lang_keys667: continue
            add.append(names[k]); have.add(k); has_main = has_main or k in MAIN_GENRES
        if not add: return False
        new_ = r['genres'] + add
        if need == 1: new_ = [g for g in new_ if not (isinstance(g, str) and canonical_genre(g) is None)]  # umbrella goes once real genres are there
        # F643 (Capri 2.5: 'Audiobook' + the series' Romance): a placeholder goes once real genres are there (the genre cleanup runs before this step)
        new_ = [g for g in new_ if not (isinstance(g, str) and genre_key(g) in PLACEHOLDER_GENRES643)] or new_
        if {'epic', 'epicfantasy'} <= {genre_key(g) for g in new_ if isinstance(g, str)}: new_ = [g for g in new_ if not (isinstance(g, str) and genre_key(g) == 'epic')]
        r['genres'] = new_
        return True

    reb950_ = {}  # F950: (book, its genres, its drops) -> what the rebuild makes of them; from the second round on nearly every book is as before
    for _round in range(5):  # 2) fill, 3) the book step's Audible rules on what changed - until nothing moves (all in ONE run)
        moved = False
        for r in records:
            moved = fill_one(r) or moved
        moved = series_check() or moved
        for r in records:
            o, k_ = orig.get(id(r)), key_(r)
            # F176 (parallel review 2026-12-02): this loop rebuilt the genres of books with lock_genres / lock_all / lock_metadata too
            if o is None or k_ not in lads_all or (r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'}): continue
            hc_ = (ctx.get('genre_hc') or {}).get(k_)
            sig_ = (id(r), tuple(r['genres']), frozenset(sdrops.get(k_) or ())) if all(isinstance(g, str) for g in r['genres']) else None
            if sig_ and sig_ in reb950_: new_ = list(reb950_[sig_])  # its drops are noted already
            else:
                new_ = rebuild_genres(r['genres'], lads_all[k_], gmax, sdrops.get(k_), hc_, GO.names_of(r))
                if drops is not None:
                    dr_ = genres_from_audible(lads_all[k_], new_, hc_)[2]
                    if dr_: drops[k_] = sorted(set(drops.get(k_) or ()) | dr_)
                if sig_: reb950_[sig_] = list(new_ or ())
            if new_ and new_ != r['genres']: r['genres'] = new_; moved = True  # F176: never an empty genre list
        if not moved: break
    # user 2026-11-30 (F87): 'Classics' only on books first published before 2000 - also for books without Audible ladders; remembered in
    # the series drops so the book step does not add it back (never a book without any genre)
    for r in records:
        if not isinstance(r.get('genres'), list) or (r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'}) or not classics_modern646(r.get('year'), *((ctx.get('classics_years646') or {}).get(key_(r)) or (None, None))): continue  # F646
        new_ = [g for g in r['genres'] if not (isinstance(g, str) and genre_key(g) == 'classics')]
        if new_ and new_ != r['genres']: r['genres'] = new_
        if new_: sdrops.setdefault(key_(r), set()).add('classics')
    if isinstance(ctx.get('genre_series_drops'), dict): ctx['genre_series_drops'].update({k: sorted(v) for k, v in sdrops.items()})
    for r in records:
        o = orig.get(id(r))
        if r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'}: continue  # F176: safety net
        if o is not None and r['genres'] != o and (c681_ := classics_standin681(o, r['genres'], lads_all.get(key_(r)) if isinstance(lads_all, dict) else None)) is not None:
            r['genres'] = c681_  # F681
        if o is not None and r['genres'] != o and series_genre_bad674(o, r['genres'], lads_all.get(key_(r)) if isinstance(lads_all, dict) else None, r, ctx):
            r['genres'] = list(o); continue  # F674
        if o is not None and r['genres'] != o and callable(ctx.get('genre_blocked')):
            # F953: abs_update refuses these names (F756) - 'Undivided': +Difficult Discussions was reported in every run and never written
            r['genres'] = [g for g in r['genres'] if g in o or not ctx['genre_blocked'](g, r.get('lib'))] or list(o)
        if o is not None and r['genres'] != o and r['genres'] and sorted(map(str, r['genres'])) != sorted(map(str, o)) and abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'genres': r['genres']}, {'genres': o}, 'genre_series'):  # F362: not for the order alone
            changed += 1
            add_l, gone_l = [g for g in r['genres'] if g not in o], [g for g in o if g not in r['genres']]
            logging.info(f"   🏷️ GENRES{' (DRY_RUN)' if dry else ''}: '{r['title']}': {' '.join(['+' + g for g in add_l] + ['-' + g for g in gone_l])} (series / Audible check)")
    return changed


# F646 (corpus review 2026-12-11: Sword of Destiny got 'Polish literature' from its library siblings via the series fill): '<origin>
# literature' (Polish, British, Asian, Swedish ... - a file tag / old ABS match) says where a book comes from, not what it is - like the
# '-' entries German / Japanese literature. Kinds stay: Classic, Juvenile, Erotic, Children's literature.
ORIGIN_LIT646 = re.compile(r"(?i)^\s*(?!(?:classic|classical|juvenile|erotic|children)\b)[^\W\d_][\w-]*\s+literat(?:ure|ur)\s*$")


RE_SHOP_GENRE692 = re.compile(r"(?i)^\S.*\s+(?:audio\s*books?|audiobooks?|hörbücher|hörbuch|hoerbuch)$")


def canonical_genre(g):
    """One name for a genre ('Humor' / 'comedy' -> 'Humorous', 'Action & Adventure' -> 'Adventure'); None = no genre ('adult', umbrella
    categories like 'Science Fiction & Fantasy', themes - see theme_tag)."""
    k = genre_key(g)
    if k in _THEME_KEYS: return None
    # F692 (live import B07FTDBKGZ 'Star Wars Audiobook' from the file tag): '<anything> Audiobook(s)' is a shop shelf, a listed franchise
    # name ('Star Wars') a brand - never a genre
    # ("Children's Audiobooks" is Audible's own category: a known name stays)
    if isinstance(g, str) and k not in _GENRE_CANON and k not in _GENRE_SYN_KEYS and (
            (RE_SHOP_GENRE692.match(g.strip()) and not re.match(r"(?i)(?:children|kids|teen|young adult|kinder|jugend)", g.strip()))
            or _f692_clean(g).lower() in {h.lower() for h in umbrella_cfg692()[1]}): return None
    c = _GENRE_CANON.get(k)
    if c == '-': return None
    if c is None and isinstance(g, str) and ORIGIN_LIT646.match(g): return None  # F646: origin names ('Polish literature') are no genres
    return c or _GENRE_SYN_KEYS.get(k) or g


def theme_tag(g):
    """'Dragons & Mythical Creatures' -> 'Dragons', 'Magic' -> 'Magic' (a theme: no genre), else None."""
    return _THEME_KEYS.get(genre_key(g))


NO_THEME_TAGS = {'Magic'}  # F425 (user 2026-12-03): no tag any more - removed everywhere and never set again (still no genre)


def tag_theme(g):
    """F425: the theme TAG a genre / category name gives - theme_tag() without the themes that are no tags any more ('Magic')."""
    t = theme_tag(g)
    return None if t in NO_THEME_TAGS else t


_CB_STOP = {'the', 'a', 'an', 'of', 'and', 'series', 'saga', 'trilogy', 'cycle', 'novels', 'novel', 'books', 'book', 'chronicles', 'pre', 'era',
            'order', 'publication', 'chronological', 'light'}


def covered_by_series(name, seq, series):
    """The name is a SHORTER name of a series the book already has with the same number: all its words are in that one name
    ('Apocalypse Bringer Mynoghra' #4 / 'Apocalypse Bringer Mynoghra: World Conquest ...' #4, 'Wax and Wayne' #1 / 'Mistborn, Era 2:
    Wax & Wayne' #1, 'Pern Novels [publication order]' #5 / 'Pern' #5). Series loop 2026-11-15: added per book, removed again by the
    series task every run. A LONGER name ('Discworld: Tiffany Aching' next to 'Tiffany Aching') is still added: drop_duplicate_series
    then keeps the longer one for the whole series."""
    w = lambda n: {x for x in re.sub(r"[^a-z0-9\s]", ' ', fold_accents((n or '').lower()).replace("'", '').replace('&', ' and ')).split() if x not in _CB_STOP}
    num = lambda q: float(q) if re.fullmatch(r'\d+(?:\.\d+)?', str(q or '').strip()) else None
    mine = w(name)
    # F486 (import 2026-12-06, 'Warbreaker: Tenth Anniversary Edition (1 of 2) [Dramatized Adaptation]'): Audible's UNNUMBERED 'The Cosmere'
    # next to the book's 'The Cosmere [Dramatized Adaptation]' #5 is only the plain name of an edition-marker variant the book has - not added
    ed_ = lambda n: series_key(re.sub(r'\s*[\(\[]([^()\[\]]*)[\)\]]\s*$', lambda m: ' ' if series_variant(m.group(1)) else m.group(0), n or ''))
    if mine and num(seq) is None and ed_(name) and any(series_variant(x.get('name') or '') and ed_(x.get('name')) == ed_(name) for x in series or []): return True
    # also the same name with an edition marker ('The Witcher (Full-Cast Editions)' #7 next to 'The Witcher' #7: the task drops it)
    # F498 (round 48): full words in ORDER (like drop_duplicate_series) - one name starts the other, or the short one ends the long one
    # ('Wax and Wayne' / 'Mistborn, Era 2: Wax & Wayne'); a word SUBSET was too loose: 'The First Law Trilogy' #1 is no name of 'First Law
    # World' #1, 'The Mistborn Saga' #1 none of 'Mistborn, Era 1: Original Trilogy' #1 - those umbrella series stay
    def fw(n):
        x = re.sub(r"[^a-z0-9\s]", ' ', fold_accents((n or '').lower()).replace("'", '').replace('&', ' and ')).split()
        while x and x[0] in ('the', 'a', 'an'): x = x[1:]
        return ' ' + ' '.join(x) + ' '
    def phrase_ok(a_, b_):  # a_ = the candidate: the SHORTER name (a longer one like 'Discworld: Tiffany Aching' is still added)
        if mine and mine == w(b_): return True  # the same words apart from generic ones ('Pern Novels [publication order]' / 'Pern')
        a_, b_ = fw(a_), fw(b_)
        if a_.strip() == '' or len(a_) > len(b_): return False
        return a_ in b_  # F502 (round 51): whole words anywhere, like drop_duplicate_series ('Witness' / 'Tales of Witness (Malazan Universe)')
    return bool(mine) and num(seq) is not None and any((phrase_ok(name, x.get('name')) or series_key(name) == series_key(x.get('name') or ''))
                                                       and num(x.get('sequence')) == num(seq) for x in series or [])


# F643 (corpus test 2026-12-11, 20,000 Audible books): Audible.de names ~200 series of German editions '<name> (German Edition)' /
# '[German Edition]' / '( German edition )' (and once '(Danish Edition)') - a shop note of the edition, no part of the name: no library
# series carries it, German editions of English series share the series name there (Harry Potter, Night Angel, Fractalverse)
RE_MARKET_EDITION643 = re.compile(r"(?i)\s*[(\[]\s*(?:german|deutsche|english|danish|dutch|french|spanish|italian|swedish|norwegian|polish)\s+editi?on\s*[)\]]"
                                  r"|\s*\(\s*german\s*\)\s*$"
                                  # F654 (review300_g6 #221 'Villains & Virtues (German Editon)', B0B6WQJ66R '... Reiter[The Four Horsemen] German
                                  # Edition'): Audible's typo 'Editon' and the unbracketed 'German Edition' at the end
                                  r"|(?<=\S)\s*(?<![\w-])german\s+editi?on\s*$")  # F653 (review300_g5 #255 'A Study in Drowning (German)'): the bare language note at the end


# F2242 ('Firstborn (abridged)', 'Meant to Be (Various)' from Audible and Hardcover): what stands in brackets behind a name about the edition, the reading or "several authors" is no part of it - one series was two. Only these words, at the end:
# 'Harry Potter (Full-Cast Editions)', '(Narrated by Stephen Fry)', 'Night Angel (Deutsch)', 'The Wandering Inn (Web)', '(Graceffa)', '(Zahn)' and every reading order tell two series apart and stay
# F3155 ('Arabian Nights - An Audible Original Drama Series'): what the shop calls the production, behind a dash or a colon. NOT in brackets: 'Harry Potter (Full-Cast Editions)', "Hitchhiker's Guide (radio plays)" tell two rows apart
RE_PRODUCTION3155 = re.compile(r'(?i)(?<=\w)\s*(?:\s[-–—]|:)\s+(?:an?\s+)?(?:audible\s+originals?(?:\s+(?:audio\s+)?(?:drama|series|podcast))*|original\s+audio\s+drama(?:\s+series)?)$')
RE_REMARK2242 = re.compile(r'(?i)(?<=[\w)\]!?.’])[\s,;:–-]*[(\[]\s*(?:abridged|ge(?:kü|kue)rzt(?:e (?:ausgabe|fassung|lesung))?|various(?: authors?)?|diverse(?: autoren)?|verschiedene(?: autoren)?|(?:kindle|audible|audio(?:book)?|e-?book|paperback|hardcover|international|uk|us|'
                           r'(?:german|english|french|spanish|italian|dutch|danish|swedish|norwegian|polish|portuguese|brazilian|finnish|czech|japanese|russian|turkish|hungarian|greek)(?: language)?|deutsche|englische)[ -]?(?:edition|editon|ausgabe|version)s?)\s*[)\]]\s*$'
                           r'|(?<=[\w!?.])\s*(?:[-–:,|]\s*|[(\[])(?:das\s+)?h(?:ö|oe)rb(?:uch|(?:ü|ue)cher)\s*[)\]]?\s*$')  # F2449: 'Bibi und Tina - Hörbuch', 'Skogland - Das Hörbuch' (not 'Hörspiel': plays are another row)


RE_SHELF2248 = re.compile(r"(?i)\s+(?:book ?shots|universe|series|(?:cos|coz)y (?:mystery|mysteries|crime)|mystery thriller|mystery|mysteries|thrillers?)")


# F2323: a genre that stands as a series' name ('Epische Fantasy' #1 on Audible.de, 'Gay Romance', 'Historical Romance', 'A LitRPG Adventure', 'Historical', 'Liebesroman'): the shop's shelf or the subtitle. Of all names in the kept answers 8 of 10 authors, every one read.
# Not 'Dark Mysteries', 'Roman Mysteries', 'The Dark', 'The Space Opera', 'The Short Stories', 'Memoir' (real names)
RE_GENRE2323 = re.compile(r"(?i)^(?:(?:an?|eine?)\s+)?(?:(?:epische?r?|epic|dark|urban|high|gay|m/?m|paranormal|contemporary|historische?r?|historical|psychological|romantische?r?|cozy|cosy|military)\s+)*"
                          r"(?:fantasy|romance|liebesromane?|science[- ]fiction|sci-?fi|litrpg(?:\s+(?:adventure|series|novel))?|thriller|krimis?|horror|(?<=historische )romane?|(?<=historischer )romane?|(?<=^)historical|(?<=^)(?:adults?|young adults?|children(?:['’]s)?(?: (?:books|fiction))?|teens?|superhero(?:e?s)?|audio ?(?:dramas?|books?)))$")  # F2712: the audience ('Adult', a file's tag) and the form


RE_WORLD2431 = re.compile(r'(?i)warhammer(?:\s*(?:40[.,\s]?000|40\s?k))?(?:\s*\(.*\))?')


# F2445: a word that opens a name in French, Spanish, Italian, and the small words behind it
_ART2445 = re.compile(r"(?i)^(?:le|la|les|el|los|las|il|lo|gli|i|une?)\s|^l['’]")
_FW2445 = frozenset("le la les des du de et aux dans une un pour sur el los las del con para il gli della delle dei di nel".split())
_OWN2445 = frozenset("the of and in to a an der die das und von im am ein eine".split())


def script2445(name):
    """F2445: a name mostly in another script than ours ('سفرنامه ابن بطوطه', '哥本哈根三部曲')."""
    a = [c for c in str(name or '') if c.isalpha()]
    return len(a) >= 2 and 2 * sum(ord(c) > 0x24f and not 0x1e00 <= ord(c) <= 0x1eff for c in a) > len(a)


def romance2445(name):
    """F2445: a name in French, Spanish or Italian: its article in front, another small word of the language behind it, no English or German one ('La Roue du Temps', 'Les Annales de la Compagnie Noire'). 'Les Misérables', 'Don Quijote de la Mancha', 'De civitate Dei' are not touched."""
    x = str(name or '').strip(); w = re.findall(r"[^\W\d_]+", x.lower())
    return bool(_ART2445.match(x)) and not set(w) & _OWN2445 and any(y in _FW2445 for y in w[1:])


def german2571(name):
    """F2571: a German name: two German function words, or one and an umlaut, and no English one ('Die Aufzeichnungen des Malte Laurids Brigge', 'Die Zwerge von Österreich')."""
    w = re.findall(r"[^\W\d_]+", str(name or '').lower()); g = [x for x in w if x in _DE2571]
    return len(g) + bool(re.search('[äöüß]', str(name or '').lower())) >= 2 and bool(g) and not set(w) & _EN2571


_DE2571 = frozenset('der die das des dem den und von vom zur zum eine einer eines einem einen im für mit auf aus'.split()); _EN2571 = frozenset('the of and in to a an for with from on or is my'.split())


def foreign_name2445(name, lang, hc='', said=()):
    """F2445 ('سفرنامه ابن بطوطه' on 'The Travels of Ibn Battutah', 'Les meilleurs ennemis. Une histoire ...' on 'Best of Enemies'): Hardcover keeps ONE name for the series of all languages, often another one's. On an English or German book a name in another script goes, whoever
    writes it; a Romance one only when it is Hardcover's (hc) and Audible does not call the series so (said: 'La Vie de Guinevere' is the author's own name). -> bool"""
    if str(lang or '').strip().lower() not in ('english', 'german', 'en', 'de', 'eng', 'ger', 'deu', 'deutsch'): return False
    k = lambda n: re.sub(r'[\W_]+', ' ', str(n or '')).strip().casefold()
    en = str(lang or '').strip().lower() in ('english', 'en', 'eng')  # F2571: on an English book a German name of Hardcover's ('The Notebooks of Malte Laurids Brigge'); German books keep theirs
    return script2445(name) or (romance2445(name) or en and german2571(name)) and bool(hc) and k(hc) == k(name) and k(name) not in {k(x) for x in said or ()}


# F2449: the numbered or unnumbered reprint row of a house ('Penguin Little Black Classics' #42, 'Modern Library Classics'): books of all kinds and authors, no series of the story. 'Penguin History of Europe' is one work of several volumes
RE_REPRINT2449 = re.compile(r"(?i)^(?:the\s+)?(?:(?:penguin|puffin|vintage|oxford|cambridge|faber|collins|signet|bantam|wordsworth|everyman['’]?s?|macmillan|norton|barnes (?:&|and) noble|dover|bloomsbury|harper|virago|scribner|pocket)\s+(?:[\w'’]+\s+){0,3}(?:classics|classic library|library|great ideas|minis|critical editions|thrift editions)|modern library(?:\s+[\w'’]+){0,3})$")


def genre_row2323(name):
    """A genre as a series - and F2431 ('Warboss' in 'Warhammer 40,000', owner 2026-12-26: no umbrella there, 62 books of the library do without): the bare world. 'Ciaphas Cain: Warhammer 40,000' is a series."""
    return bool(RE_GENRE2323.match(str(name or '').strip()) or RE_REPRINT2449.match(str(name or '').strip()) or RE_WORLD2431.fullmatch(str(name or '').strip()))


def one_row2248(rows):
    """F2248 ('11th Hour': Audible lists 'Women's Murder Club BookShots' #11 in front of 'Women's Murder Club' #11; 'Armstrong and Oscar Cozy Mysteries', 'Ivy Bishop Mystery Thriller', 'The Elite Series'): two rows of one book with the SAME number, the
    longer name is the other one and a shelf word: one series, the plain name stays. Also the same name twice, once its remark is off (F2242). Rows of different numbers, orders and franchises ('Discworld: Rincewind') stay. rows [{'name', 'part', ...}]"""
    k = lambda n: re.sub(r"[\W_]+", ' ', str(n or '')).strip().casefold(); out = []
    for r in rows:
        if genre_row2323(r['name']) or any(k(x['name']) == k(r['name']) and x.get('part') == r.get('part') for x in out): continue
        out.append(r)
    longer = lambda r: any(x is not r and r.get('part') and x.get('part') == r.get('part') and len(str(x['name'])) < len(str(r['name'])) and str(r['name']).casefold().startswith(str(x['name']).casefold() + ' ') and RE_SHELF2248.fullmatch(str(r['name'])[len(str(x['name'])):]) for x in out)
    return [r for r in out if not longer(r)]


def plain_name2248(rows, listed):
    """F2248, a new book whose folder or tag already carries the longer name ('Women's Murder Club BookShots' #11): Audible lists its number under the plain name -> [(name, sequence)] rows with the plain name, else None. Two rows that become one are one."""
    k = lambda n: re.sub(r"[\W_]+", ' ', str(n or '')).strip().casefold(); out = []; num = lambda q: re.sub(r'^0+(?=\d)', '', str(q or '').strip())
    for r in rows or []:
        n, q = str(r.get('name') or ''), num(r.get('sequence'))
        hit = next((str(x['name']).strip() for x in listed or [] if q and num(x.get('part')) == q and x.get('name') and n.casefold().startswith(str(x['name']).strip().casefold() + ' ') and RE_SHELF2248.fullmatch(n[len(str(x['name']).strip()):])), None)
        r = dict(r, name=hit) if hit else r
        if not any(k(o['name']) == k(r['name']) for o in out): out.append(r)
    return out if len(out) != len(rows or []) or any(a['name'] != b['name'] for a, b in zip(out, rows)) else None


def strip_series_format(name):
    """'Spice and Wolf (Light Novel)' / 'How a Realist Hero Rebuilt the Kingdom Light Novel' / 'The Sword of Shannara (Unabridged)' ->
    the name without the format label (user 2026-11-15: '(Light Novel)' out of series names too)."""
    if isinstance(name, str) and '&' in name and re.search(r'&(?:#\d{1,6}|#[xX][0-9a-fA-F]{1,6}|[A-Za-z]{2,8});', name):
        name = html.unescape(name)  # F662B: 'Rock &amp; Roll' - an HTML entity in a series name (0 in the library)
    n = re.sub(r'(?i)\s*\((?:light\s*novels?|unabridged|ungek(?:ü|ue)rzt)\)', '', name or '')  # F179 kept '(Abridged)' as an edition; F2242 takes it off
    n = RE_REMARK2242.sub('', n)
    n = re.sub(r'(?i)\s+light\s*novels?\s*$', '', n)
    # F663 (corpus g23: 'Sherlock Holmes - Die galaktischen Fälle (Gelesen von Rupert Pichler)', 13 books): a German reader credit is no part of
    # the name ('Harry Potter (Narrated by Stephen Fry)' stays - an edition, F580)
    n = re.sub(r'(?i)\s*\((?:gelesen|vorgelesen|gesprochen)\s+von\s+[^()]{3,60}\)\s*$', '', n)
    n = re.sub(r'(?i)\s*\(\d{1,3}[\s-]+books?[\s-]+series\)', '', n)  # F661B (review300_g16 #69): 'Beasts of the Kindred (12 book series)'
    n = RE_MARKET_EDITION643.sub('', n)  # F643: Audible.de's 'Gabriel Allon (German Edition)' = the series 'Gabriel Allon'
    n = strip_marketing_tail(n)  # F127: 'The Ten Realms: A Military Portal Fantasy LitRPG Series' -> 'The Ten Realms'
    n = re.sub(r'\s*[,;]+\s*$', '', n) or n  # F676 (review300_g48 B0D4W8B3NG 'The Legacy of the Mercenary King,'): no trailing ',' / ';'
    # F644 (corpus batch 2): shop marks of Audible's series names - a trademark sign ("Earth's Children®"), an open range Audible.de keeps
    # after its series of a numbered run ('Bibi und Tina 101-' = the volumes from 101 on) and the German ' - Reihe' word tail ('Die Heavenly
    # Bodies - Reihe'; a hyphenated 'Nightingales-Reihe' is the name). '(Abridged)' / '(gekürzt)' stay (F179: an edition)
    n0_ = n
    # F650 (corpus batch 5, review300_g2 #7 'Dirty Angels MC® : Next Gen', #142 'American Girl: Historical Character™ : Courtney'): the sign
    # before ':' / ',' leaves no space; (#116 'ARCHIVED The Quiet Strength Series') a publisher status word in capitals in front goes
    n = re.sub(r'\s*[®™]\s*(?=[:,.;]|$)', '', n)
    n = re.sub(r'^(?:ARCHIVED|DELETED|DUPLICATE|DO NOT USE)\s*[-:–]?\s+(?=\S)', '', n)  # not 'OLD' ('OLD MAN\'S WAR')
    n = re.sub(r'\s*[®™]\s*', ' ', n)
    n = re.sub(r'(?<=\D)\s+\d{1,4}\s*[-–]\s*$', '', n)
    n = re.sub(r'(?i)\s+[-–]\s+reihe\s*$', '', n)
    if len(re.sub(r'\W', '', n)) < 2: n = n0_
    return re.sub(r'\s{2,}', ' ', n).strip() or (name or '')


def doubled_name649(name):
    """F649 (corpus batch 4, review300_f1 #192 'Alice Waters and the Trip to Delicious Alice Waters and the Trip to Delicious'): a series name
    written twice ('X X', 'X - X', 'X: X') -> X, else None. X needs 3+ words or 10+ letters ('Walla Walla', 'New York New York' stay)."""
    t = re.sub(r'\s+', ' ', str(name or '')).strip()
    halves = [t.partition(sep)[::2] for sep in (' - ', ' – ', ': ') if sep in t]
    w = t.split(' ')
    if len(w) % 2 == 0: halves.append((' '.join(w[:len(w) // 2]), ' '.join(w[len(w) // 2:])))
    for h, r in halves:
        h = h.strip()
        if h and h.lower() == r.strip().lower() and (len(h.split()) >= 3 or len(re.sub(r'\W', '', h)) >= 10): return h
    return None


def series_name_lang644(name, lang):
    """F644: a series name without Audible.de's English translation in square brackets on a GERMAN book ('Weiße Nächte [White Nights]',
    'Die Interstellare Bräute Programm [The Interstellar Brides Program]'; en_bracket642's checks) - a reading-order note ('[publication
    order]') is no translation and stays."""
    n = str(name or '')
    if re.search(r'(?i)[(\[][^()\[\]]*\border\b[^()\[\]]*[)\]]\s*$', n): return n
    return en_bracket642(n, lang) or n


def tidy_series_entries(ctx, records):
    """Series loop 2026-11-15: 'The Devils ' / 'Battle Mage Farmer ' (a trailing space makes a second series in ABS), 'Qi=MC^2)' (a
    lone closing bracket), numbers '01' -> '1', '01–07' -> '1-7'. lock_series respected."""
    abs_update, dry = ctx['abs_update'], ctx['dry_run']
    def nm(n):
        n = strip_series_format(re.sub(r'\s{2,}', ' ', (n or '').strip()))
        if n.endswith(')') and '(' not in n: n = n[:-1].rstrip()
        return n
    def sq(q):
        if q is None: return q
        q = str(q).strip().replace('–', '-').replace('—', '-')
        return re.sub(r'(?<![\d.])0+(\d)', r'\1', q)
    changed = 0
    for r in records:
        if r['tags'] & {'lock_series', 'lock_all', 'lock_metadata'}: continue
        new = [dict(x, name=series_name_lang644(nm(x['name']), r.get('language')), sequence=sq(x.get('sequence'))) for x in r['series']]  # F644
        ded_ = {}  # F233 (parallel review round 3): 'X (Light Novel)' + 'X' became the same name twice - one entry per name (the numbered one)
        for x in new:
            k_ = x['name'].lower()
            if k_ not in ded_ or (not ded_[k_].get('sequence') and x.get('sequence')): ded_[k_] = x
        new = [x for x in new if ded_.get(x['name'].lower()) is x]
        if new != r['series'] and (got_ := put_series1900(ctx, r, new, 'series_spelling')) is not None:
            changed += 1
            logging.info(f"   📚 SERIES{' (DRY_RUN)' if dry else ''}: '{r['title']}': spelling {[(x['name'], x.get('sequence')) for x in r['series']]} -> {[(x['name'], x.get('sequence')) for x in new]}")
            r['series'] = got_
    return changed


def shared_descriptions(ctx, records):
    """Keys whose description text (without the rating block) another library book of another ASIN has too - the per-book step then
    takes this recording's Audible summary (description loop 2026-11-15: Dragon Heart 1 = 4, Pendulum of Fate 1 = 2)."""
    def body(d):
        d = RB.RE_BLOCK.sub('', d or '')
        return re.sub(r'\W+', '', re.sub(r'<[^>]+>', ' ', d).lower())[:400]
    groups = defaultdict(list)
    for r in records:
        b = body(r.get('description'))
        if len(b) >= 120: groups[(r['lib'], b)].append(r)
    # 2026-11-16: a text that IS Audible's summary of this very ASIN stays (Audible uses one blurb for several volumes: 6 Harry Potter
    # full-cast editions, Shield Hero 1/3/4) - it was listed in every run with 'takes its own summary next run' and never changed
    idx = ctx.get('summary_index') or {}
    sn = lambda t: re.sub(r'[^a-z0-9]+', ' ', html.unescape(re.sub(r'<[^>]+>', ' ', t or '')).lower()).strip()
    def own_(r):
        a = (idx.get(r.get('asin') or '') or [None, ''])[1]
        t = sn(RB.RE_BLOCK.sub('', r.get('description') or ''))
        return bool(a) and len(t) >= 60 and t[:300] == a[:300]
    keys = sorted(f"{r['lib']}_{r['id']}" for lst in groups.values() if len({r.get('asin') for r in lst}) > 1 for r in lst if not own_(r))
    if ctx.get('shared_desc_file') and not ctx['dry_run']: _save(ctx['shared_desc_file'], keys)
    # (e-books have no Audible summary: the line promised it for the same 4 volumes of 'The Wandering Inn' in every run)
    if keys: logging.info(f"   📝 Descriptions shared by several books: {len(keys)} ({'each takes its own Audible summary when it is checked next' if idx else 'e-books, the text stays'})")
    n_own = sum(1 for lst in groups.values() if len({r.get('asin') for r in lst}) > 1 for r in lst if own_(r))
    if n_own: logging.info(f"   ℹ️ {n_own} book(s) share a text that is Audible's own summary of their edition (Audible uses one text for several volumes): kept")
    return keys


def split_joined_narrators(ctx, records):
    """Narrator loop 2026-11-15: 'Dillon Sickels + Mary Robinette Kowal' as ONE narrator next to both names (9 books, from the folder's
    'A + B' list) -> the single names, each once, order kept. lock_narrators respected."""
    abs_update, dry = ctx['abs_update'], ctx['dry_run']
    changed = 0
    for r in records:
        if not any(' + ' in (n or '') for n in r['narrators']) or r['tags'] & {'lock_narrators', 'lock_all', 'lock_metadata'}: continue
        new, seen = [], set()
        for n in r['narrators']:
            for x in (p.strip() for p in str(n).split(' + ')):
                k = name_key(x)
                if x and k not in seen: seen.add(k); new.append(x)
        if new != r['narrators'] and abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'narrators': new}, {'narrators': r['narrators']}, 'joined_narrators'):
            changed += 1
            logging.info(f"   🎙️ NARRATORS{' (DRY_RUN)' if dry else ''}: '{r['title']}': {r['narrators']} -> {new}")
            r['narrators'] = new
    return changed


_FOREIGN_GENRE = re.compile(r"(?i)(?:acci[oó]n|aventuras?\b|fantas[ií]a\b|ficci[oó]n|literatura\b|azione|avventura|\bepica\b|fantascienza|créatures|"
                            r"mythiques|[ée]pique|epopeyas|\bet\b|science-fiction et|abenteuer|belletristik|\bliteratur\b|jugendliche|heranwachsende|kinderb|krimi|"
                            r"sachbuch|geschichte|fantastique|policier|paranormal y|y urbana|ciencia|"
                            r"apocalyptique|premier contact|passage [àa] l|dystopie|litt[ée]rature|science-fiction,)")  # F499: French


def normalize_genres(ctx, records, only=None):
    """Genre hygiene (audit 2026-11-09: 659 genres, 128 books with the same genre twice in another spelling): spellings of one genre
    become the library's most used spelling, a genre listed twice in one book once; number-only genres (timestamps like
    '1750488324482') and genres in a non-Latin script on English/German books are removed. Order kept, lock_genres respected.
    only (F1332): the books it may write; the counts are always those of the whole library."""
    from collections import Counter
    abs_update, dry = ctx['abs_update'], ctx['dry_run']; votes_ = ctx.get('genre_votes1167') or {}
    split_ = lambda g: [x.strip() for x in re.split(r'\s*;\s*|\s*\|\s*|\s+/\s+|(?<=\S):(?=\S)', g) if x.strip()]
    cnt = Counter(x for r in records for g in r['genres'] if isinstance(g, str) for x in split_(g))
    best = {}
    for g, n in cnt.items():
        k, cur = genre_key(g), best.get(genre_key(g))
        # 2026-11-16: a capitalized spelling wins over a more used lowercase one ('Erotica' over 'erotica' on 3 books)
        if k and (cur is None or (g[:1].isupper(), n, g.count(' '), g) > (cur[:1].isupper(), cnt[cur], cur.count(' '), cur)): best[k] = g
    changed = 0
    gmax = int(ctx.get('genre_max') or 0)
    cnt_all = Counter(genre_key(x) for r in records for g in r['genres'] if isinstance(g, str) for x in split_(g))  # books per genre
    known_ = {genre_key(x) for x in ctx.get('audible_genres') or ()} | set(_GENRE_CANON) | set(_THEME_KEYS) | set(_GENRE_SYN_KEYS) \
        | {genre_key(x) for x in UMBRELLA_NODES}  # genre names known without the library (Audible's categories, synonyms, themes)
    known_.discard('')
    props = []; aud_g = {genre_key(x) for x in ctx.get('audible_genres') or ()}; heads_, hkey_ = (ctx['genre_heads2647']() if ctx.get('genre_heads2647') else {}), __import__('ebook_meta').series_key732
    fronts_ = ctx['row_fronts3395']() if ctx.get('row_fronts3395') else {}
    de_en_ = ctx.get('genre_de_en') or (lambda x_: x_)
    _gl646 = ctx.get('genre_ladders') if isinstance(ctx.get('genre_ladders'), dict) else {}
    _lads646 = lambda r_: (lambda v_: v_.get('ladders') if isinstance(v_, dict) else v_)(_gl646.get(f"{r_['lib']}_{r_['id']}"))  # F646
    for r in records:
        if not r['genres'] or 'lock_genres' in r['tags'] or 'lock_all' in r['tags']: continue
        en_de = str(r.get('language') or '').strip().lower() in ('english', 'german', 'eng', 'deu', 'ger', 'en', 'de')
        out, seen = [], set()
        parts_ = []
        for g in r['genres']:
            # round 5 (2026-11-09): several genres glued into one ('Epic; Action & Adventure', 'A|B', 'Science Fiction & Fantasy / Science
            # Fiction / Military', 'X:Y:Z') are split; 'Audiobook' (1341 books), 'General', 'Unknown' are no genres
            ps_ = [x.strip() for x in re.split(r'\s*;\s*|\s*\|\s*|\s+/\s+|(?<=\S):(?=\S)', g) if x.strip()] if isinstance(g, str) else [g]
            # genre loop 2026-11-15: 'Action & Adventure, Dark Fantasy, Fantasy' (one entry) - comma lists of capitalized genres split too
            for x in ps_:
                cs_ = [y.strip() for y in x.split(', ')] if isinstance(x, str) else [x]
                if isinstance(x, str) and len(cs_) == 1 and re.search(r'\S,\S', x):
                    # import check 2026-11-30 ('Blood Bound': 'Audiobooks,fantasy,paranormal' from the file tag - no space after the commas)
                    cs_ = [y.strip() for y in x.split(',') if y.strip()]
                # only when every part is a genre of its own in the library ('Movie, TV & Video Game Tie-Ins' is ONE genre) - or a KNOWN
                # genre / category / theme (user 2026-11-24, 'Syl': 'Dragons & Mythical Creatures, Action & Adventure' from the file tag;
                # both parts never stay in the library as such - a theme and a synonym - so the glued entry stayed). Never a known whole
                # name ('Mystery, Thriller & Suspense').
                junk_ = lambda y: str(y).strip().lower() in ('audiobook', 'audiobooks', 'general', 'unknown', 'books', 'ebook', 'ebooks', 'hörbuch', 'hörbücher', 'audiobb')
                parts_ += cs_ if len(cs_) > 1 and genre_key(x) not in known_ and all(y and (cnt.get(y, 0) >= 1 or genre_key(y) in known_ or junk_(y)) for y in cs_) else [x]
        en_ = str(r.get('language') or '').strip().lower() in ('english', 'eng', 'en')
        # F641: a German audible.de name already on the book (ABS's own audible.de match, a file tag, an older run) -> English like
        # map_genre does for Audible's answer (GENRE_LANGUAGE=en; ctx 'genre_de_en' = abs_ratings.de_genre_en, else unchanged)
        parts_ = [de_en_(g) if isinstance(g, str) else g for g in parts_]
        r['_themes'] = {t for t in (tag_theme(g) for g in parts_ if isinstance(g, str)) if t}  # -> tags (manage_tags); F425: not 'Magic'
        for g in parts_:
            if isinstance(g, str) and g.strip().lower() in ('audiobook', 'audiobooks', 'hörbuch', 'hörbücher', 'general', 'unknown', 'books', 'genre',
                                                            'ebooks', 'ebook', 'e-books', 'kindle', 'audible', 'audiobb'): continue  # F405: download-site tag (Isekai Magus 6)
            if isinstance(g, str) and re.search(r'\S\s+:\s+\S', g): continue  # 'Boston : Allen & Unwin' (place : publisher of a catalogue record)
            if isinstance(g, str) and en_ and _FOREIGN_GENRE.search(g): continue  # 'Acción y aventura', 'Literatur & Belletristik' on an English book
            if isinstance(g, str) and len([y for y in g.split(',') if y.strip()]) >= 2 and genre_key(g) not in known_ \
                    and sum(1 for o in parts_ if isinstance(o, str) and o is not g and o.strip()) >= 1:
                continue  # F499 (round 49, 'Unique'): a glued comma list not split above (its parts are unknown, any language) next to real genres
            if isinstance(g, str):
                g = canonical_genre(g)
                if g is None: continue
                if genre_key(g) == 'history' and not history_ok1103(_lads646(r), ctx.get('library_nf') and ctx['library_nf'](r.get('lib'))): continue  # F646: only on books Audible files under History; F1103
                if series_as_genre1103(g, r.get('series')): continue
            k = genre_key(g) if isinstance(g, str) else ''
            if not k or k.isdigit() or k in seen or (en_de and not is_latin(g)): continue
            if ctx.get('genre_blocked') and ctx['genre_blocked'](g, r.get('lib')): continue  # F756: no novel genre / recording word
            g_ = _GENRE_SYN_KEYS.get(k) or best.get(k, g.strip())
            if isinstance(g_, str) and g_[:1].islower() and g_.isascii(): g_ = ' '.join(w[:1].upper() + w[1:] for w in g_.split(' '))  # 'speculative fiction'
            seen.add(k); out.append(g_)
        out = genre_dups693(light_novel_rule(out))  # 2026-11-16: no Manga / Graphic Novel next to Light Novel; F693: no 'Western' next to 'Westerns'
        if {'epic', 'epicfantasy'} <= {genre_key(g) for g in out if isinstance(g, str)}:
            # user 2026-11-15: 'Epic' next to 'Epic Fantasy' is a duplicate -> Epic Fantasy stays; 'Epic' alone stays 'Epic'
            out = [g for g in out if not (isinstance(g, str) and genre_key(g) == 'epic')]
        if 'historical' in {genre_key(g) for g in out if isinstance(g, str)} and \
                {'historicalfiction', 'historicalfantasy', 'historicalromance', 'historicalmystery', 'historicalthriller'} & {genre_key(g) for g in out if isinstance(g, str)}:
            out = [g for g in out if not (isinstance(g, str) and genre_key(g) == 'historical')]  # F301: same rule as Epic (13 books)
        if 'military' in {genre_key(g) for g in out if isinstance(g, str)} and \
                {'militaryfantasy', 'militarysciencefiction'} & {genre_key(g) for g in out if isinstance(g, str)}:
            out = [g for g in out if not (isinstance(g, str) and genre_key(g) == 'military')]  # F368: same rule for Military
        if gmax and out:
            # user 2026-11-15: at most GENRE_MAX genres (Audible's first, then the others in their order) and no genre that only this
            # book has (unless it came from Audible) - at least 3 genres stay
            rare = [g for g in out if isinstance(g, str) and cnt_all.get(genre_key(g), 0) <= 1 and genre_key(g) not in aud_g]
            if rare and len(out) - len(rare) >= 3: out = [g for g in out if g not in rare]
            if len(out) > gmax:
                # Audible's first, then the genres the library uses most ('LitRPG' on 610 books stays before a one-off tag)
                # user 2026-11-15: the main genre first (Fantasy, Science Fiction, Horror ...), then the specific ones (LitRPG, Epic
                # Fantasy, Cyberpunk ...), then the audience (Young Adult); inside each: Audible's, then the library's most used
                cls_ = lambda g: 0 if genre_key(g) in MAIN_GENRES else (2 if genre_key(g) in AUDIENCE_GENRES else (3 if genre_key(g) in BROAD_GENRES else 1))
                keep_ = set(sorted(out, key=lambda g: (cls_(g) if isinstance(g, str) else 1, 0 if isinstance(g, str) and genre_key(g) in aud_g else 1,
                                                       -cnt_all.get(genre_key(g) if isinstance(g, str) else '', 0)))[:gmax])
                out = [g for g in out if g in keep_]  # the book's own order
        out = GO.tidy(leaf3214(out, gmax or 6, (ctx.get('user_genre_drops3214') or (lambda k: ()))(f"{r['lib']}_{r['id']}")), GO.names_of(r) if not (ctx.get('library_nf') and ctx['library_nf'](r.get('lib'))) else (), votes_.get(f"{r['lib']}_{r['id']}"), gmax, heads_.get(hkey_(next((s_.get('name') if isinstance(s_, dict) else s_ for s_ in r.get('series') or ()), ''))))  # F2457, F2458, F2647
        props.append((r, __import__('row_front').front(places_last1245(out), fronts_.get(f"{r['lib']}_{r['id']}"))))  # F3395
    if gmax:
        # rarity on the RESULT (a genre left on one book after the cap goes now, not one run later - stable in one run)
        aud_g = {genre_key(x) for x in ctx.get('audible_genres') or ()}
        for _ in range(5):
            cnt_new = Counter(genre_key(g) for r, out in props for g in out if isinstance(g, str))
            # F359 (parallel review round 14): the genres of LOCKED books count too ('Silkpunk' on 5 locked books left the 6th one as 'rare')
            _pids = {id(r) for r, _ in props}
            cnt_new.update(genre_key(g) for r in records if id(r) not in _pids for g in r.get('genres') or [] if isinstance(g, str))
            moved = False
            for i, (r, out) in enumerate(props):
                rare = [g for g in out if isinstance(g, str) and cnt_new.get(genre_key(g), 0) <= 1 and genre_key(g) not in aud_g]
                if rare and len(out) - len(rare) >= 3: props[i] = (r, [g for g in out if g not in rare]); moved = True
            if not moved: break
    for r, out in props:
        if out and out != r['genres'] and (only is None or f"{r['lib']}_{r['id']}" in only):
            if abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'genres': out}, {'genres': r['genres']}, 'genre_cleanup'):
                changed += 1
                gone = [g for g in r['genres'] if g not in out]
                logging.info(f"   🏷️ GENRES{' (DRY_RUN)' if dry else ''}: '{r['title']}': {', '.join(map(str, gone))} -> {len(out)} genres")
                r['genres'] = out  # the series fill after this step works on the cleaned list
    return changed


RATING_TAGS = (4.5, 4.7, 4.9)  # Audible overall rating tags (at least 50 ratings; user 2026-11-15: 4.9 instead of 4.8)
HC_RATING_TAGS = (4.0, 4.2, 4.4)  # Hardcover rating tags (user 2026-11-15; at least 50 ratings like Audible)
FULL_CAST_RE = re.compile(r'(?i)full[\s-]*cast|dramati[sz](?:ed|ation)|audio\s*drama|radio\s*drama|h(?:ö|oe)rspiel|graphic\s*audio')
# F703 (live The Graveyard Book: F702 dropped Audible's format subtitle 'Full Cast Production', the only full-cast marker): the description
# naming THIS edition a full-cast production ('A full-cast audio edition of ...') marks it too - narrow, so another edition's mention does not
RE_DESC_FULL_CAST703 = re.compile(r'(?i)\b(?:a|this|the)\s+full[-\s]cast\s+(?:audio\s+)?(?:edition|production|recording|dramati[sz]ation|performance|audiobook)\b')


def genres_again1332(ctx, listing, keys):
    """F1332: normalize_genres once more at the end of a run for the audiobooks (keys) whose genres were written after it. The counts come from the listing [(library id, item)]; only these books are
    loaded. A theme among the genres ('Dragons & Mythical Creatures') becomes a tag here as in the library task: the next one no longer finds it among the genres. -> books changed"""
    recs, mine = [], []
    for l_, it in listing:
        me_ = it.get('media') or {}; m = me_.get('metadata') or {}; k = f"{l_}_{it['id']}"
        if k in keys:
            try: mine.append(record_of(l_, ctx['session'].get(f"{ctx['abs_url']}/api/items/{it['id']}", params={'expanded': 1}).json())); recs.append(mine[-1]); continue
            except Exception as e: logging.warning(f"   🏷️ '{m.get('title')}': genres not cleaned once more ({type(e).__name__}: {e}) - next run")
        recs.append({'id': it['id'], 'lib': l_, 'title': m.get('title') or '?', 'genres': m.get('genres') or [], 'tags': expand_locks({t.strip() for t in me_.get('tags') or [] if isinstance(t, str)}), 'language': m.get('language'), 'series': []})
    if not mine: return 0
    only = {f"{r['lib']}_{r['id']}" for r in mine}; before = {id(r): list(r['genres']) for r in mine}; n = normalize_genres(ctx, recs, only)
    if new_ := [r for r in mine if r['genres'] != before[id(r)] and r.get('_themes')]: manage_tags(ctx, recs, {f"{r['lib']}_{r['id']}" for r in new_})
    return n


def manage_tags(ctx, records, only=None):
    """Tags (user 2026-11-15): genre copies go (ABS put Audible's categories into the tags - filter by genre instead), themes that are
    no genres come in as English tags ('Dragons', 'Magic'), 'Full Cast' only for a real full cast (marked as full cast / dramatized /
    Hörspiel / GraphicAudio, or 5+ narrators - two narrators are no full cast). lock_* tags and the user's own tags stay; 'Audible 4.5+'
    is set per book (ratings). only (F1332): the books it may write."""
    from collections import Counter
    abs_update, dry = ctx['abs_update'], ctx['dry_run']
    managed = (set(_THEME_TAG.values()) - NO_THEME_TAGS) | {'Full Cast'} | {f'Audible {lim}+' for lim in RATING_TAGS} | {f'Hardcover {lim}+' for lim in HC_RATING_TAGS}
    known = {genre_key(g) for r in records for g in r['genres'] if isinstance(g, str)} | set(_GENRE_CANON) | set(_GENRE_SYN_KEYS) | set(_THEME_KEYS) \
            | {genre_key(g) for g in ctx.get('audible_genres') or ()} | {genre_key(x) for x in (
                'Genre Fiction', 'Literatur & Belletristik', 'Klassiker', 'Action & Abenteuer', 'Abenteuer', 'Dystopien', 'Family & Relationships',
                'Animals & Nature', 'Christian Fiction', 'Collections & Anthologies', 'Anthologien & Kurzgeschichten', 'Kulturen & Geografie',
                'Mit Videospiel-', 'Film- & Fernsehbezug', 'Belletristik', 'Mystery, Thriller & Suspense', 'Kinder-Hörbücher', 'Jugendliche & Heranwachsende',
                'Science-Fiction et fantasy', 'Épique', 'Urbain et paranormal', 'Contemporain', "Women's Adventure", 'Historisch')}
    # F351 (parallel review round 11): every name of Audible's category ladders is a copied category, no tag of yours ('Mystery & Suspense',
    # 'Geography & Cultures', '20th Century' stayed on 9 books)
    lad_names = {}  # F353: per BOOK - a ladder name of another book ('Horror', 'Music') may be a tag you chose on purpose
    for k_, v_ in (ctx.get('genre_ladders') or {}).items():
        for lad in ((v_.get('ladders') if isinstance(v_, dict) else v_) or []):
            lad_names.setdefault(k_, set()).update(genre_key(n if isinstance(n, str) else (n or {}).get('name') or '') for n in lad or [] if n)
    known.discard('')
    # F659 (Non-Fiction run 2026-12-12: 'Machine Theory & Artificial Intelligence', 'Astronomy & Space Science', 'Public Policy', 'Earth
    # Sciences', 'Linguistics', 'Animals' stayed as tags - names of Audible's category ladders, but not of THIS book's current ladders): a
    # tag that is a category name of ANY book's ladders goes when it has 2+ words (an Audible category name, no tag of yours), a one-word
    # one ('Animals', 'Linguistics') only together with another copied category of the same book in the same pass
    glob_lad659 = set().union(*lad_names.values()) - {''} if lad_names else set()
    tdrops = {k: {str(x).lower() for x in v} for k, v in (ctx.get('user_tag_drops') or {}).items() if v}  # F351: tags you removed
    changed = 0
    for r in records:
        if r['tags'] & {'lock_all', 'lock_metadata', 'lock_tags'} or only is not None and f"{r['lib']}_{r['id']}" not in only: continue
        cur = [t for t in (r.get('media_tags') or []) if isinstance(t, str)]
        new = []
        for t in cur:
            if t.startswith('lock_') or t in managed: new.append(t)
            elif genre_key(t) in known or genre_key(t) in lad_names.get(f"{r['lib']}_{r['id']}", ()):
                # a theme copied into the tags stays a theme tag (F351: not one you removed; F425: 'Magic' goes)
                if (tt := tag_theme(t)) and tt not in new and tt.lower() not in tdrops.get(f"{r['lib']}_{r['id']}", ()): new.append(tt)
            else: new.append(t)  # the user's own tag
        # F659: Audible category names of other books' ladders (see glob_lad659)
        cat659_ = [t for t in new if t in cur and not t.startswith('lock_') and t not in managed and genre_key(t) in glob_lad659 and not tag_theme(t)]
        copied659_ = any(t not in new and (genre_key(t) in known or genre_key(t) in lad_names.get(f"{r['lib']}_{r['id']}", ())) for t in cur)
        drop659_ = [t for t in cat659_ if len(re.findall(r'[^\W\d_]+', t)) >= 2 or copied659_ or any(len(re.findall(r'[^\W\d_]+', x)) >= 2 for x in cat659_)]
        new = [t for t in new if t not in drop659_]
        new = list(dict.fromkeys(new))  # once each ('Dragons' from the book step and from a theme genre)
        for tt in sorted(r.get('_themes') or ()):
            if tt not in new and tt not in NO_THEME_TAGS and tt.lower() not in tdrops.get(f"{r['lib']}_{r['id']}", ()): new.append(tt)  # F351, F425
        # 'Audible 4.5+' (user 2026-11-15): Audible's overall rating of the rating block >= 4.5 with at least 50 ratings; gone when it drops
        # F637: the icon may be a link ('<a href="..." target="_blank">🏆</a>' - its attributes hold spaces)
        m_ = re.search(r'Audible \((\d+)\):(?:<br\s*/?>|\s)*(?:<a\b[^>]*>[^<]*</a>|\S*)\s*\S*\s*([\d.]+) / 5 - (?:Overall|Gesamt)', r.get('description') or '')
        # user 2026-11-15: cumulative - a 4.8 book has 'Audible 4.5+', 'Audible 4.7+' and 'Audible 4.8+' (filter 4.7+ = everything >= 4.7)
        # user 2026-11-15: only the HIGHEST level per source (a 4.9 book has 'Audible 4.9+' only), at least 50 ratings for both sources
        h_ = re.search(r'Hardcover \((\d+)\):(?:<br\s*/?>|\s)*(?:<a\b[^>]*>[^<]*</a>|\S*)\s*\S*\s*([\d.]+) / 5 - (?:Rating|Bewertung)', r.get('description') or '')
        for src_, mm_, levels in (('Audible', m_, RATING_TAGS), ('Hardcover', h_, HC_RATING_TAGS)):
            best = max((l for l in levels if mm_ and int(mm_.group(1)) >= 50 and float(mm_.group(2)) >= l), default=None)
            for l in levels:
                tag_ = f'{src_} {l}+'
                if l == best and tag_ not in new: new.append(tag_)
                elif l != best and tag_ in new: new.remove(tag_)
        marker = ' '.join([r['title'] or '', r.get('subtitle') or '', r.get('path') or ''] + [x['name'] or '' for x in r['series']] + [str(g) for g in r['genres']] + list(r['narrators']))
        marker = unicodedata.normalize('NFC', marker)  # F530 (round 69): a decomposed 'Hörspiel' (Mac folder / file tag)
        fc = bool(FULL_CAST_RE.search(marker)) or bool(RE_DESC_FULL_CAST703.search(r.get('description') or '')) or len({unicodedata.normalize('NFC', n).strip().lower() for n in r['narrators'] if n and n.strip()}) >= 5
        if 'Cozy' in new and cozy_classic706(r.get('year')): new.remove('Cozy')  # F706
        new = [t for t in new if not tiein_litrpg823(t, r['genres'])]
        if no_sf3102(ctx.get('genre_series_drops'), f"{r['lib']}_{r['id']}", r['genres']): new = [t for t in new if t not in SF_THEMES3102]
        if fc and 'Full Cast' not in new: new.append('Full Cast')
        elif not fc and 'Full Cast' in new: new.remove('Full Cast')
        if new != cur and abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {}, {}, 'tag_cleanup', tags=new, old_tags=cur):
            changed += 1
            gone, added = [t for t in cur if t not in new], [t for t in new if t not in cur]
            logging.info(f"   🔖 TAGS{' (DRY_RUN)' if dry else ''}: '{r['title']}': {('-' + ', -'.join(gone)) if gone else ''}{' ' if gone and added else ''}{('+' + ', +'.join(added)) if added else ''}")
            r['media_tags'] = new
    return changed


LANG_NAMES = {'en': 'English', 'eng': 'English', 'english': 'English', 'englisch': 'English', 'en-us': 'English', 'en-gb': 'English', 'de': 'German', 'deu': 'German', 'ger': 'German', 'german': 'German', 'deutsch': 'German', 'de-de': 'German'}  # F553 (round 89): the spellings abs_ratings.LANGUAGE_MAP knows ('Deutsch' was a 'wrong language')


def fix_languages(ctx, records, allowed):
    """Language consensus (user 2026-11-09: 'only German and English books, everything else is an error'). A book whose language is
    unknown ('und'), not one of the library's languages, or contradicts its series is set to the language of its series when
    (a) at least 2 other books of that series (with a known library language) exist and 90 % of them have that one language, and
    (b) one of them shares a narrator with it
    (the same narrator reads the series in that language: The Dolphins of Pern 'German', read by Mel Foster like the English Pern books).
    lock_language respected; only languages from BOOK_LANGUAGES."""
    if not allowed: return 0
    abs_update, dry = ctx['abs_update'], ctx['dry_run']
    lang = lambda r: LANG_NAMES.get(str(r.get('language') or '').strip().lower(), str(r.get('language') or '').strip())
    # F249: 'Full Cast' / 'Various' are no shared narrator (English and German productions both carry them)
    nk = lambda xs: {_k_ for x in xs or [] if x and (_k_ := name_key(x)) and _k_ not in ('fullcast', 'various', 'variousnarrators', 'unknown', 'multiplenarrators')}
    by = {}
    for r in records:
        for s in r['series']: by.setdefault((r['lib'], series_key(s['name'])), []).append(r)
    changed = 0
    for r in records:
        if 'lock_language' in r['tags'] or 'lock_all' in r['tags'] or 'lock_metadata' in r['tags']: continue
        cur = lang(r)
        # F249 (parallel review round 4): the FIRST series that disagreed won, even when another series of the book confirms its language
        from collections import Counter as _C
        votes_ = []
        for s in r['series']:
            o_ = [o for o in by.get((r['lib'], series_key(s['name'])), []) if o['id'] != r['id'] and lang(o) in allowed]
            if len(o_) >= 2:
                t_, n2_ = _C(lang(o) for o in o_).most_common(1)[0]
                if n2_ >= 0.9 * len(o_): votes_.append(t_)
        if cur in votes_ or len(set(votes_)) > 1: continue
        for s in r['series']:
            others = [o for o in by.get((r['lib'], series_key(s['name'])), []) if o['id'] != r['id'] and lang(o) in allowed]  # 'und'/wrong ones don't vote
            if len(others) < 2: continue
            from collections import Counter
            target, n_ = Counter(lang(o) for o in others).most_common(1)[0]
            if n_ < 0.9 * len(others): continue  # a mixed series (translations side by side) decides nothing
            others = [o for o in others if lang(o) == target]
            if target == cur or not any(nk(o['narrators']) & nk(r['narrators']) for o in others): continue
            if abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'language': target}, {'language': r.get('language')}, 'language_consensus'):
                changed += 1; r['language'] = target
                logging.info(f"   🌐 LANGUAGE{' (DRY_RUN)' if dry else ''}: '{r['title']}': '{cur or '-'}' -> '{target}' (series '{s['name']}': all {len(others)} other books are {target}, same narrator)")
            break
    return changed


FOLDER_NUM_RE = re.compile(r"^(?:book\s*)?0*(\d+(?:\.\d+)?)\s+-\s+")


_LBL_WORD = r'(?:Books?|Volume|Vol\.|Band|Teil|Part)'
_LBL_SEP = rf'([,:]?\s+{_LBL_WORD}\s+|\s*#\s*|\s+)'


def _lbl_words(n):
    w = re.sub(r"[^a-z0-9\s]", ' ', fold_accents((n or '').lower()).replace("'", '')).split()
    while w and w[0] in LEADING_ARTICLES: w = w[1:]
    return ' '.join(w)


def _same_series_name(a, b):
    """a = the name in a label / title, b = the book's series name. 'The Murderbot Diaries' = 'Murderbot Diaries', 'Shadows and Crowns Series' = 'Shadows and Crowns', 'Gentleman Bastards' =
    'Gentleman Bastard' (article, generic word, a plural s). Never a part of a name: 'Legend of Drizzt: Dark Elf Trilogy' != 'Legend of Drizzt'."""
    # F639 (import check 2026-12-11, Poirot Investigates '(Hercule Poirot Mysteries, Book 3)' on 'A Hercule Poirot Mystery' #3): a plural
    # in '-ies' is the singular in '-y'; the series' reading-order note is no part of its name ('A Jack Ryan Novel, Book 21' names 'A Jack
    # Ryan Novel (chronological order)' - a label never carries the note)
    k = lambda x: re.sub(r's\b', '', re.sub(r'ies\b', 'y', series_key(fold_accents(x or '').replace('’', "'").replace("'", ''))))
    if bool(k(a)) and k(a) == k(b): return True
    if (b_ := re.sub(r'(?i)\s*[(\[][^()\[\]]*\border\b[^()\[\]]*[)\]]\s*$', '', b or '').strip()) != (b or '').strip() and bool(k(a)) and k(a) == k(b_): return True
    # the part of a two-part series name: 'Jobless Reincarnation' / 'Mushoku Tensei' of 'Mushoku Tensei: Jobless Reincarnation'
    parts = [x for x in re.split(r'\s*:\s+', b or '') if len(x.split()) >= 2]
    return len(parts) == 2 and any(k(a) == k(x) for x in parts)


def _own_number(n, series, name=None):
    """n is the number of one of the book's series (that series' name ~ name, when a name is given) -> that series, else None."""
    for x in series or []:
        q = str(x.get('sequence') or '').strip()
        if q and re.fullmatch(r'\d+(?:\.\d+)?', q) and float(q) == float(n) and (name is None or _same_series_name(name, x.get('name'))):
            return x
    return None


def series_label(text, series, strict=False):
    """'Defiance of the Fall, Book 10' / 'Defiance of the Fall 10' / 'X #3' / 'Cinnamon Bun: Volume 3': the text is only one of the book's
    OWN series names + its own number -> (series name as written in the text, number, form). form = the separator as written
    (' ', ', Book ', ': Volume ', ' #'). strict: a word or '#' must stand before the number (a subtitle 'Apollo 13' is no label)."""
    m = re.match(rf'^\s*(.+?){_LBL_SEP}(\d+(?:\.\d+)?)\s*$', text or '', re.I)
    if not m: return None
    name, sep, n = m.group(1).strip(), m.group(2), m.group(3)
    if strict and not sep.strip(' ,:'): return None
    if not _own_number(n, series, name): return None
    form = re.sub(r'\s+', ' ', sep)
    form = form if form.strip() else ' '
    return name, n, re.sub(rf'(?i){_LBL_WORD}', lambda w: w.group(0)[0].upper() + w.group(0)[1:].lower(), form)


_WORD_NUM = {w: i for i, w in enumerate('one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen '
                                           'seventeen eighteen nineteen twenty'.split(), 1)}


def _roman(t):
    v = {'i': 1, 'v': 5, 'x': 10, 'l': 50, 'c': 100}; t = t.lower(); n = 0
    for i, ch in enumerate(t):
        n += -v[ch] if i + 1 < len(t) and v[ch] < v[t[i + 1]] else v[ch]
    return n


def _label_text(t):
    """Subtitle label spellings -> the plain form: '(Discworld Novel 7)' -> 'Discworld Book 7', 'Book Nine Of The Spellmonger Series'
    -> 'Book 9 of The Spellmonger Series', 'The Wheel Of Time, Book II' -> '..., Book 2', "Book Two of 'The Wheel of Time'", 'Expanse Bk 9'."""
    t = (t or '').strip().strip(',').strip()
    if re.fullmatch(r'\(([^()]+)\)', t): t = t[1:-1].strip()
    t = re.sub(r'(?i)\s*\(light novel\)', '', t)  # 'Jobless Reincarnation (Light Novel) Vol. 25'
    t = re.sub(r"['‘’\"“”]", '', t)
    t = re.sub(r'(?i)\b(?:novel|bk\.?|number|no\.)(?=\s+\w)', 'Book', t)
    t = re.sub(r'(?i)\bnovella(?=\s+\d)', 'Book', t)  # F583: 'Skyward Flight: Novella 1' on Skyward Flight #1 is the own label
    t = re.sub(rf'(?i)\b({_LBL_WORD}|Book)\s+({"|".join(_WORD_NUM)})\b', lambda m: f"{m.group(1)} {_WORD_NUM[m.group(2).lower()]}", t)
    t = re.sub(rf'(?i)\b({_LBL_WORD}|Book)\s+([ivxlc]{{1,6}})\b', lambda m: f"{m.group(1)} {_roman(m.group(2))}", t)
    return t


def _subtitle_label(t, series):
    """The whole text only names the book's own series and number: 'Discworld, Book 1', 'Book 18 of the Spellmonger Series',
    'Book 2' / 'Volume 6' alone, 'Volume 4: My Quiet Blacksmith Life in Another World, Book 4', subtitle loop 2026-11-15: word and
    roman numbers, '(Discworld Novel 7)', 'Book Sixteen in The Wandering Inn Series', 'Number 3 in the Series', 'Expanse Bk 9'."""
    t = _label_text(t)
    if series_label(t, series, strict=True): return True
    if (m := re.match(rf'^{_LBL_WORD}\s+(\d+(?:\.\d+)?)\s+(?:of|in)\s+(.+)$', t, re.I)) and (
            _own_number(m.group(1), series, m.group(2)) or (re.fullmatch(r'(?i)the\s+series', m.group(2).strip()) and _own_number(m.group(1), series))): return True
    if (m := re.match(rf'^{_LBL_WORD}\s+(\d+(?:\.\d+)?)$', t, re.I)) and _own_number(m.group(1), series): return True
    if (m := re.match(rf'^({_LBL_WORD}\s+\d+(?:\.\d+)?)\s*:\s*(.+)$', t, re.I)) and _subtitle_label(m.group(1), series) and _subtitle_label(m.group(2), series): return True
    return False


# F652 (corpus batch 7, review300_g4: 'Keine Regeln - Warum Netflix so erfolgreich ist', "Build Your Winner's Circle for Ultimate Success"
# dropped as ad copy): 'winner' not in the possessive, 'Netflix' only as a screen-adaptation note ('Netflix-Original', 'Netflix series /
# film', 'on / now / auf / bei Netflix')
_MARKETING = re.compile(r"(?i)\b(?:best-?sell\w*|award|winner(?!['’]s)|audies|netflix(?=\s*-|\s+(?:series|serie|original|film|movie|show|hit|"
                        r"adaptation|verfilmung))|(?<=on\s)netflix|(?<=now\s)netflix|(?<=auf\s)netflix|(?<=bei\s)netflix|prime original|now a major|instant (?:sunday|new york)|"
                        r"(?:tiktok|booktok|bookstagram|instagram|youtube|internet|viral|overnight|international|global|worldwide|publishing|literary|bestselling|"
                        r"(?:the|an?|die|der|eine?)\s+(?:[\w-]+\s+){0,3}?[\w-]*?)sensation(?!\s+seeking)(?!\s+(?-i:[A-Z]))|[\wäöüß]+-sensation|"
                        r"sunday times|new york times|meets the|riotous\s+(?:[\w-]+\s+){0,2}?(?:romp|comed(?:y|ies)|rom-?com|read|adventure|tale|novel|caper)|"  # F678: not 'A Riotous History of'
                        # F670 (review300_g32 5.3 B0HJB7ZJBX 'He’s not your Prince Charming'): 'gripping' / 'charming' only as praise of the book
                        r"(?:a|an|this|the|so|utterly|truly)\s+(?:[\w-]+\s+){0,2}?(?:gripping|charming)|(?:gripping|charming)(?:\s+[\w-]+){0,3}?\s+(?:novel|read|thriller|story|romance|rom-?com|mystery|page-?turner|tale|debut|saga|series|adventure|suspense|cozy|cosy)s?|"
                        r"explosive new|new novel in the)\b|(?:^|[.!?]\s+|\s[-–—]\s+)prepare\s+for\b"
                        r"|\bheart-warming\s+(?:[\w-]+\s+){0,3}?(?:novel|read|romance|rom-?com|page-?turner|debut|saga|escape)\b|\bheart-warming\W*$|(?-i:\bheart-warming\b)"
                        r"|(?-i:\bSENSATION\b)|\bmillion[-\s]+cop(?:y|ies)\b"
                        r"|^\W*(?:(?:the|an?)\s+)?groundbreaking\s+(?:new|novel|book|bestseller|debut|memoir|from|international|national|sequel|series|thriller|first)\b")
# F661A (corpus batch 16 part A, review300_g17 outside the sample: 'The High Sensation Seeking Highly Sensitive Person', 'Advice &
# Inspiration from YouTube Sensation Chelsea Crockett', 'The Heart-warming Tale of a Life-saving Friendship', '9 Epic Ways to Prepare for
# Adulthood, …', review300_g16 'The Groundbreaking Story of the World's First Talking Dog' were cut as ad copy): 'sensation' only as
# '<article / platform / hype word> sensation' not followed by a name ('The epic fantasy sensation – prepare for …' stays ad copy), 'Prepare
# for' only as an opening imperative (also after ' – '), a capitalised 'Heart-warming' only before a reading noun or at the end (the
# sentence-case blurb 'A hilarious and heart-warming story of …' stays ad copy), 'SENSATION' / 'million copy', 'groundbreaking'
# only before a book / news word
# F653 (corpus batch 8, review300_g5 'The Swans of Harlem': '... Their Reclamation of a Groundbreaking History'): 'groundbreaking' is ad copy
# only as the line's opening word ('The groundbreaking new novel ...'), not inside a real subtitle  # loop 2026-11-30 (F80): Iron Gold 'The explosive new novel in the Red Rising series'

_EDITION = re.compile(r"(?i)^\W*(?:(?:collector'?s|deluxe|special|anniversary|illustrated|5x8|library|limited|signed|hardcover|paperback)\s*)+"
                      r"(?:edition)?(?:\s+hardcover)?\W*$|^\W*graphic novel\W*$|\[(?:paperback|hardcover|kindle)[^\]]*\]")


def joined_label_parts(t):
    """F463: series labels joined by ', ' ('Chainfire Trilogy, Part 3, Sword of Truth, Book 11') -> the labels, None for one. The split
    is after a number that a word follows - 'Book 3, 4' and 'Book 5, 6' (ranges) stay one."""
    parts = [p.strip() for p in re.split(r'(?<=\d)\s*,\s+(?=[^\d\s])', _label_text(t or '')) if p.strip()]
    return parts if len(parts) >= 2 else None


# F599 (field loop titles round 11): a narrator / edition tail of a SERIES name ('Harry Potter - Gesprochen von Rufus Beck', 'Harry Potter
# (Narrated by Stephen Fry)') is no part of the name a label / tagline uses ('Harry Potter 1' on that series #1)
_NARR_TAIL599 = re.compile(r"(?i)\s*(?:\s[-–]\s+|[(\[]\s*)(?:gesprochen|gelesen|erz(?:ä|ae)hlt|narrated|read|performed)\s+(?:von|by)\s+[^()\[\]:]{2,60}?[)\]]?\s*$")


def edition_free_series599(series):
    """F599: the book's series + each name without its narrator tail (same number) - for the label / tagline checks only."""
    add = []
    for x in series or []:
        if not isinstance(x, dict) or not x.get('name'): continue
        # F642 (corpus test 2026-12-11): also without Audible.de's English translation / an edition note in brackets ('Weiße Nächte [White
        # Nights]', 'Rocky Mountain-Liebe [Rocky Mountain Love]', 'Nuclear Dawn [German Edition]': the label 'Weiße Nächte 2' is the own one)
        for b in (_NARR_TAIL599.sub('', str(x['name'])).strip(), _ED_BR642.sub('', str(x['name'])).strip(), en_bracket642(x['name'], 'german') or ''):
            if b and b != str(x['name']).strip() and len(series_key(b)) >= 3 \
                    and not any(isinstance(y, dict) and str(y.get('name') or '').strip() == b for y in list(series) + add):
                add.append(dict(x, name=b))
    return list(series) + add if add else series


_ED_BR642 = re.compile(r"(?i)\s*[(\[]\s*(?:german|deutsche|english)\s+(?:edition|ausgabe)\s*[)\]]\s*$")


def series_base600(name):
    """F600 (field loop titles round 11): the own series' name without a 'World' / 'Universe' suffix ('First Law World' -> 'First Law';
    'Saga' is a generic word already) - a tagline naming the base names the own series ('A First Law Novel'). None: no such suffix."""
    b = re.sub(r'(?i)\s+(?:world|universe)$', '', str(name or '').strip())
    return b if b != str(name or '').strip() and len(series_key(b)) >= 3 else None


def fix_quotes604(t):
    """F604 (field loop titles round 11): broken quoting from Audible (CSV-doubled marks) - `Includes 'Duel"" and ""Throttle""` -> "Includes
    'Duel' and 'Throttle'": doubled marks collapse, a pair opened with one mark and closed with the other takes the opening mark, and the
    repaired text uses the marks of its first pair. Text without doubled / mismatched marks comes back unchanged (apostrophes stay)."""
    s0 = t or ''
    mix_ = re.compile(r"""(?<!\w)'([^'"]+)"(?!\w)|(?<!\w)"([^'"]+)'(?!\w)""")
    if '""' not in s0 and not mix_.search(s0): return t
    s_ = re.sub(r'"{2,}', '"', s0)
    s_ = re.sub(r"""(?<!\w)'([^'"]+)"(?!\w)""", r"'\1'", s_)
    s_ = re.sub(r"""(?<!\w)"([^'"]+)'(?!\w)""", r'"\1"', s_)
    if fp_ := re.search(r"""(?<!\w)(['"])[^'"]+\1(?!\w)""", s_):
        q_ = fp_.group(1); o_ = '"' if q_ == "'" else "'"
        s_ = re.sub(rf"""(?<!\w){o_}([^'"]+){o_}(?!\w)""", lambda m: f"{q_}{m.group(1)}{q_}", s_)
    s_ = re.sub(r'\s{2,}', ' ', s_).strip()
    return s_ if s_ != s0 else t


_SER_TAG558 = re.compile(r"(?i)^\s*(?:an?|ein|eine|the)\s+(.+?)(?:\s+|-)(?:novels?|novellas?|books?|stor(?:y|ies)|tales?|memoirs?|mystery|"
                         r"standalones?|romances?|westerns?|krimis?|"  # F642: 'An Unlucky 13 Standalone', 'A Moo U Hockey Romance'
                         r"thriller|roman|novelle|geschichte|abenteuer|adventures?|fables?)\s*$")  # F567: 'An Amina al-Sirafi Adventure'; F583: 'A Discworld Fable'


def series_tagline558(sub, series):
    """F558 (user 2026-12-06, field loop titles): the subtitle only names one of the book's OWN series, without a number ('A Discworld
    Novel', 'A Mistborn Novel' on The Mistborn Saga, 'Ein Scheibenwelt-Roman', 'Drenai Series', 'Green Bone' on The Green Bone Saga,
    'A Memoir by Lady Trent' on Memoirs by Lady Trent). Genre taglines ('An Apocalypse LitRPG', 'A LitRPG Adventure') name no series: stay."""
    s = (sub or '').strip()
    # F642 (corpus test 2026-12-11): ' by <Name>' after an own-series tagline ('A Mitch Rapp Novel by Don Bentley' - the continuation's
    # author) is no part of it; 'A Memoir by Lady Trent' (the name IS the series) is checked as before
    if (mb := re.match(r"^((?i:an?|ein|eine)\s.+?)\s+(?i:by|von)\s+(?:[A-Z][\w.'’-]*\s+){0,3}[A-Z][\w.'’-]+$", s)) and series_tagline558(mb.group(1), series): return True
    # "Ranger's Apprentice (chronological order)": the reading-order note is no part of the name
    names = [re.sub(r'(?i)\s*[(\[][^()\[\]]*\border\b[^()\[\]]*[)\]]\s*$', '', str(x.get('name') or '')).strip() for x in series or [] if isinstance(x, dict) and x.get('name')]
    names += [b for nm in names if (b := series_base600(nm))]  # F600: 'A First Law Novel' on First Law World
    # a collection names what the book is ('The Cosmere Collection', 'The Throne of Glass Novellas') - stays. F569: a digit of the series
    # name itself is no number ('A Mickey7 Novel' on Mickey7)
    s_nd = re.sub('|'.join(re.escape(x) for x in names if re.search(r'\d', x)) or r'(?!x)x', '', s, flags=re.I)
    if not s or re.search(r'\d', s_nd) or re.search(r'(?i)\b(?:collection|anthology|omnibus|novellas|stories)\b', s): return False
    cands = [s, re.sub(r'(?i)^(?:an?|ein|eine)\s+', '', s)] + ([m.group(1)] if (m := _SER_TAG558.match(s)) else [])
    if any(len(series_key(c)) >= 3 and _same_series_name(c, nm) for c in cands for nm in names): return True
    # F583 (field loop titles round 6, user 2026-12-07): more spellings of the own series as a tagline - 'A Novel of the Dresden Files' /
    # 'A Tale from Redwall' / 'A Chronicle of the Black Company' (a noun + of / from + the series), 'An Accidental Alchemist Mystery' on
    # Accidental Alchemist Mysteries (the noun in the plural), "Anne McCaffrey's Dragonriders of Pern" on Pern (an author's possessive in
    # front; F561 spellings count), 'A Drizzt Novel' on Legend of Drizzt (the name after 'of' - Drizzt's sub-series stay, they have a number)
    if m and any(len(series_key(c)) >= 3 and _same_series_name(re.sub(r'(?i)y$', 'ies', c), nm) for c in cands[1:2] for nm in names): return True
    al = []  # F561 spellings only here: 'Dragonlady of Pern' (a real subtitle) is no 'Dragonriders of Pern'
    # ('The Story of a Season' on Seasons is a real subtitle: only 'A / An <noun> of', never 'of a / an')
    if (mo := re.match(r'(?i)^\s*an?\s+(?:novel|tale|story|book|chronicle|adventure|mystery|fable)\s+(?:of|from)\s+(.+?)\s*$', s)) and not re.match(r'(?i)an?\s', mo.group(1)):
        al.append(mo.group(1))
    # F596 (confirmation round 8): 'A Short Story from the World of His Dark Materials and The Book of Dust' - 'short', 'the world of' and
    # one own series of an 'X and Y' pair (each part must be the FULL own name: 'Of Blood and Bone' is never split into a match)
    if mw := re.match(r'(?i)^\s*an?\s+(?:short\s+)?(?:novel|novella|tale|story|book|chronicle|adventure|mystery|fable)\s+(?:of|from|set\s+in)\s+'
                      r'(?:the\s+)?(?:world|universe)\s+of\s+(.+?)\s*$', s):
        al.append(mw.group(1))
        al.extend(p_ for p_ in re.split(r'\s+(?:and|&)\s+', mw.group(1)) if p_ != mw.group(1))
    elif mw := re.match(r'(?i)^\s*an?\s+short\s+(?:story|novel|tale)\s+(?:of|from)\s+(.+?)\s*$', s):
        al.append(mw.group(1))
    if mp := re.match(r"^\s*(?:[A-Z][\w.]*\s+){0,3}[A-Z][\w.-]*['’]s\s+(.+?)\s*$", s): al.append(mp.group(1))
    if any(len(series_key(c)) >= 3 and (_same_series_name(c, nm) or _alias_name561(c, nm)) for c in al for nm in names): return True
    if bool(m) and len(series_key(m.group(1))) >= 4 and any(
            (mt := re.match(r'(?i)^(.+?)\s+of\s+(?:the\s+)?(.+)$', nm)) and series_key(mt.group(2)) == series_key(m.group(1)) for nm in names): return True
    # F642: the new nouns (standalone, romance, western, krimi) need the FULL own name above - 'A Hockey Romance' on Moonshot Hockey is a genre
    return bool(m) and not re.search(r'(?i)(?:\s|-)(?:standalones?|romances?|westerns?|krimis?)\s*$', s) and tagline_words639(m.group(1), names)


_TAG639_STOP = {'the', 'a', 'an', 'of', 'and', 'series', 'saga', 'trilogy', 'cycle', 'novel', 'novels', 'book', 'books', 'chronicles', 'mystery',
                'mysteries', 'thriller', 'thrillers', 'story', 'stories', 'tale', 'tales', 'adventure', 'adventures'}
# genre words: 'A Fantasy Novel' / 'A Cozy Mystery' / 'A Psychological Thriller' name no series even when a series name holds the word
_TAG639_GENRE = {'fantasy', 'litrpg', 'gamelit', 'progression', 'cultivation', 'xianxia', 'wuxia', 'isekai', 'dungeon', 'apocalyptic', 'apocalypse',
                 'portal', 'sci', 'fi', 'scifi', 'science', 'fiction', 'space', 'opera', 'romance', 'romantic', 'cozy', 'cosy', 'crime', 'detective',
                 'paranormal', 'urban', 'dark', 'epic', 'military', 'historical', 'psychological', 'supernatural', 'horror', 'comedy', 'comic',
                 'humorous', 'suspense', 'legal', 'political', 'spy', 'christmas', 'holiday', 'short', 'small', 'town', 'love', 'murder', 'new',
                 'first', 'final', 'last', 'complete', 'original', 'standalone', 'young', 'adult', 'novella', 'novellas', 'literary', 'gothic'}
_OCCASION642 = {'holiday', 'christmas', 'short', 'halloween', 'valentine', 'valentines', 'thanksgiving', 'easter', 'novella', 'prequel', 'bonus'}


_RANK647 = {'detective', 'det', 'ds', 'di', 'dci', 'dc', 'dsi', 'inspector', 'chief', 'sergeant', 'sgt', 'agent', 'special', 'captain', 'capt',
            'lieutenant', 'lt', 'kommissar', 'kommissarin', 'commissario', 'sheriff', 'officer', 'fbi', 'pi', 'dr', 'doctor'}
_GENRE647X = {'action', 'medical', 'techno', 'conspiracy', 'vigilante', 'assassin', 'police', 'procedural', 'western', 'cozy'}


def tagline_words639(core, names):
    """F639 (import check 2026-12-11): the words of an own-series tagline 'A/An <core> Novel|Mystery|...' and one of the book's series names
    hold each other - 'A Maid Novel' on 'Molly the Maid' (core words in the name), 'A Matthew Shardlake Mystery' on 'Shardlake' (the name
    at the end of the core after at most two capitalised words, a hero's first name; not a plural name - 'A Texas Reckoners Novel' stays). Only the distinctive words count (articles, 'novel', 'series' ...
    left out); a core with a genre word ('A Cozy Fantasy Novel') is never a series label."""
    w = lambda x: [y for y in re.sub(r"[^a-z0-9\s]", ' ', fold_accents(str(x or '').lower()).replace("'", '').replace('’', '').replace('&', ' and ')).split()
                   if y not in _TAG639_STOP]
    cw = w(core)
    # F642 (corpus test 2026-12-11): an occasion / length word next to the FULL own name - 'A Stephanie Plum Holiday Novel' on Stephanie
    # Plum, 'A Sigma Force Short Story', 'A Martina Monroe Christmas Thriller' (the whole rest must be the name: 'A Christmas Novel' stays)
    if (cw2 := [y for y in cw if y not in _OCCASION642]) != cw and cw2 and not any(y in _TAG639_GENRE or y.isdigit() for y in cw2) \
            and len(''.join(cw2)) >= 4 and any(cw2 == w(nm) for nm in names): return True
    # F647 (corpus batch 3, cat. M): a rank / title in front of the hero's name ('A Detective Hole Novel' on Harry Hole Series, 'A DS George
    # Cross Mystery' on George Cross Mysteries, 'A Detective Matthew Venn Novel'): the rest must END the name (4+ letters, no genre word;
    # 'Inspector Morse' is no 'Morse Code Kids Club Detectives')
    if (cw5 := [y for y in cw if y not in _RANK647]) != cw and cw5 and len(''.join(cw5)) >= 4 and not any(y in _TAG639_GENRE or y.isdigit() for y in cw5) \
            and any(cw5 == w(nm)[len(w(nm)) - len(cw5):] for nm in names if len(''.join(w(nm))) >= 4): return True
    # F647: genre words next to the FULL own name ('A DJ Slaughter Action Adventure Thriller' on DJ Slaughter); a part of the name stays a
    # genre ('A Hockey Romance' on Moonshot Hockey)
    if (cw6 := [y for y in cw if y not in _TAG639_GENRE and y not in _GENRE647X]) != cw and len(''.join(cw6)) >= 5 \
            and not any(y.isdigit() for y in cw6) and any(cw6 == w(nm) for nm in names): return True
    if not cw or any(y in _TAG639_GENRE or y.isdigit() for y in cw) or len(''.join(cw)) < 4: return False
    caps = {y.lower() for y in re.findall(r"\b[A-Z][\w'’-]*", core or '')}
    for nm in names:
        nw = w(nm)
        if not nw or len(''.join(nw)) < 4: continue
        if set(cw) <= set(nw): return True
        # the name at the END of the core after one or two capitalised words (a hero's first name: 'Matthew Shardlake' on Shardlake);
        # a plural group name stays another series' tagline (F558: 'A Texas Reckoners Novel' on Reckoners), so does 'X Universe'
        extra = cw[:len(cw) - len(nw)]
        if len(cw) > len(nw) and cw[len(cw) - len(nw):] == nw and len(extra) <= 2 and not nw[-1].endswith('s') \
                and all(y in {re.sub(r"['’]", '', c) for c in caps} for y in extra): return True
    return False


_GENRE567 = re.compile(r"(?i)^an?\s+(?:[\w'’-]+\s+){0,5}?(?:litrpg|gamelit|progression|cultivation|xianxia|wuxia|isekai|dungeon|apocalyptic|"
                       r"apocalypse|portal|fantasy|sci-?fi|space opera|thriller|mystery|romance|adventure|saga|epic|series)\b[^\d()\[\]:]*$")


def tagline_label567(sub, series):
    """F567 (field loop titles round 2, user 2026-12-06): a tagline + the book's OWN number - 'A LitRPG Adventure, Book 1' / 'A Xianxia
    Cultivation Series, Book 1' / 'Book 6: A Deck-Building LitRPG' -> the genre tagline alone; the own series' tagline goes whole ('An Amina
    al-Sirafi Adventure, Book Two' on Amina al-Sirafi #2 -> ''); an own label + a genre tagline in brackets ('The Ripple System, Book 1
    (A Fantasy LitRPG Series)') -> the tagline. Another number / no tagline -> None (the other rules decide)."""
    t, s_ = _label_text(sub), (sub or '').strip()
    if m := re.match(rf'^(.+?),?\s+{_LBL_WORD}\s+(\d+(?:\.\d+)?)$', t, re.I):  # 'tagline, Book N' (the tagline as written, not _label_text's)
        tag, n, o_ = m.group(1).strip(), m.group(2), re.sub(rf'(?i),?\s+{_LBL_WORD}\s+\S+\s*$', '', s_)
    elif m := re.match(rf'^{_LBL_WORD}\s+(\d+(?:\.\d+)?)\s*(?::|\s[-–])\s+(.+)$', t, re.I):  # 'Book N: tagline'
        tag, n, o_ = m.group(2).strip(), m.group(1), re.sub(rf'(?i)^{_LBL_WORD}\s+\S+\s*(?::|\s[-–])\s+', '', s_)
    else: tag = n = o_ = None
    if tag and (own_ := _own_number(n, series)):
        if series_tagline558(tag, [own_]): return ''  # the tagline names the series of that number ('The Shannara Series, Book 1' on #11: no)
        # F649 (corpus batch 4, review300_f1 #288 'A DC Smith Investigation Series, Book 1' on DC Smith #1 - the genre check kept 'A DC Smith
        # Investigation Series'): the FULL own series name inside an 'A ... Series / Novel / Mystery' tagline with the own number = the own label
        pk_ = lambda x: ' ' + ' '.join(_w647(re.sub(r'(?i)\s*[(\[][^()\[\]]*[)\]]\s*$', '', str(x or '')))) + ' '
        # only a short tagline AROUND the name (no brackets / ':', at most 4 other words): 'A Practical Guide to ... (Positive Psychology Coaching
        # Series, Book 8)' is a real subtitle + a bracket label - the bracket rules decide
        if re.match(r'(?i)^(?:an?|ein|eine)\s', tag) and not re.search(r'[()\[\]:]', tag) and len(pk_(own_.get('name')).strip()) >= 4 \
                and pk_(own_.get('name')) in pk_(tag) and len(pk_(tag).split()) - len(pk_(own_.get('name')).split()) <= 4: return ''
        if not _GENRE567.match(tag): return None
        return o_.strip() if _GENRE567.match(o_.strip()) else tag
    if (m := re.match(r'^(.*\S)\s*\(([^()]+)\)\s*$', (sub or '').strip())) and _GENRE567.match(m.group(2).strip()) \
            and (_subtitle_label(m.group(1), series) or own_alias_label561(m.group(1), series)):
        return m.group(2).strip()
    return None


_ORD561 = {w: i for i, w in enumerate('first second third fourth fifth sixth seventh eighth ninth tenth'.split(), 1)}
_ALIAS_TAIL561 = frozenset({'chronicles', 'chronicle', 'series', 'saga', 'sequence', 'cycle', 'novels', 'books', 'trilogy'})


def _alias_name561(lbl, name):
    """F561: the label's series name is the book's series under another spelling - 'the Dune Chronicles' (the name + generic words),
    'Dragonriders of Pern' / 'A Novel of the Dresden Files' (one or two words + 'of' before the name). A sub-series is none: a name with
    ':' / ' - ' / brackets ('Legend of Drizzt: Homecoming') or other words in front ('Last Chronicles of Thomas Covenant')."""
    if not lbl or not name or re.search(r':|\s[-–]\s|[()\[\]]', lbl): return False
    if _same_series_name(lbl, name): return True
    # F566 (field loop titles round 2): a name 'X/Y' ('Abhorsen/The Old Kingdom') - each part is a spelling of the series
    if '/' in name and any(len(p_.strip()) >= 3 and _alias_name561(lbl, p_.strip()) for p_ in name.split('/')): return True
    lw, nw = _lbl_words(lbl).split(), _lbl_words(name).split()
    while lw and lw[-1] in _ALIAS_TAIL561: lw.pop()
    while nw and nw[-1] in _ALIAS_TAIL561: nw.pop()
    if not lw or not nw or not any(len(x) >= 3 for x in nw): return False
    if lw == nw: return True
    # F566: the same words in another order / without the generic words ('The Fallen and the Faithful' = 'The Faithful and the Fallen',
    # 'Black Company Series' = 'Chronicles of the Black Company'), or the first 2+ words before 'and' / 'of' ('Percy Jackson' of 'Percy
    # Jackson and the Olympians', 'Harper Hall Trilogy' of 'Harper Hall of Pern'). Other words in the label = a sub-series: no alias
    gen_ = _ALIAS_TAIL561 | {'of', 'the', 'and', 'a', 'an'}
    ls_, ns_ = {x for x in lw if x not in gen_}, {x for x in nw if x not in gen_}
    if ls_ and ls_ == ns_ and any(len(x) >= 3 for x in ls_): return True
    if len(ls_) >= 2 and len(nw) > len(lw) and nw[:len(lw)] == lw and nw[len(lw)] in ('and', 'of'): return True
    pre = lw[:-len(nw)] if len(lw) > len(nw) and lw[-len(nw):] == nw else []
    if pre and pre[-1] == 'the': pre = pre[:-1]
    return 2 <= len(pre) <= 3 and pre[-1] == 'of'


def own_alias_label561(t, series):
    """F561 (user 2026-12-06, field loop titles): the subtitle is the book's OWN series label (its own number) under another spelling of the
    series name: 'Dragonriders of Pern, Book 18' on Pern #18, 'Book Six in the Dune Chronicles' on Dune #6, 'The First Book of
    Nampeshiweisit' on Nampeshiweisit #1. Labels of another volume / sub-series stay (F373 / F450: Drizzt, Light of Terra)."""
    t = _label_text(t)
    t = re.sub(r'(?i)^(?:the\s+)?(' + '|'.join(_ORD561) + r')\s+(?:book|volume|part)\s+(of|in)\s+', lambda m: f"Book {_ORD561[m.group(1).lower()]} {m.group(2)} ", t)
    if m := re.match(rf'^(.+?)[,:]?\s+{_LBL_WORD}\s+(\d+(?:\.\d+)?)$', t, re.I): name, n = m.group(1), m.group(2)
    elif m := re.match(rf'^{_LBL_WORD}\s+(\d+(?:\.\d+)?)\s+(?:of|in)\s+(.+)$', t, re.I): name, n = m.group(2), m.group(1)
    else: return False
    return any(_alias_name561(name, x.get('name')) for x in series or [] if isinstance(x, dict) and _own_number(n, [x]))


def other_number_label570(t, series):
    """F570 (user 2026-12-06, field loop titles round 3): the text is a label of one of the book's OWN series (its name or another spelling
    of it, F561) with ANOTHER number than the series field - 'Awaken Online, Book 12' on Awaken Online #8 (the label counts the whole
    universe), 'Dragonriders of Pern, Book 3' on Pern #5, 'Book One Of The Spellmonger Series' on #17.5. The series field holds the
    number (user: such subtitles go; the number itself is checked in the series loop). Also behind a bare 'A Novel' ('A Novel (Kingsbridge,
    Book 5)' on #4). Only with a label word: 'Eragon 3' / 'Dark Tower V' stay; sub-series ('Legend of Drizzt: Dark Elf Trilogy, Book 3',
    'Shadow of Terra, Book 3') and other series' labels stay too. Only the library-wide last subtitle step uses it - clean_series_label_subtitle
    (imports, identity switch, Hardcover tails) keeps another number as before."""
    if (m := re.match(r'^(.*\S)\s*\(([^()]+)\)\s*$', (t or '').strip())) and re.fullmatch(r'(?i)(?:an?\s+)?novel', m.group(1).strip(' ,:-')):
        t = m.group(2)
    t = _label_text(t)
    t = re.sub(r'(?i)^(?:the\s+)?(' + '|'.join(_ORD561) + r')\s+(?:book|volume|part)\s+(of|in)\s+', lambda m: f"Book {_ORD561[m.group(1).lower()]} {m.group(2)} ", t)
    if m := re.match(rf'^(.+?)[,:]?\s+{_LBL_WORD}\s+(\d+(?:\.\d+)?)$', t, re.I): name, n = m.group(1), m.group(2)
    elif m := re.match(rf'^{_LBL_WORD}\s+(\d+(?:\.\d+)?)\s+(?:of|in)\s+(?:the\s+)?(.+?)(?:\s+series)?$', t, re.I): name, n = m.group(2), m.group(1)
    else: return False
    if _own_number(n, series): return False
    own = [x for x in series or [] if isinstance(x, dict) and re.fullmatch(r'\d+(?:\.\d+)?', str(x.get('sequence') or '').strip())]
    return any(_same_series_name(name, x.get('name')) or _alias_name561(name, x.get('name')) for x in own)



def bracket_own_label611(sub, series):
    """F611 (field loop titles round 13): '<other series' label> (<own series' label>)' -> the label in front. The bracket names one of the
    book's OWN series (its name or another spelling, F561) with a label word and a number, the part in front is the label of ANOTHER
    series (a sub-series / parent: '<name>, Book N'), and one of the two numbers is the own series' number - Audible's 'Light of Terra,
    Book 4 (The Duchy of Terra, Book 1)' on The Duchy of Terra #4 (numbers swapped) -> 'Light of Terra, Book 4', like 'Shadow of Terra,
    Book 1' on #7 without a bracket. None = no such subtitle (own label in front: F570 / the label cleaner; a tagline in front: F589)."""
    m = re.match(r'^(.*\S)\s*\(([^()]+)\)\s*$', (sub or '').strip())
    if not m: return None
    lab = lambda t: re.match(rf'^(.+?)[,:]?\s+{_LBL_WORD}\s+(\d+(?:\.\d+)?)$', _label_text(t), re.I)
    out, inn = lab(m.group(1)), lab(m.group(2))
    if not out or not inn or re.search(r'[()\[\]]', out.group(1)): return None
    own = [x for x in series or [] if isinstance(x, dict) and x.get('name') and re.fullmatch(r'\d+(?:\.\d+)?', str(x.get('sequence') or '').strip())]
    is_own = lambda name, x: _same_series_name(name, x['name']) or _alias_name561(name, x['name'])
    if any(is_own(out.group(1), x) for x in own) or len(series_key(out.group(1))) < 3: return None
    for x in own:
        if is_own(inn.group(1), x) and float(x['sequence']) in (float(inn.group(2)), float(out.group(2))): return m.group(1).strip(' ,:-')
    return None


def series_place575(sub, series):
    """F575 (field loop titles round 4, confirmation round 1): the subtitle names only the book's OWN series by its place in it - 'The Final
    Book of The 5th Wave' on The 5th Wave #3, 'The Fifth Chronicle of the Black Company' on Chronicles of the Black Company #5 (generally
    'The <ordinal> Book of <series>'). An ordinal must be the own number ('final' / 'last' need none); sub-series ('A Chronicle of the
    Black Company: The First Book of A Pitiless Rain') and other series stay."""
    # user 2026-12-07: '<own series> Prequel / Sequel' is the same kind of hint ('Maze Runner Prequel' on The Maze Runner #4)
    # F583: also after a comma, and on a name with a reading-order note ('The Shannara Series, Prequel' on 'Shannara (Chronological Order)')
    # F600 (field loop titles round 11): "The sequel to 'The Book of the New Sun'" on The Book of the New Sun #5 - the own series (or its
    # base without 'World' / 'Universe') after 'the / a sequel / prequel to'. 'A Companion to Seraphina' stays (user: decided)
    if (sq := re.match(r"""(?i)^\s*(?:the|an?)\s+(?:sequel|prequel)\s+to\s+['"‘’“”]?(.+?)['"‘’“”]?\s*$""", sub or '')) and not re.search(r':|\s[-–]\s|[()\[\]\d]', sq.group(1)):
        for x in series or []:
            if not isinstance(x, dict) or not x.get('name'): continue
            nm = re.sub(r'(?i)\s*[(\[][^()\[\]]*\border\b[^()\[\]]*[)\]]\s*$', '', str(x['name'])).strip()
            if len(series_key(sq.group(1))) >= 3 and any(_same_series_name(sq.group(1), c) for c in [nm, series_base600(nm)] if c): return True
    if (pq := re.match(r'(?i)^\s*(?:an?\s+|the\s+)?(.+?),?\s+(?:prequel|sequel)\s*$', sub or '')) and not re.search(r':|\s[-–]\s|[()\[\]\d]', pq.group(1)) \
            and any(len(series_key(pq.group(1))) >= 3 and _same_series_name(pq.group(1), re.sub(r'(?i)\s*[(\[][^()\[\]]*\border\b[^()\[\]]*[)\]]\s*$', '', str(x.get('name') or '')).strip())
                    for x in series or [] if isinstance(x, dict)):
        return True
    m = re.match(r'(?i)^\s*(?:the\s+)?(' + '|'.join(_ORD561) + r'|final|last|concluding)\s+(.+?)\s*$', sub or '')
    if not m or re.search(r':|\s[-–]\s|[()\[\]]', m.group(2)): return False
    rest, n = m.group(2), _ORD561.get(m.group(1).lower())
    cands = [rest] + ([mm.group(1)] if (mm := re.match(r'(?i)^(?:book|novel|volume|part|instal?lment)\s+(?:of|in)\s+(.+)$', rest)) else [])
    for x in series or []:
        if not isinstance(x, dict) or not x.get('name') or (n is not None and not _own_number(n, [x])): continue
        nm = re.sub(r'(?i)\s*[(\[][^()\[\]]*\border\b[^()\[\]]*[)\]]\s*$', '', str(x['name'])).strip()
        if any(len(series_key(c)) >= 3 and (_same_series_name(c, nm) or _alias_name561(c, nm)) for c in cands): return True
    return False


def range_label577(sub, series):
    """F577 (field loop titles round 5, confirmation round 2): the subtitle is an own-series label with the number RANGE the series field
    holds - 'Legend of the Arch Magus, Book 11-12' / 'Books 13 and 14' / 'Book 1, 2' / bare 'Books 7-8' on Legend of the Arch Magus #11-12
    (packs / omnibus volumes). Another range, a single series number ('Book 3, 4' on Discworld #3) or another series' name: no."""
    t = _label_text(sub)
    m = re.match(rf'^(?:(.+?)[,:]?\s+)?{_LBL_WORD}\s+(\d+(?:\.\d+)?)\s*(?:-|–|,|&|\band\b|\bto\b)\s*(\d+(?:\.\d+)?)$', t, re.I)
    # F642 (corpus test 2026-12-11): Audible.de's bare '<series> N-M' ('Tee? Kaffee? Mord! 4-6', 'Die ISombies 1-6') - the name is required
    m = m or re.match(r'^(.+?)[,:]?\s+(\d+)\s*[-–]\s*(\d+)$', t)
    if not m: return False
    name, a, b = m.group(1), float(m.group(2)), float(m.group(3))
    for x in series or []:
        q = re.fullmatch(r'\s*(\d+(?:\.\d+)?)\s*[-–]\s*(\d+(?:\.\d+)?)\s*', str(x.get('sequence') or '')) if isinstance(x, dict) else None
        if q and (float(q.group(1)), float(q.group(2))) == (a, b) \
                and (name is None or _same_series_name(name, x.get('name')) or _alias_name561(name, x.get('name'))): return True
    return False


def _fall_words647(name, series):
    """F647 (cat. M): the hero of 'Ein (neuer) Fall für <name>' is named by one of the book's series names - all of the name's words (2+,
    or one of 6+ letters) are words of it ('Tempe Brennan' of 'Tempe Brennan (gekürzt)', 'Thomas Andreasson' of 'Thomas Andreasson
    ermittelt', 'Miss Marple' of 'Ein Miss Marple Krimi', 'Juncker und Kristiansen' of 'Juncker & Kristiansen')."""
    nw = [y for y in _w647(name) if y not in _GEN647]
    if not nw or (len(nw) < 2 and len(nw[0]) < 6): return False
    return any(set(nw) <= set(_w647(x.get('name'))) for x in series or [] if isinstance(x, dict) and x.get('name'))


def own_label642(sub, series):
    """F642 (corpus test 2026-12-11, Audible.de): more spellings of the book's OWN series label - 'Ein Fall für Sebastian Bergman 6' / 'Ein
    Fall für Cormoran Strike' (case formula, own number or none), 'Dr. Siri ermittelt 5', an own-series tagline + the own number ('Ein
    Nina-Portland-Thriller 1', 'Ein Winter-und-Parkov-Thriller 3') and the number in brackets ('Rabenschatten (3)'). The name must be the
    own series' and a number the own number ('Die schnelle Hilfe 1' on #15 stays)."""
    t = re.sub(r'\s+', ' ', str(sub or '')).strip()
    if not t: return False
    own_name = lambda n: len(series_key(n)) >= 3 and any(_same_series_name(n, x.get('name')) or _alias_name561(n, x.get('name'))
                                                          for x in series or [] if isinstance(x, dict) and x.get('name'))
    if m := re.match(r'(?i)^(?:ein(?:\s+neuer)?|der)\s+fall\s+f(?:ü|ue)r\s+(.+?)(?:\s+(\d+(?:\.\d+)?))?$', t):
        if m.group(2) is None and _fall_words647(m.group(1), series): return True  # F647: 'Ein Fall für Tempe Brennan' on 'Tempe Brennan (gekürzt)'
        return own_name(m.group(1)) and (m.group(2) is None or bool(_own_number(m.group(2), series, m.group(1))))
    if m := re.match(r'(?i)^(.+?)\s+ermittel[nt](?:\s+(\d+(?:\.\d+)?))?$', t):
        return own_name(m.group(1)) and (m.group(2) is None or bool(_own_number(m.group(2), series, m.group(1))))
    if (m := re.match(r'^(.+?),?\s+(\d+(?:\.\d+)?)$', t)) and _SER_TAG558.match(m.group(1)) \
            and re.match(r'(?i)^(?:an?|ein|eine)\s', m.group(1)) and not re.search(r'(?i)\b(?:books?|volumes?|vol\.|band|teil|part|folge)\W*$', m.group(1)) and _own_number(m.group(2), series):
        return series_tagline558(m.group(1), series)
    if m := re.match(r'^(.+?)\s*\((\d+(?:\.\d+)?)\)$', t):
        return bool(series_label(_label_text(f"{m.group(1)} {m.group(2)}"), series))
    # the own name + a plural kind word, no article ('China Bayles Mysteries' on China Bayles)
    if m := re.match(r'(?i)^(.+?)\s+(?:mysteries|novels|thrillers|romane|krimis)$', t):
        return own_name(m.group(1))
    return False


def own_range_label608(sub, series):
    """F608 (field loop titles round 12): a pack whose own series entry has NO number - the subtitle is a range label naming that series
    ('Die Chroniken von Waldsee Trilogie 1-3' / '..., Band 1-3' / '... Saga, Books 1 to 3' / '... 1-3' on 'Die Chroniken von Waldsee'
    without a number). The name is required (a bare 'Books 1-3' stays) and must be the own series' name - a range naming another series
    stays; a series entry WITH a number is F577's case (its range must be the one the field holds)."""
    t = _label_text(sub)
    m = re.match(r'^(.+?)[,:]?\s+(?:(Trilog(?:ie|y)|Saga|Reihe|Serie[sn]?|Zyklus|Cycle)\s*[,:]?\s+)?'
                 r'(?:(?:Books?|Volumes?|Vol\.|B(?:ä|ae)nde|Band|Teile?|Parts?|Folgen?)\s+)?(\d+)\s*(?:-|–|\bto\b|\bbis\b|\band\b|\bund\b|&)\s*(\d+)$', t, re.I)
    if not m or int(m.group(3)) >= int(m.group(4)): return False
    names = [m.group(1).strip(' ,:-')] + ([f"{m.group(1).strip(' ,:-')} {m.group(2)}"] if m.group(2) else [])
    for x in series or []:
        if not isinstance(x, dict) or not x.get('name') or str(x.get('sequence') or '').strip(): continue
        if any(len(series_key(n)) >= 3 and (_same_series_name(n, x['name']) or _alias_name561(n, x['name'])) for n in names): return True
    return False


_LITCASE609 = ((re.compile(r'(?i)\blitrpg(?=s?\b)'), 'LitRPG'), (re.compile(r'(?i)\bgamelit(?=s?\b)'), 'GameLit'))


def tagline_case609(sub):
    """F609 (field loop titles round 12): the genre words' own spelling inside a genre tagline ('A litRPG Saga' -> 'A LitRPG Saga',
    'A LitRPG/Gamelit Adventure' -> 'A LitRPG/GameLit Adventure'). Only taglines (_GENRE567); other text is left as written."""
    if not sub or not _GENRE567.match(sub.strip()): return sub
    for rx, w in _LITCASE609: sub = rx.sub(w, sub)
    return sub


_FUNC598 = frozenset({'of', 'the', 'a', 'an', 'and', 'in', 'on', 'to', 'for', 'with', 'from', 'by', 'at', 'or'})


def universe_own_label598(sub, series):
    """F578 / F598 (field loop titles rounds 5 / 10): '<universe>: <own series>, Book N' - a universe / franchise in front of Audible's label
    of the book's OWN series with its own number ('Warformed: Stormweaver, Book 2' on Stormweaver Series #2, 'Forgotten Realms: War of the
    Spider Queen, Book 2' on "R.A. Salvatore's War of the Spider Queen" #2 - the series name without an author's possessive counts too).
    One head word: any (F578, no digit); 2-4 words (F598): a name - every word capitalized ('&' / a number like '40,000' inside), no
    function word ('Dragonlady of Pern: Dragonriders of Pern, Book 7' / 'The Epic Novel of ...' are real subtitles and stay), no label
    of its own ('Warrior Cats, Staffel 9: Wolken im Wandel, Band 2' stays: the season number is in no series field). Only Audible's
    ', Book N' form. Sub-series labels whose series is not the book's ABS series stay ('Forgotten Realms: Transitions, Book 1' on Legend of
    Drizzt #20, 'Legend of Drizzt: Paths of Darkness, Book 2')."""
    m = re.match(r'^([^:]+?)\s*:\s+([^:]+)$', (sub or '').strip())
    if not m: return False
    head, w = m.group(1).strip(), m.group(1).split()
    if not w or len(w) > 4 or re.search(r'[()\[\]]|\s[-–]\s|,\s', head) or re.search(rf'(?i)\b{_LBL_WORD}(?=\s|$)', head): return False
    if len(w) == 1:
        if re.search(r'\d', head): return False
    elif re.match(r'\d', head) or any(x.lower() in _FUNC598 and not (i == 0 and x == 'The') for i, x in enumerate(w)) \
            or not all(x[0].isupper() or x == '&' or re.fullmatch(r'\d[\d,.]*', x) for x in w):
        return False
    t = _label_text(m.group(2))
    if (sl := series_label(t, series, strict=True)) and sl[2].startswith(','): return True
    if not (m2 := re.match(rf'^(.+?),\s+{_LBL_WORD}\s+(\d+(?:\.\d+)?)$', t, re.I)): return False
    for x in series or []:
        # "R.A. Salvatore's War of the Spider Queen": 2-3 name words + 's in front, 2+ words after it
        if isinstance(x, dict) and _own_number(m2.group(2), [x]) and (pm := re.match(r"^((?:[A-Z][\w.]*\s+){1,2}[A-Z][\w.-]*)['’]s\s+(\S+\s+\S.*)$", str(x.get('name') or ''))) \
                and _same_series_name(m2.group(1), pm.group(2)): return True
    return False


RE_VSI_SUB659 = re.compile(r'(?i)\s*a\s+very\s+short\s+introduction\s*(?:\(\s*very\s+short\s+introductions\s*\))?\s*')


def clean_series_label_subtitle(sub, series, lang=None):
    """A subtitle that only names the book's own series and number goes ('Defiance of the Fall, Book 6' -> ''), a trailing one in
    brackets too ('A LitRPG Adventure (Defiance of the Fall, Book 5)' -> 'A LitRPG Adventure'). user 2026-11-15: the series field holds
    it already. Kept: another number ('The Murderbot Diaries, Book 8' on #7; the library-wide last step drops it: F570), a sub-series the book's series do not name ('Legend of
    Drizzt: Dark Elf Trilogy, Book 3' on 'Legend of Drizzt' #3), ranges ('Book 3, 4') unless the series field holds that range (F577).
    Subtitle loop 2026-11-15, also gone: marketing lines ('An instant Sunday Times bestseller ...', 'WINNER OF THE AUDIES ...'),
    edition labels ("Collector's Edition", '5x8 Edition', 'Graphic Novel', '[Paperback]'), a format label alone ('Light Novel'), and on
    an English book a subtitle in another language ('La révolte' on Mockingjay)."""
    if not sub: return sub
    if RE_VSI_SUB659.fullmatch(sub): return sub  # F659 / F1571: the subtitle of every volume of the collection - only one of the callers knew it, 17 books lost it at their next turn
    series = edition_free_series599(series)  # F599: 'Harry Potter 1' on 'Harry Potter - Gesprochen von Rufus Beck' #1
    if (s818_ := RE_SHOP_NOTE818.sub('', sub).strip()) and s818_ != sub and clean_series_label_subtitle(s818_, series, lang) == '': return ''  # F818 review: 'A Jack Ryan Novel (chronological order), Book 16' on Jack Ryan
    if _subtitle_label(sub, series): return ''
    if range_label577(sub, series): return ''  # F577: 'Legend of the Arch Magus, Book 11-12' on #11-12
    if own_range_label608(sub, series): return ''  # F608: 'Die Chroniken von Waldsee Trilogie 1-3' on the series without a number
    if own_label642(sub, series): return ''  # F642: 'Ein Fall für Sebastian Bergman 6', 'Ein Nina-Portland-Thriller 1', 'Rabenschatten (3)'
    # F463 (shadow test 2026-12-03 P6): a dangling separator ('Das Geheimnis der großen Schwerter 2 -', Audible.de) is no part of the label
    if (st_ := re.sub(r'[\s\-–:,;/]+$', '', sub)) != sub and st_ and clean_series_label_subtitle(st_, series, lang) == '': return ''
    # F463: own labels joined by ', ' ('Chainfire Trilogy, Part 3, Sword of Truth, Book 11' when BOTH series are the book's), and an own
    # label + the parts it holds ('The Wandering Inn Series, Book 2: Parts 1 and 2')
    if (jp_ := joined_label_parts(sub)) and all(_subtitle_label(p, series) for p in jp_): return ''
    # F584 (field loop titles round 6): a joined chain with an own label AND another series' label ('Chainfire Trilogy, Part 1, Sword of
    # Truth, Book 9' on Sword of Truth #9 - the sub-series is not in the series field) -> only the other labels, as written
    if jp_ and (ow_ := [_subtitle_label(p, series) for p in jp_]) and any(ow_) and \
            len(op_ := [p.strip() for p in re.split(r'(?<=\w)\s*,\s+(?=[^\d\s])', sub) if p.strip()]) >= len(jp_):
        # the original parts: a label ends with its number - glue them back like joined_label_parts does
        orig_, cur_ = [], ''
        for p in op_:
            cur_ = f"{cur_}, {p}" if cur_ else p
            if re.search(r'(?:\d+(?:\.\d+)?|\b[IVXLC]+|\b(?:' + '|'.join(_WORD_NUM) + r'))$', cur_, re.I): orig_.append(cur_); cur_ = ''
        if not cur_ and len(orig_) == len(jp_) and all(ok_ or re.match(rf'^.+?[,:]?\s+{_LBL_WORD}\s+\d+(?:\.\d+)?$', p, re.I) for ok_, p in zip(ow_, jp_)):
            return ', '.join(o for ok_, o in zip(ow_, orig_) if not ok_)
    if (mp_ := re.match(r'(?i)^(.+?)\s*:\s*parts?\s+\d+(?:\s*(?:,|and|&|-|–)\s*\d+)*\s*$', sub.strip())) and _subtitle_label(mp_.group(1), series): return ''
    # loop 2026-11-30 (F73): 'Licht-Saga 6' / 'Eragon 2' / 'Wayfarers 4' (Audible.de's subtitles, 46 books) - the book's own series name and
    # its own number without a word between; the name must be the book's series and the number its number, so 'Apollo 13' stays
    if series_label(_label_text(sub), series): return ''
    # F383 (review round 27): the same with a Roman number at the end ('Dark Tower V' on The Dark Tower #5, 'Vainqueur the Dragon IV');
    # the name must be the book's own series and the number its own number (series_label checks both), so 'Henry V' stays
    rm_ = re.match(r'^(.*\S)\s+(II|III|IV|VI{0,3}|IX|XI{0,3}|XIV|XVI{0,3}|XIX|XX)$', sub.strip())
    if rm_ and series_label(_label_text(f"{rm_.group(1)} {_roman(rm_.group(2))}"), series): return ''
    # loop 2026-11-29 ('Thunderhead' / 'Arc of a Scythe', 'City of Blades' / 'The Divine Cities', 23 books): the subtitle is exactly the
    # book's own series name - the series field holds it (the rule of 2026-11-15 without a number)
    if any(_lbl_words(sub) and _lbl_words(sub) == _lbl_words(x.get('name')) for x in series or [] if isinstance(x, dict) and x.get('name')): return ''
    # F558 (user 2026-12-06): the own series as a tagline without a number ('A Discworld Novel', 'Drenai Series'); genre taglines stay
    if series_tagline558(sub, series): return ''
    if series_place575(sub, series): return ''  # F575: 'The Final Book of The 5th Wave', 'The Fifth Chronicle of the Black Company'
    # F561 (user 2026-12-06): the own label under another spelling of the series ('Dragonriders of Pern, Book 18' on Pern #18), also after
    # an own-series tagline ('A Cosmere Novel Secret Projects, Book 5')
    if own_alias_label561(sub, series): return ''
    w561 = sub.split()
    if any((_subtitle_label(' '.join(w561[i:]), series) or own_alias_label561(' '.join(w561[i:]), series)) and _SER_TAG558.match(' '.join(w561[:i]))
           and series_tagline558(' '.join(w561[:i]), series) for i in range(1, len(w561))): return ''
    if (t567 := tagline_label567(sub, series)) is not None: return t567
    # F573 (field loop titles round 3): the own series name + (genre tagline, own number) - 'This Trilogy Is Broken (A Comedy LitRPG
    # Adventure, Book 3)' on This Trilogy is Broken #3 -> the tagline, like the series' other volumes
    if (m573 := re.match(r'^(.*\S)\s*\(([^()]+)\)\s*$', sub.strip())) and (t573 := tagline_label567(m573.group(2), series)) \
            and any(_same_series_name(m573.group(1), x.get('name')) or _alias_name561(m573.group(1), x.get('name')) for x in series or [] if isinstance(x, dict) and x.get('name')):
        return t573
    # F572 (field loop titles round 3): a real subtitle + ' - Book N' with the book's own number and no series name ('A Cozy Guide to
    # Annoying the Cults, Outsmarting the Fish, and Alienating Oneself - Book 1' on Heretical Fishing #1) -> the subtitle without it
    if (m572 := re.match(r'(?i)^(.+\S)\s+[-–]\s+(?:books?|volume|vol\.)\s+(\d+(?:\.\d+)?)\s*$', sub.strip())) and _own_number(m572.group(2), series) \
            and len(m572.group(1).split()) >= 3 and not re.search(r'[:()\[\]]|\s[-–]\s', m572.group(1)) \
            and not any(_same_series_name(m572.group(1), x.get('name')) or _alias_name561(m572.group(1), x.get('name')) for x in series or [] if isinstance(x, dict) and x.get('name')):
        return clean_series_label_subtitle(m572.group(1).strip(), series, lang)
    # F568 (field loop titles round 2): the own label after ': ' - 'Dragonlady of Pern: Dragonriders of Pern, Book 7' on Pern #7 -> the
    # real subtitle; after another own series name ('Legend of Drizzt: Companions Codex, Book 2' on Companions Codex #2 + Legend of
    # Drizzt) -> nothing. Sub-series labels ('Legend of Drizzt: Dark Elf Trilogy, Book 3') are no own label and stay
    # F585 (field loop titles round 6): the own series' tagline in front of the real subtitle ('A Chronicle of the Black Company: The First
    # Book of A Pitiless Rain' on Chronicles of the Black Company #10) -> the rest; the own series' name in front of a genre tagline
    # ('Adenashire, A Cozy Fantasy Book Series' on Adenashire #1) -> the tagline, like the series' other volumes
    if (m585 := re.match(r'^(an?\s.+?)\s*:\s+(.+)$', sub.strip(), re.I)) and series_tagline558(m585.group(1), series) and len(series_key(m585.group(2))) >= 3:
        # an edition note after it ('A Hercule Poirot Mystery: The Official Authorized Edition') is no subtitle either
        return '' if re.search(r'(?i)\beditions?\s*$', m585.group(2)) else clean_series_label_subtitle(m585.group(2).strip(), series, lang)
    if (m585 := re.match(r'^(.+?)\s*[,:]\s+(an?\s.+)$', sub.strip(), re.I)) and _GENRE567.match(m585.group(2).strip()) \
            and any(_same_series_name(m585.group(1), x.get('name')) or _alias_name561(m585.group(1), x.get('name')) for x in series or [] if isinstance(x, dict) and x.get('name')):
        return m585.group(2).strip()
    # F578 / F598: a universe / franchise in front of the own label ('Forgotten Realms: War of the Spider Queen, Book 2') -> nothing
    if universe_own_label598(sub, series): return ''
    if (m568 := re.match(r'^(.+?)\s*:\s+([^:]+)$', sub.strip())) and (_subtitle_label(m568.group(2), series) or own_alias_label561(m568.group(2), series)):
        h568 = m568.group(1).strip()
        if any(_same_series_name(h568, x.get('name')) for x in series or [] if isinstance(x, dict) and x.get('name')): return ''
        if len(h568.split()) >= 2 and not re.search(r'\d', h568) and not any(_lbl_words(h568) and f" {_lbl_words(h568)} " in f" {_lbl_words(x.get('name'))} "
                                                                           for x in series or [] if isinstance(x, dict) and x.get('name')):
            return clean_series_label_subtitle(h568, series, lang)
    # F678 (review300_g54 1472976096 'Running Wisdom and Magic from Above the Clouds in Ethiopia: Winner of the Margaret Mead Award 2022'):
    # only the award tail goes, a real subtitle before it stays
    if (m678 := re.match(r'(?i)^(.{12,}?)\s*:\s*(?:the\s+)?(?:winner|shortlisted|long-?listed|finalist)\b[^:]*\b(?:award|prize|medal)\b[^:]*$', sub.strip())) \
            and len(m678.group(1).split()) >= 3 and not _MARKETING.search(m678.group(1)) and not _EDITION.search(m678.group(1)):
        return clean_series_label_subtitle(m678.group(1).strip(), series, lang)
    if _MARKETING.search(sub) or _EDITION.search(sub): return ''
    if re.fullmatch(r'(?i)\W*(?:light novel|novel|unabridged|ungek(?:ü|ue)rzt|audiobook|hörbuch)\W*', sub): return ''
    if str(lang or '').lower() in ('english', 'eng', 'en'):
        w = re.findall(r"[a-zà-ÿ]+", sub.lower())
        f, e = sum(x in FOREIGN_WORDS for x in w), sum(x in ENDE_WORDS for x in w)
        if e == 0 and (f >= 2 or (f >= 1 and re.search(r'[à-ÿ]', sub.lower()))) or foreign_series_name(sub): return ''
    m = re.match(r'^(.*\S)\s*\(([^()]+)\)\s*$', sub)
    # F647 (corpus batch 3, cat. M): the own series' tagline + Audible's label of the same volume under another name in brackets ('An Orphan
    # X Novel (Evan Smoak, Book 4)' on 'An Orphan X Novel' #4, 'A Prosecution Force Thriller (The Prosecution Force Thrillers, Book 8)'):
    # the tagline proves the series, the bracket carries its own number -> nothing
    if m and (mb647 := re.match(rf'^(.+?),?\s+{_LBL_WORD}\s+(\d+(?:\.\d+)?)$', _label_text(m.group(2)).strip(), re.I)) \
            and _own_number(mb647.group(2), series) and series_tagline558(m.group(1).strip(), series): return ''
    # F561: also an own label without a word ('A LitRPG Adventure (Book of the Dead 5)'), under another spelling, or the own series name
    # alone ('System Apocalypse Book 10 (The System Apocalypse)') in the brackets
    if m and (_subtitle_label(m.group(2), series) or series_label(_label_text(m.group(2)), series) or own_alias_label561(m.group(2), series)
              or any(len(series_key(m.group(2))) >= 3 and series_key(m.group(2)) == series_key(x.get('name')) for x in series or [] if isinstance(x, dict) and x.get('name'))):
        rest = m.group(1).strip(' ,:-')
        if re.fullmatch(r'(?i)light novel|novel|unabridged|ungek(?:ü|ue)rzt', rest): return ''  # 'Light Novel (Mushoku Tensei, Book 28)'
        # loop 2026-11-30 (F85): the rest can be a label of the book's own series too ('Multiverse Space, Book 1 (Dimension Space, Book 4)'
        # on Multiverse Space #1 + Dimension Space #4 left 'Multiverse Space, Book 1') - checked once more
        return clean_series_label_subtitle(rest, series, lang) if rest != sub else rest
    return sub


def number_shared_titles(ctx, records):
    """Volumes of one series that are only titled with (a part of) the series name get their number (user 2026-11-15: 'Reborn to
    Master the Blade' 1 + 2 and 'Reborn to Master the Blade: From Hero-king ...' 3 + 4 -> 'Reborn to Master the Blade, Vol. 1' ...).
    Needs 2+ such volumes with different numbers; the shortest of their titles is used for all. A single volume titled like its series
    stays ('The Dark Tower' #7, 'Mistborn' #1). lock_title respected."""
    abs_update, dry = ctx['abs_update'], ctx['dry_run']
    num = lambda q: float(q) if re.fullmatch(r'\d+(?:\.\d+)?', str(q or '').strip()) else None
    groups = defaultdict(list)
    for r in records:
        for x in r['series']:
            sn, t = _lbl_words(x['name']), _lbl_words(r['title'])
            if t and num(x.get('sequence')) is not None and (t == sn or sn.startswith(t + ' ')) and not re.search(r'\d', r['title']):
                groups[(r['lib'], sn)].append((r, x))
    changed = 0
    orig_t = {r['id']: r['title'] for r in records}; renamed_ = set()  # F359: bases from the titles BEFORE this pass, one rename per book
    for lst in groups.values():
        if len(lst) < 2 or len({num(x.get('sequence')) for _, x in lst}) < len(lst): continue
        base = min((orig_t[r['id']] for r, _ in lst), key=len).strip().rstrip(':,')
        # F675 (review300_g46 B0FJBVMBHX 'Yours for the Holiday' #1 = the full series name -> 'Yours, Vol. 1' after its sibling 'Yours' #2):
        # a title that IS the full series name and no other volume's title is never cut to a sibling's shorter title (two volumes with the
        # full name - 'Reborn to Master the Blade: From Hero-king …' #3 / #4 - still are); the rest needs 2+ volumes again
        tn_ = lambda r: _lbl_words(orig_t[r['id']])
        solo_ = lambda r, x: tn_(r) == _lbl_words(x['name']) and len(_lbl_words(base)) < len(tn_(r)) and sum(1 for r2, _ in lst if tn_(r2) == tn_(r)) == 1
        if any(solo_(r, x) for r, x in lst):
            lst = [(r, x) for r, x in lst if not solo_(r, x)]
            if len(lst) < 2: continue
            base = min((orig_t[r['id']] for r, _ in lst), key=len).strip().rstrip(':,')
        for r, x in lst:
            if r['tags'] & {'lock_title', 'lock_all', 'lock_metadata'} or r['id'] in renamed_: continue  # F359: 'Foo, Vol. 1, Vol. 2'
            q = str(x['sequence']).strip()
            new = f"{base}, Vol. {q}"
            if new != r['title'] and abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'title': new}, {'title': r['title']}, 'shared_title_number'):
                changed += 1; renamed_.add(r['id'])
                logging.info(f"   📚 TITLE{' (DRY_RUN)' if dry else ''}: '{r['title']}' -> '{new}' (several volumes had this title)")
                r['title'] = new
    return changed


_NUM_WORD581 = {v: k for k, v in _WORD_NUM.items()}
_ROMAN581 = [(10, 'X'), (9, 'IX'), (5, 'V'), (4, 'IV'), (1, 'I')]


def _label_form581(title, x):
    """F581: the title is only the series label of series x -> (name as written, number, form, number style) - the style is 'digit',
    'word' ('Book Five', also 'book five' as written) or 'roman' ('Book IV'); words / roman numbers only after a label word. None: no label."""
    if lb := series_label(title, [x]): return lb[0], lb[1], lb[2], 'digit'
    m = re.match(rf'^\s*(.+?)([,:]?\s+{_LBL_WORD}\s+)([A-Za-z]+)\s*$', title or '', re.I)
    if not m: return None
    w = m.group(3)
    if w.lower() in _WORD_NUM: n, st = _WORD_NUM[w.lower()], 'word:' + ('upper' if w.isupper() else 'title' if w[0].isupper() else 'lower')
    elif re.fullmatch(r'[IVX]{1,5}', w) and 1 <= _roman(w) <= 20: n, st = _roman(w), 'roman'
    else: return None
    lb = series_label(f"{m.group(1)}{m.group(2)}{n}", [x])
    return (lb[0], lb[1], lb[2], st) if lb else None


def _number_text581(n, style):
    q = float(n)
    if style == 'digit' or q != int(q) or not 1 <= q <= 20: return str(n) if style == 'digit' else None
    if style == 'roman':
        out, v = '', int(q)
        for a, r in _ROMAN581:
            while v >= a: out, v = out + r, v - a
        return out
    w = _NUM_WORD581[int(q)]
    return w.upper() if style.endswith('upper') else w.capitalize() if style.endswith('title') else w


def harmonize_series_titles(ctx, records):
    """Volumes titled only 'series name + number' get the form most of their series uses (user 2026-11-15: 'Defiance of the Fall, Book 10'
    among 'Defiance of the Fall 9', '... 11' -> 'Defiance of the Fall 10'). lock_title respected.
    F581 (field loop titles round 6, user 2026-12-07: ONE label form per series): the form = separator + label word + number style (digit /
    number word / roman: 'Azarinth Healer, Book Five' / 'Azarinth Healer Book Seven' among 'Azarinth Healer: Book One' ... -> ': Book Five');
    the form at least 2 volumes share and more than any other form wins (was: 4+ labels, 3 of 4). A label word after a bare space ('Cinnamon
    Bun Volume 6', "The World's Fastest Level Up Vol. 3") is a sloppy form that never wins while a form with ',' / ':' qualifies
    ('Neon Genesis Evangelion: ANIMA Vol. 1/3/5' -> ', Vol.' like 2/4). The series part takes the spelling most labels use ('Primal Hunter 4'
    -> 'The Primal Hunter 4', 'Anima' -> 'ANIMA', '86--EIGHTY-SIX' -> '86—EIGHTY-SIX') - also on volumes that have the form already. A tie
    (2:2) changes nothing."""
    abs_update, dry = ctx['abs_update'], ctx['dry_run']
    groups = defaultdict(list)
    for r in records:
        for x in r['series']:
            lb = _label_form581(r['title'], x)
            if lb: groups[(r['lib'], _lbl_words(x['name']))].append((r, lb))
    changed = 0
    weak = lambda f: bool(re.fullmatch(rf'\s+{_LBL_WORD}\s+', f[0], re.I))
    for lst in groups.values():
        forms, names = defaultdict(int), defaultdict(int)
        # F417 (shadow test 2026-12-03): the folder form 'X - Volume 5' (name 'X -', a folder-only import) is never the series' form -
        # its volumes take the form of the others (F410 gives them Audible's spelling, no ping-pong)
        for r, lb in lst:
            if not lb[0].rstrip().endswith(('-', '–')): forms[(lb[2], lb[3])] += 1; names[lb[0]] += 1
        cand = {f: c for f, c in forms.items() if not weak(f)} or forms
        if not cand: continue
        top = max(cand, key=lambda f: cand[f])
        if cand[top] < 2 or sum(1 for c in cand.values() if c == cand[top]) > 1: top = None
        top_n = max(names, key=lambda n: names[n]) if names else None
        if top_n and sum(1 for c in names.values() if c == names[top_n]) > 1: top_n = None  # no spelling most labels use
        if not top and not top_n: continue
        for r, lb in lst:
            if r['tags'] & {'lock_title', 'lock_all', 'lock_metadata'}: continue
            f = top or (lb[2], lb[3])
            num = _number_text581(lb[1], f[1])
            if num is None: continue
            # curly vs straight apostrophes alone are no other spelling (user: left as they are)
            nm = top_n if top_n and re.sub(r"['‘’]", "'", top_n) != re.sub(r"['‘’]", "'", lb[0]) else lb[0]
            new = f"{nm}{f[0]}{num}"
            if new != r['title'] and abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'title': new}, {'title': r['title']}, 'series_title_form'):
                changed += 1
                logging.info(f"   📚 TITLE{' (DRY_RUN)' if dry else ''}: '{r['title']}' -> '{new}' (form of the other volumes)")
                r['title'] = new
    return changed


def put_series1900(ctx, r, new, source):
    """F1900: writes the series of a book -> the list ABS has now (a test run: would have), None = nothing written. abs_update answers True, too, when a rule (series_proofs.guard, number880 ...) held the
    whole value back: a step that then changed its own list counted the change in every run and the steps after it worked with a series that is not there."""
    kw = {'written': (w := {})} if ctx.get('written') else {}  # abs_ratings' own function fills it
    if not ctx['abs_update'](r['id'], f"{r['lib']}_{r['id']}", r['title'], {'series': new}, {'series': r['series']}, source, **kw): return None
    return w.get('series') if kw else new


def folder_numbers_gone2150(ctx, records):
    """F2150: a number that came from the folder's name goes with it (ebook_meta.folder_gone2150 says which). Before fill_folder_numbers: a folder with another number now gives that one by its ordinary rules."""
    if not ctx.get('folder_gone'): return 0
    try: gone = ctx['folder_gone'](records)
    except Exception as e: logging.warning(f"   Numbers from renamed folders not checked ({type(e).__name__}: {e}) - again next run"); return 0
    changed = 0; k = lambda n: __import__('ebook_meta').fold(n)
    for r in records:
        if not (c := gone.get((r['lib'], r['id']))): continue
        new = [dict(s, sequence=None) if k(s['name']) in c else s for s in r['series']]; was = ', '.join(f"{s['name']} #{s['sequence']}" for s in r['series'] if k(s['name']) in c)
        if (got := put_series1900(ctx, r, new, 'folder_number_gone')) is None: continue
        r['series'] = got; changed += 1; logging.info(f"   🔢 NUMBER{' (DRY_RUN)' if ctx['dry_run'] else ''}: '{r['title']}': '{was}' taken back - it came from the book's folder, which has been renamed, and no other source has it")
    return changed


def older3599(ctx, records, r, name, num):
    """F3599 (row_names): the folder has an older name of this row and counts like the library"""
    al = (ctx.get('aliases') or {}).get(r['lib']) or {}; f = str(r.get('path') or '').replace('\\', '/').rstrip('/').split('/')[-2:-1]
    if not f or series_key(al.get(f[0]) or '') != series_key(name): return False
    rows = _rows3598(records, r['lib']); me = next(o for o in rows if o['id'] == r['id'])
    return __import__('row_names').place3599(me, [o for o in rows if o is not me], name, series_key, al) == num and __import__('row_names').told('folder_place', r['title'], name, f'{name} #{num}', f"its folder '{f[0]}' is an older name of the row and counts like it")


def fill_folder_numbers(ctx, records):
    """A book sits in series S without a number, and its folder is 'Author/S/N - Title' (the series folder IS the series): the folder
    number N becomes the series number - only in a series that is otherwise numbered (>= 75 %), only when N is unique in that folder (Elfhame/1 holds The Cruel Prince AND The Stolen Heir:
    the numbers belong to sub-series, the umbrella stays unnumbered) and no other book of S holds N. lock_series respected."""
    abs_update, dry = ctx['abs_update'], ctx['dry_run']
    folder_nums, held, counts = {}, {}, {}
    for r in records:
        for s in r['series']:
            c_ = counts.setdefault((r['lib'], series_key(s['name'])), [0, 0]); c_[0] += 1; c_[1] += bool(s.get('sequence'))
        parts = [p for p in str(r.get('path') or '').replace('\\', '/').split('/') if p.strip()]
        if len(parts) >= 3 and (m := FOLDER_NUM_RE.match(parts[-1])):
            folder_nums.setdefault((r['lib'], parts[-3].lower(), parts[-2].lower()), []).append(m.group(1))
        for s in r['series']:
            if s.get('sequence'): held.setdefault((r['lib'], series_key(s['name'])), set()).add(_n(float(s['sequence'])) if re.fullmatch(r"\d+(\.\d+)?", str(s['sequence'])) else s['sequence'])
    changed = 0
    for r in records:
        if 'lock_series' in r['tags'] or 'lock_all' in r['tags'] or 'lock_metadata' in r['tags']: continue
        parts = [p for p in str(r.get('path') or '').replace('\\', '/').split('/') if p.strip()]
        if len(parts) < 3 or not (m := FOLDER_NUM_RE.match(parts[-1])): continue
        # F248 (parallel review round 4): '1636 - The Saxon Uprising' = the title '1636: The Saxon Uprising' - no series number 1636
        if re.match(rf'^\s*0*{re.escape(m.group(1))}\b', r.get('title') or ''): continue
        num = _n(float(m.group(1)))
        if num == '0' and (ctx.get('ebooks') or {'ebooks', 'non_fiction_books'} & set(parts)): continue  # F1414: the chain's '00 - ' on an e-book means that no number is known ('Rescue Run' in 'Pern/00 - ...' would get its #0 back in every run). F1550: the path is ABS's relPath, without the library's folder: the caller says which library it is
        if folder_nums.get((r['lib'], parts[-3].lower(), parts[-2].lower()), []).count(m.group(1)) != 1: continue
        new, did = [], None
        for s in r['series']:
            tot, numbered = counts.get((r['lib'], series_key(s['name'])), [0, 0])
            # only a GAP in a numbered series (an umbrella like 'The Cosmere' is unnumbered on purpose; the folder order is the user's)
            if not s.get('sequence') and (series_key(s['name']) == series_key(parts[-2]) or older3599(ctx, records, r, s['name'], num)) and num not in held.get((r['lib'], series_key(s['name'])), set()) \
                    and not umbrella_series692(s['name']) \
                    and numbered >= 2 and numbered >= 0.75 * tot:
                top = max((float(x) for x in held.get((r['lib'], series_key(s['name'])), ()) if re.fullmatch(r'\d+(\.\d+)?', str(x))), default=0)
                if float(num) > top + max(10, top) and not re.search(rf'(?<![\d.]){re.escape(num)}(?![\d.])', r.get('title') or ''):  # F2392 ('Butter Cookies and Demon Claws': #33 of 'The Demon Cycle', whose volumes end at 5.5): the folder alone is no proof there
                    logging.info(f"   🔢 '{r['title']}': '{s['name']}' #{num} not taken from the folder (the volumes here end at {_n(top)}; a second source has to name it)"); new.append(s); continue
                s = dict(s, sequence=num); did = s['name']
            new.append(s)
        if did and (got_ := put_series1900(ctx, r, new, 'folder_number')) is not None:
            changed += 1; held.setdefault((r['lib'], series_key(did)), set()).add(num); r['series'] = got_
            logging.info(f"   🔢 NUMBER{' (DRY_RUN)' if dry else ''}: '{r['title']}': '{did}' #{num} (book folder '{parts[-1][:40]}')")
    return changed


def drop_duplicate_series(ctx, records):
    """The SAME series twice on one book under two names (user 2026-11-15: 'So You Want to Live the Slow Life?' #3 and 'So You Want to Live
    the Slow Life! A Guide to Life in the Beastly Wilds' #3; 'Konosuba' #13 from the folder next to 'Konosuba: God's Blessing on This
    Wonderful World!' #13): two series on one book look like umbrella + sub-series, so the merge never joined them.
    A name D goes only when (1) its full words (punctuation and a leading article aside - NOT the generic-word stripping of series_key:
    'The First Law Trilogy' is no prefix of 'First Law World') start with, or are the start of, the other name K, (2) EVERY book of D
    also holds K with the same number, and (3) K also has books without D (K stands on its own; 'Irwin's Journey' and 'Irwin's
    Journey: The Cardsmith' always together = umbrella + sub-series, both stay). Fake-write test 2026-11-15: First Law Trilogy,
    Mistborn Era 1 and Irwin's Journey must stay. lock_series respected."""
    abs_update, dry = ctx['abs_update'], ctx['dry_run']
    num = lambda q: float(q) if re.fullmatch(r"\d+(\.\d+)?", str(q or '').strip()) else None
    def words(n):
        w = re.sub(r"[^a-z0-9\s]", ' ', fold_accents((n or '').lower()).replace("'", '')).split()  # '_' is punctuation too
        w = ['versus' if t == 'vs' else t for t in w]  # F614 (series loop round 1): 'Alcatraz vs. the Evil Librarians' = '... versus ...'
        while w and w[0] in LEADING_ARTICLES: w = w[1:]
        return ' '.join(w)
    changed = 0
    raw_n = {}
    for r in records:
        for x in r['series']: raw_n[(r['lib'], x['name'])] = raw_n.get((r['lib'], x['name']), 0) + 1
    for r in records:  # the same name twice, only punctuation differs ('The Haunted Bookstore - Gateway...' / '..._ Gateway...'), same number
        if 'lock_series' in r['tags'] or 'lock_all' in r['tags'] or 'lock_metadata' in r['tags']: continue
        pos, new = {}, []
        folders_ = {p.strip().lower() for p in str(r.get('path') or '').replace('\\', '/').split('/')[:-1] if p.strip()}
        # user 2026-11-24 ('The Guild Codex_ Spellbound' won over Audible's 'The Guild Codex: Spellbound', 1:1): a folder name has ':' '?'
        # replaced ('_', ' -'). A name with '_' always loses; on a tie the name that is NOT the book's folder wins (Audible's spelling).
        rank = lambda n_: ('_' not in n_, raw_n.get((r['lib'], n_), 0), n_.strip().lower() not in folders_)
        for x in r['series']:
            k_ = (words(x['name']), num(x.get('sequence')))
            if k_[1] is not None and k_ in pos:  # keep the better spelling (no '_', more books, not the folder name)
                if rank(x['name']) > rank(new[pos[k_]]['name']): new[pos[k_]] = dict(x)
                continue
            pos[k_] = len(new); new.append(dict(x))
        if len(new) < len(r['series']) and (got_ := put_series1900(ctx, r, new, 'duplicate_series')) is not None:
            changed += 1
            logging.info(f"   📚 SERIES{' (DRY_RUN)' if dry else ''}: '{r['title']}': one series name twice (punctuation) -> {', '.join(x['name'] for x in new)}")
            r['series'] = got_
    books_of = {}
    for r in records:
        for x in r['series']: books_of.setdefault((r['lib'], words(x['name'])), []).append((r, num(x.get('sequence'))))
    drop, names_ = {}, {}
    for (lib, kk), lst2 in books_of.items():
        if kk: names_.setdefault(lib, []).append((kk, f' {kk} ', lst2))
    for (lib, kd), lst in books_of.items():
        pd_, ws_ = f' {kd} ', kd.split(' '); heads_ = {' '.join(ws_[:i]) for i in range(1, len(ws_))}
        for kk, pk_, lst2 in names_.get(lib) or () if kd else ():
            if pd_ not in pk_ and kk not in heads_ or kk == kd: continue  # F1044: the cheap test first (1.5 million pairs)
            # one name starts the other (either way: 'Slow Life?' / 'Slow Life! A Guide to ...'), or the DROPPED name is the shorter one
            # inside the kept ('Witness' in 'Tales of Witness (Malazan Universe)'). Never a longer name inside a shorter one: 'The Last
            # King of Osten Ard' is a real sub-series of 'Osten Ard' with the same numbers (fake-write check 2026-11-15)
            if not (kk.startswith(kd + ' ') or kd.startswith(kk + ' ') or f' {kd} ' in f' {kk} '): continue
            # F615 (series loop SC5): the bare name next to its reading-order series with another number is the OTHER order's stray when
            # Audible lists the bare name under another order note ('Ranger's Apprentice' #7 = Audible '(published order)' #7, next to
            # '(chronological order)' #5) - each of its books must hold K too (any number)
            ord615 = re.fullmatch(r'(?:in world |in-world |reading |publication |published |chronological )*order', kk[len(kd) + 1:]) if kk.startswith(kd + ' ') else None
            alt615 = ord615 and any(words(a) != kk and words(a).startswith(kd + ' ') and re.fullmatch(r'(?:in world |reading |publication |published |chronological )*order', words(a)[len(kd) + 1:])
                                    for a in (ctx.get('audible_series_names') or ()))
            if alt615:
                if not all(any(words(y['name']) == kk and num(y.get('sequence')) is not None for y in r['series']) for r, q in lst): continue
            elif not all(any(series_key(y['name']) and words(y['name']) == kk and num(y.get('sequence')) == q and q is not None for y in r['series']) for r, q in lst): continue
            if not any(id(r) not in {id(r_) for r_, _ in lst} for r, _ in lst2): continue  # K has books of its own
            drop[(lib, kd)] = kk
    for (lib, kd), kk in drop.items():
        books = [r for r, _ in books_of[(lib, kd)]]
        if any('lock_series' in r['tags'] or 'lock_all' in r['tags'] or 'lock_metadata' in r['tags'] for r in books): continue
        for r in books:
            gone = [x['name'] for x in r['series'] if words(x['name']) == kd]
            new = [dict(x) for x in r['series'] if words(x['name']) != kd]
            if gone and (got_ := put_series1900(ctx, r, new, 'duplicate_series')) is not None:
                changed += 1
                logging.info(f"   📚 SERIES{' (DRY_RUN)' if dry else ''}: '{r['title']}': removed '{gone[0]}' (same series as '{next((x['name'] for x in new if words(x['name']) == kk), kk)}', same number)")  # F393: no StopIteration when kk itself was dropped (nested names, round 30)
                r['series'] = got_
    return changed


def drop_folder_only_series(ctx, records):
    """A NEW book (added within new_book_days) holds a series that only came from its folder name: the name of the book's parent
    folder, Audible does not list it, no other book has it - while the book also has a series Audible lists. (2026-11-15: 'No Life
    Forsaken' sat in 'Malazan (In-World Chronological Order)/2 - ...' and got that series #2 next to Audible's 'Tales of Witness' #2;
    user: series must be right even when a folder is named wrong.) lock_series respected."""
    abs_update, dry = ctx['abs_update'], ctx['dry_run']
    aud = {series_key(n) for n in (ctx.get('audible_series_names') or ())}
    days = float(ctx.get('new_book_days') or 0)
    if not aud or not days: return 0
    import time as _t
    count = {}
    for r in records:
        for x in r['series']: count[(r['lib'], series_key(x['name']))] = count.get((r['lib'], series_key(x['name'])), 0) + 1
    changed = 0
    for r in records:
        if 'lock_series' in r['tags'] or 'lock_all' in r['tags'] or 'lock_metadata' in r['tags']: continue
        if not r.get('added') or _t.time() - r['added'] / 1000 > days * 86400: continue
        parts = [p for p in str(r.get('path') or '').replace('\\', '/').split('/') if p.strip()]
        if len(parts) < 3: continue
        fk = series_key(parts[-2])
        # F699 (live 2026-12-15, Shatterpoint / The Force Unleashed II ping-pong after the folder rename 'Star Wars Legends - Clone Wars'):
        # a franchise series is set by franchise_books692 from Audible's own series (renamed), never 'only from the folder' - and a
        # franchise umbrella is no Audible-listed series that would justify a removal
        gone = [x for x in r['series'] if series_key(x['name']) == fk and fk not in aud and count.get((r['lib'], fk), 0) == 1
                and not franchise_series692(x['name'])]
        # F2835 ('The Memoirs of Sherlock Holmes/12 - The Adventure of the Final Problem'): Hardcover files the book there with the folder's number - first_series1323 would write it back in the same run, every run
        sp_ = (ctx['mod'].hc_facts(f"{r['lib']}_{r['id']}").get('sp') if gone and ctx.get('mod') else None) or ()
        if len(sp_) > 1 and sp_[1] is not None and series_key(sp_[0]) == fk and (no_ := FOLDER_NUM_RE.match(parts[-1])) and float(sp_[1]) == float(no_.group(1)): continue
        keep = [x for x in r['series'] if x not in gone]
        if not gone or not any(series_key(x['name']) in aud and not umbrella_series692(x['name']) for x in keep): continue
        if (got_ := put_series1900(ctx, r, [dict(x) for x in keep], 'folder_only_series')) is not None:
            changed += 1
            logging.info(f"   📚 SERIES{' (DRY_RUN)' if dry else ''}: '{r['title']}': removed '{gone[0]['name']}' (only from the folder name, Audible does not list it)")
            r['series'] = got_
    return changed


def first_series1323(ctx, records):
    """F1323 / F1324 (first_run.series_plan) at the audiobooks: 'The Great Cleric: White-Collar ...' #11 is the folder's 'The Great Cleric' #11, 'Ile-Rien' #3 beside 'Fall of Ile-Rien' #1."""
    import first_run as FR, ebook_meta as E
    lock_, changed = {'lock_series', 'lock_all', 'lock_metadata'}, 0; ok_ = ctx.get('series_free') or (lambda key, series, cur: True)
    rows = [FR.row(r['id'], r['title'], r['authors'], r.get('language'), [(x['name'], x.get('sequence')) for x in r['series']], r.get('path'), not lock_ & r['tags'], ctx.get('mod'), FR.raw_now(f"{r['lib']}_{r['id']}", r.get('added'))) for r in records]
    plan = FR.series_plan(rows, umbrella_series692, E.clean_series818)
    if ctx.get('mod'):  # F1472 / F1473 / F1481, before fill_folder_series: it adds the folder's series without a number
        for x, r in zip(rows, records): x['fresh'] = FR.fresh1382(r.get('added')); x['omni'] = bool(E.RE_OMNI759.search(str(r['title'] or '')))
        lib_ = {r['id']: r['lib'] for r in records}; plan = __import__('first_proofs').more_series(rows, plan, lambda i: ctx['mod'].hc_facts(f'{lib_[i]}_{i}'), None, umbrella_series692)
    for r in records:
        if r['id'] not in plan: continue
        new, why = plan[r['id']]; new = [{'name': n, 'sequence': q or None} for n, q in new]
        if not ok_(f"{r['lib']}_{r['id']}", new, r['series']): continue
        if (got_ := put_series1900(ctx, r, new, 'first_series1323')) is not None:
            changed += 1; r['series'] = got_; logging.info(f"   📚 SERIES{' (DRY_RUN)' if ctx['dry_run'] else ''}: '{r['title']}': {why}")
    return changed


def fill_folder_series(ctx, records):
    """A book in a series folder 'Author/S/Book' without series S while EVERY other book of that folder (at least 2) has S and shares
    an author with it -> S is added without a number (user 2026-11-10: The Ambassador's Mission sat in 'Kyralia Universe' next to The
    Rogue and The Traitor Queen but only had Audible's 'Traitor Spy Trilogy'; the sub-series rule then numbers it). lock_series respected."""
    abs_update, dry = ctx['abs_update'], ctx['dry_run']
    dirs = {}
    for r in records:
        parts = [p for p in str(r.get('path') or '').replace('\\', '/').split('/') if p.strip()]
        if len(parts) >= 3: dirs.setdefault((r['lib'], '/'.join(parts[:-1]).lower()), []).append((r, parts[-2]))
    changed = 0
    for (lib, _), group in dirs.items():
        for r, sfolder in group:
            if 'lock_series' in r['tags'] or 'lock_all' in r['tags'] or 'lock_metadata' in r['tags']: continue
            k = series_key(sfolder)
            if any(series_key(x['name']) == k for x in r['series']): continue
            others = [o for o, _ in group if o is not r]
            names = [next((x['name'] for x in o['series'] if series_key(x['name']) == k), None) for o in others]
            if len(others) < 2 or None in names: continue
            mine = {author_key(a) for a in r['authors']}
            if not mine or not all(mine & {author_key(a) for a in o['authors']} for o in others): continue
            name = max(set(names), key=names.count)
            if (c692_ := franchise_series692(name)) and c692_[0] == 'umbrella': continue  # F692: a franchise catch-all never comes back from the folder
            if __import__('ebook_meta').audio_without3582(r, name): continue
            # F309 (parallel review round 6): the book holds a longer spelling of the folder series ('Unwind Dystology' #3 in folder 'Unwind')
            # and no other book of the folder holds both = the same series, not umbrella + sub-series ('Unwind' #5 was computed from it)
            w_ = lambda n_: ' '.join(re.sub(r"[^a-z0-9\s]", ' ', fold_accents((n_ or '').lower()).replace("'", '')).split())
            longer_ = [x['name'] for x in r['series'] if w_(x['name']).startswith(w_(name) + ' ')]
            if longer_ and not any(any(series_key(y['name']) == series_key(l_) for y in o['series']) for o in others for l_ in longer_): continue
            new = [dict(x) for x in r['series']] + [{'name': name, 'sequence': None}]
            if (n98_ := two_names3598(ctx, records, r, name)) and __import__('row_names').told('two_names', r['title'], r['series'], n98_, 'one row under two names, the folder has the number, no other book here has the first name'): new = n98_  # F3598
            if (got_ := put_series1900(ctx, r, new, 'folder_series')) is not None:
                changed += 1; r['series'] = got_
                logging.info(f"   📚 SERIES{' (DRY_RUN)' if dry else ''}: '{r['title']}': + '{name}' (every other book of its folder has it)")
    return changed


def _rows3598(records, lib): return [{'id': o['id'], 't': fold_accents(str(o.get('title') or '').split(':')[0]).lower().strip(), 'path': o.get('path'), 'ser': [(s['name'], s.get('sequence')) for s in o['series']]} for o in records if o['lib'] == lib]


def two_names3598(ctx, records, r, name):
    """F3598 (row_names): the folder's row in place of the file's name for it -> [{name, sequence}] or None"""
    rows = _rows3598(records, r['lib']); me = next(o for o in rows if o['id'] == r['id']); mod = ctx.get('mod') or __import__('sys').modules.get('abs_ratings')
    def listed():
        """Hardcover's whole list for this book; a new book has none yet: one question, kept (359c4: without an answer nothing changes). Only for a book that fits otherwise."""
        try:
            E = __import__('ebook_meta'); h = mod.hc_facts(f"{r['lib']}_{r['id']}").get('id') if mod else None
            if not str(h or '').isdigit() or E.answer_get855(E.key1161(int(h))) is None and (not mod.HARDCOVER_ENABLED or mod.HC_STATE.get('disabled')): return None
            return [n for n, _ in (E.hc_lists1161([int(h)]).get(int(h)) or ('', []))[1]] or None
        except Exception as e: logging.debug(f"two_names3598: {type(e).__name__}: {e}"); return None
    got = __import__('row_names').two_names3598(me, [o for o in rows if o is not me], name, series_key, listed)
    if got and __import__('ebook_meta').audio_has3598(r, me['ser'][0][0]): return None  # its audiobook has the first name: the twin step would bring it back
    return [{'name': n, 'sequence': q} for n, q in got] if got else None


def fill_from_subseries(ctx, records):
    """Umbrella number from a sub-series (user 2026-11-10, First Law World): a book in umbrella U WITHOUT a number but in sub-series S
    with number k, while another book of S has U #M at S #m (Last Argument of Kings: First Law World #3 = First Law Trilogy #3) ->
    U #(M - m + k) (The Blade Itself = First Law Trilogy #1 -> First Law World #1). Only when every book of S that has both numbers
    gives the same offset, the result is a whole number not held by another book of U, and no lock_series.
    F544 (review round 80): the offset only carries over a stretch the library proves - EVERY S number between the book and its
    nearest anchor is in the library, and no book outside S holds a U number inside the U span of that whole gapless run of S
    (Tiffany Aching #1 got Discworld #35 from I Shall Wear Midnight #38 = TA #4, real #30; Pern New Series #12 got #24, real #2)."""
    abs_update, dry = ctx['abs_update'], ctx['dry_run']
    num = lambda q: float(q) if re.fullmatch(r"\d+(\.\d+)?", str(q or '').strip()) else None
    held, offs, keys_of, anchors, u_nums = {}, {}, {}, {}, {}
    for r in records:
        for x in r['series']: keys_of.setdefault((r['lib'], series_key(x['name'])), []).append({series_key(y['name']) for y in r['series']})
    # F310 (parallel review round 6): S must sit INSIDE U - every library book of S also holds U (The Stolen Heir got 'The Folk of the Air'
    # #4 from 'Elfhame': Folk of the Air is the smaller series, Elfhame's 'The Prisoner's Throne' is no Folk of the Air book)
    inside = lambda lib_, ks_, ku_: all(ku_ in ks_set for ks_set in keys_of.get((lib_, ks_), []))
    for r in records:
        sers = [(series_key(x['name']), num(x.get('sequence'))) for x in r['series']]
        for k_, q in sers:
            if q is not None: held.setdefault((r['lib'], k_), set()).add(q)
        for ku, qu in sers:
            if qu is not None: u_nums.setdefault((r['lib'], ku), []).append((qu, {k_ for k_, _ in sers}))
            for ks, qs in sers:
                if ku != ks and qu is not None and qs is not None:
                    offs.setdefault((r['lib'], ku, ks), set()).add(qu - qs)
                    anchors.setdefault((r['lib'], ku, ks), set()).add(qs)
    import math as _m

    def proven(lib_, ku_, ks_, qs_, d_):  # F544: gapless S numbers up to the nearest anchor, no foreign U number in the run
        m_ = min(anchors.get((lib_, ku_, ks_), ()), key=lambda a_: (abs(a_ - qs_), a_), default=None)
        if m_ is None: return False
        lo_, hi_ = sorted((qs_, m_))
        if any(float(i_) not in held.get((lib_, ks_), set()) for i_ in range(_m.floor(lo_) + 1, _m.ceil(hi_))): return False
        hs_ = held.get((lib_, ks_), set())
        while lo_ - 1 in hs_: lo_ -= 1  # the whole gapless run of S around book + anchor: a foreign U number anywhere inside it
        while hi_ + 1 in hs_: hi_ += 1  # proves S is interleaved (Wintersmith TA #3 -> DW #37 next to Making Money #36)
        ulo_, uhi_ = lo_ + d_, hi_ + d_
        return not any(ulo_ <= qu_ <= uhi_ and qu_ == int(qu_) and ks_ not in keys_ for qu_, keys_ in u_nums.get((lib_, ku_), ()))  # F545 (round 81): a .5 novella (Osten Ard #2.5) shifts no whole number
    changed = 0
    for r in records:
        if 'lock_series' in r['tags'] or 'lock_all' in r['tags'] or 'lock_metadata' in r['tags']: continue
        new, did = [dict(x) for x in r['series']], []
        for x in new:
            ku = series_key(x['name'])
            if num(x.get('sequence')) is not None or x.get('sequence') or umbrella_series692(x['name']): continue  # F692: umbrellas stay unnumbered
            cands = set()
            for y in new:
                ks, qs = series_key(y['name']), num(y.get('sequence'))
                o = offs.get((r['lib'], ku, ks))
                if qs is None or ks == ku or not o or not inside(r['lib'], ks, ku): continue  # F310
                if len(o) != 1: cands = None; break  # the sub-series does not map onto the umbrella with ONE offset
                if not proven(r['lib'], ku, ks, qs, next(iter(o))): cands = None; break  # F544
                cands.add(next(iter(o)) + qs)
            if not cands or len(cands) != 1: continue
            q = cands.pop()
            if q != int(q) or q < 1 or q in held.get((r['lib'], ku), set()): continue
            x['sequence'] = str(int(q)); did.append(f"{x['name']} #{int(q)}")
            held.setdefault((r['lib'], ku), set()).add(q)
        if did and (got_ := put_series1900(ctx, r, new, 'subseries_number')) is not None:
            changed += 1; r['series'] = got_
            logging.info(f"   🔢 NUMBER{' (DRY_RUN)' if dry else ''}: '{r['title']}': {', '.join(did)} (from its sub-series)")
    # A whole sub-series without umbrella numbers that came out AFTER every numbered book of the umbrella continues it (user 2026-11-10:
    # Kyralia Universe 1-3 = Black Magician Trilogy, then Traitor Spy 1-3 -> 4-6 even when book 1 is missing): umbrella max + sub number.
    # Only when the umbrella's whole numbers are gapless 1..N, exactly ONE such sub-series is left and every one of its books is newer.
    yr = lambda r: int(str(r.get('year'))[:4]) if re.match(r'\d{4}', str(r.get('year') or '')) else None
    by_u = {}
    for r in records:
        for x in r['series']:
            if not umbrella_series692(x['name']): by_u.setdefault((r['lib'], series_key(x['name'])), []).append(r)  # F692
    for (lib, ku), books in by_u.items():
        if any('lock_series' in r['tags'] or 'lock_all' in r['tags'] for r in books): continue
        ints = sorted({int(q) for r in books for x in r['series'] if series_key(x['name']) == ku and (q := num(x.get('sequence'))) is not None and q == int(q) and q >= 1})
        if not ints or ints != list(range(1, ints[-1] + 1)): continue
        # whole numbers only: a later prequel (The Magician's Apprentice #0.5, 2013) does not hide that Traitor Spy (2011) followed #1-3
        years_num = [yr(r) for r in books if any(series_key(x['name']) == ku and (q := num(x.get('sequence'))) and q == int(q) and q >= 1 for x in r['series'])]
        if not years_num or None in years_num: continue
        rest = [r for r in books if any(series_key(x['name']) == ku and not x.get('sequence') for x in r['series'])]
        subs = {}
        for r in rest:
            sub = [(series_key(x['name']), x['name'], num(x.get('sequence'))) for x in r['series'] if series_key(x['name']) != ku and num(x.get('sequence'))]
            if len(sub) != 1: subs = None; break
            subs.setdefault(sub[0][0], []).append((r, sub[0][2]))
        if not subs or len(subs) != 1: continue
        (ks, members), = subs.items()
        if ks.startswith(ku) or any(int(q) == ints[-1] + 1 for _, q in members if q == int(q)): continue  # F309: 'Unwind Dystology' #3 = 'Unwind' #3, not #5
        # F250 (parallel review round 4): S must sit INSIDE U - every library book of S also holds U, none with a U number yet
        # ('The Cosmere' #7 on The Alloy of Law made 'Mistborn #10')
        all_s_ = [r for r in records if r['lib'] == lib and any(series_key(x['name']) == ks for x in r['series'])]
        if not all(any(series_key(x['name']) == ku for x in r['series']) for r in all_s_): continue
        if any(num(x.get('sequence')) is not None for r in all_s_ for x in r['series'] if series_key(x['name']) == ku): continue
        if any(yr(r) is None or yr(r) <= max(years_num) for r, _ in members): continue
        if any(q != int(q) for _, q in members) or len({q for _, q in members}) != len(members): continue
        for r, q in members:
            newq = ints[-1] + int(q)
            new = [dict(x, sequence=str(newq)) if series_key(x['name']) == ku and not x.get('sequence') else dict(x) for x in r['series']]
            if (got_ := put_series1900(ctx, r, new, 'subseries_number')) is not None:
                changed += 1; r['series'] = got_
                logging.info(f"   🔢 NUMBER{' (DRY_RUN)' if dry else ''}: '{r['title']}': umbrella #{newq} (its sub-series follows #1-{ints[-1]})")
    return changed


def wrong_languages(records, allowed):
    """Review list (user 2026-11-09): books whose language is unknown or not one of BOOK_LANGUAGES after every automatic fix."""
    if not allowed: return []
    out = []
    for r in records:
        if 'lock_all' in r['tags']: continue
        l = LANG_NAMES.get(str(r.get('language') or '').strip().lower(), str(r.get('language') or '').strip())
        if l not in allowed:
            out.append({'id': f"lang|{r['lib']}|{r['id']}", 'key': f"{r['lib']}_{r['id']}", 'title': r['title'], 'language': r.get('language') or '',
                        'authors': r['authors'][:2], 'narrators': r['narrators'][:2], 'path': r.get('path') or '',
                        'locked': 'lock_language' in r['tags']})
    return sorted(out, key=lambda x: x['title'].lower())


EDITOR_ROLE_RE = re.compile(r'\s+[-–—]\s+' + _EDQE678 + r'(?:editors?|edited by|herausgeb\w*|hrsg\.?)' + _ROLE_TAIL645 + r'\s*$', re.I)  # F645: 'Editor Ph.D.'
# 'Ellen Datlow - author/editor': an AUTHOR credit with a role note - never removed (audit 2026-11-28: the first version counted it as a
# role and the library task dropped the editor of 'The Best Horror of the Year 4', leaving a contributor), only the note goes (new_rule_ok)
# F434 (shadow test 2026-12-03): a book FOLDER writes '/' as '_' ('Ellen Datlow - author_editor') - the same note
# F645: 'Parthiv Shah - with' / 'Heather MD Millar - With' (Audible's 'by X with Y'): a co-writer - an author, only the note goes
# F678 (review300_g50 B003U7N26Y 'George R. R. Martin - editor/author', g54 B0D6X4KHT2 'Steve Witzki - revised by'): the reversed note and a
# reviser of the edition (a co-author) - only the note goes
AUTHOR_NOTE_RE = re.compile(r'\s+[-–—]\s+(?:authors?\s*(?:/|_|&|and|\s)\s*(?:editors?|illustrat\w*|translat\w*|narrat\w*)|(?:editors?|illustrat\w*|translat\w*)\s*(?:/|_|&|and)\s*authors?|with|revised\s+by|revision\s+by|updated\s+by)\s*$', re.I)


def leading_editors(names):
    """F645 (corpus test 2026-12-11, Tel Aviv Noir 'Assaf Gavron - editor, Etgar Keret - editor'; The Best American Short Stories ...):
    the editor credits at the START of a credit list (before any other credit) are the edited volume's main credits - co-editors are
    equal, the second is no 'role credit behind a real author' (Unfinished Tales: Tolkien first, 'Christopher Tolkien - editor' goes).
    Returns the names without the role suffix, in order."""
    out = []
    for a in names or []:
        if not isinstance(a, str) or not a.strip(): continue
        if AUTHOR_NOTE_RE.search(a) and re.search(r'(?i)\beditors?\b', AUTHOR_NOTE_RE.search(a).group(0)) and out:  # F678: 'X - editor/author' after
            out.append(AUTHOR_NOTE_RE.sub('', a).strip()); continue  # a leading editor ('Songs of the Dying Earth': Dozois, Martin)
        if not EDITOR_ROLE_RE.search(a): break
        out.append(role_base(a))
    return list(dict.fromkeys(out))


RE_EDITOR661 = re.compile(r'(?i)\s*[-–—]\s*' + _EDQE678 + r'(?:co-?)?(?:editors?|edited\s+by|herausgeb\w*|hrsg\.?)\b[^-–—]*$')


def editor_credit661(name):
    """F661B: an editor role credit, also with the dash glued to the role ('Matthew Goldman -edited by', Tevinter Nights)."""
    return isinstance(name, str) and is_role_credit(name) and bool(RE_EDITOR661.search(name))


def all_role_editors661(names):
    """F661B (review300_g15 5.2 1705297609 'Linda Goler Blount - foreword; Stephanie Y. Evans - editor; Kanika Bell - editor; ...', g16
    Tevinter Nights '<4 names> -edited by'): EVERY credit is a role credit or a placeholder ('various') -> its editors (without the role
    text) are the book's main credits, co-editors equal (else they were learned as role names and dropped behind the first); [] otherwise."""
    L = [a for a in names or [] if isinstance(a, str) and a.strip()]
    if not L or not all(is_role_credit(a) or name_key(a) in AUTHOR_PLACEHOLDER for a in L): return []
    return list(dict.fromkeys(b for a in L if editor_credit661(a) and len((b := role_base(a)).split()) >= 2))


# F645 (corpus test 2026-12-11): 'N.N.' (nomen nescio, German shops: 55 of 20,000 books) / 'Unknown' is no author at all; 'Various' is no
# person either - it goes when a real author remains (an anthology credited only to 'Various' keeps it)
AUTHOR_NO_NAME = frozenset({'nn', 'div', 'unknown',  # F654: 'div.' (divers, German shops) like 'N.N.'
                            'unknownauthor', 'nomennescio', 'notspecified',  # F653: 'not specified' (Collins)
                            'unbekannt', 'unbekannterautor', 'unbekannteautorin', 'unbekannterverfasser', 'authorunknown',  # F2930
                            'originalradiobroadcast', 'oldtimeradio'})  # F647: Radio Spirits' credit lines ('Burns & Allen': the only author)
AUTHOR_PLACEHOLDER = AUTHOR_NO_NAME | {'various', 'variousauthors', 'multipleauthors', 'severalauthors', 'mehrereautoren',  # F1571: 'Multiple Authors' beside Brian Cox and Jeff Forshaw
                                       'verschiedene', 'diverse', 'diverseautoren',
                                       'translator', 'translators', 'editor', 'editors', 'illustrator',  # F652: a bare role word (Beowulf 'translator')
                                       'uncredited', 'notcredited'}  # F661B (review300_g17 B0BNNTKT4V 'uncredited; I. B. Horner'): only next to a real author
_NAME_PARTICLE645 = frozenset({'von', 'van', 'der', 'den', 'de', 'del', 'della', 'di', 'da', 'du', 'des', 'la', 'le', 'al', 'el', 'bin', 'ibn', 'y',
                               'zu', 'ten', 'ter', 'dos', 'das', 'e', 'st', "d'"})
_COMPANY645 = re.compile(r'(?i)(?:\b|-)(?:books|publishing|publishers?|publications?|press|studios?|media|audio|entertainment|productions?|llc|inc|ltd|'
                         r'gmbh|verlag|courses|collection|educational|education|school|management|records|comics|academy|institute|edition|'
                         r'editions|classics|international|magazine|group)\b')


def person_like(name):
    """F645: does the credit read like a person's name? 2-5 words, letters only (plus . ' -), no leading article (The / Die / Der / Das),
    every word capitalised except name particles (von, de, al ...), no company word (Books, Verlag, Courses, Collection ...).
    'The Great Courses', 'Greater Than a Tourist', 'DK [deep]', 'Spiel mit mir', 'Hörbuchzeit' are not; 'Wolfe Locke', 'Inadvisably
    Compelled', 'Scare Street' are (a pen name looks like a person - the rules using this only act on NON-person-like names)."""
    t = str(name or '').strip()
    w = t.split()
    if not 2 <= len(w) <= 5 or _COMPANY645.search(t): return False
    if re.search(r"[^\w\s.'’\-]|\d|_", t): return False
    if w[0] in ('The', 'Die', 'Der', 'Das', 'THE'): return False
    return all(x[:1].isupper() or x.lower() in _NAME_PARTICLE645 for x in w)


_BRAND663 = frozenset({'sprachen', 'zeit', 'verlag', 'media', 'medien', 'audio', 'audiobooks', 'books', 'press', 'publishing', 'publishers', 'productions',
                       'production', 'studio', 'studios', 'horbuch', 'horbucher', 'horspiel', 'horspiele', 'edition', 'editions', 'kids', 'radio', 'tv',
                       'magazin', 'magazine', 'club', 'group', 'gruppe', 'academy', 'akademie', 'entertainment', 'games', 'comics', 'learning',
                       'language', 'languages', 'school', 'schule', 'institute', 'institut', 'news', 'records', 'music', 'musik', 'films', 'film',
                       'gmbh', 'llc', 'inc', 'ltd', 'limited', 'corp', 'company', 'stiftung', 'collective', 'team', 'world', 'history', 'university'})


_PARTICLE667 = frozenset({'DI', 'EL', 'DE', 'DA', 'DO', 'DU', 'LE', 'LA', 'VU', 'AL'})  # F667 (5)

def caps_name_fix(name):
    """F645: a person's name written in capitals -> normal case ('LUKAS FRISCHGRÜN' -> 'Lukas Frischgrün', 'SEAN O'NEILL' -> "Sean
    O'Neill", 'SUSIE MCIVER' -> 'Susie McIver', 'V.C. CLINTON-BADDELEY' -> 'V.C. Clinton-Baddeley'). Only 2+ words with a word of 3+ letters,
    all Latin letters upper case; one-word names (OSHO, FUNA) and initials / Roman numerals (MN, G.F., III) stay. None = no change."""
    t = str(name or '').strip()
    w = t.split()
    if len(w) < 2 or t != t.upper() or not is_latin(t) or not any(sum(c.isalpha() for c in x) >= 3 for x in w): return None
    if sum(c.isalpha() for c in t) < 4: return None
    # F663 (corpus g23: 'ZEIT SPRACHEN' -> 'Zeit Sprachen' on 15 books, 'LCF NS' -> 'Lcf NS'): only initialisms (<= 4 letters, no vowel - 'LCF',
    # 'NS'; 'JRR TOLKIEN' changes) or a brand / company word: no person's name - it stays as Audible writes it ('RYAN HAYES', 'TOMMY YEO' change)
    lts = [re.sub(r'[^A-Za-z]', '', fold_accents(x)) for x in w]
    if all(len(lt) <= 4 and '.' not in x and not re.search(r'[AEIOUY]', lt) for x, lt in zip(w, lts)): return None
    if any(lt.lower() in _BRAND663 for lt in lts): return None

    def seg(s):
        if len(s) <= 2 or not s.isalpha(): return s  # 'O' of O'NEILL, initials
        s = s[0] + s[1:].lower()
        return 'Mc' + s[2].upper() + s[3:] if s.startswith('Mc') and len(s) > 3 else s

    def word(x):
        letters = re.sub(r'[^A-Za-z]', '', fold_accents(x))
        # F667 (5) (review300_g25 / g26 5.3): a name particle ('MATEO DI MARE', 'EL MOSTAFA OUCHEN') and the title 'DR.' are no initials
        if x in _PARTICLE667 or x in ('DR.', 'MR.', 'MRS.', 'MS.'): return x[0] + x[1:].lower()
        if len(letters) <= 2 or '.' in x or re.fullmatch(r'[IVXL]+', letters): return x
        if letters.upper() == 'PHD': return re.sub(r'(?i)phd', 'PhD', x)
        if len(letters) <= 4 and not re.search(r'[AEIOUY]', letters): return x  # F663: an initialism ('JRR', 'LCF') keeps its capitals
        return re.sub(r"[^\W\d_]+", lambda m: seg(m.group(0)), x)
    out = ' '.join(word(x) for x in w)
    return out if out != t else None


_CORP_END647 = re.compile(r'(?:\s|,)(?:Ltd|LTD|Limited|GmbH|GMBH|Verlag|VERLAG|Inc|INC|LLC|Corp|AG|KG|PLC|S\.A|SARL)\.?\s*$')
_CORP_WORDS647 = {'llc', 'inc', 'ltd', 'limited', 'gmbh', 'verlag', 'corp', 'corporation', 'co', 'kg', 'ag', 'plc', 'publishing', 'publishers',
                  'press', 'books', 'audio', 'media', 'the'}


def _corp_core647(x):
    w = re.findall(r'[a-z0-9]+', fold_accents(str(x or '')).lower())
    while w and w[-1] in _CORP_WORDS647: w = w[:-1]
    while w and w[0] == 'the': w = w[1:]
    return ''.join(w)


_IMPRINT_END649 = re.compile(r'^\S.*\s(?i:press|publishing|publications?|publishers)\s*$')
_STAFF649 = re.compile(r'(?i)^\s*(?:the\s+)?(?:team|staff|editors|editorial\s+(?:team|staff|board))\s+(?:at|of)\s+\S')


# F650 (corpus batch 5, review300_g2 #246 'Judy Corcoran; Julie A. Ross; MA'): an academic degree listed as an author of its own
_DEGREE650 = re.compile(r"(?:M\.?\s?A|M\.?\s?S|M\.?\s?D|Ph\.?\s?D|Psy\.?\s?D|M\.?\s?B\.?\s?A|B\.?\s?A|B\.?\s?S|R\.?\s?N|M\.?\s?Ed|Ed\.?\s?D|D\.?\s?O|DDS|DVM|J\.?\s?D|"
                        r"MSW|LCSW|LMFT|LPC|M\.?\s?Sc|B\.?\s?Sc|M\.?\s?Phil|D\.?\s?Phil|MPH|CPA|RD|LD|NP|PA-C)\.?")
def nonperson_credit(name, publisher=None, series_names=(), noasin=(), brand=True):
    """F645 (corpus test 2026-12-11: 'Carol Symes; The Great Courses', 'Neville Goddard; The Neville Collection', 'Stephen Floyd; Greater
    Than a Tourist', 'K.F. Breene; von Morgen Verlag'): an author credit that is no person - (1) a placeholder ('N.N.', 'Various'),
    (2) the book's PUBLISHER spelled the same and not person-like (a self-publisher's own name 'Wolfe Locke' stays), (3) the book's SERIES
    name or its first words ('Greater Than a Tourist' on 'Greater Than a Tourist United States', 'Die drei !!!'), not person-like and of
    2+ words ('Loriot' on the series 'Loriot' is Loriot).
    The caller acts only when a real author remains."""
    k = name_key(name)
    if not k: return False
    if k in AUTHOR_PLACEHOLDER: return True
    if k in ('thegreatcourses', 'greatcourses', 'theteachingcompany'): return True  # F2449: also when 'Audible Originals' publishes the lecture (38 of 385 products); F659 knew it for one step only
    if _DEGREE650.fullmatch(str(name).strip()): return True  # F650: 'MA', 'PhD' alone
    # F651 (corpus batch 6, review300_g3 #58 'Erin Hunter; Warrior Cats'): EXACTLY the book's own series name, credited without an Audible
    # author page (no ASIN) - a series name that looks like a person ('Warrior Cats') is no author either; 2+ words like below
    if noasin and name_key(name) in {name_key(x) for x in noasin} and ' ' in str(name).strip() \
            and any(plain_key(name) in (plain_key(s_), plain_key(re.split(r'\s[-–—]\s|:\s', str(s_))[0]) if brand else None) for s_ in series_names or [] if s_): return True  # F2166: or the brand in front ('Warrior Cats - Vision von Schatten'); brand: not an author this library knows ('Karl May - Die Hörspiele')
    # F652 (corpus batch 7, review300_g4: 'Crystal Lake Audio' on Crystal Lake Publishing): the publisher's audio label (its leading words +
    # Audio / Audiobooks / Studios) - names nobody, like narr_label651 for narrators
    if publisher and (m652 := re.fullmatch(r'(?i)\s*(.+?)\s+(?:audio|audiobooks?|audio\s+books|studios?)\s*', str(name))) \
            and len(plain_key(m652.group(1))) >= 4 and plain_key(publisher).startswith(plain_key(m652.group(1))): return True
    # F654 (corpus batch 9, review300_g6 #248 'Spencer 100 Quotes Series'): a credit named '<words> Series' without an Audible author page is
    # a series / brand line, no person (it goes only when a real author remains - as the only credit it stays)
    if noasin and name_key(name) in {name_key(x) for x in noasin} and re.fullmatch(r"(?i)\S.*\s(?:series|reihe)\s*", str(name)): return True
    if person_like(name): return False
    if publisher and plain_key(name) == plain_key(publisher): return True
    # F647 (corpus batch 3: 'Artful Doodlers Ltd.', 'DK Verlag' of 'Dorling Kindersley Verlag'): a company form at the end, or the publisher
    # without its company words ('Hypnosis & Subliminal' of 'Hypnosis & Subliminal LLC')
    if _CORP_END647.search(str(name)): return True
    if publisher and len(pc_ := _corp_core647(publisher)) >= 4 and _corp_core647(name) == pc_: return True
    # F649 (corpus batch 4, review300_f1 #19 / #75: 'SparkTrail Press; Guy Wann', 'The Team at IMPACT; Marcus Sheridan' - the publisher is
    # 'Independently Published' / another name, so the publisher compare does not fire): an imprint form at the end ('... Press', '...
    # Publishing', '... Publications', '... Publishers'; 2+ words) and a staff credit ('The Team at X', '(The) Editors of X', 'The Staff of X')
    if _IMPRINT_END649.search(str(name)) or _STAFF649.match(str(name)): return True
    wk = lambda x: ' '.join(re.findall(r'\w+', fold_accents(str(x or '')).lower()))
    w = wk(name)
    # a ONE-word name is no proof here: a person's pen name is often his own series ('Loriot' + Evelyn Hamann, series 'Loriot')
    return ' ' in w and any((s := wk(s_)) == w or s.startswith(w + ' ') for s_ in series_names or [] if s_)


# F653 (corpus batch 8, review300_g5): brand / label credits that look like a name ('Who HQ', 'Audible Sleep', 'Disney Press') and a
# '<X> Studios' credit ('Ully Arndt Studios') - real_author_filter drops them only when another credit that is no such brand remains
BRAND_CREDIT653 = frozenset({'whohq', 'audiblesleep', 'disneypress', 'mumblemedia'})


def brand_credit653(name):
    return bool(name) and (name_key(name) in BRAND_CREDIT653 or bool(re.search(r'\s[Ss]tudios\s*$', str(name).strip())))


def new_rule_ok(ctx, r):
    """Rules added in the library audit (2026-11-28) change a library book only when it was added recently (ctx 'new_book_days') or when
    the user switched them on for the whole library (ctx 'new_rules_library', setting NEW_RULES_LIBRARY)."""
    if ctx.get('new_rules_library'): return True
    try: return (time.time() - float(r.get('added') or 0) / 1000) <= float(ctx.get('new_book_days') or 30) * 86400
    except (TypeError, ValueError): return False


RE_VAGUE3311 = re.compile(r'(?i)[-–—(]\s*others?\s*\)?\s*$')  # F3311 (a book with the author Tobias Schier and, once more, 'Tobias Schier — Other': both went): 'Other' does not say what somebody did, so the same name without a role stays


def remove_role_credits(ctx, records, known_roles=()):
    """Only real authors in the author field: role credits ('X - illustrator', 'Y - translator', 'Z - Übersetzer', ...) are removed
    when at least one real author remains. A plain name counts as a role credit when it was seen WITH a role suffix somewhere
    (this library or Audible, e.g. 'Kurone Mishima - illustrator') AND it is nowhere the first author of a book. lock_authors respected."""
    abs_update, dry = ctx['abs_update'], ctx['dry_run']
    roles = {author_key(role_base(a)) for r in records for a in r['authors'] if is_role_credit(a) and not RE_VAGUE3311.search(a)} | {author_key(n) for n in known_roles}
    first = {author_key(r['authors'][0]) for r in records if r['authors'] and not is_role_credit(r['authors'][0])}
    changed = 0
    for r in records:
        if not r['authors'] or 'lock_authors' in r['tags']: continue
        if any(AUTHOR_NOTE_RE.search(a) for a in r['authors']) and new_rule_ok(ctx, r):
            clean = list(dict.fromkeys(AUTHOR_NOTE_RE.sub('', a).strip() for a in r['authors']))
            if abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'authors': [{'name': a} for a in clean]},
                          {'authors': [{'name': a} for a in r['authors']]}, 'role_note_removed'):
                changed += 1
                logging.info(f"   🎨 AUTHOR NOTE{' (DRY_RUN)' if dry else ''}: '{r['title']}': {r['authors']} -> {clean}")
                r['authors'] = clean  # F253: later steps (review lists, report) used the old names
            continue
        # F676 (review300_g49 B00NVRM7BY 'Rise of ISIS': David French, Sapkowski's translator elsewhere, is a real co-author here): a name
        # THIS book's Audible record lists as a plain author (no role suffix) is never a cross-book role credit
        aud_ = str((ctx.get('aud_authors') or {}).get(f"{r.get('lib')}_{r.get('id')}") or '')
        plain_ = {author_key(x.strip()) for x in aud_.split(',') if x.strip() and not is_role_credit(x.strip())}
        if ctx.get('lead_editors'): plain_ |= ctx['lead_editors'].get(__import__('ebook_meta').core_title(r['title'])) or set()  # F924: the editors of this very anthology are its authors
        drop = [a for i, a in enumerate(r['authors']) if is_role_credit(a) or (i > 0 and author_key(a) in roles and author_key(a) not in first
                                                                      and author_key(a) not in plain_ and mid_key1370(author_key(a)) not in {mid_key1370(p) for p in plain_})]  # F1370: Audible's 'Kerrie Hughes - editor' is our 'Kerrie L. Hughes'
        if ctx.get('role_proofs') and (doubt_ := [a for a in drop if not is_role_credit(a)]):  # F2685: he wrote THIS book, whatever he did elsewhere
            wrote_ = {mid_key1370(author_key(a)) for a in ctx['role_proofs'](r, doubt_)}; drop = [a for a in drop if a not in doubt_ or mid_key1370(author_key(a)) not in wrote_]
        keep = [a for a in r['authors'] if a not in drop]
        if drop and not keep and all(EDITOR_ROLE_RE.search(a) for a in drop) and new_rule_ok(ctx, r):
            # audit 2026-11-28 ('Ellen Datlow - author/editor', the only name of an anthology): the editor IS the book's author - the name
            # without its role suffix (never a book without author)
            keep = list(dict.fromkeys(role_base(a) for a in drop)); drop = [a for a in drop if a not in keep]
        elif keep and r['authors'][0] in drop and EDITOR_ROLE_RE.search(r['authors'][0]) and new_rule_ok(ctx, r):
            # import check 2026-11-29 ('Unfettered III': 'Shawn Speakman - editor' first, then 7 contributors - the editor went and the
            # anthology was credited to Lev Grossman): an editor named FIRST is the anthology's main credit - his name stays, first, without
            # the role suffix ('Unfinished Tales': J. R. R. Tolkien first, 'Christopher Tolkien - editor' second still goes)
            # F645: co-editors named first together (Tel Aviv Noir 'Assaf Gavron - editor, Etgar Keret - editor') all stay
            lead_ = leading_editors(r['authors'])
            keep = list(dict.fromkeys(lead_ + keep)); drop = [a for a in drop if role_base(a) not in lead_ or not EDITOR_ROLE_RE.search(a)]
        if drop and keep and all(name_key(a) in AUTHOR_NO_NAME for a in keep) and new_rule_ok(ctx, r):
            # F667 (5) (review300_g28 #144 B0BGM97MYW 'N.N.; Sophia Schrade - Illustrator'): only a placeholder would remain - it goes too
            # (like on every book where 'N.N.' is the only credit: no author rather than a fake one)
            drop, keep = list(r['authors']), []
            if abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'authors': []}, {'authors': [{'name': a} for a in r['authors']]}, 'role_credit_removed'):
                changed += 1; r['authors'] = []
                logging.info(f"   🎨 ONLY AUTHORS{' (DRY_RUN)' if dry else ''}: '{r['title']}': removed {', '.join(drop)} (only a placeholder was left)")
            continue
        if keep == r['authors'] or not keep: continue  # never leave a book without author
        if abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'authors': [{'name': a} for a in keep]},
                      {'authors': [{'name': a} for a in r['authors']]}, 'role_credit_removed'):
            changed += 1; r_old_ = r['authors']; r['authors'] = keep  # F253
            logging.info(f"   🎨 ONLY AUTHORS{' (DRY_RUN)' if dry else ''}: '{r['title']}': removed {', '.join(drop)}")
    return changed


def remove_empty_authors(ctx):
    """Delete ABS author objects that have NO book (left-overs). Every candidate is re-checked right before deleting
    (GET /api/authors/<id>?include=items must list 0 books); books are never touched. Journaled (not undoable: an empty author)."""
    s, url, dry = ctx['session'], ctx['abs_url'].rstrip('/'), ctx['dry_run']
    removed = 0
    ids = ctx['library_ids'] if isinstance(ctx['library_ids'], (list, tuple, set)) else str(ctx['library_ids']).replace(';', ',').split(',')
    for lib in [str(l).strip() for l in ids if str(l).strip()]:
        __import__('one_write').flush(None, 'before empty authors are deleted', lib=lib)  # F3593
        try: authors = s.get(f"{url}/api/libraries/{lib}/authors", timeout=60).json().get('authors') or []
        except Exception as e: logging.warning(f"   Could not load authors of {lib}: {e}"); continue
        for a in authors:
            if a.get('numBooks') not in (0, None) or not a.get('id'): continue
            try:
                d = s.get(f"{url}/api/authors/{a['id']}", params={'include': 'items'}, timeout=30).json()
                if d.get('libraryItems') or d.get('numBooks'): continue  # has books after all: never delete
            except Exception: continue
            if not dry:
                r = s.delete(f"{url}/api/authors/{a['id']}", timeout=30)
                if r.status_code != 200: logging.warning(f"   Could not delete empty author '{a.get('name')}' (HTTP {r.status_code})"); continue
            ctx['journal'](f"author:{a['id']}", '', a.get('name') or '?', 'author', a.get('name'), None, 'empty_author_removed')
            removed += 1
            logging.info(f"   🧹 EMPTY AUTHOR{' (DRY_RUN)' if dry else ''} removed: '{a.get('name')}' (0 books)")
    return removed


def write_series_index(ctx, records, merges):
    """series_index.json: normalized series key -> name used in ABS (+ authors), after merges.
    Used by the Audible sync to put new books into existing series."""
    renamed = {(m['lib'], s.name): m['target'].name for m in merges for s in m['members']} if not ctx['dry_run'] else {}
    books = defaultdict(lambda: defaultdict(lambda: {'count': 0, 'authors': set()}))
    for r in records:
        for s in r['series']:
            if umbrella_series692(s['name']): continue  # F692: an umbrella is never a series new books are numbered into
            name = renamed.get((r['lib'], s['name']), s['name'])
            k = f"{','.join(sorted(series_variant(name)))}|{series_key(name)}"
            e = books[(r['lib'], k)][name]
            e['count'] += 1
            e['authors'].update(author_key(a) for a in r['authors'])
    index = defaultdict(dict)
    for (lib, k), names in books.items():
        if not k.split('|', 1)[1]: continue
        name, e = sorted(names.items(), key=lambda x: (-x[1]['count'], x[0]))[0]
        index[lib][k] = {'name': name, 'names': sorted(names), 'authors': sorted(set().union(*(v['authors'] for v in names.values())))}
    try:
        _write_atomic(ctx['index_file'], json.dumps(index, indent=1, ensure_ascii=False))
    except OSError as e: logging.error(f"   Could not write series index: {e}")


# ================= REPORT =================

def build_report(ctx, records, merges, rejected, extra):
    """Collect findings (ABS data only) and write reports/library_report.html + .json."""
    rep = {'generated': datetime.now().strftime('%Y-%m-%d %H:%M'), 'dry_run': ctx['dry_run'], 'books': len(records)}
    member_to_target = {(m['lib'], s.name): m['target'].name for m in merges for s in m['members']}

    # Series after (planned) merges: gaps and books without number
    series = defaultdict(list)
    for r in records:
        for s in r['series']:
            if umbrella_series692(s['name']): continue  # F692: an umbrella has no gaps / missing numbers
            name = member_to_target.get((r['lib'], s['name']), s['name'])
            series[(r['lib'], name)].append((r, s.get('sequence')))
    gaps, no_seq = [], []
    for (lib, name), entries in sorted(series.items(), key=lambda x: x[0][1].lower()):
        nums = sorted({int(n) for n in (parse_seq(q) for _, q in entries) if n is not None and float(n).is_integer()}
                      | {x for _, q in entries if (m_ := re.fullmatch(r'\s*(\d+)\s*-\s*(\d+)\s*', str(q or ''))) and int(m_.group(1)) < int(m_.group(2)) <= int(m_.group(1)) + 20
                         for x in range(int(m_.group(1)), int(m_.group(2)) + 1)})  # F311: packs '1-2', '3-4' are no gaps
        if len(nums) >= 2 and not publisher_collection659(name, nums):  # F659: no gaps of a publisher's collection (VSI)
            missing = [x for x in range(nums[0], nums[-1] + 1) if x not in nums]
            if missing: gaps.append({'series': name, 'have': fmt_seqs(nums), 'missing': fmt_seqs(missing)})
        for r, q in entries:
            if parse_seq(q) is None and len(entries) > 1: no_seq.append({'series': name, 'title': r['title']})

    # Duplicates (same ASIN twice in one library)
    by_asin = defaultdict(list)
    for r in records:
        if r['asin']: by_asin[(r['lib'], r['asin'])].append(r['title'])
    dups = [{'asin': a, 'titles': t} for (_, a), t in by_asin.items() if len(t) > 1]

    # Duplicate RECORDINGS: same author + same narrator + duration within 2 s, different title/folder (the same book twice in the library)
    rec_groups = defaultdict(list)
    for r in records:
        if r.get('duration') and r['authors'] and r['narrators']:
            rec_groups[(r['lib'], tuple(sorted(author_key(a) for a in r['authors'])), tuple(sorted(n.lower() for n in r['narrators'])))].append(r)
    dup_rec = []
    for grp in rec_groups.values():
        grp.sort(key=lambda x: x['duration'])
        for i, a_ in enumerate(grp):
            for b_ in grp[i + 1:]:
                if b_['duration'] - a_['duration'] > 2: break
                if RL.two_volumes(a_, b_, *((ctx.get('products') or {}).get(f"{r_['lib']}_{r_['id']}") for r_ in (a_, b_))): continue  # F1117
                dup_rec.append({'titles': [a_['title'], b_['title']], 'seconds': int(a_['duration']), 'asins': [a_['asin'], b_['asin']]})

    # Author spelling variants across the library
    variants = defaultdict(set)
    for r in records:
        for a in r['authors']: variants[author_key(a)].add(a)
    author_var = [sorted(v) for v in variants.values() if len(v) > 1]

    def missing(pred): return sorted(r['title'] for r in records if pred(r) and 'lock_all' not in r['tags'])
    rep.update({
        'merges': [{'target': m['target'].name, 'target_books': fmt_seqs(m['target'].seqs),
                    'merged': [{'name': s.name, 'books': fmt_seqs(s.seqs), 'count': len(s.entries), 'match': s.relation} for s in m['members']]} for m in merges],
        'not_merged': rejected, 'series_gaps': gaps, 'series_without_number': no_seq, 'duplicate_asins': dups, 'duplicate_recordings': dup_rec,
        'author_variants_library': author_var,
        'author_fixes': [{'from': k, 'to': v} for k, v in sorted(extra.get('author_fixes', {}).items())], 'author_variants_audible': extra.get('author_notes', []),
        'unmapped_genres': sorted(extra.get('unmapped_genres', [])),
        'health': library_health(records, os.path.join(os.path.dirname(ctx['report_dir']), 'results.json')),
        'missing': {
            'asin': missing(lambda r: not r['asin']), 'cover': missing(lambda r: not r['cover']),
            'description': missing(lambda r: not re.sub(r'<[^>]+>|\s', '', RB.RE_BLOCK.sub('', r['description']))),
            'narrators': missing(lambda r: not r['narrators']), 'language': missing(lambda r: not r['language']),
            'genres': missing(lambda r: not r['genres']), 'authors': missing(lambda r: not r['authors']),
            'publisher': missing(lambda r: not r.get('publisher')), 'year': missing(lambda r: not r.get('year')), 'isbn': missing(lambda r: not r.get('isbn')),
            'series': missing(lambda r: not r.get('series')),
        },
    })
    os.makedirs(ctx['report_dir'], exist_ok=True)
    _write_atomic(os.path.join(ctx['report_dir'], 'library_report.json'), json.dumps(rep, indent=2, ensure_ascii=False))
    _write_atomic(os.path.join(ctx['report_dir'], 'library_report.html'), render_html(rep))
    return rep


LANG_STORE = {'english': 'com', 'eng': 'com', 'en': 'com', 'german': 'de', 'deu': 'de', 'ger': 'de', 'de': 'de', 'deutsch': 'de'}

def library_health(records, results_path=None):
    """Checks of the whole library after every scan (ABS data + results.json, no Audible request) - what was checked by hand on
    2026-11-08: no ASIN, an ASIN on several books, ASIN not from the preferred store, non-Latin series names, a series number held by
    3+ different books, the book folder naming another volume, series spellings that differ only in case/spaces."""
    try: results = json.load(open(results_path, encoding='utf-8')) if results_path and os.path.exists(results_path) else {}
    except (OSError, ValueError): results = {}
    out = defaultdict(list)
    key = lambda r: f"{r['lib']}_{r['id']}"
    add = lambda k, r, why='': out[k].append({'key': key(r), 'title': r['title'], 'why': why})
    by_asin, by_title, seq_titles, names = defaultdict(list), defaultdict(list), defaultdict(set), defaultdict(set)
    for r in records:
        if 'lock_all' in r['tags']: continue
        lang = str(r.get('language') or '').strip().lower()
        if not r['asin']: add('no_asin', r)
        else: by_asin[(r['lib'], r['asin'])].append(r)
        want = LANG_STORE.get(lang)
        log = ' '.join((results.get(key(r)) or {}).get('log') or [])
        dom = re.findall(r'SUCCESS on www\.audible\.([a-z.]+)', log)
        if want and dom and dom[-1] != want and 'lock_asin' not in r['tags']: add('wrong_store', r, f".{dom[-1]} ({r.get('language')})")
        bad_ser = [x['name'] for x in r['series'] if foreign_for_book(x['name'], r.get('language'))]
        if want and bad_ser: add('non_latin_series', r, ', '.join(bad_ser) + (' (lock_series)' if 'lock_series' in r['tags'] else ''))
        if r['authors']: by_title[(r['lib'], author_key(r['authors'][0]), re.sub(r'\W+', ' ', r['title'].lower()).strip())].append(r)
        for x in r['series']:
            names[(r['lib'], x['name'].strip().lower())].add(x['name'])
            if x.get('sequence'): seq_titles[(r['lib'], x['name'], str(x['sequence']), LANG_STORE.get(lang, lang))].add(re.sub(r'\W+', ' ', r['title'].lower()).strip())  # per language: a translation in two parts is no junk
    for (_, a), rs in by_asin.items():
        if len(rs) > 1:
            for r in rs: add('shared_asin', r, a)
    junk = {k[:3] for k, t in seq_titles.items() if distinct_works(t) >= 3}
    for r in records:
        hit = [f"{x['name']} #{x['sequence']}" for x in r['series'] if (r['lib'], x['name'], str(x.get('sequence'))) in junk]
        if hit and 'lock_all' not in r['tags']: add('junk_number', r, ', '.join(hit))
    for rs in by_title.values():
        if len(rs) < 2: continue
        for r in rs:
            parts = [p for p in r.get('path', '').split('/') if p]
            m = re.match(r'^(?:book\s*)?(\d+(?:\.\d+)?)\s+-\s+', parts[-1]) if len(parts) >= 3 else None
            if not m: continue
            nums = {parse_seq(x.get('sequence')) for x in r['series']} - {None}
            nums |= {float(v) for v in re.findall(r'(?i)\b(?:vol(?:ume)?\.?|book|part)\s*(\d+)\b', r['title'])}
            if nums and float(m.group(1)) not in nums: add('folder_conflict', r, f"folder {m.group(1)}, ABS {', '.join(f'{n:g}' for n in sorted(nums))}")
    for (lib, low), ns in names.items():
        if len(ns) > 1:
            for r in records:
                if r['lib'] == lib and any(x['name'] in ns for x in r['series']): add('case_variants', r, ' / '.join(sorted(ns)))
    return {k: v for k, v in out.items()}


def render_html(rep):
    e = lambda x: html.escape(str(x))
    def table(rows, cols):
        if not rows: return '<p class="ok">Nothing found.</p>'
        head = ''.join(f'<th>{e(c)}</th>' for c in cols)
        body = ''.join('<tr>' + ''.join(f'<td>{e(r.get(c, "") if isinstance(r, dict) else r)}</td>' for c in cols) + '</tr>' for r in rows)
        return f'<table><tr>{head}</tr>{body}</table>'
    def lst(items):
        if not items: return '<p class="ok">Nothing found.</p>'
        return '<ul>' + ''.join(f'<li>{e(i)}</li>' for i in items) + '</ul>'
    merges = ''.join(f"<div class='card'><b>{e(m['target'])}</b> (#{e(m['target_books'])})<ul>" +
                     ''.join(f"<li>&larr; {e(x['name'])} (#{e(x['books'])}, {x['count']} books, name match: {e(x['match'])})</li>" for x in m['merged']) +
                     "</ul></div>" for m in rep['merges']) or '<p class="ok">No series to merge.</p>'
    miss = ''.join(f"<details><summary>No {e(k)}: {len(v)}</summary>{lst(v)}</details>" for k, v in rep['missing'].items())
    return f"""<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>ABS Library Report</title><style>
:root{{--bg:#fff;--fg:#1d1d1f;--muted:#6e6e73;--line:#e5e5ea;--card:#f5f5f7;--ok:#1a7f37}}
@media (prefers-color-scheme:dark){{:root{{--bg:#1c1c1e;--fg:#f2f2f7;--muted:#a1a1a6;--line:#38383a;--card:#2c2c2e;--ok:#4cc26a}}}}
body{{background:var(--bg);color:var(--fg);font:15px/1.5 system-ui,sans-serif;max-width:1000px;margin:0 auto;padding:16px}}
h1{{font-size:1.5em}} h2{{margin-top:2em;border-bottom:1px solid var(--line)}} .muted{{color:var(--muted)}} .ok{{color:var(--ok)}}
table{{border-collapse:collapse;width:100%;display:block;overflow-x:auto}} td,th{{border-bottom:1px solid var(--line);padding:4px 8px;text-align:left;vertical-align:top}}
.card{{background:var(--card);border-radius:8px;padding:8px 12px;margin:8px 0}} summary{{cursor:pointer;padding:4px 0}}
</style></head><body>
<h1>ABS Library Report</h1><p class="muted">{e(rep['generated'])} · {rep['books']} books{' · DRY RUN (nothing was changed)' if rep['dry_run'] else ''}</p>
<h2>Series merges ({len(rep['merges'])})</h2>{merges}
<h2>Similar series not merged ({len(rep['not_merged'])})</h2>{table(rep['not_merged'], ['series', 'other', 'reason'])}
<h2>Gaps in series ({len(rep['series_gaps'])})</h2><p class="muted">Missing numbers between the lowest and highest book you have. Can be books you don't own.</p>{table(rep['series_gaps'], ['series', 'have', 'missing'])}
<h2>Books without series number ({len(rep['series_without_number'])})</h2>{table(rep['series_without_number'], ['series', 'title'])}
<h2>Duplicate ASINs ({len(rep['duplicate_asins'])})</h2>{table([{'asin': d['asin'], 'titles': ' | '.join(d['titles'])} for d in rep['duplicate_asins']], ['asin', 'titles'])}
<h2>Duplicate recordings ({len(rep.get('duplicate_recordings', []))}) - the same book twice (same author, narrator, length within 2 s)</h2>{table([{'titles': ' | '.join(d['titles']), 'seconds': d['seconds'], 'asins': ' | '.join(str(a) for a in d['asins'])} for d in rep.get('duplicate_recordings', [])], ['titles', 'seconds', 'asins'])}
<h2>Author spellings unified ({len(rep['author_fixes'])})</h2>{table(rep['author_fixes'], ['from', 'to'])}
<h2>Author spelling ABS vs Audible ({len(rep['author_variants_audible'])})</h2>{table([{'title': n['title'], 'abs': ', '.join(n['abs']), 'audible': n['audible']} for n in rep['author_variants_audible']], ['title', 'abs', 'audible'])}
<h2>Missing fields</h2>{miss}
<h2>Untranslated audible.de genres ({len(rep['unmapped_genres'])})</h2>{lst(rep['unmapped_genres'])}
</body></html>"""


def _load(path):
    try:
        with open(path, encoding='utf-8') as f: return json.load(f)
    except (OSError, ValueError, TypeError): return {}

def _write_atomic(path, text):
    """Write text into a temp file + os.replace: a crash while writing never leaves a half-written file. Raises OSError."""
    tmp = f"{path}.tmp{os.getpid()}"
    try:
        with open(tmp, 'w', encoding='utf-8') as f: f.write(text)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp): os.remove(tmp)

def _save(path, data):
    if not path: return
    tmp = f"{path}.tmp{os.getpid()}"  # F132: the web UI writes the same files - never one shared temp name
    try:
        with open(tmp, 'w', encoding='utf-8') as f: json.dump(data, f, indent=1, ensure_ascii=False)
        os.replace(tmp, path)
    except OSError as e: logging.error(f"   Could not write {path}: {e}")
    finally:
        if os.path.exists(tmp): os.remove(tmp)


# ---------------------------------------------------------------------------------------------------------------------------------------
# F692 (user decision 2026-12-15, Star Wars): a franchise UMBRELLA series (Audible's catch-all 'Star Wars' with #55 on The Force Awakens /
# #10 on Master & Apprentice, 'Star Wars: Legends', 'Star Wars (Zahn)') is no series. A franchise book gets ONLY its real sub-series,
# named like Discworld's sub-series - '<Franchise>: <Sub-series>' with the number in that sub-series (Audible's 'Star Wars - The Thrawn
# Trilogy - Legends' -> 'Star Wars: The Thrawn Trilogy'); a standalone gets none. Franchise decorations leave title and subtitle ('Star
# Wars: The Old Republic: Revan' -> 'Revan', 'Shatterpoint: Star Wars Legends' -> 'Shatterpoint', subtitle 'Star Wars Legends (Darth
# Maul)' / 'The High Republic' / '20th Anniversary Edition' -> ''). User scope 2026-12-15: ONLY the umbrellas named in FRANCHISE_UMBRELLAS
# ('|'-separated, default the Star Wars catch-alls) - complete main series (Discworld 1-41, The Horus Heresy) and every other franchise
# stay as they are until added to that list.
FRANCHISE_UMBRELLAS692_DEFAULT = 'Star Wars|Star Wars: Legends|Star Wars Legends|Star Wars (Zahn)'
_SUB_NAMES692 = {'the hand of thrawn duology': 'The Hand of Thrawn', 'darth bane trilogy': 'Darth Bane'}  # Audible's names -> the series' name
_UMB_WORDS692 = r"(?:(?:legends|(?:disney\s+)?canon|expanded\s+universe|universe|novels?|books?|audiobooks?|series)(?:\s+|$))+"
RE_EDITION_SUB692 = re.compile(r"(?i)^\(?\s*(?:\d{1,3}(?:st|nd|rd|th)\s+anniversary|anniversary|special|collector'?s|deluxe|expanded|revised|"
                               r"remastered|movie\s+tie-in)\s+edition\s*\)?$")
_FICTION692 = {'sciencefiction', 'fantasy', 'spaceopera', 'militarysciencefiction', 'adventure', 'epicfantasy', 'youngadult'}
# F693 (user decisions 2026-12-15, Star Wars import review part 2). The High Republic: the nine main books numbered 1-3 per phase; F860 (user
# 2026-12-22): the YA / middle grade books and audio dramas stand in between ('Tempest Runner' = Phase I #2.3), in the order of publication
# (Wikipedia + the publisher; 'Mission to Disaster' plays before 'The Fallen Star'); 'Tales of Light and Life' spans the phases -> umbrella only; Padmé = E. K. Johnston's trilogy. Key:
# normalised title (_fkey693) -> (series, number, author surname).
FIXED_SERIES693 = {re.sub(r'[^a-z0-9]', '', _t.lower()): (_s, str(_i), _a) for _s, _l in (
    ('Star Wars: The High Republic Phase I', (('Light of the Jedi', 'soule'), ('The Rising Storm', 'scott'), ('The Fallen Star', 'gray'))),
    ('Star Wars: The High Republic Phase II', (('Convergence', 'cordova'), ('The Battle of Jedha', 'mann'), ('Cataclysm', 'kang'))),
    ('Star Wars: The High Republic Phase III', (('The Eye of Darkness', 'mann'), ('Temptation of the Force', 'gratton'), ('Trials of the Jedi', 'soule'))),
    ('Star Wars: Padmé', (("Queen's Shadow", 'johnston'), ("Queen's Peril", 'johnston'), ("Queen's Hope", 'johnston'))))
    for _i, (_t, _a) in enumerate(_l, 1)}
FIXED_SERIES693.update({re.sub(r'[^a-z0-9]', '', _t.lower()): (f'Star Wars: The High Republic Phase {_p}', _q, _a) for _p, _q, _t, _a in (
    ('I', '1.1', 'A Test of Courage', 'ireland'), ('I', '1.2', 'Into the Dark', 'gray'), ('I', '2.1', 'Race to Crashpoint Tower', 'older'),
    ('I', '2.2', 'Out of the Shadows', 'ireland'), ('I', '2.3', 'Tempest Runner', 'scott'), ('I', '2.4', 'Mission to Disaster', 'ireland'), ('I', '3.1', 'Midnight Horizon', 'older'),
    ('II', '0.1', 'Path of Deceit', 'gratton'), ('II', '0.2', 'Quest for the Hidden City', 'mann'), ('II', '3.1', 'Quest for Planet X', 'gratton'), ('II', '3.2', 'Path of Vengeance', 'scott'),
    ('III', '1.1', 'Escape from Valo', 'older'), ('III', '1.2', 'Defy the Storm', 'gratton'), ('III', '2.1', 'Beware the Nameless', 'cordova'), ('III', '2.2', 'Tears of the Nameless', 'mann'),
    ('III', '2.3', 'Tempest Breaker', 'scott'), ('III', '2.4', 'Into the Light', 'gray'), ('III', '2.5', 'A Valiant Vow', 'ireland'))})  # F860
# Audible's film tie-in lines ('Star Wars: The Last Jedi', 'Journey to Star Wars: The Force Awakens') and the film names of the label
_FILM693 = (r"(?:the\s+phantom\s+menace|attack\s+of\s+the\s+clones|revenge\s+of\s+the\s+sith|a\s+new\s+hope|the\s+empire\s+strikes\s+back|"
            r"return\s+of\s+the\s+jedi|the\s+force\s+awakens|the\s+last\s+jedi|the\s+rise\s+of\s+skywalker|rogue\s+one|solo)")
RE_JOURNEY693 = re.compile(r"(?i)^journey\s+to\s+star\s+wars\b")
RE_TITLE_SERIES693 = re.compile(r"(?i)^from\s+a\s+certain\s+point\s+of\s+view\b")  # named after its books' full titles - never a title label
# era / publishing-line labels in Star Wars titles ('Star Wars: Bloodline - New Republic', 'The Rising Storm (The High Republic)')
LABELS693 = {'The High Republic', 'High Republic', 'New Republic', 'The Old Republic', 'Old Republic', 'Rise of the Empire', 'Age of Rebellion',
             'Age of Resistance', 'Age of Republic', 'Prequel Era', 'Dawn of the Jedi', 'The New Jedi Order'}


def _f692_clean(s):
    return re.sub(r'\s+', ' ', str(s or '').replace('™', '').replace('®', '')).strip()


@functools.lru_cache(maxsize=8)
def _umbrella_cfg692(raw):
    names = [_f692_clean(n) for n in str(raw or '').split('|') if _f692_clean(n)]
    heads = []
    for n in names:
        h = re.sub(r'\s*\([^()]*\)\s*$', '', n)
        h = re.sub(rf'(?i)\s*[:\-–—]?\s*{_UMB_WORDS692}$', '', h).strip(' :-–—')
        if h and h.lower() not in {x.lower() for x in heads}: heads.append(h)
    return frozenset(n.lower() for n in names), tuple(sorted(heads, key=len, reverse=True))


def umbrella_cfg692():
    """(umbrella names lower case, franchise heads longest first) of FRANCHISE_UMBRELLAS ('Star Wars: Legends' -> head 'Star Wars')."""
    return _umbrella_cfg692(os.getenv('FRANCHISE_UMBRELLAS', FRANCHISE_UMBRELLAS692_DEFAULT))


def franchise_series692(name):
    """None (no series of a listed franchise) | ('umbrella', head, None) | ('sub', head, '<head>: <Sub-series>', raw sub name)."""
    keys, heads = umbrella_cfg692()
    n = _f692_clean(name)
    if not n or not heads: return None
    for h in heads:
        he = re.escape(h)
        m = (re.match(rf"(?i)^{he}(?![\w'’])\s*(?:[:\-–—]\s*|\s+)?(.*)$", n) or re.match(rf'(?i)^(.+?)\s*[:\-–—]\s*{he}$', n)
             or re.match(rf'(?i)^(.+?)\s*\(\s*{he}\s*\)$', n))
        if not m: continue
        if n.lower() in keys: return ('umbrella', h, None, '')
        raw = rest = m.group(1).strip(' :-–—,')
        rest = re.sub(r'(?i)\s*[-–—:,]?\s*\(?\s*legends\s*\)?$', '', rest).strip(' :-–—,')  # Audible's ' - Legends' decoration
        rest = re.sub(r'(?i)^legends\s*[-–—:,]\s*', '', rest).strip()
        rest = re.sub(r'(?i)\s*\(\s*(?:disney\s+)?canon\s*\)$|\s+series$', '', rest).strip(' :-–—,')  # 'Thrawn (Disney Canon)', '... Series'
        if m2 := re.fullmatch(r'(?i)an?\s+(.+?)\s+novel', rest): rest = m2.group(1).strip()  # 'A Clone Wars Novel'
        if not rest or re.fullmatch(rf'(?i)(?:{_UMB_WORDS692})?\s*(?:\([^()]*\))?', rest + ' '): return ('umbrella', h, None, '')  # 'Star Wars (Zahn)'
        # F693 (user naming law 2026-12-15): '<Franchise>: <Series>' with exactly ONE colon - inner ' - ' / ':' become a space
        # ('The High Republic - Prequel Era' -> 'The High Republic Prequel Era', 'Thrawn: Ascendancy' -> 'Thrawn Ascendancy')
        rest = _SUB_NAMES692.get(rest.lower(), re.sub(r'\s*:\s*|\s+[-–—]\s+', ' ', rest))
        # F694 (Audible's 'Star Wars: Reign Of The Empire'): small words of the sub-series part in lower case (never its first word)
        rest = re.sub(r"(?<=\s)(Of|The|A|An|And|Or|In|On|At|To|For|By|From|With)(?=\s)", lambda m_: m_.group(1).lower(), rest)
        return ('sub', h, f"{h}: {rest}", raw)
    if n.lower() in keys: return ('umbrella', n, None, '')
    return None


def franchise_sub_names692(names):
    """The sub-series parts ('The Old Republic', 'The Hand of Thrawn Duology - Legends', 'The Hand of Thrawn') of franchise series names
    - title / subtitle labels."""
    out = set()
    for nm in names or ():
        c = franchise_series692(nm)
        if c and c[0] == 'sub':
            if re.search(r'(?i)\sseries$', c[3]) or RE_TITLE_SERIES693.match(c[3]): continue  # 'From a Certain Point of View Series': named after its books' title, no label (F693: also without 'Series')
            sub = c[2].split(': ', 1)[1]
            out |= {sub, c[3], re.sub(r'(?i)\s*[-–—:,]?\s*\(?\s*legends\s*\)?$', '', c[3]).strip(' :-–—,')}
            if m := re.fullmatch(r'(?i)the\s+(.+)', sub): out.add(m.group(1))
    return {x for x in out if x and len(x) >= 3}


def _seq692(q):
    m = re.search(r'\d+(?:\.\d+)?(?:-\d+(?:\.\d+)?)?', str(q or ''))
    return m.group(0) if m else None


def umbrella_series692(name):
    """F692: True for a franchise umbrella / catch-all series name ('Star Wars', 'Star Wars Legends', 'Star Wars: Legends', 'Star Wars
    (Zahn)') - never numbered, never completed (missing volumes, series index), never merged."""
    c_ = franchise_series692(name)
    return bool(c_) and c_[0] == 'umbrella'


def series_order842(new, old):
    """F842: the series list to write when ABS has old. new itself when an entry (name or number) differs or nothing does; the same entries in another
    order: None (ABS lists them in link order, a write changes nothing) - except the umbrella wanted last ('Star Wars' before its sub-series):
    abs_update unlinks and links it again (F694). That only works with the sub-series in ABS's own order, so they come in that order."""
    ent = lambda x: (str(x.get('name') or ''), str(x.get('sequence') or ''))
    if not new or not old or not all(isinstance(x, dict) for x in [*new, *old]): return new
    n_, o_ = [ent(x) for x in new], [ent(x) for x in old]
    if n_ == o_ or sorted(n_) != sorted(o_): return new
    if umbrella_series692(n_[-1][0]):
        by_ = sorted(new, key=lambda x: (umbrella_series692(x.get('name')), o_.index(ent(x))))
        if [ent(x) for x in by_] != o_ and not umbrella_series692(by_[0].get('name')): return by_
    return None


def strip_umbrella_numbers692(series):
    """F692: the series list with every umbrella series unnumbered (other series untouched; the same list object when nothing changes)."""
    if not any(isinstance(x, dict) and x.get('sequence') not in (None, '') and umbrella_series692(x.get('name')) for x in series or []): return series
    return [dict(x, sequence=None) if isinstance(x, dict) and umbrella_series692(x.get('name')) else x for x in series]


def franchise_kind692(series, aud_series, title, subtitle, year=None, own_umbrella=True, aud_texts=()):
    """F692 (user 2026-12-15): ('legends' | 'canon', reason) of a franchise book. Legends: a series / title / subtitle names 'Legends'
    (Audible's 'Star Wars: Legends' list, '... - Legends' sub-series, 'Star Wars Legends' banner in the title); canon: Audible's NUMBERED
    catch-all ('Star Wars' #55 - Disney's list); else the first-publication year (<= 2013 = Expanded Universe, now Legends; >= 2014 = canon;
    the 2014 Legends titles carry the banner); no hint at all -> canon ('default').
    F695 (live rerun44A, 'The Legends of Luke Skywalker' kept its wrong 'Star Wars Legends' from F692): own_umbrella=False (book step, the
    verified Audible product at hand) - OUR OWN Legends umbrella ('<head> Legends' in the book's series list) is no evidence, Audible's
    series (aud_series, also its 'Star Wars: Legends' catch-all) and Audible's own title / subtitle (aud_texts: the banner F692 cleared
    from ours, 'Shadow Hunter' 'Star Wars Legends (Darth Maul)') are. The library pass (no Audible data) keeps it as evidence - it never
    flips a book back, the book step corrects it."""
    own_umb_ = set() if own_umbrella else {f"{h.lower()} legends" for h in umbrella_cfg692()[1]}
    for x in [x for x in series or [] if _f692_clean((x or {}).get('name')).lower() not in own_umb_] + list(aud_series or []):
        n_ = _f692_clean((x or {}).get('name'))
        if franchise_series692(n_) and legends_banner694(n_): return 'legends', f"series '{n_}'"
    for t_ in (title, subtitle, *(aud_texts or ())):
        if franchise_text692(t_) and legends_banner694(t_): return 'legends', f"'{_f692_clean(t_)}'"
    for x in list(aud_series or []) + list(series or []):
        c_ = franchise_series692((x or {}).get('name'))
        if c_ and c_[0] == 'umbrella' and _seq692((x or {}).get('sequence')) and not re.search(r'[()]', str(x.get('name'))):
            return 'canon', f"Audible's numbered '{x['name']}' #{_seq692(x.get('sequence'))}"
    m_ = re.match(r'\s*(\d{4})', str(year or ''))
    if m_ and 1970 <= int(m_.group(1)) <= 2013: return 'legends', f"first published {m_.group(1)} (before the 2014 canon)"
    if m_ and int(m_.group(1)) >= 2014: return 'canon', f"first published {m_.group(1)}"
    return 'canon', 'default (no Legends hint, no year)'


def legends_banner694(text):
    """F694 (live 'The Legends of Luke Skywalker', 2017 canon, was made Legends by the word in its title): only the franchise BANNER
    counts - '<head> Legends' ('Star Wars Legends', 'Star Wars Legends (Darth Maul)', 'Star Wars: Legends'), 'Legends' as a series-name
    suffix ('... - Legends', '...: Legends', '... (Legends)') - never 'Legends' as a word of the book's own title."""
    t = _f692_clean(text)
    if not t: return False
    _, heads = umbrella_cfg692()
    if any(re.search(rf"(?i)(?:^|[\s:(\[-]){re.escape(h)}\s*[:\-–—]?\s*\(?legends(?=\s*(?:$|[:()\[\],\-–—]))", t) for h in heads): return True
    return bool(re.search(r'(?i)(?:\s[-–—]\s*|:\s*|\(\s*)legends\s*\)?$', t))


def franchise_umbrella692(head, kind):
    """F692: the unnumbered umbrella series of a franchise book - FRANCHISE_UMBRELLA_MODE 'split' (default: '<head>' for canon,
    '<head> Legends' for Legends), 'single' (always '<head>'), 'none' (no umbrella)."""
    mode = os.getenv('FRANCHISE_UMBRELLA_MODE', 'split').strip().lower()
    if mode == 'none' or not head: return None
    return f"{head} Legends" if mode != 'single' and kind == 'legends' else head


def franchise_head692(series, aud_series, title, subtitle):
    """The listed franchise ('Star Wars') a book belongs to (its series first, then the title / subtitle label)."""
    for x in list(series or []) + list(aud_series or []):
        if c_ := franchise_series692((x or {}).get('name')): return c_[1]
    _, heads = umbrella_cfg692()
    for t_ in (title, subtitle):
        t_ = _f692_clean(t_)
        for h in heads:
            if t_ and re.search(rf"(?i)(?:^|[\s:(\[-]){re.escape(h)}(?![\w'’])", t_): return h
    return None


_ERA1523 = r'(?:(?:[ab]by|vsy|nsy)\s*\d[\d.,]*|\d[\d.,]*\s*(?:[ab]by|vsy|nsy))'
# nothing but dates and the words between them (franchise_series692 has made ' - ' a blank: '5000 3000 BBY'); 'Star Wars: 25 ABY: The New Jedi Order' has a name behind the date and is a series
RE_ERA1523 = re.compile(rf'(?i)\(?(?:\d[\d.,]*\s*[-–]?\s*)?{_ERA1523}(?:\s*(?:[-–]|to|bis)?\s*{_ERA1523})?(?:\s*(?:and|und|&)?\s*(?:beyond|later|after|onwards?|before|earlier|später|danach|früher))?\)?')


def era1523(x):
    """F1523: an era of the timeline as sub-series ('Star Wars: BBY 3643' #1 = 'Fatal Alliance', 'Star Wars: 44 ABY and beyond' #2 = 'Vortex'): a date, no series, and its number counts nothing.
    'Star Wars: The High Republic Prequel Era' and 'Mistborn, Era 2: Wax & Wayne' are lines with a name of their own."""
    return bool((c := franchise_series692((x or {}).get('name'))) and c[0] == 'sub' and RE_ERA1523.fullmatch(c[2].split(': ', 1)[1]))


def franchise_series_fix692(series, aud_series=None, umbrella=None):
    """F692: (new series list, notes). Catch-all series ('Star Wars' #55, 'Star Wars: Legends', 'Star Wars (Zahn)') go, sub-series take
    the '<head>: <Sub-series>' name, Audible's sub-series of the book (aud_series: [{'name', 'sequence'}] of the verified product / its
    cached series lists) are added or fill a missing number; umbrella (user 2026-12-15: 'Star Wars' / 'Star Wars Legends') comes in
    UNNUMBERED as the LAST series (ABS shows the first one on the card: the numbered sub-series). Order: sub-series, other series,
    umbrella. Without any listed franchise series and no umbrella the list comes back unchanged."""
    subs_, other_, notes, touched = [], [], [], bool(umbrella)
    # F700 (user rule 2026-12-15, 'Heir to the Empire: Behind the Scenes' = an UNNUMBERED member of Audible's numbered 'Star Wars: The
    # Thrawn Trilogy - Legends'): only real, numbered sub-series - a book Audible lists without a number in a numbered list (aud entry
    # 'no_num700') gets no sub-series, only the umbrella; an unnumbered copy of it on the book goes
    nonum_ = {c[2].lower() for a in aud_series or [] if isinstance(a, dict) and a.get('no_num700') and (c := franchise_series692(a.get('name'))) and c[0] == 'sub'}
    for x in series or []:
        c = franchise_series692(x.get('name'))
        if not c: other_.append(dict(x)); continue
        touched = True
        if c[0] == 'umbrella':
            if not (umbrella and x['name'] == umbrella and not x.get('sequence')):
                notes.append(f"'{x['name']}'{' #' + str(x['sequence']) if x.get('sequence') else ''} removed (franchise catch-all)")
            continue
        if era1523(x): notes.append(f"'{x['name']}' removed (an era of the timeline, no series)"); continue  # F1523
        if c[2].lower() in nonum_ and not _seq692(x.get('sequence')):
            notes.append(f"'{x['name']}' removed (Audible lists this book without a number in that numbered series)"); continue
        if c[2] != x['name']: notes.append(f"'{x['name']}' -> '{c[2]}'")
        subs_.append({'name': c[2], 'sequence': x.get('sequence')})
    for a in aud_series or []:
        c = franchise_series692(a.get('name'))
        if not c or c[0] != 'sub': continue
        touched = True
        if a.get('no_num700'): continue  # F700
        q = _seq692(a.get('sequence'))
        ex = next((y for y in subs_ if str(y['name']).lower() == c[2].lower()), None)
        if ex is None:
            subs_.append({'name': c[2], 'sequence': q}); notes.append(f"'{c[2]}'{' #' + q if q else ''} added (Audible's sub-series of this book)")
        elif q and not ex.get('sequence'):
            ex['sequence'] = q; notes.append(f"'{c[2]}' #{q} (Audible's number)")
    if not touched: return [dict(x) for x in series or []], []
    best = {}
    for y in subs_:
        k = str(y['name']).lower()
        if k not in best or (not best[k].get('sequence') and y.get('sequence')): best[k] = y
    out = [y for y in subs_ if best.get(str(y['name']).lower()) is y] + other_
    if umbrella:
        out.append({'name': umbrella, 'sequence': None})
        if not any(x.get('name') == umbrella and not x.get('sequence') for x in series or []): notes.append(f"'{umbrella}' (unnumbered umbrella)")
    return out, notes


def franchise_text692(text):
    """The text names a listed franchise as a label ('Star Wars: X', 'X: Star Wars Legends', 'X (Star Wars)', 'Star Wars [X]')."""
    _, heads = umbrella_cfg692()
    t = _f692_clean(text)
    return bool(t) and any(re.search(rf"(?i)(?:^|[\s:(\[-]){re.escape(h)}(?![\w'’])", t) for h in heads)


# F2324 ('Star Wars Omnibus' -> 'Omnibus'): a word that only says what kind of book it is, is no title of its own
RE_KIND2324 = re.compile(r"(?i)^(?:the\s+)?(?:(?:complete|classic|graphic|short|official|ultimate|annual)\s+)*(?:omnibus(?:es)?|collections?|anthology|box\s*set|boxset|bundle|stories|tales|adventures?|comics?|manga|magazine|annual|insider|trilogy|saga|sampler|guide|encyclopedia|atlas|novels?)(?:\s+(?:\d+|[ivx]+|vol(?:ume|\.)?\s*\d+))?$")


def _f692_rest_ok(rest, subs_l, heads_l):
    r = rest.strip(' :-–—,')
    return len(r) >= 2 and r.lower() not in subs_l and r.lower() not in heads_l and not re.fullmatch(rf'(?i){_UMB_WORDS692}', r + ' ') and not RE_KIND2324.match(r)


def franchise_title692(title, sub_names=()):
    """F692: the title without franchise decoration ('Star Wars: The Old Republic: Revan' -> 'Revan', 'Vision of the Future: Star Wars
    (The Hand of Thrawn)' -> 'Vision of the Future', 'The Rising Storm (The High Republic)' -> 'The Rising Storm', 'Star Wars [Masters &
    Apprentice]' -> 'Masters & Apprentice'). sub_names: the franchise's sub-series names (franchise_sub_names692). Nothing is cut that
    would leave only a franchise / sub-series name; unchanged -> the title as given."""
    _, heads = umbrella_cfg692()
    t = _f692_clean(title)
    if not t or not heads: return title
    t = re.sub(r'(?i)(?:\s*\((?:unabridged|ungek(?:ü|ue)rzt)\))+$', '', t).strip() or t  # a format tail ('(Unabridged)') hides the label
    subs = sorted({s for s in sub_names or () if s}, key=len, reverse=True)
    subs_l, heads_l = {s.lower() for s in subs}, {h.lower() for h in heads}
    head_cut = False
    for _ in range(5):
        prev = t
        for h in heads:
            he = rf"{re.escape(h)}(?:\s+legends)?"
            # F694: the colon after the film is optional (Audible's 'Journey to Star Wars: The Last Jedi The Legends of Luke Skywalker')
            if (m := re.match(rf"(?i)^journey\s+to\s+{re.escape(h)}\s*[:\-–—]\s*{_FILM693}(?:\s*[:\-–—]\s*|\s+)(.+)$", t)) and _f692_rest_ok(m.group(1), subs_l, heads_l):
                t = m.group(1).strip(' :-–—,'); head_cut = True; break  # F693: 'Journey to Star Wars: The Last Jedi: The Legends of Luke Skywalker'
            for i_, pat in enumerate((rf'(?i)^{he}\s*\[\s*(.+?)\s*\]$', rf"(?i)^{he}(?![\w'’])\s*(?:[:\-–—]\s*|\s+)(?![:\-–—])(.+)$",
                                      rf'(?i)^(.+?)\s*[:\-–—]\s*{he}(?:\s*\([^()]*\))?$', rf'(?i)^(.+?)\s*\(\s*{he}(?:\s*[:\-–—]?\s*[^()]*)?\)$')):
                if (m := re.match(pat, t)) and _f692_rest_ok(m.group(1), subs_l, heads_l):
                    t = m.group(1).strip(' :-–—,'); head_cut = head_cut or i_ < 2
                    # F694 (live 'Star Wars: The Last Jedi Cobalt Squadron'): a film name right after the franchise name is a label too
                    # ('Solo' only with a colon); never down to the bare film ('Star Wars: The Force Awakens' stays 'The Force Awakens')
                    if i_ < 2 and (mf_ := re.match(rf"(?i)^{_FILM693}(?:\s*[:\-–—]\s*|(?<!solo)\s+)(.+)$", t)) \
                            and _f692_rest_ok(mf_.group(1), subs_l, heads_l) and not franchise_text692(mf_.group(1)):
                        t = mf_.group(1).strip(' :-–—,')
                    break
            if t != prev: break
        if t == prev:
            num_ = r',?\s*(?:book|vol\.?|volume|#)\s*[\divxlc]+'; num = rf'(?:{num_})?'
            for s in subs:
                se = re.escape(s)
                # a LEADING sub-series name is a label only after the franchise name ('Star Wars: The Old Republic: Revan') or with a
                # volume number ('The Thrawn Trilogy, Book 3: ...'): 'From a Certain Point of View: Return of the Jedi' is the book's title
                lead_ = rf'(?i)^{se}{num}\s*[:\-–—]\s*(.+)$' if head_cut else rf'(?i)^{se}{num_}\s*[:\-–—]\s*(.+)$'
                # 'Life Debt - Aftermath, Book 2' (The Aftermath Trilogy): the short name only as a tail WITH its volume number
                short_ = re.sub(r'(?i)^the\s+|\s+(?:trilogy|duology|quartet|saga|series)$', '', s)
                tail_ = [rf'(?i)^(.+?)\s*[:\-–—]\s*(?:the\s+)?{re.escape(short_)}{num_}$'] if short_ != s and len(short_) >= 4 else []
                for pat in [lead_, rf'(?i)^(.+?)\s*[:\-–—]\s*{se}{num}$', rf'(?i)^(.+?)\s*\(\s*{se}{num}\s*\)$'] + tail_:
                    if (m := re.match(pat, t)) and _f692_rest_ok(m.group(1), subs_l, heads_l):
                        t = m.group(1).strip(' :-–—,'); break
                if t != prev: break
        if t == prev: break
    return t if t != _f692_clean(title) else title


def franchise_subtitle692(sub, sub_names=()):
    """F692: '' when the subtitle of a franchise book only names the franchise / a sub-series / a volume label / an edition ('Star Wars
    Legends (Darth Maul)', 'The High Republic', '(20th Anniversary Edition), The Thrawn Trilogy, Book 1', 'Book II', 'A Novel of the Old
    Republic', '20th Anniversary Edition'), else the subtitle as given."""
    s = _f692_clean(sub)
    if not s: return sub
    _, heads = umbrella_cfg692()
    subs_l = {x.lower() for x in sub_names or () if x}
    def label(p):
        p = p.strip(' ,;:()')
        if not p: return True
        if RE_EDITION_SUB692.fullmatch(p) or re.fullmatch(r'(?i)(?:book|vol\.?|volume|part)\s+[\divxlc]+', p): return True
        if any(re.match(rf"(?i)^(?:journey\s+to\s+)?{re.escape(h)}(?![\w'’])", p) for h in heads): return True  # 'Star Wars Legends (Fate of the Jedi)'; F693 'Journey to Star Wars: The Last Jedi'
        core = re.sub(r'(?i)[,:]?\s*(?:book|vol\.?|volume|#)\s*[\divxlc]+\s*$', '', p).strip(' ,:()')
        if m := re.fullmatch(r'(?i)an?\s+novel\s+of\s+(.+)|an?\s+(.+?)\s+novel', core): core = m.group(1) or m.group(2)  # 'An Alphabet Squadron Novel'
        if re.fullmatch(r"(?i)an?\s+(?:[\w'’.-]+\s+){1,5}novel", p): return True  # F694 (Last Shot 'A Han and Lando Novel'): a publishing-line label
        return core.lower() in subs_l or re.sub(r'(?i)^the\s+', '', core).lower() in subs_l \
            or core.lower() in {_short695(x) for x in subs_l} - {''}  # F695: the short name ('Aftermath' of 'The Aftermath Trilogy')
    parts = [p for p in re.split(r'\)\s*,\s*|,\s*(?!\s*(?:book|vol\.?|volume|#)\s*[\divxlc]+\b)', s) if p.strip()]
    return '' if parts and all(label(p) for p in parts) else sub


def franchise_book692(series, aud_series, title, subtitle, genres=()):
    """A book of a listed franchise: a series (own or Audible's) of it, or a franchise label in title / subtitle of a fiction book (not
    'Star Wars: The Essential Guide' type non-fiction without any franchise series)."""
    if any(franchise_series692((x or {}).get('name')) for x in list(series or []) + list(aud_series or [])): return True
    return (franchise_text692(title) or franchise_text692(subtitle)) and any(genre_key(g) in _FICTION692 for g in genres or () if isinstance(g, str))


def _fkey693(t):
    return re.sub(r'[^a-z0-9]', '', fold_accents(str(t or '')).lower().replace('&', 'and'))


def franchise_fixed693(title, authors, year):
    """F693: (series name, number) of a book on a fixed list (FIXED_SERIES693: normalised title + the author's surname; High Republic
    never for a book first published before 2020), else None. Without any author name the title alone decides."""
    hit = FIXED_SERIES693.get(_fkey693(title))
    if not hit: return None
    name, seq, sur = hit
    m_ = re.match(r'\s*(\d{4})', str(year or ''))
    if 'High Republic' in name and m_ and int(m_.group(1)) < 2020: return None
    aks_ = [author_key(a.get('name') if isinstance(a, dict) else a) for a in authors or () if a]
    if aks_ and not any(sur in ak_.split() for ak_ in aks_): return None
    return name, seq


def franchise_fixed_series693(title, authors, year, series, notes):
    """F693 (user decisions 2026-12-15) on the F692 series list: a book of a fixed list gets exactly that sub-series + number FIRST (its
    other High Republic / Padmé names go); every other High Republic sub-series goes ('(Young Adult)', 'Prequel Era', '#0';
    Lost Stars 2015 landed in 'The High Republic (Young Adult)'); Audible's unnumbered film tie-in lines ('Star Wars: The Last Jedi',
    'Journey to Star Wars: ...') go. The umbrella stays last."""
    fx = franchise_fixed693(title, authors, year)
    fam_ = r'(?:the\s+)?(?:high\s+republic|padm[eé])'  # review: also 'The Padmé Trilogy' beside 'Padmé' (Queen's Hope)
    out = []
    for x in series or []:
        nm_ = _f692_clean(x.get('name'))
        c = franchise_series692(nm_)
        rest = c[2].split(': ', 1)[1] if c and c[0] == 'sub' else ''
        why_ = ('High Republic: only the fixed list per phase' if rest and re.match(r'(?i)(?:the\s+)?high\s+republic\b', rest) else
                'fixed list' if fx and rest and re.match(rf'(?i)(?:{fam_})\b', rest) else
                'film tie-in line' if (rest and re.fullmatch(rf'(?i){_FILM693}', rest) and not _seq692(x.get('sequence'))) or RE_JOURNEY693.match(nm_) else None)
        if why_:
            if not (fx and nm_ == fx[0]): notes.append(f"'{nm_}'{' #' + str(x['sequence']) if x.get('sequence') else ''} removed ({why_})")
            continue
        out.append(x)
    if fx:
        out.insert(0, {'name': fx[0], 'sequence': fx[1]})
        if not any(x.get('name') == fx[0] and str(x.get('sequence') or '') == fx[1] for x in series or []): notes.append(f"'{fx[0]}' #{fx[1]} (fixed list)")
    return out


def franchise_subs694(series, aud_series, title, subtitle, sub_names=()):
    """The label names franchise_fix692 cuts from titles / subtitles (sub-series names + F693 era labels for Star Wars); F694: one set for
    the book's own title AND every Audible title taken for a franchise book (franchise_title694)."""
    subs = set(sub_names or ()) | franchise_sub_names692([x.get('name') for x in list(series or []) + list(aud_series or []) if isinstance(x, dict)])
    return subs | (LABELS693 if franchise_head692(series, aud_series, title, subtitle) == 'Star Wars' else set())  # F693: era labels ('Bloodline - New Republic')


def franchise_title694(aud_title, series, aud_series, subtitle=None, sub_names=()):
    """F694 (live rerun 2026-12-15: 'Journey to Star Wars: The Last Jedi The Legends of Luke Skywalker' was taken raw): Audible's title of
    a franchise book through the SAME cleaning as the book's own title; None when the cleaned title still names the franchise (the cleaned
    own title wins then)."""
    if not aud_title: return None
    t = franchise_title692(aud_title, franchise_subs694(series, aud_series, aud_title, subtitle, sub_names))
    t = cut_short695(t, franchise_shorts695(series, aud_series))  # F695 ("Empire's End: Aftermath")
    return None if not t or franchise_text692(t) else t


def franchise_bare_title696(title, series=(), aud_series=(), sub_names=()):
    """F696 (live import B0CF3QR7TC titled 'Star Wars: The High Republic'): the title is ONLY a franchise / umbrella name ('Star Wars',
    'Star Wars Legends'), the franchise name + a sub-series / era label ('Star Wars: The High Republic') or an era label alone ('The High
    Republic') - no own words. A sub-series name WITHOUT the franchise name ('Thrawn', 'Aftermath') is a real book title and never bare."""
    t = re.sub(r'(?i)(?:\s*\((?:unabridged|ungek(?:ü|ue)rzt|phase\s+(?:[ivx]+|\d+|one|two|three))\))+$', '', _f692_clean(title)).strip(' :-–—,')  # F866 '(Phase III)'
    if not t: return False
    keys, heads = umbrella_cfg692()
    if t.lower() in keys or t.lower() in {h.lower() for h in heads} or t.lower() in {x.lower() for x in LABELS693}: return True
    subs_ = {s.lower() for s in franchise_subs694(series, aud_series, t, None, sub_names)}
    subs_ |= {re.sub(r'^the\s+', '', s) for s in subs_}
    for h in heads:
        m = re.match(rf"(?i)^{re.escape(h)}(?:\s+legends)?(?![\w'’])\s*[:\-–—]?\s*(.*)$", t)
        if m and (not (r_ := m.group(1).strip(' :-–—,')) or r_.lower() in subs_ or re.sub(r'(?i)^the\s+', '', r_).lower() in subs_
                  or re.fullmatch(rf'(?i){_UMB_WORDS692}', r_ + ' ')):
            return True
    return False


def _short695(s):
    """F695: the short name of a sub-series ('The Aftermath Trilogy' -> 'aftermath'), lower case; '' when it is the name itself or < 4 letters."""
    s = str(s or '').strip().lower()
    sh = re.sub(r'^the\s+|\s+(?:trilogy|duology|quartet|saga|cycle)$', '', s).strip()  # never '... Series' (named after its books)
    return sh if sh != s and len(sh) >= 4 else ''


def franchise_shorts695(series, aud_series):
    """F695: the short names of the book's OWN franchise sub-series ('Aftermath' of 'Star Wars: The Aftermath Trilogy') - only its own: the
    short 'Thrawn' of 'The Thrawn Trilogy' never touches 'Thrawn: Alliances' (series 'Star Wars: Thrawn')."""
    out = set()
    for x in list(series or []) + list(aud_series or []):
        c = franchise_series692((x or {}).get('name')) if isinstance(x, dict) else None
        if not c or c[0] != 'sub' or re.search(r'(?i)\sseries$', c[3]) or RE_TITLE_SERIES693.match(c[3]): continue  # FACPOV: never a label
        for s in (c[2].split(': ', 1)[1], re.sub(r'(?i)\s*[-–—:,]?\s*\(?\s*legends\s*\)?$', '', c[3]).strip(' :-–—,')):
            if sh := _short695(s): out.add(sh)
    return out


def cut_short695(text, names):
    """F695 (live "Empire's End: Aftermath", subtitle "Aftermath: Empire's End"): a franchise book's sub-series name (short) as a title
    PREFIX or SUFFIX ('<name>: X' / 'X: <name>', also ' - ') is a label -> X. Never down to nothing ('Aftermath' itself stays)."""
    t = _f692_clean(text)
    names_l = {str(n).lower() for n in names or () if n}
    for n in sorted(names_l, key=len, reverse=True):
        ne = re.escape(n)
        for pat in (rf'(?i)^{ne}\s*[:\-–—]\s*(.+)$', rf'(?i)^(.+?)\s*[:\-–—]\s*{ne}$'):
            if (m := re.match(pat, t)) and len(r_ := m.group(1).strip(' :-–—,')) >= 2 and r_.lower() not in names_l: return r_
    return text


def franchise_fix692(title, subtitle, series, aud_series=None, sub_names=(), genres=(), year=None, authors=(), own_umbrella=True, aud_texts=(), decided=None):
    """F692 for one book: (title, subtitle, series, notes) - unchanged values when it is no book of a listed franchise. The notes start
    with 'kind: canon|legends (reason)' (franchise_kind692). F693: authors for the fixed lists (franchise_fixed_series693). F695: own_umbrella / aud_texts for franchise_kind692 (book step).
    F1081: decided = the kind its audiobook stands in; nothing is judged a second time."""
    if not franchise_book692(series, aud_series, title, subtitle, genres): return title, subtitle, series, []
    kind, why = (decided, 'as decided for this work') if decided else franchise_kind692(series, aud_series, title, subtitle, year, own_umbrella, aud_texts)
    new_s, notes = franchise_series_fix692(series, aud_series, franchise_umbrella692(franchise_head692(series, aud_series, title, subtitle), kind))
    notes.insert(0, f"kind: {kind} ({why})")
    subs = franchise_subs694(series, aud_series, title, subtitle, sub_names)
    new_t = franchise_title692(title, subs)
    shorts_ = franchise_shorts695(series, aud_series)
    if (t695_ := cut_short695(new_t, shorts_)) != new_t: new_t = t695_  # F695: "Empire's End: Aftermath" -> "Empire's End"
    new_sub = franchise_subtitle692(subtitle, subs) if subtitle else subtitle
    if new_sub and new_t:
        # F695 (Hardcover's "Aftermath: Empire's End"): a subtitle that is only the title + the book's own series name (short or full) -> ''
        own_ = shorts_ | {x.lower() for x in franchise_sub_names692([x.get('name') for x in list(series or []) + list(aud_series or []) if isinstance(x, dict)])}
        nk_ = lambda v: re.sub(r'[^a-z0-9]', '', fold_accents(str(v or '')).lower())
        if nk_(cut_short695(new_sub, own_)) == nk_(new_t) and nk_(new_sub) != nk_(new_t): new_sub = ''
    new_s = franchise_fixed_series693(new_t, authors, year, new_s, notes)  # F693
    if kind == 'legends':  # F693 (user 2026-12-15): Legends sub-series are 'Star Wars Legends: <Series>', canon ones 'Star Wars: <Series>'
        new_s = [dict(x, name=f"{c_[1]} Legends: {c_[2].split(': ', 1)[1]}") if (c_ := franchise_series692(x.get('name'))) and c_[0] == 'sub' else x for x in new_s]
    if new_t != title: notes.append(f"title '{title}' -> '{new_t}'")
    if (new_sub or '') != (subtitle or ''): notes.append(f"subtitle '{subtitle}' -> '{new_sub}'")
    return new_t, new_sub, new_s, notes


_SUBWORDS_OFF700 = {'the', 'a', 'an', 'of', 'and', 'trilogy', 'duology', 'quartet', 'saga', 'cycle', 'series', 'legends'}


def _nk700(v):
    return re.sub(r'[^a-z0-9]', '', fold_accents(str(v or '')).lower())


def _lbl700(text, series):
    """F700: (real title, line label, head) when the text is '<head>: <Label>: <Title>, Book N' / '<head>: <Label> (Book N: <Title>)' and
    <Label> holds every word of one of the book's OWN numbered franchise sub-series whose number is N ('Star Wars: Thrawn Ascendancy:
    Chaos Rising, Book 1' on 'Star Wars: The Ascendancy Trilogy' #1); else None."""
    t = re.sub(r'(?i)(?:\s*\((?:unabridged|ungek(?:ü|ue)rzt)\))+$', '', _f692_clean(text)).strip()
    if not t: return None
    _, heads = umbrella_cfg692()
    own = []
    for x in series or []:
        c = franchise_series692((x or {}).get('name')) if isinstance(x, dict) else None
        q = _seq692((x or {}).get('sequence')) if c else None
        if c and c[0] == 'sub' and q and re.fullmatch(r'\d+', q):
            ws = set(re.findall(r'[a-z0-9]+', fold_accents(c[2].split(': ', 1)[1]).lower())) - _SUBWORDS_OFF700
            if ws: own.append((ws, int(q)))
    if not own: return None
    num = r'(\d{1,3}|[ivxlc]{1,6})'
    for h in heads:
        he = rf"{re.escape(h)}(?:\s+legends)?"
        m = re.match(rf"(?i)^{he}\s*:\s*([^:()]+?)\s*:\s*([^:()]+?)\s*,?\s*\(?\s*(?:book|vol\.?|volume)\s+{num}\s*\)?$", t)
        m2 = None if m else re.match(rf"(?i)^{he}\s*:\s*([^:()]+?)\s*\(\s*(?:book|vol\.?|volume)\s+{num}\s*:\s*([^()]+?)\s*\)$", t)
        if not (m or m2): continue
        lab, real, n = (m.group(1), m.group(2), m.group(3)) if m else (m2.group(1), m2.group(3), m2.group(2))
        n = int(n) if n.isdigit() else _roman(n)
        lw = set(re.findall(r'[a-z0-9]+', fold_accents(lab).lower()))
        real = real.strip(' :-–—,')
        if len(lw) > 5 or len(real) < 2 or franchise_text692(real): continue
        if any(ws <= lw and n == q and not ws <= set(re.findall(r'[a-z0-9]+', fold_accents(real).lower())) for ws, q in own):
            return real, lab.strip(), h
    return None


def franchise_label_sub708(sub, series):
    """F708 (live rerun 'Greater Good' got Hardcover's subtitle 'Thrawn Ascendancy'): a short subtitle (<= 4 words) that holds every word
    of one of the book's OWN franchise sub-series and nothing but that line label ('Thrawn Ascendancy' on 'Star Wars: The Ascendancy
    Trilogy') is the label, no subtitle. True = drop it."""
    s_ = re.sub(r'(?i)^(?:star\s+wars(?:\s+legends)?\s*:\s*)', '', _f692_clean(sub))
    sw_ = re.findall(r'[a-z0-9]+', fold_accents(s_).lower())
    if not sw_ or len(sw_) > 4: return False
    for x in series or []:
        c = franchise_series692((x or {}).get('name')) if isinstance(x, dict) else None
        if c and c[0] == 'sub':
            ws = set(re.findall(r'[a-z0-9]+', fold_accents(c[2].split(': ', 1)[1]).lower())) - _SUBWORDS_OFF700
            if ws and ws <= set(sw_) and len(set(sw_) - ws - _SUBWORDS_OFF700) <= 1: return True
    return False


def franchise_label_title700(title, series, texts=()):
    """F700 (live import 0593215389 2026-12-15: Audible 'Star Wars: Thrawn Ascendancy' + subtitle 'Chaos Rising, Book 1' became the title
    'Thrawn Ascendancy' + Hardcover's subtitle 'Chaos Rising'): a franchise book whose title is only its line label / own sub-series name
    ('Thrawn Ascendancy', 'Star Wars: Thrawn Ascendancy', 'The Ascendancy Trilogy') or the whole label form ('Star Wars: Thrawn
    Ascendancy: Chaos Rising, Book 1') takes the real title from that form (the title itself, then texts = Audible's title + ': ' +
    subtitle, Audible's title, the import title): 'Chaos Rising'. The form needs '<head>: <Label>' + ', Book N' where Label holds every
    word of an own numbered sub-series with number N - 'Thrawn' (Star Wars: Thrawn #1), 'Aftermath', 'Revan', FACPOV never match.
    None = nothing to change."""
    hit = None
    for t in (title, *texts):
        if t and (hit := _lbl700(t, series)): break
    if not hit: return None
    real, lab, h = hit
    # F708 (live import 059339688X 2026-12-18: Audible 'Star Wars: Thrawn Ascendancy (Book II: Greater Good)', F692 took the head off first
    # -> the title 'Thrawn Ascendancy (Book II: Greater Good)' was kept): the same label form without its franchise head is that form too
    lf708_ = _nk700(re.sub(rf"(?i)^{re.escape(h)}(?:\s+legends)?\s*:\s*", '', re.sub(r'(?i)(?:\s*\((?:unabridged|ungek(?:ü|ue)rzt)\))+$', '', _f692_clean(t))))
    nt = _nk700(re.sub(r'(?i)(?:\s*\((?:unabridged|ungek(?:ü|ue)rzt)\))+$', '', _f692_clean(title)))
    if not nt or nt == _nk700(real): return None
    only_ = {_nk700(lab), _nk700(f"{h} {lab}"), _nk700(f"{h} Legends {lab}")}
    for x in series or []:
        c = franchise_series692((x or {}).get('name')) if isinstance(x, dict) else None
        if c and c[0] == 'sub':
            rest = c[2].split(': ', 1)[1]
            only_ |= {_nk700(c[2]), _nk700(rest), _nk700(re.sub(r'(?i)^the\s+', '', rest)), _nk700(_short695(rest))}
    only_.discard('')
    return real if (nt in only_ or nt == lf708_ or _lbl700(title, series)) else None


def decided_kinds1081(series):
    """F1081: {(franchise, 'legends' | 'canon')} a series list says. A bare umbrella in the mode 'single' ('Star Wars' for both kinds) says nothing."""
    single = os.getenv('FRANCHISE_UMBRELLA_MODE', 'split').strip().lower() == 'single'
    return {(c[1], 'legends' if legends_banner694(x['name']) else 'canon') for x in series or [] if (c := franchise_series692(x.get('name'))) and not (single and c[0] == 'umbrella')}


def work_keys1081(r):
    """F1081: what the audiobook and the e-book of one work share - the folder without the narrator (the twin step's proof), title and first author."""
    p = [re.sub(r'\s+', ' ', re.sub(r'\s*\{[^{}]*\}\s*$', '', x)).strip().lower() for x in str(r.get('path') or '').strip('/').split('/')]
    a = author_key((r.get('authors') or [''])[0] or '')
    return [k for k in ((len(p) > 1 and ('folder', '/'.join(p))), (a and ('title', _f692_clean(r.get('title')).lower(), a))) if k]


def kinds_of1105(records):
    """F1081 / F1105: {work key: what the audiobooks stand in} for the e-books' pass ('twin_kinds')."""
    out = {}
    for r in records:
        if says_ := decided_kinds1081(r['series']):
            for k_ in work_keys1081(r): out.setdefault(k_, set()).update(says_)
    return out


def franchise_books692(ctx, records):
    """F692 library pass (series task, every run): the books of a listed franchise get title / subtitle / series as franchise_fix692
    says, Audible's sub-series from the cached series lists (ctx 'franchise_members': ASIN -> [{'name', 'sequence'}]). Journal source
    'franchise692' (abs_undo). Locks respected; a subtitle the audio files carry as tag is not cleared (ABS's scan restores it).
    F1081 (e-book 'Episode III: Revenge of the Sith', 12 writes in a day: Audible's numbered list makes the audiobook canon, the e-book went by its year 2005, the twin step wrote the
    audiobook's back): canon or Legends is decided once per work. The audiobooks' pass writes down what they stand in (ctx 'kinds_out'), the e-books' pass takes it from there ('twin_kinds'), by
    folder first, then title and author. F934 had this from the listing of the books, but a run for one new book lists only that book's library. twin_kinds None = the audiobooks
    could not be read: an e-book keeps the kind it has."""
    _, heads = umbrella_cfg692()
    if not heads: return 0
    abs_update, dry = ctx['abs_update'], ctx['dry_run']
    members = ctx.get('franchise_members') or {}
    subs = franchise_sub_names692(list(ctx.get('audible_series_names') or ()) + [x['name'] for r in records for x in r['series']]
                                  + [a.get('name') for v in members.values() for a in v if isinstance(a, dict)])
    changed = 0
    plans = []
    for r in records:
        tags = r['tags']
        if tags & {'lock_all', 'lock_metadata'}: continue
        aud = members.get(str(r.get('asin') or '').strip().upper()) or []
        if not aud and any(map(era1523, r['series'])):  # F1523: Hardcover's series of the matched book instead, in the spelling the library or Audible has
            sp_ = ((ctx.get('hc_facts') or getattr(ctx.get('mod'), 'hc_facts', None) or (lambda k: {}))(f"{r['lib']}_{r['id']}") or {}).get('sp')
            c_ = franchise_series692(sp_[0]) if isinstance(sp_, (list, tuple)) and len(sp_) > 1 and sp_[0] else None; n_ = c_[2].split(': ', 1)[1].lower() if c_ and c_[0] == 'sub' else ''
            if n_ and (own_ := next((s for s in sorted(subs) if s.lower() == n_), None)): aud = [{'name': f'{c_[1]}: {own_}', 'sequence': None if sp_[1] is None else f'{float(sp_[1]):g}'}]
        # a sub-series the cached lists do not know yet (Light of the Jedi: 'Star Wars' #4 from its folder, Audible's 'The High Republic'
        # list not cached) comes with the book step (verified product's own series list); here the catch-all number goes
        dec_ = None
        if 'twin_kinds' in ctx and (head_ := franchise_head692(r['series'], aud, r['title'], r.get('subtitle'))):  # F1081
            for said_ in (decided_kinds1081(r['series']),) if ctx['twin_kinds'] is None else (ctx['twin_kinds'].get(k_) or () for k_ in work_keys1081(r)):
                if len(k1081_ := {k_ for h_, k_ in said_ if h_ == head_}) == 1: dec_ = next(iter(k1081_)); break
        plans.append((r, *franchise_fix692(r['title'], r.get('subtitle'), r['series'], aud, subs, r.get('genres'), r.get('year'), r.get('authors'), decided=dec_)))
    # F695 (live rerun44A, 'Star Wars: Reign Of The Empire' -> 'Reign of the Empire' did not stick): ABS matches series names case-blind, a
    # write of the new spelling landed on the OLD series entry. The merge step's case path (apply_merges): every book of that series leaves
    # the old spelling first (ABS drops the empty entry), then the normal write links the new spelling. Not when a locked book holds it.
    case_ = {}
    for r, _t, _st, ser, _n in plans:
        if 'lock_series' in r['tags']: continue
        for x in r['series']:
            y = next((y['name'] for y in ser if y['name'] != x['name'] and y['name'].lower() == x['name'].lower()), None)
            if y: case_[(r['lib'], x['name'])] = y
    for k_ in [k_ for k_ in case_ if any(r['lib'] == k_[0] and r['tags'] & {'lock_series', 'lock_all', 'lock_metadata'}
                                         and any(x['name'] == k_[1] for x in r['series']) for r in records)]:
        logging.info(f"   ⏭️ FRANCHISE: '{k_[1]}' keeps its spelling - a locked book holds it"); case_.pop(k_)
    orig_ = {}
    for r in records:
        if not any((r['lib'], x['name']) in case_ for x in r['series']) or r['tags'] & {'lock_series', 'lock_all', 'lock_metadata'}: continue
        first = [x for x in r['series'] if (r['lib'], x['name']) not in case_]
        logging.info(f"   ✏️ FRANCHISE{' (DRY_RUN)' if dry else ''}: '{r['title']}' leaves "
                     f"'{next(x['name'] for x in r['series'] if (r['lib'], x['name']) in case_)}' first (ABS ignores upper/lower case in series names)")
        if abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'series': first}, {'series': r['series'], 'authors': [x if isinstance(x, dict) else {'name': x} for x in r.get('authors') or []]}, 'franchise692') or dry:
            orig_[r['id']] = r['series']; r['series'] = first
    for r, t, st, ser, notes in plans:
        tags = r['tags']
        upd = {}
        if 'lock_series' not in tags and [(x['name'], x.get('sequence')) for x in ser] != [(x['name'], x.get('sequence')) for x in r['series']] \
                and (ser := series_order842(ser, r['series'])) is not None:  # F842: another order alone is no change (reported in every run)
            upd['series'] = ser
        if 'lock_title' not in tags and t != r['title']: upd['title'] = t
        if not tags & {'lock_title', 'lock_subtitle'} and (st or '') != (r.get('subtitle') or ''):
            if not st and r.get('tag_subtitle') and _f692_clean(r['tag_subtitle']) == _f692_clean(r.get('subtitle')):
                logging.info(f"   ℹ️ FRANCHISE: '{r['title']}': subtitle '{r.get('subtitle')}' not cleared - the audio files carry it as tag (ABS's scan restores it)")
            else: upd['subtitle'] = st
        if not upd: continue
        old_ = {k: r.get(k) for k in upd}
        if 'series' in old_ and r['id'] in orig_ and sorted((x['name'], str(x.get('sequence') or '')) for x in ser) \
                != sorted((x['name'], str(x.get('sequence') or '')) for x in orig_[r['id']]):  # F842 review: the same entries = 'no change', the unlinked series would stay off
            old_['series'] = orig_[r['id']]  # F695: journaled from the series before the case step (as F341)
        if abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], upd, old_, 'franchise692', **({'written': (w1900_ := {})} if ctx.get('written') else {})):
            if ctx.get('written') and not (upd := w1900_): continue  # F1900: a rule held it back
            changed += 1
            logging.info(f"   🎬 FRANCHISE{' (DRY_RUN)' if dry else ''}: '{r['title']}': " + '; '.join(
                [n for n in notes if (n.split(' ', 1)[0] in upd if n.startswith(('title', 'subtitle')) else 'series' in upd or n.startswith('kind:'))]))
            r.update(upd)
    if isinstance(out_ := ctx.get('kinds_out'), dict):  # F1081: as they stand now, a locked one too
        out_.clear(); out_.update(kinds_of1105(records))
        ctx['kinds_done'].append(True)
    return changed


def run(ctx):
    """Entry point. ctx: session, abs_url, library_ids, dry_run, abs_update, report_dir, merge, report, extra."""
    logging.info("=" * 60)
    logging.info(f"📚 SERIES & LIBRARY TASK (ABS only, no Audible/Goodreads requests){' - DRY_RUN' if ctx['dry_run'] else ''}")
    records = collect_records(ctx)
    logging.info(f"   {len(records)} books loaded.")
    if ctx.get('_load_failed'):
        # code loop 2026-12-01 (F150): the task went on with the libraries it could load - series index, review lists and report were then
        # written WITHOUT the missing library (its entries gone until the next good run). Nothing is changed or written now
        logging.error(f"   Series task stopped: library {ctx['_load_failed']} could not be loaded - index, review lists and report stay as they are (next run)")
        return {'merges': 0, 'books_changed': 0, 'author_fixes': 0, 'authors_changed': 0, 'skipped': True}  # F550: no embed after this
    if ctx.get('merge'):  # F692: umbrella franchise series -> real sub-series, franchise decorations out of titles (before the merge search)
        try: ctx['franchise_fixed'] = franchise_books692(ctx, records)
        except Exception as e: logging.warning(f"   Franchise series pass skipped ({type(e).__name__}: {e})")
    ctx['decisions'] = _load(ctx.get('decisions_file'))
    dec_start_ = json.loads(json.dumps(ctx['decisions']))  # F112: what the file held when the task started
    ctx['merge_history'] = _load(ctx.get('merges_file'))
    ix901_ = _load(ctx.get('index_file'))  # F901: the names the library held before this run
    known901_ = {l_: {n for e_ in v_.values() if isinstance(e_, dict) for n in [e_.get('name')] + list(e_.get('names') or []) if n} for l_, v_ in ix901_.items() if isinstance(v_, dict)}
    merges, rejected = find_merges(records, ctx['decisions'], ctx.get('audible_series_names'), ctx.get('aliases'), known901_, ctx.get('user_series'))
    changed = authors_changed = 0
    if ctx['merge']:
        logging.info(f"   Series merges found: {len(merges)}")
        changed = apply_merges(ctx, merges)
        for r in rejected:
            logging.info(f"   ⏭️ Not merged: '{r['series']}' / '{r['other']}': {r['reason']}")
        if not ctx['dry_run'] and ctx.get('aliases'):
            # F240 (parallel review round 3): a merge undone while the task ran - its alias came back with the start copy
            try:
                dec_now = json.load(open(ctx['decisions_file'], encoding='utf-8')) if ctx.get('decisions_file') and os.path.exists(ctx['decisions_file']) else {}
                cur_al = json.load(open(ctx['aliases_file'], encoding='utf-8')) if os.path.exists(ctx['aliases_file']) else {}
            except (OSError, ValueError): dec_now, cur_al = {}, None
            for lib_, m_ in list(ctx['aliases'].items()):
                for mem_, tgt_ in list((m_ or {}).items()):
                    if (dec_now.get(merge_id('series', lib_, mem_, tgt_)) or {}).get('action') == 'undone' or \
                            (cur_al is not None and mem_ not in (cur_al.get(lib_) or {}) and mem_ not in (ctx.get('aliases_added') or set())):
                        m_.pop(mem_, None)
                    elif (t_ := ((cur_al or {}).get(lib_) or {}).get(mem_)) and t_ != tgt_ and mem_ not in (ctx.get('aliases_added') or set()): m_[mem_] = t_  # F3596: led elsewhere meanwhile
            # F818 review: aliases another process (the e-book pass renames series) added since this run started were dropped by writing the start copy
            for lib_, m_ in (cur_al or {}).items():
                tgts_ = set((ctx['aliases'].get(lib_) or {}).values())
                for mem_, tgt_ in (m_ or {}).items():
                    if mem_ not in tgts_ and (dec_now.get(merge_id('series', lib_, mem_, tgt_)) or {}).get('action') != 'undone': ctx['aliases'].setdefault(lib_, {}).setdefault(mem_, tgt_)
            try:
                _write_atomic(ctx['aliases_file'], json.dumps(ctx['aliases'], indent=2, ensure_ascii=False))
                if ctx.get('aliases_wrote'): ctx['aliases_wrote']()  # F3596: an alias taken off after this write stays off, too
            except OSError as e: logging.error(f"   Could not write series aliases: {e}")
    if not ctx['dry_run']: write_series_index(ctx, records, merges if ctx['merge'] else [])  # F359: a test run's planned renames are no index
    fixes, author_review = {}, []
    if ctx.get('author_normalize'):
        fixes, count, author_review = find_author_fixes(records, ctx['decisions'], ctx.get('author_links'), ctx.get('role_names') or (), seed=ctx.get('author_seed'),
                                                        initials=bool(ctx.get('new_rules_library')), others=ctx.get('author_rows3399') or ())
        logging.info(f"   Author spelling variants: {len(fixes)} (review: {len(author_review)})")
        authors_changed = apply_author_fixes(ctx, records, fixes, count)
    if ctx.get('remove_role_credits'):
        authors_changed += remove_role_credits(ctx, records, ctx.get('role_names') or ())
    if ctx.get('remove_empty_authors'):
        ctx['empty_authors_removed'] = remove_empty_authors(ctx)
    if ctx.get('book_languages'):
        ctx['languages_fixed'] = fix_languages(ctx, records, ctx['book_languages'])
    if ctx.get('merge'):
        ctx['series_tidied'] = tidy_series_entries(ctx, records)
        ctx['duplicate_series'] = drop_duplicate_series(ctx, records)
        ctx['folder_only_series'] = drop_folder_only_series(ctx, records)
        if 'products' in ctx: ctx['first_series'] = first_series1323(ctx, records)  # the audiobooks; the e-books beside them: ebook_meta.first_series_pass1323
        ctx['folder_series'] = fill_folder_series(ctx, records)
        ctx['folder_numbers_gone'] = folder_numbers_gone2150(ctx, records)
        ctx['folder_numbers'] = fill_folder_numbers(ctx, records)
        ctx['subseries_numbers'] = fill_from_subseries(ctx, records)
        ctx['shared_titles'] = number_shared_titles(ctx, records)
        ctx['series_titles'] = harmonize_series_titles(ctx, records)
    ctx['narrators_split'] = split_joined_narrators(ctx, records)
    ctx['shared_desc'] = len(shared_descriptions(ctx, records))
    if ctx.get('genre_cleanup'):
        if ctx.get('genres_late') is not None: ctx['genres_late'].clear()  # F1332: from here on
        ctx['genres_cleaned'] = normalize_genres(ctx, records)
        ctx['genres_series'] = series_genre_fill(ctx, records)
        ctx['tags_changed'] = manage_tags(ctx, records)
        logging.info(f"   Genre spellings cleaned: {ctx['genres_cleaned']} books")
    # Web UI files: merge history, uncertain cases, decisions (a confirmed merge may have been reopened)
    series_review = []
    for r in rejected:
        if r['reason'].startswith(UNCERTAIN):
            mid = merge_id('series', r['lib'], r['series'], r['other'])
            if kept_apart(ctx['decisions'], 'series', r['lib'], r['series'], r['other']): continue  # F178
            series_review.append(dict(r, id=mid, kind='series'))
    other_review = foreign_series_books(records, ctx['decisions'], ctx.get('products'))
    outlier_review = series_outliers(records, ctx['decisions'], ctx.get('genre_ladders'))  # F128
    # F113: a decision made in the web UI WHILE the task ran took its entry off the list - writing the list built from the start copy
    # brought it back until the next run: entries decided by now stay off
    now_dec_ = _load(ctx.get('decisions_file')) if ctx.get('decisions_file') else {}
    if isinstance(now_dec_, dict) and now_dec_:
        done_ = lambda x: (now_dec_.get(x.get('id')) or {}).get('action') in ('keep', 'undone', 'merge', 'removed')
        series_review = [x for x in series_review if not done_(x)]
        author_review = [x for x in author_review if not done_(x)]
        other_review = [x for x in other_review if not done_(x)]
        outlier_review = [x for x in outlier_review if not done_(x)]
    _save(ctx.get('merges_file'), ctx['merge_history'])
    _save(ctx.get('review_file'), {'series': series_review, 'authors': author_review, 'other': other_review, 'outliers': outlier_review,
                                   'languages': wrong_languages(records, ctx.get('book_languages') or []),
                                   'generated': datetime.now().strftime('%Y-%m-%d %H:%M')})
    if not ctx['dry_run']:
        # code loop 2026-11-30 (F112): the web UI writes this file too (your merge / keep decisions) - writing the copy loaded at the start
        # dropped a decision made while the scan ran. Only what THIS task changed goes onto the file as it is now
        cur_ = _load(ctx.get('decisions_file')) if ctx.get('decisions_file') else {}
        if not isinstance(cur_, dict): cur_ = {}
        for k_ in set(dec_start_) | set(ctx['decisions']):
            if k_ not in ctx['decisions']: cur_.pop(k_, None) if cur_.get(k_) == dec_start_.get(k_) else None
            elif ctx['decisions'][k_] != dec_start_.get(k_): cur_[k_] = ctx['decisions'][k_]
        _save(ctx.get('decisions_file'), cur_)
    if ctx['report']:
        extra = dict(ctx.get('extra', {}), author_fixes=fixes)
        rep = build_report(ctx, records, merges if ctx['merge'] else [], rejected, extra)
        logging.info(f"   📄 Report written: {os.path.join(ctx['report_dir'], 'library_report.html')} "
                     f"(gaps: {len(rep['series_gaps'])}, duplicates: {len(rep['duplicate_asins'])}, "
                     f"author variants: {len(rep['author_variants_library'])})")
    return {'merges': len(merges), 'books_changed': changed, 'author_fixes': len(fixes), 'authors_changed': authors_changed}


# F673 (review300_g38 #89 B0GZ8BY9H7 / B0GZPFGGJJ 'Aurora Protocol' + subtitle 'Book Two - Quantum Dawn' swapped in as the title, series #2):
# the 'Book N - ' / 'Volume N: ' prefix whose N is the book's own series number is the label - the rest is the title
RE_BOOK_PREFIX673 = re.compile(r"(?i)^(?:book|volume|vol\.|part)\s+(?P<n>\d{1,3}|[a-z]+)\s*[-–—:]\s+(?P<t>\S.{1,})$")


def book_prefix_cut673(title, seqs):
    """F673: the title without a 'Book N - ' prefix when N (digits / number word / roman) is one of the series numbers seqs, else None."""
    m = RE_BOOK_PREFIX673.match(re.sub(r'\s+', ' ', str(title or '')).strip())
    if not m: return None
    w = m.group('n').lower()
    n = w if w.isdigit() else (_WORD_NUM.get(w) or (_roman(w) if re.fullmatch(r'[ivxlc]+', w) else None))
    if n is None or str(int(n)) not in {re.sub(r'^0+(?=\d)', '', str(q).strip()) for q in seqs or () if q is not None}: return None
    t = m.group('t').strip()
    return t if re.search(r'[^\W\d_]{3}', t) else None


# F673 (review300_g40 B0DHCZ1TJ9 ['Cupido', 'LUST translators']): a translator TEAM credit ('<X> translators') is no author
RE_TEAM_TRANSLATORS673 = re.compile(r"(?i)^\S.{0,40}?\s(?:translators|translation\s+team|übersetzer(?:team|innen)?)$")


def slash_split_ok673(name):
    """F673 (review300_g39 B0GXP3SQRS 'H/Dr Zafar Hussain Saeed' -> 'H' + 'Dr Zafar Hussain Saeed'): a '/' joins two names only when every
    side is a real name - not a 1-2 letter fragment and not a bare title ('Dr', 'Prof', 'Mr' ...)."""
    # F687 (live import 2026-12-14 'Agatha Christie/Hugh Fraser/'): an empty side (a leading / trailing '/') is no name - left out
    parts = [p.strip() for p in str(name or '').split('/') if p.strip()]
    # F678 (review300_g50 B0FHWSQNQ3 'Debra Pascali-Bonaro LCCE - AdvCD/BDT/PDT(DONA)', B003U7N26Y 'George R. R. Martin - editor/author'):
    # a '/' inside a role / credential suffix (after ' - ') joins no names; no side may be a role word or a short all-caps / bracketed token
    if re.search(r'\s[-–—]\s[^/]*/', str(name or '')): return False
    if any(re.fullmatch(r'(?i)(?:co-?)?(?:authors?|editors?|translators?|illustrators?|narrators?|foreword|introduction|afterword|preface|with)', p)
           or (' ' not in p and len(p) <= 9 and (re.search(r'[()\[\]]', p) or re.fullmatch(r'[A-Z]{2,6}', p))) for p in parts): return False
    return all(len(re.sub(r'\W', '', p)) > 2 and not re.fullmatch(r'(?i)(?:dr|prof|mr|mrs|ms|sir|rev|hr|fr|frau|herr|st)\.?', p) for p in parts)


# F687 (live imports 2026-12-14, batch 39): Audible cross-listings that contradict the book's own science-fiction shelves
RE_ROM_WORDS687 = re.compile(r"(?i)\b(?:love[sdr]?|loving|romance|romantic|lovers?|passion\w*|kiss\w*|heart\w*|desire\w*|swoon\w*|"
                             r"falls? for|fell for|wedding|marr(?:y|ied|iage)|husband|wife|boyfriend|girlfriend|relationship|attraction|chemistry)\b")
RE_THRILL_WORDS687 = re.compile(r"(?i)thrill|conspira|terror|spy\b|spies|espionage|assassin|hack|cyber|military|weapon|government|race against|"
                                r"suspense|killer|murder|agent\b|agency|\bcia\b|\bfbi\b|nsa\b|pentagon|bomb|virus|pandemic|attack")


def sf_xlist687(ladders, summary=''):
    """F687 (live imports 2026-12-14: 'One Word Kill' / 'Dispel Illusion' ['Romance', 'Science Fiction'], 'Second Foundation' 'Thriller' /
    'Technothrillers'): on a book with an own 'Science Fiction & Fantasy > Science Fiction ...' shelf, (a) the 2-level cross-listing
    'Romance > Science Fiction' (the book's ONLY Romance ladder) goes when the summary names no love story; (b) the shelf
    'Mystery, Thriller & Suspense > Thriller & Suspense > Technothrillers' (the book's ONLY Mystery/Thriller ladder) goes when the summary
    names no thriller sign. Both need 2+ own 'Science Fiction > X' shelves (the Technothrillers rule also takes a 'Literature & Fiction
    ... > Classics' shelf instead: Second Foundation) - 'The Moon's Shadow' / 'Voices in the Void' keep theirs. Ladders as given otherwise (no summary -> unchanged; 'This Is How You Lose the Time War' keeps its Romance)."""
    lads = [l_ for l_ in ladders or [] if l_]
    sm = re.sub(r'<[^>]+>', ' ', str(summary or '')).strip()
    if not sm or not any(len(l_) >= 2 and l_[0] == 'Science Fiction & Fantasy' and l_[1] == 'Science Fiction' for l_ in lads): return ladders
    drop = []
    nsf = sum(1 for l_ in lads if len(l_) >= 3 and l_[0] == 'Science Fiction & Fantasy' and l_[1] == 'Science Fiction')  # own SF sub-shelves
    rom = [l_ for l_ in lads if l_[0] == 'Romance']
    if len(rom) == 1 and list(rom[0]) == ['Romance', 'Science Fiction'] and nsf >= 2 and not RE_ROM_WORDS687.search(sm): drop.append(rom[0])
    mts = [l_ for l_ in lads if str(l_[0]).startswith('Mystery')]
    if len(mts) == 1 and list(mts[0])[-1:] == ['Technothrillers'] \
            and (nsf >= 2 or any(list(l_)[:1] == ['Literature & Fiction'] and list(l_)[-1:] == ['Classics'] for l_ in lads)) and not RE_THRILL_WORDS687.search(sm): drop.append(mts[0])
    if not drop or len(drop) >= len(lads): return ladders
    return [l_ for l_ in ladders if not (l_ and any(l_ is d_ for d_ in drop))]


# F688 (batch 40, live rerun 2026-12-15)
XL688_PREFIX = 'xl688|'  # genre_series_drops entry: genres only Audible's cross-listings gave a NEW book (the book step's mark, see xlist_gone688)
_STORY_NODES688 = frozenset({'Anthologies & Short Stories', 'Anthologies', 'Short Stories'})
# F689 (realimp: "Poirot's Early Cases" lost 'Short Stories'): + cases / casebook / omnibus / short works / sketches, German
# 'Fälle' / 'Kriminalfälle' / 'Erzählband' / 'Kurzkrimis'
RE_STORIES688 = re.compile(r"(?i)\b(?:stories|story\s+collection|collect(?:ion|ed)|antholog\w*|tales|novellas|novelettes|short\s+fiction|vignettes|"
                           r"cases|casebook|omnibus|short\s+works|sketches|"
                           r"erz(?:ä|ae)hlungen|erz(?:ä|ae)hlband|geschichten|kurzgeschichten|kurzkrimis|sammlung|novellen|anthologie|"
                           r"(?:kriminal)?f(?:ä|ae)lle)\b")
RE_LOVE_DE688 = re.compile(r"(?i)\b(?:liebe\w*|lieb(?:t|st|te|ten)|verlieb\w*|romanze\w*|romantisch\w*|hochzeit\w*|heirat\w*|leidenschaft\w*|"
                           r"k(?:ü|ue)ss\w*|kuss|ehemann|ehefrau|aff(?:ä|ae)re\w*|sehnsucht|begehr\w*|herzklopfen)\b")


def story_xlist688(ladders, text='', summary='', sequences=()):
    """F688 (live 'The Lost World' = Jurassic Park #2, Crichton's novel: Audible files it under 'Literature & Fiction > Anthologies & Short
    Stories > Anthologies' and 'Thriller & Suspense > Anthologies & Short Stories' -> 'Short Stories'): on a book Audible numbers in a series
    (a whole number) whose title / subtitle / summary names no collection ('stories', 'tales', 'anthology', 'Erzählungen' ...), an
    anthology / short-story shelf is a cross-listing - the ladder is cut before that node (dropped when nothing but umbrella nodes is left).
    Never when no other ladder would be left; no summary -> unchanged."""
    lads = [l_ for l_ in ladders or [] if l_]
    sm = re.sub(r'<[^>]+>', ' ', str(summary or '')).strip()
    if not sm or not any(re.fullmatch(r'0*[1-9]\d{0,3}', str(s_ or '').strip()) for s_ in sequences or ()): return ladders
    if RE_STORIES688.search(f"{text or ''} | {sm}"): return ladders
    hit_ = lambda l_: any(str(x_ or '').strip() in _STORY_NODES688 for x_ in l_)
    if not any(hit_(l_) for l_ in lads) or all(hit_(l_) for l_ in lads): return ladders
    out = []
    for l_ in ladders or []:
        if not l_ or not hit_(l_): out.append(l_); continue
        i_ = next(i for i, x_ in enumerate(l_) if str(x_ or '').strip() in _STORY_NODES688)
        cut_ = list(l_[:i_])
        if [x_ for x_ in cut_ if str(x_ or '').strip() and str(x_ or '').strip() not in UMBRELLA_NODES] and cut_ not in out: out.append(cut_)
    return out


def bare_romance_xl688(genre, text='', summary=''):
    """F688 (live 'Prinzessin Insomnia & der alptraumfarbene Nachtmahr': Audible.de's bare 'Liebesromane' root next to 'Fantasy > Humor' ->
    'Romance' on a Zamonien fairy tale): F646 keeps a bare main-genre root next to another fiction ladder; a bare ROMANCE root there is a
    cross-listing when the title / subtitle / summary (15+ words) names no love story (English RE_ROM_WORDS687, German RE_LOVE_DE688).
    True = the root goes."""
    if genre_key(canonical_genre(genre) or genre or '') != 'romance': return False
    sm = re.sub(r'<[^>]+>', ' ', str(summary or '')).strip()
    if len(sm.split()) < 15: return False
    full_ = f"{text or ''} | {sm}"
    return not (RE_ROM_WORDS687.search(full_) or RE_LOVE_DE688.search(full_))


def xlist_gone688(before, after):
    """F688: genre keys Audible's ORIGINAL ladders (bare roots too) give that none of the ladders left after the cross-listing steps names
    at all (no node, no context genre) - what a filter took away on purpose ('Thriller' / 'Technothrillers' of Second Foundation's
    Technothrillers shelf, 'Romance' of One Word Kill's 'Romance > Science Fiction', 'Short Stories' of The Lost World). Sorted list."""
    def _all(L):
        L = [l_ for l_ in L or [] if l_]
        m_, s_, _ = genres_from_audible(L)
        return {genre_key(g) for g in list(m_) + list(s_) if isinstance(g, str)}
    seen = _all(after) | {genre_key(canonical_genre(str(x_).strip()) or str(x_).strip()) for l_ in after or [] if l_ for x_ in l_ if str(x_ or '').strip()}
    return sorted(k for k in _all(before) - seen if k and k not in GENERIC_GENRES and k not in PLACEHOLDER_GENRES643)


def xl688_effective(mark, r, sibs, marks):
    """F688: the genres of a book's cross-listing mark that go - minus the ones most (>= half, 2+) of its series' other volumes carry
    without such a mark of their own (siblings sharing the same Audible misfiling - One Word Kill / Dispel Illusion 'Romance' - prove
    nothing). sibs = the series' other volumes (records), marks = {book key: set of marked keys}."""
    mark = {str(x).lower() for x in mark or ()}
    if not mark or not sibs: return mark
    need = max(2, (len(sibs) + 1) // 2)
    keep = set()
    for k in mark:
        n = sum(1 for o in sibs if k in {genre_key(g) for g in o.get('genres') or [] if isinstance(g, str)}
                and k not in marks.get(f"{o['lib']}_{o['id']}", set()))
        if n >= need: keep.add(k)
    return mark - keep


# ---------------------------------------------------------------- F790: one spelling per publisher and narrator (all libraries)
# Full check 2026-12-21: 119 publishers in 2-6 spellings ('Studio Rouleau Inc' / 'STUDIO ROULEAU INC', 'Harper Voyager' / 'HarperVoyager'),
# 2 narrators ('P. J. Ochlan' / 'P.J. Ochlan'). Same letters only (legal forms ignored) - 'Tor' and 'Tor Books' stay two. The map is a file:
# abs_update, the one place for all writes, uses it too, so a scan does not bring Audible's capitals back.
RE_LEGAL790 = re.compile(r'(?:[\s,]+(?:inc|llc|ltd|limited|gmbh|corp|corporation|pty|l\.?l\.?c|lp)\.?)+\s*$', re.I)


@_text_cache950
def spell_key790(v):
    import unicodedata
    v = RE_LEGAL790.sub('', re.sub(r'[®™©]', '', str(v or '')).strip())
    return re.sub(r'[^a-z0-9]', '', ''.join(c for c in unicodedata.normalize('NFKD', v) if not unicodedata.combining(c)).lower().replace('&', 'and'))


def best_spelling790(counts):
    """{spelling: books} -> the one to use: not in capitals, without a legal form, most books, with accents."""
    caps = lambda n: any(len(w) > 3 and w.isupper() for w in re.findall(r'[^\W\d_]+', n)) or (n.isupper() and len(n) > 2 and any(not x.isupper() for x in counts))
    return sorted(counts, key=lambda n: (caps(n), bool(RE_LEGAL790.search(n)), -counts[n], -sum(ord(c) > 127 and c.isalpha() for c in n), n))[0]

# F980 (user 2026-12-23, all 927 publishers of the four libraries read): one spelling per publisher also where the letters differ ('AETHON' / 'Aethon Books', 'HarperCollins Publishers', 'Orbit; Hachette
# Book Group', the typo 'Sand Hill Publising'). {the publisher's own name: other names of the SAME house}. An imprint and its parent stay two ('Tor Books' / 'Tom Doherty Associates' / 'Tor Publishing Group',
# 'Crown' / 'Crown Publishing Group', 'Orion' / 'Orion Publishing Group'), so do the audio label and the print house ('Aethon Audio', 'Podium Audio'), two countries ('HarperCollins UK') and every doubtful pair:
# 'Tor' (Audible: Pan Macmillan's), 'Random House AudioBooks' (the British house?), 'Tantor Audio' / 'Tantor Media' and 'Blackstone Audio' / 'Blackstone Publishing' (Audible names both), 'Penguin' / 'Penguin Books'.
_HOUSES980 = {
    'Ace': ['Ace Books', 'Ace Hardcover'], 'Aethon Books': ['AETHON', 'Aethon Books, LLC', 'Aethon Books, LLC / Blackstone Publishing', 'Blackstone Publishing & Aethon Books'], 'Aethon Audio': ['Aethon Audio, Soundbooth Theater'],
    'Avid Reader Press': ['Avid Reader Press / Simon & Schuster'], 'Black Library': ['Black Library, Games Workshop Ltd'], 'Reagan Arthur Books': ['Reagan Arthur Books/Little, Brown and Company'],
    'Royal Guard Publishing': ['Royal Guard Publishing LLC, Mango Media', 'Royal Guard Publishing LLC and Timeless Wind Publishing LLC'], 'Aetherworld Productions Inc.': ['Ætherworld Productions'], 'Allen & Unwin': ['Allen & Unwin Australia'],
    'Amazon Original Stories': ['AOS'], 'Anchor': ['Anchor Books'], 'Argon Verlag': ['argon'], 'Atria Books': ['Atria'], 'Baen Books': ['Baen'], 'Ballantine Books': [], 'Bantam Books': ['Bantam'],
    'Bastei Lübbe': ['Bastei Lübbe AG'], 'Berkley': ['Berkley Books'], 'Berkley Publishing Group': ['Berkley Publishing'], 'Bloomsbury Publishing': ['Bloomsbury', 'Bloomsbury Publishing Plc', 'Bloomsbury_UK'],
    'Broadway Books': ['Broadway'], 'Carlsen': ['Carlsen Verlag'], 'CreateSpace Independent Publishing Platform': ['CreateSpace', 'Createspace Independent Pub', 'On Demand Publishing, LLC-Create Space'],
    'Crown': ['Crown Publishers'], 'Dark Øverlord Media': ['Dark Overlord', 'Dark Overlord Media', 'Dark Øverlord'], 'DAW': ['Daw Books'], 'Disney Hyperion': ['Disney • Hyperion Books', 'Disney • Hyperion', 'Disney-Hyperion', 'Disney-Hyperion Books', 'Disney/Hyperion', 'Disney Hyperion Books'], 'Del Rey': ['Del Rey Books', 'Del Rey Book', 'Del Rey-Ballantine Books'], 'Delacorte Press': ['Delacorte'], 'Dell': ['Dell Publishing'], 'Diogenes': ['Diogenes Verlag', 'Diogenes Verlag AG'],
    'Dragonsteel': ['Dragonsteel Entertainment'], 'Dutton': ['Dutton Adult'], 'Dynamite Entertainment': ['Dynamic Forces', 'Dynamic Forces, Incorporated DBA Dynamite Entertainment'],
    'Erick Thiemke': ['AlwaysRollsAOne', 'AlwaysRollsAOne - Erick Thiemke'], 'Fantasy Unlimited Publishing Group': ['Fantasy Unlimited'], 'Fischer Taschenbuch': ['Fischer Taschenbuch Verlag'],
    "G.P. Putnam's Sons": ['Putnam Adult'], 'Goldmann Verlag': ['Goldmann'], 'Grand Central Publishing': ['Grand Central Pub'], 'Hachette Book Group': ['Hachette Book Group USA'],
    'Harper Voyager': ['HarperVogager', 'Voyager'], 'HarperCollins': ['HarperCollins Publishers', 'HarperCollins e-books', 'HarperCollins US', 'Harpercollins Pb', 'HarperCollinPublishers', 'HarperCollinss'],
    'HarperCollins UK': ['Harper Collins Publ. UK'], 'Henry Holt and Co.': ['Henry Holt and Company', 'Henry Holt & Co.', 'Henry Holt & Company'], 'Heyne Verlag': ['Heyne'],
    'HighBridge Audio': ['HighBridge, a Division of Recorded Books'], 'Hörbuch Hamburg': ['HörbucHHamburg HHV'], 'Houghton Mifflin': ['Houghton Mifflin Co.', 'Houghton Mifflin Company'],
    'Houghton Mifflin Harcourt': ['Houghton Mifflin Harcourt Publishing Company'], 'Hugh Howey': ['H. Howey'], 'Independently published': [], 'Joseph R. Lallo': ['Joseph Lallo', 'Joseph Lallo, via Smashwords'],
    'Kiepenheuer & Witsch': ['Kiepenheuer & Witsch GmbH & Co. KG', 'Kiepenheuer & Witsch Verlag', 'Verlag Kiepenheuer & Witsch', 'eBook by Kiepenheuer&Witsch', 'KIWI GE'], 'Klett-Cotta': ['Klett-Cotta Verlag'],
    'Knaur': ['Knaur eBook', 'Knaur e-books', 'Knaur eBooks'], 'Large Print Press': ['Large Print Pr'], 'Little, Brown & Company': ['Little, Brown and Company'], 'Little, Brown Book Group': ['Little Brown UK'], 'Little, Brown Books for Young Readers': ['Little, Brown Young Readers'],
    'Loewe': ['Loewe Verlag'], 'Mango Media LLC': ['Mango Media Publishing LLC'], 'Mariner Books': ['Mariner'], 'MC Publications Inc.': ['MC Publishing Inc.', 'Michael Chatfield Publications Inc.',
    'Michael Chatfield Publications Incorporated', 'Chatfield Publications Incorporated, Michael'], 'Michael G. Manning': ['Michael Manning'], 'Open Road Media': ['Open Road', 'Open Road Integrated Media'],
    'One Peace Books': ['One Peace Ebooks', 'One Peace E-Books'], 'Orbit': ['Orbit Books'], 'Oxford University Press': ['OUP Oxford', 'OxfordUP', 'Oxford University Press, USA'], 'Pan': ['Pan Books', 'Pan Books, Macmillan'],
    'Pan Macmillan': ['Pan Macmillan UK', 'Macmillan; Pan Macmillan', 'Pan MacMillan Paperback Omes'], 'Patrick G. Laplante': ['Patrick Georges Laplante'],
    'Penguin Books': ['Penguin Books Ltd (UK)'], 'Penguin Group (Canada)': [], 'Penguin Group (USA)': ['Penguin Group US', 'Penguin USA', 'Penguin Group (USA) Incorporated'], 'Penguin Publishing Group': ['Penguin Publishing'],
    'Pocket Books': ['Pocket'], 'Pottermore Publishing': ['Pottermore'], 'Profile Books': ['Profile'], 'Puffin': ['Puffin Books', 'Puffin / Penguin Books'],
    "Random House Children's Books": ["Random House Children's"], 'ReadyMan Publishing, LLC': ['ReadyMan', 'ReadyMan Series'], 'Roc': ['ROC Hardcover', 'Penguin ROC', 'Penguin (ROC imprint)', 'Roc Books'],
    'Rowohlt': ['Rowohlt Verlag'], 'Saga Press': ['S&S/Saga Press', 'Gallery / Saga Press'], 'Sand Hill Publishing': ['Sand Hill Publising'], 'Scholastic': ['Scholastic Books'],
    'Scholastic Audio': ['Scholastic Audio Books'], 'Scribner': ['Scribner Book Company'], 'Seven Seas Entertainment': ['Seven Seas', 'Seven Seas Entertainment, Seven Seas Siren'], 'Shadow Mountain': ['Shadow Mountain Publishing'],
    'Signet': ['Signet Books'], 'Simon & Schuster': [], 'Sky Pony Press': ['Sky Pony'], 'Spectra': ['Spectra Books', 'Bantam Spectra'], "St. Martin's Press": ["St. Martin's"], 'Sterling': ['Sterling Publishing Company'], 'Subterranean Press': ['Subterranean Pr', 'Subterranean'],
    'Titan Books': ['Titan'], 'Tor Books': ['Tor; Tom Doherty Associates'], 'Tor UK': ['Tor; Pan Macmillan'], 'Tordotcom': ['Tor.com'], 'Tom Doherty Associates': ['A Tom Doherty Associates Book'],
    'Transworld': ['Transworld Publishers', 'Transworld Publishers Limited'], 'TSR': ['TSR, Incorporated'], 'Ullstein Buchverlage': ['Ullstein Buchverlage GmbH, Berlin'], 'Viking': ['Viking Adult', 'Viking Books'],
    # F3364 (coordinator's list of 2026-12-29): legal and shop words of ONE house. A group is no spelling of its house ('Headline Publishing Group', 'Droemer Knaur', 'Ullstein Buchverlage'), nor is a country ('Egmont UK Ltd')
    'Severn House': ['Severn House Publishers', 'Severn House Publishers Ltd', 'Severn House Pub Ltd'], 'HiJinks Ink': ['Hijinks Ink Publishing'], 'Jabberwocky Literary Agency': ['JABberwocky Literary Agency, Incorporated', 'JABberwocky Literary Agency, Inc.'],
    'Kensington': ['Kensington Publishing Corp.', 'Kensington Publishing Corporation'], 'Red Wombat Tea Company': ['Red Wombat Tea Co.'], 'Dressler Verlag': ['Dressler', 'Dressler E-Books', 'Cecilie Dressler Verlag'], 'Gallery Books': ['Gallery'],
    'Night Shade Books': ['Night Shade'], 'Vintage': ['Vintage Books'], 'Piper': ['Piper ebooks'], 'Ullstein': ['Ullstein eBooks', 'Ullstein Verlag'], 'Arrow': ['Arrow Books', 'Arrow Books Ltd'],
    'Marvel': ['Marvel Worldwide', 'Marvel Characters, Inc.'], "Bloomsbury Children's Books": ['Bloomsbury Childrens', "Bloomsbury Children's"], "Hachette Children's Books": ['Hachette Childrens', "Hachette Children's"],
    'W. W. Norton & Company': ['W. W. Norton', 'W. W. Norton Company', 'W.W. Norton & Co.', 'Norton'], 'Wizards of the Coast': ['Wizards of the Coast Publishing'],
}
# F2315: two houses in one field ('Aethon Audio, Soundbooth Theater', 47 x 'Seven Seas Entertainment, Seven Seas Siren'): the first, under which its other books stand here - on the lists above
HOUSES980 = {spell_key790(v): n for n, vs in _HOUSES980.items() for v in (n, *vs)}
# F982: the print imprint on a recording - Audible names the audio label on every one of them (snapshot 2026-11-15: 8 of 8 Yen, 2 of 2 Podium)
AUDIO_HOUSES982 = {'yenon': 'Yen Audio', 'yenpress': 'Yen Audio', 'podiumpublishing': 'Podium Audio'}
# 'Ace Books; Berkley Publishing Group', 'Gollancz, Orion Publishing': the parent house behind the imprint goes
RE_PARENT980 = re.compile(r'(?i)^(\S.*?)\s*[;,]\s*(?:berkley publishing group|random house publishing(?: group)?|penguin group|penguin random house|orion publishing(?: group)?|bloomsbury publishing|'
                          r'hachette book group|little, brown book group|rebellion publishing|titan publishing group|tom doherty associates)$')


def house980(p, audio=False):
    """The publisher's one name (the text itself when nothing is known). audio: the book is a recording."""
    x = re.sub(r'\s+', ' ', str(p or '')).strip()
    if not x: return p
    x = __import__('ebook_meta').pub_catalogue897(x) or x  # 'Brilliance Audio, all rights reserved.', 'Spectra ,elib.cc'
    k = spell_key790(x)
    if k not in HOUSES980 and (m := RE_PARENT980.match(x)): x = m.group(1); k = spell_key790(x)
    return audio and AUDIO_HOUSES982.get(k) or HOUSES980.get(k) or x


RE_HOUSE_WORD981 = re.compile(r"(?i)\b(?:books?|press|publish\w*|publications?|media|studios?|audio|entertainment|productions?|verlag|group|house|library|llc|inc|ltd|gmbh|editions?|comics)\b")


RE_LINE981 = re.compile(r'(?i)\b(?:classics|masterworks|originals|modern library|penguin|vintage)\b')  # an imprint whose books are a 'series' of the same name ('SF Masterworks', 'Vintage Classics')


def pub_none981(p, title='', series=(), authors=(), narrators=(), year=None, houses=()):
    """F981: this book's 'publisher' is none: its own series ('Hell Divers' on Hell Divers IX, 'The Ronin Saga'), its own title ('Wilkie Collins Classics: The Woman in White'), its narrators ('Jeff Hays, Annie
    Ellicott ...'), or the author of a book older than self-publishing ('George Orwel' on Animal Farm; 'Martha Wells' on her own new editions is one). Names with a company word are never judged.
    Review: before 1950 only (an author of the sixties may sell his old books himself); two authors who read their own book are no narrator list; a name that two or more authors here have as publisher (houses:
    its keys), a known house or an imprint's line ('SF Masterworks') is a house, also with a series of that name."""
    x = re.sub(r'\s+', ' ', str(p or '')).strip(); names = lambda v: [str(n.get('name') if isinstance(n, dict) else n or '').strip() for n in v or ()]
    if not x: return False
    ns = {spell_key790(n) for n in names(narrators)} - {''} - {spell_key790(n) for n in names(authors)}; ps = [spell_key790(y) for y in x.split(',')]
    if len(ps) >= 2 and (hit := sum(y in ns for y in ps)) >= 2 and hit >= 0.75 * len(ps): return True  # one may be written differently
    if RE_HOUSE_WORD981.search(x): return False
    core = lambda v: re.sub(r'^the', '', spell_key790(re.sub(r'(?i)\s+(?:series|saga|trilogy)$', '', str(v or '').strip()))); k, t = core(x), core(title)
    if len(x.split()) >= 2 and len(k) >= 5 and k not in {core(a) for a in names(authors)} and spell_key790(x) not in houses and spell_key790(x) not in HOUSES980 and not RE_LINE981.search(x):
        if k in {core(n) for n in names(series)} or k == t: return True
    if ':' in x and len(t) >= 8 and core(x.split(':', 1)[1]) == t: return True
    y = re.match(r'\s*(\d{4})', str(year or ''))
    return bool(y and int(y.group(1)) < 1950 and len(x.split()) >= 2 and any(len(a.split()) >= 2 and (spell_key790(a) == spell_key790(x) or one_slip909(a.lower(), x.lower())) for a in names(authors)))


def one_slip909(a, b):
    """One letter too many, too few, wrong, or two neighbours swapped."""
    if a == b or abs(len(a) - len(b)) > 1: return False
    i = next((i for i, (x, y) in enumerate(zip(a, b)) if x != y), min(len(a), len(b)))
    return a[i + 1:] == b[i + 1:] or a[i + 1:] == b[i:] or a[i:] == b[i + 1:] or (a[i:i + 2] == b[i:i + 2][::-1] and a[i + 2:] == b[i + 2:])


def two_names909(a, b):
    """Two first names that both exist, not a slip: only a vowel, an 'h', a doubled letter or s/z, c/k differ ('Natalie' / 'Nathalie', 'Elisabeth' / 'Elizabeth',
    'Daniele' / 'Danielle', 'Nicolas' / 'Nicholas'). Two neighbours swapped ('Micheal') are a slip."""
    if len(a) == len(b) and sorted(a) == sorted(b): return False
    s = lambda n: re.sub(r'[aeiouyh]', '', re.sub(r'(.)\1+', r'\1', re.sub(r'ck|k', 'c', n.lower().replace('z', 's'))))
    return s(a) == s(b)


def name_typos909(cnt):
    """F909 ('Jonanthan Davis' at Audible itself, Tempest Breaker 2026-12-23): a narrator of one single book whose first name is one slip away from a narrator of ten or
    more books with the same surname. No second real name (two_names909, or another narrator has that first name). First names of seven letters or more only, both start with the same three letters, the frequent name is the only one that fits
    ('Jon' / 'John', 'Christina' / 'Christine' with books of their own stay). The only hit in 1,411 names. -> {key: spelling}"""
    out, big, first = {}, {}, {}
    for n, c in cnt.items():
        w = str(n).split()
        if len(w) >= 2: first.setdefault(w[0].lower(), set()).add(spell_key790(n))
        if c >= 10 and len(w) >= 2: big.setdefault(w[-1].lower(), []).append(n)
    for n, c in cnt.items():
        w = str(n).split()
        if c != 1 or len(w) < 2 or len(w[0]) < 7 or len(first[w[0].lower()]) > 1: continue
        hit = [b for b in big.get(w[-1].lower(), ()) if b.split()[1:] == w[1:] and len(b.split()[0]) >= 7 and b[:3].lower() == n[:3].lower() and b[-1] == n[-1] and w[0][-1] == b.split()[0][-1]
               and one_slip909(w[0].lower(), b.split()[0].lower()) and not two_names909(w[0].lower(), b.split()[0].lower())]
        if len(hit) == 1: out[spell_key790(n)] = hit[0]
    # F1015 ('Micheal Maloney', Audible's own slip on The Hare with Amber Eyes): two neighbours swapped in the first name. The right name must stand here on another book, its first name must be one of ten or
    # more people and nobody else may carry the other form. An accent ('Micheál') or a missing letter ('Jon', 'Kristin') is no swap. All 1,437 narrators and 1,148 authors tried: this one hit.
    for n, c in cnt.items():
        a, _, b = str(n).partition(' '); k = a.lower()
        if c > 2 or not b or len(a) < 6 or not a.isascii() or len(first[k]) > 1 or spell_key790(n) in out: continue
        hit = [m for m in cnt if m.partition(' ')[2] == b and sorted(x := m.partition(' ')[0].lower()) == sorted(k) and one_slip909(k, x) and len(first.get(x, ())) >= 10]
        if len(hit) == 1: out[spell_key790(n)] = hit[0]
    return out


def spellings790(values, old=None):
    """{field: Counter of values} + the last map -> {field: {key: spelling}}: every key with two spellings now, and the old entries still used."""
    out = {}
    for f, cnt in values.items():
        by = {}
        for v, c in cnt.items():
            if (k := spell_key790(v)) and len(k) > 2: by.setdefault(k, {})[v] = c
        # F909: a typo stays known, Audible would write it back - until two books or more carry that name (a real person)
        m = {k: v for k, v in ((old or {}).get(f) or {}).items() if (k in by if f != 'narrators' or spell_key790(v) == k else cnt.get(v) and sum(by.get(k, {}).values()) < 2)}
        for k, vs in by.items():
            if len(vs) > 1 and f == 'publisher' and k in HOUSES980: m[k] = HOUSES980[k]
            elif len(vs) > 1 and m.get(k) not in vs: m[k] = best_spelling790(vs)
        if f == 'narrators':
            for k in m: m[k] = accents2134(m[k], by.get(k) or {}, 4)  # F2134
            m.update(name_typos909(cnt))
        out[f] = m
    return out


def apply_spellings790(updates, m, audio=False):
    """The metadata of one write with the known spellings (same object when nothing changes). audio: F982."""
    p = updates.get('publisher')
    if isinstance(p, str) and p:
        n = house980(p, audio); k = spell_key790(n)
        if k not in HOUSES980: n = (m.get('publisher') or {}).get(k) or n  # F980 decides first, else the map
        if n != p: updates = dict(updates, publisher=n)
    ns = updates.get('narrators')
    if isinstance(ns, list) and ns:
        nn = list(dict.fromkeys(accents2134((m.get('narrators') or {}).get(spell_key790(x), x), () if audio else [x]) if isinstance(x, str) else x for x in ns))  # F2134: the dramas' own step (graphic_audio.spelled) decides from the publisher's pages, this map does not see them; an audiobook follows the map
        if nn != ns: updates = dict(updates, narrators=nn)
    return updates


_KIND810 = {'the', 'a', 'an', 'der', 'die', 'das', 'series', 'serie', 'saga', 'reihe', 'zyklus', 'cycle', 'trilogy', 'trilogie'}


RE_SHOP_NOTE818 = re.compile(r'(?i)\s*[(\[](?:(?:in-world )?(?:chronological|publication|published|reading)(?: order)?|(?:current|present|latest) (?:numbering|order)|formerly [^()\[\]]*)[)\]]')


def _ser_key810(s):
    # F818 review: the series is called 'Hercule Poirot' now - Audible's 'A Hercule Poirot Mystery', 'Last Kingdom (formerly Saxon Tales)' is still its label
    s = RE_SHOP_NOTE818.sub('', str(s or '')).strip()
    if m := re.fullmatch(r'(?i)an?\s+(\S.*\S)\s+(?:novel|mystery|thriller)s?', s): s = m.group(1)
    return ' '.join(w for w in re.findall(r"[^\W_]+", re.sub(r"['’`]", '', str(s or '')).lower()) if w not in _KIND810)


def label_sub810(sub, series):
    """F810: a subtitle that is only the OWN series' label ('The Ten Realms, Book 4' on The Ten Realms #4). The label of a sub-series the book does not
    carry ('Legend of Drizzt: Dark Elf Trilogy, Book 3', 'Light of Terra, Book 4') stays (F373 / F611)."""
    m = re.fullmatch(r'(?i)([^;!?]{3,80}?),?\s+(?:book|band|buch|teil|volume|vol\.?)\s+#?\d+(?:\.\d+)?', re.sub(r'\s+', ' ', str(sub or '')).strip())
    return bool(m) and _ser_key810(m.group(1)) in {_ser_key810(s_.get('name')) for s_ in series or [] if isinstance(s_, dict)} - {''}


# F810 review: what is left after the cut must be a title - not 'Book One', 'Box Set 2', 'The Complete Collection', 'Silber Edition 12', 'III'
_BARE810 = set('book band buch teil volume vol part folge episode staffel season nr no omnibus box boxset boxed set sets bundle collection collected complete sammelband edition silber '
               'gesamtausgabe gesamt komplett trilogy trilogie series serie saga reihe zyklus prequel sequel novella novel roman thriller krimi story stories short hörbuch hörspiel audiobook '
               'unabridged ungekürzt abridged the a an der die das des of and und one two three four five six seven eight nine ten eins zwei drei vier fünf sechs sieben acht neun zehn '
               'definitive ultimate essential best first second third fourth fifth erster erste zweiter zweite dritter dritte vierter vierte i ii iii iv v vi vii viii ix x xi xii'.split())
RE_TAG810 = re.compile(r"(?i)^(?:an?|ein|eine|the|der|die|das)\s.*\b(?:novel|novella|roman|thriller|krimi|litrpg|gamelit|isekai|romance|romantasy|fantasy|adventure|abenteuer|cultivation|progression|saga|series|serie|reihe|fall)s?$")
# a franchise in front of its own sub-series is no title: 'Star Wars: Thrawn' (series Thrawn), 'Doctor Who: Time Lord Victorious'
_FRANCH810 = {'star wars', 'star trek', 'doctor who', 'warhammer', 'warhammer 40000', 'warhammer 40k', 'warhammer 40 000', 'halo', 'marvel', 'dc', 'minecraft', 'dungeons dragons', 'dungeons and dragons',
              'forgotten realms', 'dragonlance', 'warcraft', 'world of warcraft', 'diablo', 'starcraft', 'mass effect', 'assassins creed', 'dragon age', 'the witcher', 'witcher', 'magic gathering',
              'battletech', 'shadowrun', 'pathfinder', 'stargate', 'sherlock holmes', 'discworld', 'scheibenwelt', 'cosmere', 'perry rhodan', 'mechwarrior', 'resident evil', 'battlestar galactica'}


# F3510 (owner 2026-12-31: 'Mountain Man: 2nd Prequel' became '2nd Prequel'; F3424, 2026-12-30: 'The Best Horror of the Year: Volume Eleven' became 'Volume Eleven'): what is left behind the series' name is only a place in the row or a kind of book.
# The ONE question every rule asks before it cuts (own_title810 and all behind it, F574, the final check, Graphic Audio): add a word here, never in a rule
_COUNT3510 = (r'(?:#?\d{1,4}(?:\.\d+)?|[ivxl]+|(?:twenty|thirty|forty|fifty)(?:[- ](?:one|two|three|four|five|six|seven|eight|nine))?|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen|'
              r'eins|zwei|drei|vier|fünf|sechs|sieben|acht|neun|zehn|elf|zwölf|dreizehn|vierzehn|fünfzehn|sechzehn|siebzehn|achtzehn|neunzehn|zwanzig)')
_ORDER3510 = (r'(?:\d{1,3}(?:st|nd|rd|th|\.)|first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth|eleventh|twelfth|thirteenth|fourteenth|fifteenth|sixteenth|seventeenth|eighteenth|nineteenth|twentieth|thirtieth|(?:twenty|thirty|forty|fifty)[- ](?:first|second|third|fourth|fifth|sixth|seventh|eighth|ninth)|last|final|next|'
              r'(?:erste|zweite|dritte|vierte|fünfte|sechste|siebte|siebente|achte|neunte|zehnte|elfte|zwölfte|letzte|nächste)[rsn]?)')
_PLACE3510, _TOLD3510 = r'volume|vol\.?|part|band|teil|folge', r'chapter|kapitel|books?|story|stories|novel|collection|buch|geschichte|roman|sammlung'  # a label only with a number; with 'the' in front the second ones may be a title ('The Last Story', 'The First Book', 'The Final Chapter')
_KIND3510 = r'prequel|sequel|novella|novelette|(?:short|bonus|side|prequel)\s+stor(?:y|ies)|bonus\s+chapters?|prequel\s+novella|epilogue|prologue|interlude|omnibus|vorgeschichte|fortsetzung|novelle|kurzgeschichte|kurzroman|epilog|prolog|zwischenspiel|sammelband|gesamtausgabe'  # says it alone
RE_PLACE3510 = re.compile(rf"(?ix) (?:(?:an?|eine?)\s+)? (?:{_KIND3510})  |  (?:the|der|die)\s+(?:epilog(?:ue)?|prolog(?:ue)?|vorgeschichte|fortsetzung)  |  (?:(?:the|an?|der|die|das|eine?)\s+)? (?: {_ORDER3510}\s+(?:{_KIND3510}|{_PLACE3510}) | (?:{_KIND3510}|{_PLACE3510})\s+{_COUNT3510} )  |  (?:{_ORDER3510}\s+(?:{_TOLD3510}) | (?:{_TOLD3510})\s+{_COUNT3510})".replace('#?', r'\#?'))


def only_place3510(x):
    """'2nd Prequel', 'Volume Eleven', 'Novella', 'Zweiter Band' -> True. Titles: 'The Fifth Season', 'The First Set', 'The Book of Three', '1984', '14', 'The Five', 'The Sequel', 'Mountain Man Prequel'."""
    return bool(RE_PLACE3510.fullmatch(re.sub(r'\s+', ' ', unicodedata.normalize('NFC', str(x or ''))).strip(' ()[],;:!?–—-')))


RE_OPEN3515 = re.compile(r"(?:^|\s)(?:and|or|of|the|a|an|&|(?:[Aa]nd|&)\s+[Oo]ther)[\s,:;–-]*$")  # small letters only: 'Never Say Die', 'Vitamin A'


def open_end3515(new, old='', german=False):
    """F3515 ('Graveyard Shift and Other Stories from Night Shift' became 'Graveyard Shift and Other', its end the subtitle): a title that was cut in the middle of a phrase. old: the title before; only a piece of its front is a cut, and only where the next word follows at once
    ('The World We Dream of: A Novel' ends there). English words only: 'Sieh mich an' is a whole title."""
    n, o = (re.sub(r'\s+', ' ', str(x or '')).strip() for x in (new, old))
    if german or not RE_OPEN3515.search(n): return False
    return not o or n.lower() != o.lower() and o.lower().startswith(n.lower()) and bool(re.match(r'\s*[^\W_]', o[len(n):]))


GENERIC574 = re.compile(r"(?i)^(?:mission|final|finale|prequel|sequel|origins?|beginnings?|prologue|epilogue|novel|novella|book|volume|part|"
                         r"extras?|bonus|special|companion|compendium|omnibus|collection|anthology|stories|tales|the end)$")
GENERIC_REST663 = re.compile(r"(?i)^\W*(?:the|die|der|das)\s+(?:(?:complete|collected|selected|gesammelten|s(?:ä|ae)mtlichen|ausgew(?:ä|ae)hlten)\s+)?(?:novels|romane|stories|geschichten|erz(?:ä|ae)hlungen|tales|works|werke|"
                                r"poems|gedichte|essays|plays|dramen|novellas|novellen|krimis|thrillers|abenteuer|adventures|mysteries|fälle|cases|chronicles|chroniken)\W*$")


def said3523(new, old, said):
    """Audible or Hardcover call the book exactly so (a note on the recording does not count), and neither has the longer title with something in front of it ('Mountain Man: 2nd Prequel')."""
    f = lambda t: re.sub(r'\W+', ' ', re.sub(r'(?i)\s*[(\[](?:un)?(?:abridged|gekürzt)[)\]]\s*$', '', str(t or ''))).strip().lower(); s = [f(x) for x in said if x]
    return f(new) in s and not any(x != f(new) and x.endswith(' ' + f(new)) for x in s)


def bad_cut3523(new, old, row=True, said=(), german=False):
    """F3523: what every step that cuts a title is asked at the ONE place where titles are written (`abs_update`) and in the final check: the rest is only a place in the row (F3510) or ends in the middle of a phrase (F3515) -> True, the title stays as it was. row: the book stands in a series; a single novel may be called 'Interlude'.
    said: the titles Audible and Hardcover have for this book - what one of them calls exactly so is no cut (said3523)."""
    f = lambda t: ' ' + re.sub(r'\W+', ' ', str(t or '')).strip().lower() + ' '
    return not said3523(new, old, said) and (open_end3515(new, old, german) or bool(old and row) and f(new) != f(old) and f(new) in f(old) and only_place3510(new) and not only_place3510(old))


# 'Volume Eleven': no subtitle behind '<series>, Vol. N' either; 'Epilogue', 'Side Story', 'Final Volume' are ('Spice and Wolf, Vol. 17: Epilogue')
RE_LABEL3424 = re.compile(r'(?i)(?:book|volume|vol|part|band|buch|teil|folge)\.?\s+(?:eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen|twenty|(?:twenty|thirty|forty|fifty)(?:[- ](?:one|two|three|four|five|six|seven|eight|nine))?|elf|zwölf|dreizehn|vierzehn|fünfzehn|sechzehn|siebzehn|achtzehn|neunzehn|zwanzig)')


def _real_title810(x, sub=False):
    """The rest of a cut title is a title of its own. sub: it becomes the subtitle behind the row and its number."""
    return not (RE_LABEL3424.fullmatch(x.strip()) if sub else only_place3510(x)) and len(re.findall(r'[^\W\d_]', x)) >= 3 and not RE_TAG810.match(x) and not marketing_subtitle(x) \
        and any(not w.isdigit() and w not in _BARE810 for w in re.findall(r"[^\W_]+", x.lower()))


# review F852 (all Audible titles we hold): what is left of 'Die Schwerter - Die komplette Serie', "Mage Errant: Publisher's Pack", 'The Faraway Paladin: Volume Three
# Secundus', 'Sherlock Holmes ... - Ultimative Sammlung, Volume 2', 'Wicked - Eine Liebe zwischen Licht und Dunkelheit' names no volume - the series name stays
RE_LOOSE852 = re.compile(r"(?i)^(?!episode\s+(?:eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen|twenty)\b)(?:(?:the|an?|der|die|das|eine?)\s+)?(?:"
                         r"(?:books?|band|bände|buch|teil|volumes?|vol|parts?|folgen?|episodes?|staffel|season|term|year|arc)\b\.?\s*(?:[#\d]|[ivxl]+\b|(?:one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen|twenty|eins|zwei|drei|vier|fünf|sechs|sieben|acht|neun|zehn|elf|zwölf|dreizehn|vierzehn|fünfzehn|sechzehn|siebzehn|achtzehn|neunzehn|zwanzig)\b)"
                         r"|(?:publisher['’]?s?\s+)?packs?\b|(?:final|finale|premium|extras?|bonus|special)$"
                         r"|(?:complete|collected|komplette[nrs]?|vollständige|gesamte|ultimate|ultimative|official|booktrack)\s+(?:\S+\s+){0,3}(?:series|serie|saga|reihe|set|collection|sammlung|edition|ausgabe|staffel|box|trilogy|trilogie|anthology|adventures)\b)"
                         r"|^eine\s+(?:liebe|geschichte)\b")
_KEEP852 = {'eragon'}  # user 2026-12-07: the German 'Eragon - Das Erbe der Macht' is the book's title and stays


_KEEP2010 = {'dune'}  # 'Dune: House Atreides': the world's name belongs to the title


def hc_prefix2010(title, series, proofs=()):
    """F2010 ('World of Warcraft: Arthas - Rise of the Lich King' and 'Warcraft: The Last Guardian' in World of Warcraft, 2026-12-25): F574 leaves a rest with a dash alone ('Die Queen: Elizabeth II. - Als junge Frau ...') and knows only the
    series' full name. Here Hardcover (proofs: the title of the book it was matched to, or the title that stands here already) calls the book by the rest alone: the words in front of the colon are the own series' name or its end, the rest
    has two words or more and is a title of its own. Not a franchise with its own rules (Star Wars), not 'Dune', and not on Hardcover's word alone: 'Khan: Empire of Silver' in 'Conqueror' stays. -> the new title or None"""
    t = re.sub(r'\s+', ' ', str(title or '')).strip(); h, sep, r = t.partition(': '); h, r = h.strip(), r.strip(); hk = _ser_key810(h); n = lambda x: re.findall(r"[^\W_]+", re.sub(r"['’`]", '', unicodedata.normalize('NFC', str(x or ''))).lower())
    if not sep or not hk or hk in _KEEP852 | _KEEP2010 or franchise_series692(h) or len(n(r)) < 2 or not any(n(p) == n(r) for p in proofs): return None
    if proofs and n(proofs[0]) == n(t): return None  # review: Hardcover itself has the long title - the short one of the file proves nothing ('Mission: Impossible to Resist')
    ks = {_ser_key810(s_.get('name')) for s_ in series or [] if isinstance(s_, dict) and not franchise_series692(s_.get('name') or '')} - {''}
    # the end of a name behind a colon or dash is a sub-series of its own ("Ranger's Apprentice: The Royal Ranger": 'The Royal Ranger: The Red Fox Clan' stays)
    end_ = {_ser_key810(x) for s_ in series or [] if isinstance(s_, dict) and not re.search(r':|\s[-–—]\s', x := str(s_.get('name') or ''))}
    if not (hk in ks or len(hk) >= 5 and any(k.endswith(' ' + hk) for k in ks & end_)): return None
    if not _real_title810(r) or RE_LOOSE852.match(r) or r[0].islower(): return None
    # a label, a kind of book, a count: no name of a volume (F574's list, short)
    if re.search(r"(?i)[\d\[\]]|\b(?:vol|volumes?|books?|parts?|band|bände|buch|teil|folgen?|episodes?|seasons?|staffel|sets?|bundle|collection|collected|complete|omnibus|anthology|series|edition|companion|guide|novel|novella|thriller|roman|krimi|romance|romantasy|litrpg|gamelit|isekai|xianxia|cultivation)\b", r): return None
    ps = re.split(r'\s+[-–—]\s+|:\s+', r)
    if len(ps) > 2 or len(ps) == 2 and (',' in ps[1] or len(ps[1].split()) > 8) or not all(_real_title810(p) and not RE_LOOSE852.match(p) for p in ps): return None
    if hk in ks and len(ps) == 1: return None  # F574's own case, with all its exceptions
    return ': '.join(ps)


def brand2190(title, series, world=None, stands=()):
    """F2190 ("World of Warcraft: Vol'jin: Shadows of the Horde", 2026-12-26, the audiobook beside 'War Crimes', 'Illidan', 'Jaina Proudmoore: Tides of War'): F2088 for audiobooks, only what the rules before it leave: F574 cuts a rest of one part,
    F2010 one that Hardcover (or the title standing here) calls the book; here Hardcover has the long title, too, and three or more volumes of the series do without the franchise's name. A franchise only (`_FRANCH810`: 'Mission: Impossible to Resist'
    is a title), a rest of exactly two parts, not the name of a series of its own ('World of Warcraft: Traveler: ...'). world: (series key -> titles of the other volumes without the name, all series keys here); None = nothing.
    stands (review): the title standing here; when it is the short one already, the count is not asked again (a volume being replaced made it 2, and the long title came back). -> the new title or None"""
    t = re.sub(r'\s+', ' ', str(title or '')).strip(); h, _, r = t.partition(': '); ps = re.split(r'\s+[-–—]\s+|:\s+', r)
    if not world or _ser_key810(h) not in _FRANCH810 or len(ps) != 2 or _ser_key810(f'{h}: {ps[0]}') in world[1]: return None
    x = __import__('ebook_meta').brand2088(t, series, r if any(' '.join(str(p or '').split()).lower() == r.lower() for p in stands) else None, world[0], world[1])
    return ': '.join(ps) if x else None


_NONAME2584 = re.compile(r"(?i)[\d\[\]]|\b(?:vol|volumes?|books?|parts?|band|bände|buch|teil|folgen?|episodes?|seasons?|staffel|sets?|bundle|collection|collected|complete|omnibus|anthology|series|saga|trilogy|edition|companion|guide|official|movie|film|game|novels?|novellas?|novelization|tales|stories|chronicles|adventures|thriller|roman|krimi)\b")

def brand2584(title, series):
    """F2584 (owner 2026-12-26: 'World of Warcraft: Traveler', 'Warcraft: Durotan'): the franchise's name goes from the front of the title when the book's own numbered series is one of this franchise and says the name itself. F574 and F2088 only know a title
    '<whole series name>: <rest>'; here the series is called like the whole title (its first volume: 'World of Warcraft: Traveler' #1 beside 'The Spiral Path') or has the franchise in front of a name of its own ('Warcraft: The Official Movie').
    A franchise only (`_FRANCH810`; 'Death: Genesis' and 'Mushoku Tensei: Jobless Reincarnation' are whole names), not Star Wars and Warhammer (F692), not 'Dune'. The rest is one name without a number or a word for a kind of book (review, all 284,687 kept products: 'Doctor Who: Tenth Doctor Novels', 'Halo: Waypoint Chronicles' stay; Sherlock Holmes is a person, no brand); never the bare
    franchise (F2388) nor the name of the sub-series that other volumes share. -> the new title or None"""
    t = re.sub(r'\s+', ' ', str(title or '')).strip(); h, sep, r = t.partition(': '); hk, tk = _ser_key810(h), _ser_key810(t)
    if not sep or hk not in _FRANCH810 - _KEEP852 - _KEEP2010 - {'sherlock holmes'} or franchise_series692(h): return None
    p = re.sub(r"(?<=\w)['’`](?=\w)", '', r)  # "Vol'jin" is no 'Vol.'
    if re.search(r':|\s[-–—]\s', r) or r[:1].islower() or not _real_title810(p) or RE_LOOSE852.match(p) or _NONAME2584.search(p) or _ser_key810(r) in _FRANCH810: return None
    for s_ in series or []:
        n, q = (str(s_.get('name') or ''), str(s_.get('sequence') or '').strip()) if isinstance(s_, dict) else ('', ''); a, sep_, b = n.partition(': ')
        if re.fullmatch(r'\d+(?:\.\d+)?', q) and sep_ and _ser_key810(a) == hk and (_ser_key810(n) == tk or _ser_key810(b) != _ser_key810(r)): return r
    return None


_LINE2011 = {'legends', 'classics', 'classic', 'library', 'books', 'book', 'collection', 'audio', 'audiobooks', 'originals', 'original', 'presents', 'press', 'publishing', 'edition', 'editions', 'novels', 'the', 'a', 'an', 'and'}


def imprint_sub2011(sub, series, publisher):
    """F2011 (both World of Warcraft books: 'World of Warcraft: Blizzard Legends', published by Blizzard Entertainment): a subtitle of the own series' name and a line of the publisher - a word of the publisher's name (four letters or more) and words
    for a line of books, nothing else. 'The Horus Heresy: Siege of Terra', 'Sigma Force: A New Era' name something. -> bool"""
    m = re.match(r'^(.{3,60}?)\s*(?::|\s[-–—])\s+(\S.*)$', re.sub(r'\s+', ' ', str(sub or '')).strip()); w = lambda x: re.findall(r"[^\W_]+", re.sub(r"['’`]", '', str(x or '')).lower())
    if not m or _ser_key810(m[1]) not in {_ser_key810(s_.get('name')) for s_ in series or [] if isinstance(s_, dict)} - {''}: return False
    r = w(m[2]); own = {x for x in w(publisher) if len(x) >= 4} - _LINE2011 - {'entertainment', 'group', 'house', 'verlag', 'media', 'studios'}
    return bool(own & set(r)) and bool(set(r) - own) and set(r) <= own | _LINE2011


# review F2029 ('24. Dezember - Wir kommen Hand in Hand' #24 of an advent calendar, '11. September. Geschichte eines Terrorangriffs'): a date or an ordinal in front of its noun is the title itself
_ORDINAL2029 = re.compile(r'(?i)(?:januar|jänner|february|februar|january|märz|march|april|mai|may|juni|june|juli|july|august|september|oktober|october|november|dezember|december|jahrhundert|jahrestag|geburtstag|hochzeitstag|todestag|weltkrieg|advent|'
                          r'buch|bücher|band|teil|staffel|folge|kapitel|akt|klasse|semester|schuljahr|stock|etage|bezirk|liga|platz|chance|versuch|tag|nacht|woche|monat|jahr|stunde|minute|sekunde|sinn|dimension|gebot|mose|könige|samuel|chronik|korinther|makkabäer)(?![^\W\d_])')


def label_tail2020(title, series, proofs=()):
    """F2020 (control set 2026-12-25: "Harry Potter and the Sorcerer's Stone, Book 1", 'Threshing Day – Flammengeküsst (Flammengeküsst-Reihe)'): ', Book 1' with the number the series field has, behind a title of its own, says nothing; nor does
    a bracket that only calls out a series ('(<words of the title or a series>-Reihe)'). The volumes named like their series keep the number ("A Soldier's Life, Book 2", 'The Cardsmith, Book 1' in "Irwin's Journey: The Cardsmith"), light
    novels ('Vol. 3') and parts of one book ('Pendulum of Fate, Part 1') too; 'Changes: The Dresden Files, Book 12' is for the rules that know the whole label. -> the new title or None"""
    t = re.sub(r'\s+', ' ', str(title or '')).strip(); nums = {re.sub(r'\.0$', '', str(s_.get('sequence') or '').strip()) for s_ in series or [] if isinstance(s_, dict)} - {''}; names = [f" {_ser_key810(s_.get('name'))} " for s_ in series or [] if isinstance(s_, dict)]
    if (m := re.fullmatch(r'0*(\d{1,3})\. ([^\W\d_]\S* \S.*)', t)) and m[1] in nums and not _ORDINAL2029.match(m[2]) and (int(m[1]) > 1 or re.match(r'(?:Der|Die|Das|Ein|Eine) ', m[2])): return m[2]  # F2029 ('13. Der Fluch der Küstentrophy' #13)
    m = re.fullmatch(r'(?i)(.+\S)[,:]\s+(?:book|band|buch)\s+#?0*(\d+(?:\.\d+)?|one|two|three|four|five|six|seven|eight|nine|ten|eins|zwei|drei)', t); no = {w: str(i) for i, w in enumerate('one two three four five six seven eight nine ten'.split(), 1)} | {'eins': '1', 'zwei': '2', 'drei': '3'}
    if m and no.get(m[2].lower(), m[2]) in nums and not re.search(r'[:,]| [-–—] ', m[1]) and _real_title810(m[1]) and (k := _ser_key810(m[1])) and not any(f' {k} ' in n for n in names):
        # proof that the rest is the whole title ('Girl out of Time: Book 1' and 'Tagebücher 1920-1922, Band 1' are not): Hardcover's title of the matched book, or 'Harry Potter and the ...'
        # review: only #1 - 'Lord of the White Hell: Book Two', 'Girl out of Time: Book 3' ('Time Jumper'): all volumes have the same words in front, the bare title in a file or at Hardcover does not tell which one it is
        if no.get(m[2].lower(), m[2]) == '1' and any(_ser_key810(p) == k for p in proofs or [] if p) or re.match(r'[^\W\d_a-z]\w+ [^\W\d_a-z]\w+ (?:and the|und (?:der|die|das)) \S+ \S+', m[1]): return m[1]
    if (m := re.fullmatch(r'(?i)(.+\S)\s*\((.{3,50}?)(?:[\s-]+(?:reihe|serie|series|saga|trilogie|trilogy|dilogie|duology))\)', t)) and _real_title810(m[1]) and (k := _ser_key810(m[2])) and (f' {k} ' in f' {_ser_key810(m[1])} ' and k != _ser_key810(m[1]) or f' {k} ' in names) \
       and not (k == _ser_key810(m[1]) and re.search(r'(?i)(?:trilog|dilogie|duology)\w*\)$', t)): return m[1].strip()  # review: 'Mistborn (Mistborn Trilogy)' is the omnibus
    return None


def own_title810(title, series, lang=None, aud_title=None, proofs=(), world=None):
    """F810 (new imports 2026-12-22, user: 'bad titles'): the own series name in front of or behind the title goes - 'Die Phileasson-Saga - Nordwärts'
    (series Phileasson), 'Invincible: The Lost Fleet', 'The Fourth Realm: The Ten Realms, Book 4'; a small article at the start is written
    large ('the Bacta War'). Not when the rest is no title: a continued sentence ('Die drei ??? - und der Super-Papagei'), a tagline ('Phantasm -
    An Isekai LitRPG'), a bare label, or when Audible's title IS the part that would go. -> the new title or None."""
    t0 = re.sub(r'\s+', ' ', str(title or '')).strip(); t = __import__('franchise_place').seps2650(t0); ak = _ser_key810(aud_title)  # F2650
    names = {_ser_key810(s_.get('name')) for s_ in series or [] if isinstance(s_, dict)} - {''}
    nums = {str(s_.get('sequence') or '').strip() for s_ in series or [] if isinstance(s_, dict)} - {''}
    if names and (m := re.match(r'^(.{3,60}?)(?:\s+[-–—]|[-–—])\s+(\S.*)$', t)) and _ser_key810(m.group(1)) in names - _KEEP852 and _ser_key810(m.group(1)) != ak:
        r_ = m.group(2).strip()
        if _real_title810(r_) and not r_[0].islower() and _ser_key810(r_) not in names and not RE_LOOSE852.match(r_) \
                and (nums or len(re.findall(r"[^\W_]+", r_)) > 1): t = r_  # ('Erklärs mir, als wäre ich 5 - Wirtschaft' in a series without numbers)
    if names and ':' in t:
        h_, _, r_ = t.partition(':'); h_, r_ = h_.strip(), r_.strip(); m = re.fullmatch(r'(?i)(.+?),?\s+(?:book|band|buch|teil|volume|vol\.?)\s+#?(\d+(?:\.\d+)?)', r_)
        ok_ = _ser_key810(m.group(1)) in names and (not nums or m.group(2) in nums) if m else _ser_key810(r_) in names and {str(s_.get('sequence') or '').strip() for s_ in series if isinstance(s_, dict) and _ser_key810(s_.get('name')) == _ser_key810(r_)} != {'1'}  # its OWN number: 'The Force Unleashed: Star Wars Legends'
        # ('Nova Terra: Titan' #1 of 'The Titan': the series has the first book's name)
        if ok_ and _real_title810(h_) and _ser_key810(h_) not in names | {_ser_key810(x) for x in _FRANCH810} and _ser_key810(re.sub(r'\s+(?:\d+|[IVXL]+)$', '', h_)) not in names: t = h_
    if t == t0: t = hc_prefix2010(t, series, proofs) or label_tail2020(t, series, proofs) or brand2190(t, series, world, tuple(proofs or ())[1:]) or brand2584(t, series) or t  # F2010, F2020, F2190, F2584
    if lang == 'English' and re.match(r'(?:the|a|an) [A-Z]', t): t = t[0].upper() + t[1:]
    return t if t != t0 else None


def vol_cut1790(x):
    """'Veiled Intentions, Volume 2' -> 'Veiled Intentions'."""
    return re.sub(r'(?i)\s*[,:–-]\s*(?:(?:book|band|buch|teil|volume|vol\.?|part)\s*)#?\d+(?:\.\d+)?$', '', re.sub(r'\s+', ' ', unicodedata.normalize('NFC', str(x or ''))).strip()).strip()


def bare_title1790(title, series, aud_title, folder, sub=None, hc_title=None):
    """F1790 (new audiobooks 2026-12-25, 'The Dragon's Blade' #1-#3): Audible's title is only the name of the series, the book's own title stands in
    its subtitle ('The Reborn King', 'Veiled Intentions, Volume 2'). The right title of the import was overwritten, the volumes became 'The Dragon's
    Blade, Vol. 1', and the e-books followed. Two witnesses: the folder's title (import chain) and Audible's subtitle or Hardcover's title. Only when
    `title` (what is to be written / stands there) is the bare name, with or without its own number. -> the book's title or None. Not 'Sapiens'
    (folder = series), not 'The Faraway Paladin: Volume 2' (Audible's title has the number: the light novels' form)."""
    sp_ = lambda x: re.sub(r'\s+', ' ', unicodedata.normalize('NFC', str(x or ''))).strip()
    n_ = lambda x: re.sub(r'[\W_]+', '', re.sub(r'^(?:the|a|an|der|die|das)\s+', '', re.sub(r'\s*&\s*', ' and ', ''.join(c for c in unicodedata.normalize('NFKD', sp_(x)) if not unicodedata.combining(c)).lower())))
    cut_ = vol_cut1790
    f = sp_(folder); h_, sep_, r_ = f.partition(' - ')
    if sep_ and n_(h_) == n_(aud_title) and any(isinstance(x, dict) and n_(x.get('name')) == n_(h_) for x in series or []): f = r_.strip()  # 'Mark of the Crijik - Koshima Academy'
    if not f or not n_(f) or n_(cut_(f)) != n_(f) or not _real_title810(f) or ' - ' in f: return None
    # 'Benjamin Ashwood Series' (folder and Audible's 'Benjamin Ashwood Series, Book 1'): the series with a word for its kind is no title of the book
    w_ = lambda x: set(re.findall(r"[^\W_]+", re.sub(r"['’]", '', sp_(x)).lower())) - {'the', 'a', 'an', 'of', 'der', 'die', 'das', 'by'}
    kind_ = {'series', 'saga', 'trilogy', 'cycle', 'chronicles', 'chronicle', 'novel', 'novels', 'book', 'books', 'audiobook', 'reihe', 'serie', 'trilogie', 'zyklus', 'chroniken', 'roman', 'romane', 'buch', 'litrpg', 'adventure', 'fantasy'}
    for s_ in series or []:
        if isinstance(s_, dict) and w_(f) & kind_ and not w_(f) - kind_ - w_(s_.get('name')): return None
    for s_ in series or []:
        k = n_((s_ or {}).get('name')) if isinstance(s_, dict) else ''; q = str((s_ or {}).get('sequence') or '').strip() if k else ''
        if not k or not re.fullmatch(r'\d+(?:\.\d+)?', q) or n_(aud_title) != k or n_(f) == k: continue
        t = sp_(title); m = re.fullmatch(r'(?i)(.+?),?\s+(?:book|band|volume|vol\.?)\s*#?(\d+(?:\.\d+)?)', t)
        if n_(t) != k and not (m and n_(m.group(1)) == k and float(m.group(2)) == float(q)): continue
        h = sp_(hc_title); h = h.partition(':')[2].strip() if n_(h.partition(':')[0]) == k else h
        for w in (cut_(sub), cut_(h)):
            if w and n_(w) == n_(f): return w
    return None


def folder_name810(title, subtitle, path, series=()):
    """F810 (rule of the import chain): a recording without an Audible number has the folder's title - the file tag names the subtitle ('The First
    and Last Days of the War on Drugs' for 'Chasing the Scream') or a shelf mark ('X-Wing 09: Starfighters Of Adumar'). -> (title, subtitle
    or None = unchanged) or None. Never copied (all of these exist as folder names in the library): a name with '_' (a character the file system
    lacks), brackets or a file extension, only the series name with or without a number ('Mistborn', 'Chrysalis 6'), a tagline ('A Humorous
    Romantic Fantasy'), another spelling of the title we have ('The Armour of Light', no accents); a volume number in the title is never lost."""
    nfc = lambda x: re.sub(r'\s+', ' ', unicodedata.normalize('NFC', str(x or ''))).strip()
    f = re.sub(r'\s*\{[^{}]*\}\s*$', '', nfc(str(path or '').rstrip('/').split('/')[-1])); f = re.sub(r'^\d+(?:\.\d+)?(?:-\d+(?:\.\d+)?)?\s+-\s+', '', f).strip()
    n_ = lambda x: re.sub(r'[\W_]+', '', re.sub(r'^(?:the|a|an|der|die|das)\s+', '', re.sub(r'\s*&\s*', ' and ', ''.join(c for c in unicodedata.normalize('NFKD', str(x or '')) if not unicodedata.combining(c)).lower())))
    t = nfc(title); nf, nt = n_(f), n_(t)
    if len(f) < 2 or '_' in f or ' - ' in f or re.search(r'[\[\](){}]|\.(?:m4b|m4a|mp3|mp4|flac|ogg|opus|aac)$', f, re.I) or not nf or nf == nt: return None
    if f.islower() and not t.islower() or not (f.isdigit() or _real_title810(f)): return None
    bare = _ser_key810(re.sub(r'(?i)[\s,:-]*(?:(?:book|band|buch|teil|volume|vol\.?|part)\s*)?#?(?:\d+(?:\.\d+)?|[ivx]+)$', '', f))
    if {_ser_key810(f), bare} & ({_ser_key810(p_) for s_ in series or [] if isinstance(s_, dict) for p_ in (s_.get('name'), str(s_.get('name') or '').split(':')[-1])} - {''}): return None
    vol = lambda x: set(re.findall(r'(?i)\b(?:book|band|buch|teil|volume|vol\.?|part)\s*#?(\d+|[ivx]+)\b', x))
    if ':' in t and n_(t.partition(':')[0]) == nf:
        head, tail = (x.strip() for x in t.partition(':')[::2])
        if vol(tail) or nfc(subtitle) and n_(subtitle) != n_(tail): return None  # (an own label ': The Ten Realms, Book 4' is own_title810's)
        return head, (tail if not nfc(subtitle) and _ser_key810(tail) not in {_ser_key810(s_.get('name')) for s_ in series or [] if isinstance(s_, dict)} else None)
    if nf.startswith(nt) and len(nt) >= 4 or nt.startswith(nf) or nf.endswith(nt): return None
    if nt.endswith(nf): return (f, None) if re.search(r'(?:\d|[:–—-])\s*(?:(?:the|a|an|der|die|das)\s+)?$', t[:max(0, len(t) - len(f))], re.I) else None
    if vol(t) - vol(f) or difflib.SequenceMatcher(None, nf, nt).ratio() >= 0.8: return None
    return f, None


SMALL795 = {w.capitalize(): w for w in 'of the and to in a an for on at by or from with as'.split()}  # F3398: from, with, as ('Gone With the Wind' beside 66 titles with a small 'with'); 'over' not: half of it belongs to a verb ('Taking Over')
BEHIND3398 = frozenset(('Of', 'From', 'With', 'As'))  # they begin no title: small behind a colon, too ('Hellboy and the BPRD: The Goddess Of Manhattan')


def folder_title800(title, path, authors, series, lang=None):
    """F800 (imports of 2026-12-22: 'Conn Iggulden - Emperor - 4 The Gods Of War', '01 - Battleground', 'Phantasm (Unabridged)'): the file
    tag's title holds the folder's title plus ONLY the author, the series, the book's own number and format words -> the title alone, in the
    tag's own punctuation. Needs a ' - ' / leading number / 'unabridged' as proof of the junk. None = nothing to do."""
    t = re.sub(r'\s+', ' ', str(title or '')).strip()
    f = re.sub(r'\s*\{[^{}]*\}\s*$', '', str(path or '').rstrip('/').split('/')[-1]); f = re.sub(r'^\d+(?:\.\d+)?(?:-\d+(?:\.\d+)?)?\s+-\s+', '', f).strip()
    w_ = lambda x: re.findall(r"[^\W_]+", re.sub(r"['’`]", '', str(x or '')).lower())
    fw = w_(f)
    if not t or not fw or not re.search(r'(?i)\s[-–—]\s|^\d+\s*[-.]\s|[(\[](?:unabridged|ungek(?:ü|ue)rzt)', t): return None
    toks = [(m.start(), m.end(), re.sub(r"['’`]", '', m.group(0)).lower()) for m in re.finditer(r"[^\W_]+(?:['’`][^\W_]+)*", t)]
    hits = [i for i in range(len(toks) - len(fw) + 1) if [x[2] for x in toks[i:i + len(fw)]] == fw]
    if not hits: return None
    i = hits[-1]; rest = [x[2] for x in toks[:i] + toks[i + len(fw):]]
    nums = {str(s_.get('sequence') or '').strip().lstrip('0') for s_ in series or [] if isinstance(s_, dict)} - {''}
    ok = {x for a in authors or [] for x in w_(a)} | {x for s_ in series or [] if isinstance(s_, dict) for x in w_(s_.get('name'))} | set(fw) \
        | {'unabridged', 'ungekürzt', 'ungekuerzt', 'book', 'band', 'buch', 'vol', 'volume', 'teil', 'the', 'series', 'reihe', 'saga'}
    if not rest or any(x not in ok and not (x.isdigit() and (x.lstrip('0') in nums or t.startswith(x))) for x in rest): return None
    # a real title may name its series ('Star Wars - Bloodline', 'Mistborn - The Final Empire'): then the author, a number or a format word must be there too
    au = {x for a in authors or [] for x in w_(a)}
    if not (any(x.isdigit() or x in ('unabridged', 'ungekürzt', 'ungekuerzt') for x in rest) or au and au <= set(rest)): return None
    new = t[toks[i][0]:toks[i + len(fw) - 1][1]]; tail = t[toks[i + len(fw) - 1][1]:]
    if re.match(r'[!?]', tail): new += tail[0]
    if str(lang or '') == 'English': new = small_words795(new)
    return new if new != t and len(new) >= 2 else None


NO_OWNER2749 = frozenset("it's that's what's who's where's here's there's how's when's let's she's he's".split())


def small_words795(title, known=None):
    """F795 (full check 2026-12-21, 30 English titles as Audible writes them: 'Streets Of Laredo', 'This Is How You Lose The Time War'): small
    words inside an English title are small. Not the first or last word, nothing after ':' (titles inside titles), a comma or a number.
    F2749: 'The' begins another title and stays behind an owner ("Jeff Wayne's The War of the Worlds") and behind 'and' when known(head, rest) says that both are titles of their own ('Red Dragon and The Silence of the Lambs')."""
    head, sep, tail = str(title or '').partition(':')
    w = head.split(' ')
    for i in range(1, len(w) - 1):
        if w[i] == 'The' and (re.search(r"(?:\w['\u2019]s|s['\u2019])$", p_ := w[i - 1]) and p_[:1].isupper() and p_.lower().replace('\u2019', "'") not in NO_OWNER2749 or known and p_.lower() in ('and', '&') and known(' '.join(w[:i - 1]), ' '.join(w[i:]))): continue
        if w[i] in SMALL795 and re.search(r"[A-Za-z'\u2019]$", w[i - 1]): w[i] = SMALL795[w[i]]
    v = tail.split(' ')
    for i in range(2, len(v) - 1):
        if v[i] in BEHIND3398 and re.search(r"[A-Za-z'\u2019]$", v[i - 1]): v[i] = SMALL795[v[i]]
    return ' '.join(w) + sep + ' '.join(v)
