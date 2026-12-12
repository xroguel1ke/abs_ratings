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
import re, time, json, html, logging, difflib, os, unicodedata, functools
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


def sub_junk640(sub):
    """F640: every part of the subtitle (split at ' | ' / ' - ') is such a shop line."""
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
                       r"liest\s+sich\s+wie|guilty\s+pleasure|perfect\s+(?:christmas\s+)?gift|perfekte\s+geschenk)\b|^\s*\+?\s*bonus\s*:")
_ED_WORD642 = (r"(?:\d+(?:st|nd|rd|th|\.)|first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth|twentieth|[\w-]+\s+anniversary|revised|"
               r"[\w-]*anniversary|centenary|bicentenary|jubilee|dramati[sz]ed|audio|full[-\s]cast|"  # F660A: '20th-Anniversary', 'Centenary', 'Fully Dramatized Audio'
               r"updated|expanded|new|complete|definitive|special|deluxe|collector'?s|classic\s+tales|\d{4}|deutsche|german|english|"
               r"(?:ü|ue)berarbeitete|erweiterte|aktualisierte|neue|fully|completely|thoroughly)")  # F644: 'Fully Revised and Updated Edition'
_ED_RUN642 = rf"(?:the\s+)?(?:{_ED_WORD642}[\s,&]*(?:(?:and|und)\s+)?)+(?:edition|ausgabe|auflage)"
RE_EDITION_ONLY642 = re.compile(rf"(?i)^\W*{_ED_RUN642}\W*$")
RE_EDITION_TAIL642 = re.compile(rf"(?i)(?:\s*[,:(]\s*|\s+[-–/]\s+|\s+(?=\d+(?:st|nd|rd|th)\s))\(?\s*{_ED_RUN642}\s*\)?\s*$"
                                r"|\s*\(\s*(?:revised|updated|expanded|unabridged|ungek(?:ü|ue)rzt|annotated|illustrated)(?:\s*(?:and|&|,)\s*(?:revised|updated|expanded|unabridged|ungek(?:ü|ue)rzt|annotated|illustrated))*\s*\)\s*$")  # F656: also "(Unabridged)" / "(Annotated)" at the end of a subtitle
_DE_FUNC642 = re.compile(r"(?i)\b(?:der|die|das|und|ein|eine|einer|mit|f(?:ü|ue)r|von|zu|zum|zur|im|ist|nicht|auf|den|dem|des|wie|band|teil|folge)\b|[äöüß]")


def en_bracket642(text, lang):
    """F642: Audible.de's English translation in square brackets at the end ('Hunters Entscheidung [Hunter's Decision]', 'Die letzten
    Menschen 1 [The Last People, Book 1]') of a GERMAN book -> the text without it, else None. Not when the bracket is German (umlaut /
    German function word: '[Kopfhörer-Hörspiel]') or carries a number the text lacks ('[Originaltonaufnahmen 1949/1952]', '[9-in-1]')."""
    if not str(lang or '').lower().startswith(('german', 'deutsch', 'ger', 'de')): return en_bracket652(text)
    m = re.match(r'^(.*\S)\s*\[([^\[\]]+)\]\s*$', str(text or '').strip())
    if not m or not re.search(r'[A-Za-z]{2}', m.group(2)) or _DE_FUNC642.search(m.group(2)) \
            or not set(re.findall(r'\d+', m.group(2))) <= set(re.findall(r'\d+', m.group(1))) or len(m.group(1).strip()) < 2 \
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
                              r"tale|page-?turner|book|memoir|debut|romcom|rom-com)\s+(?:from|by)\s+(?P<name>(?-i:[A-Z])[\w.'’-]+(?:\s+(?-i:[A-Z])[\w.'’-]+){0,3})"
                              r"(?P<auth>\s*,\s*(?:the\s+)?(?:[\w-]+\s+){0,3}?author\s+of\s+.{2,100})?\W*$")
_AD_ADJ660A = re.compile(r"(?i)\b(?:uplifting|heart-?warming|heart-?breaking|unforgettable|gripping|joyful|romantic|moving|emotional|feel-?good|cosy|cozy|"
                         r"charming|utterly|brilliant|stunning|captivating|enchanting|hilarious|thrilling|twisty|addictive|delightful|unputdownable|"
                         r"page-?turning|gritty|spellbinding|riveting|breathtaking|sweeping|poignant|dazzling|irresistible|compelling|shocking|chilling|"
                         r"heart-?stopping|explosive|epic|sizzling|steamy|swoon-?worthy|unmissable|highly\s+acclaimed|acclaimed|bestselling)\b")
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


def blurb660a(p, authors=None):
    """F660A: the line / part is a publisher blurb, award / edition / credit note (see above) - True = no subtitle."""
    p = re.sub(r'\s+', ' ', str(p or '')).strip()
    if not p: return False
    if (mq_ := RE_QUOTE_CREDIT660A.match(p)) and (len(mq_.group('q').split()) >= 4 or re.search(r'[.!?…]$', mq_.group('q')) or mq_.group('br')): return True
    if RE_BLURB660A.search(p) or RE_AWARD_PART660A.match(p): return True  # ('"A Christmas Carol" Continues' is a real subtitle: a quote of 3 words or less without end mark)
    if (m := RE_FROM_NAME660A.search(p)):
        nm, au_ = _fold651(m.group('name')), [_fold651(a) for a in authors or [] if isinstance(a, str) and _fold651(a)]
        if m.group('auth') or _AD_ADJ660A.search(m.group('adj')) or any(nm == a or nm.split()[-1] == a.split()[-1] for a in au_ if nm):
            return True
    # a part with 'Featured on' / 'as Seen on' that opens with an article is all ad copy ('The Moving Memoir from the Narrowboat Dweller Featured on …')
    if RE_SEEN_ON660A.search(p) and re.match(r'(?i)^(?:the|an?)\s', p) and _AD_ADJ660A.search(p): return True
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


def shop_cut642(sub, lang=None, authors=None):
    """F642: the subtitle without shop parts (see above) - '' when nothing of the book is left. Parts are split at ' | ' / ' · ' (Amazon /
    Audible.de keyword lines: only the first part is the subtitle; a kind word or pitch as first part makes it all shop text) and at
    ' - ' (only the kind / pitch parts go: 'Familienchaos ahoi - Roman' -> 'Familienchaos ahoi'). A plain subtitle comes back unchanged."""
    s = re.sub(r'\s+', ' ', str(sub or '')).strip()
    if not s: return sub
    if (e_ := en_bracket642(s, lang)) is not None: s = e_
    # F660A: U+2502 as a part separator; a blurb / award / edition line as the whole line, else its tail / head only
    s = re.sub(r"\s+│\s+", " | ", s)
    s = "" if blurb660a(s, authors) else blurb_cut660a(s)
    s = "" if s and blurb660a(s, authors) else s  # what is left of it may be one itself ('Shortlisted for the HWA Gold Crown, from the bestselling author of …')
    junk = lambda p: bool(_KIND642.match(p) or _PITCH642.search(p) or RE_SUB_JUNK640.match(p) or RE_EDITION_ONLY642.match(p) or RE_KIDS_AGE644.match(p) or RE_KIDS_AGE_EN649.match(p) or blurb660a(p, authors))
    if re.search(r'\s[|·]\s', s):
        parts = [p.strip() for p in re.split(r'\s+[|·]\s+', s) if p.strip()]
        # F652 (corpus batch 7, review300_g4 outside the sample: '7 Books | ...', '2 in 1 Buch | ...'): a bare pack count as the first part
        # is no subtitle either
        # F660A (review300_g13 N1 'romantic suspense meets dead best friend │ Spannungsgeladener Roman'): a first part all in lower case (3+ words) is a keyword line too
        s = '' if not parts or junk(parts[0]) or (len(parts) >= 2 and parts[0] == parts[0].lower() and len(parts[0].split()) >= 4 and not re.search(r'\d', parts[0])) or re.fullmatch(r'(?i)\W*\d{1,3}\s*(?:-?\s*in\s*-?\s*1\s*)?(?:books?|b(?:ü|ue)cher|buch|b(?:ä|ae)nde|teile|folgen)\W*', parts[0]) else parts[0]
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
        if len(dd_) < len(parts): s = ' - '.join(dd_)
    s = re.sub(r'\s*\(\s*(?:roman|novel)\s*\)\s*$', '', s, flags=re.I).strip()
    if s and len(c_ := RE_BOXSET_BR644.sub('', s).strip()) >= 3: s = c_  # F644: "Blake Franklin's Early Cases (Box Set)" -> the name
    if s and sub_ad644(s): s = ''  # F644: the whole line is ad copy, a box-set count or a fan pitch
    if s and RE_EDITION_ONLY642.match(s): s = ''
    if s and (c_ := RE_EDITION_TAIL642.sub('', s).strip(' ,:-–')) and len(c_) >= 3: s = c_
    if s and (c_ := RE_PRESS_QUOTE655.sub('', s).strip(' ,:-–')) != s and len(c_.split()) >= 2: s = c_  # F655
    if s and (RE_BLURB658.match(s) or RE_AWARD_LINE658.match(s)): s = ''  # F658
    if s and (RE_BLURB659.match(s) or RE_BESTSELLER_TAIL659.search(s)): s = ''  # F659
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
                              r"minutes|hour|hours|stunden|year|years|jahre|jahren|plus)\.?$")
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


def noseries_name657(sub):
    """F657: the unnumbered series name of a bare '<Name> Series' subtitle ('Clean Sweep Cozy Mystery Series' -> 'Clean Sweep Cozy Mystery'):
    2-6 words, every word capitalised, no article in front, no kind line ('Cozy Mystery Series', desc_series650, 'EMP Apocalyptic Fiction
    Series') or imprint line ('New Classics Series'), no digit; else None."""
    s = re.sub(r'\s+', ' ', str(sub or '')).strip()
    m = re.fullmatch(r"(?P<n>(?:[A-Z][\w'’&.-]*\s+){1,5}[A-Z][\w'’&.-]*)\s+Series", s)
    if not m or re.match(r'(?i)(?:an?|the)\s', s) or re.search(r'\d', s) or desc_series650(s) or desc_series650(m.group('n')) \
            or _NOSER_KIND649.match(m.group('n')) or len(re.sub(r'\W', '', m.group('n'))) < 6 \
            or re.search(r'(?i)\b(?:fiction|nonfiction|non-fiction|classics|library|press|editions?|publishing)$', m.group('n')): return None  # a kind / imprint line
    return m.group('n')


def noseries_label644(sub, _br=True):
    """F644: for a book WITHOUT any series - the subtitle is a series / imprint label: returns (rest, name, number) with rest = what is
    left of the subtitle ('' when nothing), name / number = the label's series (number None for a bare label or a 'Part' split), else
    None. The name must be capitalised; a numbered label needs a kind word or ', Book N' / 'Book N' after a name.
    F649: also 'X Vol 4 of 6', 'Book N of the X Series', 'A X Collection', a series pitch after a dash and a label bracket at the end.
    F650: '<Name> N', '<Name> #N', ' - <Name> Serie' (_noser650)."""
    s = re.sub(r'\s+', ' ', str(sub or '')).strip()
    if not s: return None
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
_ROLE_WORD645 = (r'(?:series\s+)?(?:other|illustrat\w*|illustrations?|translat\w*|edited|editor|editors|introductions?|intro|foreword|foreward|afterword|preface|dramati[sz]\w*|regie\w*|'
                 r'contributor|creator|adapt\w*|cover\s+\w+|director|essays?|prologue|epilogue|übersetz\w*|übertragen\w*|herausgeb\w*|hrsg\.?|zeichn\w*|'
                 r'illustriert\w*|vorwort|nachwort|einleitung|einf(?:ü|ue)hrung|bearbeit\w*)')  # F653: 'Einführung'
# F660B (corpus batch 15 part B, review300_g12 #64 'Jerry Robbins - dramatization', B071XJ4SXH 'Thomas Wolfertz — Other Regieassistenz', g13 N7
# 'Greg LeMond - foreward', 'Irving Wardle - intro', g14 'Pia Jüngert -Übersetzer'): 'intro', the misspelt 'foreward', 'dramatization', 'Regie...' and a dash glued to the role
# F652 (corpus batch 7, review300_g4: 'Emily Dickinson - introduction MEd LPC'): mixed-case degrees too (MEd, MSc, MPhil ...)
_ROLE_TAIL645 = r'(?:\s+by)?(?:\s+(?-i:[A-Z]{2,5}|(?:[A-Z][a-z]{0,2}\.){1,3}|Ph\.?D\.?|Psy\.?D\.?|Jr\.?|Sr\.?|\(Ret\.?\)|MEd|MSc|BSc|MPhil|DPhil|EdD|MDiv|DMin|ThD))*'
# F652 (corpus batch 7, review300_g4 #267 'Zoe Heller (Foreword By)'): the role in brackets at the end, like NARR_ROLE650 for narrators
# F653 (review300_g5: 'Yuri Rasovsky - adaptation from translation'): 'from' joins two roles too
ROLE_CREDIT_RE = re.compile(r'(?:\s+[-–—]\s*(?:\S.*?\s+[-–—]\s+)?(' + _ROLE_WORD645 + r'(?:(?:\s*(?:and|&|/|,)\s*|\s+from\s+|\s+)' + _ROLE_WORD645 + r')*)'
                            + _ROLE_TAIL645 + r'|\s*\(\s*' + _ROLE_WORD645 + r'(?:\s*(?:and|&|/|,)\s*' + _ROLE_WORD645 + r')*(?:\s+by)?\s*\))\s*$', re.I)


CREDIT_PREFIX_RE = re.compile(r'^\s*(?:(?:written|read|narrated)\s+)?by\s*:\s*|^\s*(?:von|author|autor(?:in)?)\s*:\s*', re.I)
# F659 (Non-Fiction run 2026-12-12 #12 'Dr Paul Goldsmith', #16 'Dr. Elen Feuerriegel'; review300_g11 #41 'Dr. Nadine Burke Harris'): the doctor
# title in front of a full name is no part of it (2+ words must remain: 'Dr. Seuss' stays)
HONORIFIC659_RE = re.compile(r'^\s*Dr\.?\s+(?=[A-Z]\S*\s+\S)')

def is_role_credit(name): return bool(name and ROLE_CREDIT_RE.search(name))


_FOLD_EXTRA = str.maketrans({'ø': 'o', 'Ø': 'O', 'ł': 'l', 'Ł': 'L', 'ß': 'ss', 'æ': 'ae', 'Æ': 'Ae', 'œ': 'oe', 'Œ': 'Oe', 'đ': 'd', 'Đ': 'D', 'þ': 'th', 'Þ': 'Th'})  # F208: letters NFKD does not split ('Nesbø', 'Lem' with ł, 'Strauß')


def fold_accents(s):
    """'Kurmaić' -> 'Kurmaic'"""
    return "".join(c for c in unicodedata.normalize("NFKD", (s or "").translate(_FOLD_EXTRA)) if not unicodedata.combining(c))


def name_key(x):
    """Comparable person key: letters only, accents folded ('J.R.R. Tolkien' = 'JRR Tolkien'). A name in another script ('花澤香菜',
    'Иван') keeps its own characters - code loop 2026-11-30 (F96/F97): it folded to '' and matched every other such name."""
    t = str(x or '')
    return re.sub(r'[^a-z]', '', fold_accents(t).lower()) or re.sub(r'\s+', '', t).lower()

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

def distinct_works(titles):
    """How many different WORKS a set of normalized titles names: a title contained in another is the same work
    ('mistborn', 'the final empire', 'mistborn the final empire' = 1)."""
    groups = []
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


def name_relation(a, b):
    """How strongly two series names match: 'exact' (same after removing articles, generic words like
    'Series'/'Saga' and format labels like 'Light Novel') or 'similar' (spelling variant, e.g.
    'Realm'/'Realms'). A name that merely contains the other ('Dune' / 'Dune, les origines',
    'Discworld' / 'Discworld: Witches') is a sub-series and never matches."""
    if not a.key or not b.key: return None
    if a.key == b.key: return 'exact'
    # Similar: only spelling differences, same number of words (no extra word = no sub-series)
    if len(a.key.split()) == len(b.key.split()):
        # I16: the length bound first (same answers, no matcher for pairs that can never reach the ratio)
        la_, lb_ = len(a.key), len(b.key)
        if 2 * min(la_, lb_) / (la_ + lb_) < FUZZY_NAME_RATIO: return None
        sm_ = difflib.SequenceMatcher(None, a.key, b.key)
        if sm_.quick_ratio() >= FUZZY_NAME_RATIO and sm_.ratio() >= FUZZY_NAME_RATIO: return 'similar'
    return None


LOOSE_NAME_RATIO = 0.8  # names this similar (or one inside the other) merge only with interleaving book numbers


def loosely_similar(a, b):
    """'spelling' = names only loosely alike (ratio >= 0.8), 'contained' = all words of one inside the other (a sub-series like
    'Discworld: Witches' / 'Discworld' - normally never merged), None = not similar."""
    if not a.key or not b.key: return None
    wa, wb = set(a.key.split()), set(b.key.split())
    # improvement 2026-12-01 (I7): 218 000 pairs per series task - real_quick_ratio / quick_ratio are upper bounds of ratio(), so a pair
    # below the threshold there can never reach it: the same answers, the expensive ratio() only for the few close pairs (12 s of 36 s)
    la_, lb_ = len(a.key), len(b.key)
    if 2 * min(la_, lb_) / (la_ + lb_) >= LOOSE_NAME_RATIO:  # I16: = real_quick_ratio without building the matcher
        sm = difflib.SequenceMatcher(None, a.key, b.key)
        if sm.quick_ratio() >= LOOSE_NAME_RATIO and sm.ratio() >= LOOSE_NAME_RATIO: return 'spelling'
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


def series_outliers(records, decisions=None):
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
                mid = f"outlier|{lib}|{rid}|{genre_key(v)}"
                if decisions.get(mid, {}).get('action') in ('keep', 'removed') or mid in seen_mid: continue  # F359: once (umbrella + sub-series)
                seen_mid.add(mid)
                out.append({'id': mid, 'kind': 'outlier', 'lib': lib, 'key': f"{lib}_{rid}", 'item': rid, 'title': r['title'], 'series': sname,
                            'field': field, 'value': v, 'others': len(others), 'authors': r['authors'][:2]})
    return sorted(out, key=lambda x: (x['series'].lower(), x['title'].lower()))


def foreign_series_books(records, decisions=None):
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

def merge_check(group, cand, decisions=None):
    """Can 'cand' be merged into 'group' (list of Series, first = target)? Returns (ok, relation, reason).
    Your decisions from the web UI (merge / keep separate / undone) win over the rules."""
    target = group[0]
    rel = name_relation(target, cand)
    dec = (decisions or {}).get(merge_id('series', getattr(cand, 'lib', ''), cand.name, target.name), {}).get('action')
    # F341 (parallel review round 9): your decisions against ANY series of the group - a decision names the target of its day, which can be a
    # member now (a bigger series appeared): 'The Foo' kept apart from 'Foo' was merged with it into 'Foo Saga'
    lib_ = getattr(cand, 'lib', '')
    if dec in ('keep', 'undone') or any(kept_apart(decisions, 'series', lib_, cand.name, g.name) for g in group):
        return False, rel or 'manual', 'kept separate (your decision)'
    # F207 (parallel review round 2): a 'merge' decision saved the other way round (the bigger series swapped since) counts too
    if dec == 'merge' or any((decisions or {}).get(merge_id('series', lib_, x, y), {}).get('action') == 'merge'
                             for g in group for x, y in ((cand.name, g.name), (g.name, cand.name))):
        return True, 'your decision', 'ok'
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


def collect_records(ctx):
    """Load every book of the configured libraries with full metadata (ABS only)."""
    sess, url = ctx['session'], ctx['abs_url']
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
            media = d.get('media') or {}
            md = media.get('metadata') or {}
            if d.get('mediaType', 'book') != 'book': continue
            raw_tags = (d.get('tags') or []) + (media.get('tags') or []) + (md.get('tags') or [])
            records.append({
                'id': d['id'], 'lib': lib, 'title': md.get('title') or '?', 'path': d.get('relPath') or '',
                'authors': [a.get('name') if isinstance(a, dict) else a for a in (md.get('authors') or []) if a],
                'narrators': md.get('narrators') or [], 'asin': md.get('asin'), 'isbn': md.get('isbn'), 'publisher': md.get('publisher'), 'year': md.get('publishedYear'), 'subtitle': md.get('subtitle'),
                'series': [{'name': s.get('name'), 'sequence': s.get('sequence')} for s in (md.get('series') or []) if s.get('name')],
                'media_tags': list(media.get('tags') or []), 'tags': expand_locks({t.strip() for t in raw_tags if isinstance(t, str)}),
                'description': md.get('description') or '', 'language': md.get('language'), 'genres': md.get('genres') or [],
                'cover': media.get('coverPath'), 'duration': media.get('duration'), 'added': d.get('addedAt'),
            })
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


def find_merges(records, decisions=None, preferred_names=None):
    """Returns (merges, rejected). merges: list of dicts {lib, target, members:[Series], evidence}.
    preferred_names: exact series titles used by Audible; if exactly one name of a merge group is one of them, it becomes the target
    (instead of simply the largest group's name)."""
    merges, rejected = [], []
    by_lib = defaultdict(dict)
    for r in records:
        for s in r['series']:
            ser = by_lib[r['lib']].setdefault(s['name'], Series(s['name']))
            ser.lib = r['lib']
            ser.entries.append((r, s.get('sequence')))
    for lib, series_map in by_lib.items():
        # Largest series first: they become merge targets ("the series that had more entries")
        ordered = sorted(series_map.values(), key=lambda s: (-len(s.entries), s.name.lower()))
        groups = []  # list of [target, member, member ...]
        for ser in ordered:
            fits, related = [], []
            for g in groups:
                ok, rel, reason = merge_check(g, ser, decisions)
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
                hits = [s for s in g if s.name in (preferred_names or ())]
                if len(hits) == 1 and hits[0] is not g[0]:  # Audible's own name wins
                    _make_target(g, hits[0])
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
        tgt = m['target']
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
            if abs_update(r['id'], f"{r['lib']}_{rid}", r['title'], {'series': first}, {'series': r['series']}, 'series_merge',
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
            if abs_update(r['id'], key, r['title'], updates, {'series': r['series']}, 'series_merge',
                          tags=new_tags, old_tags=r['media_tags'] if new_tags is not None else None,
                          extra={'merge_id': mid} if mid else None):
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

def find_author_fixes(records, decisions=None, links=None, role_names=(), initials=False):
    """Spelling variants of the same author ('R. A. Salvatore' / 'R.A. Salvatore'): a spelling with accents wins over the same name
    without them, otherwise the spelling used by more books (tie: alphabetical). Returns ({variant: canonical}, counts, review list).
    Uncertain pairs ('J. Smith' / 'John Smith') go to the review list; your decisions win."""
    decisions = decisions or {}
    count = defaultdict(lambda: defaultdict(int))
    for r in records:
        for a in r['authors']: count[author_key(a)][a] += 1
    fixes = {}
    # a credit word glued to the name ('By: Anthony J. Melchiorri', 2026-11-25 from an outside ABS match): the name without it
    for key, spellings in count.items():
        for sp in spellings:
            bare = CREDIT_PREFIX_RE.sub('', sp).strip()
            # F659b (regress merge batches 10/11 'Dr Tom Smith'): NOT here - this is the library-wide author rename; dropping 'Dr' from
            # existing library authors is a library change that needs the user's OK. HONORIFIC659_RE stays for a later new-book-only use.
            if bare != sp and len(bare.split()) >= 2 and not kept_apart(decisions, 'author', '', sp, bare):
                fixes[sp] = bare
    for key, spellings in count.items():
        if len(spellings) < 2: continue
        # the spelling WITH accents wins over the accent-less one ('Gablé' over 'Gable': the accent is information), then the most used one
        # F659 (review300_g11 #50, 'TheFirstDefier' -> 'Thefirstdefier'): a CamelCase pen name wins over its flattened case-only twin
        # ('Thefirstdefier' = the same word with the inner capitals lost) - the capitals are information like accents
        flat_ = lambda sp: not re.search(r'[a-z][A-Z]', sp) and any(o_ != sp and o_.lower() == sp.lower() and re.search(r'[a-z][A-Z]', o_) and sum(c.isupper() for c in o_) > sum(c.isupper() for c in sp)
                               for o_ in spellings)
        canon = sorted(spellings.items(), key=lambda x: (0 if fold_accents(x[0]) != x[0] else 1, 1 if flat_(x[0]) else 0, -x[1], x[0]))[0][0]
        for sp in spellings:
            if sp != canon and sp not in fixes and not kept_apart(decisions, 'author', '', sp, canon):
                fixes[sp] = canon
    # Proof 1: the same Audible author record (author ASIN) was seen behind both spellings (single-author books only, see abs_ratings.note_author_links).
    by_asin = defaultdict(set)
    for name, asins in (links or {}).items():
        for a in asins: by_asin[a].add(name)
    for asin, group in by_asin.items():
        present = [n for n in group if n in {sp for sps in count.values() for sp in sps}]
        if len({author_key(n) for n in present}) < 2: continue
        canon = max(present, key=lambda n: (fold_accents(n) != n, sum(count[author_key(n)].values()) if author_key(n) in count else 0, n))
        roles = {author_key(x) for x in role_names or ()}
        for n in present:
            if not plausible_same_person(n, canon) or author_key(n) in roles or author_key(canon) in roles:
                logging.info(f"   Audible author record {asin} behind '{n}' and '{canon}', but they do not look like one person (translator?): not merged")
                continue
            if author_key(n) != author_key(canon) and n not in fixes and not kept_apart(decisions, 'author', '', n, canon):  # F206
                fixes[n] = canon
                logging.info(f"   Same Audible author record ({asin}): '{n}' -> '{canon}'")
    # Proof 3 (loop 2026-11-29: 'Michael T Anderle' on 7 and 'Michael Anderle' on 4 Animus books - all co-written, so Proof 1 never saw
    # one Audible author record): two spellings that differ only by a middle initial AND appear in the same series are one person ->
    # the spelling of more books. Never with a role name.
    if initials:
        mid_ = lambda k: ' '.join(w for i, w in enumerate(k.split()) if not (len(w) == 1 and 0 < i < len(k.split()) - 1))
        ser_ = defaultdict(set)
        for r in records:
            for a in r['authors']:
                for x in r.get('series') or []: ser_[author_key(a)].add(str((x or {}).get('name') or '').strip().lower())
        roles_ = {author_key(x) for x in role_names or ()}
        by_mid = defaultdict(list)
        for k in count:
            if len(k.split()) >= 2: by_mid[mid_(k)].append(k)
        for m_, ks in by_mid.items():
            if len(ks) < 2 or any(k in roles_ for k in ks): continue
            big = max(ks, key=lambda k: (sum(count[k].values()), k))
            canon = max(count[big], key=count[big].get)
            for k in ks:
                if k == big or not (ser_[k] & ser_[big]) - {''}: continue
                for sp in count[k]:
                    if sp not in fixes and not kept_apart(decisions, 'author', '', sp, canon):  # F206
                        fixes[sp] = canon; logging.info(f"   Middle initial, same series: '{sp}' -> '{canon}'")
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
                if any(tkey(rb['title']) == tkey(ra['title']) and set(rb.get('narrators') or []) & set(ra.get('narrators') or []) for rb in by_author[b]):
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
    if not case_only or ctx['dry_run'] or not ctx.get('session'): return set()  # test run: the per-book plan shows it as before
    done = set()
    for lib in ctx.get('library_ids') or []:
        try: lst = ctx['session'].get(f"{ctx['abs_url']}/api/libraries/{lib}/authors", timeout=60).json().get('authors') or []
        except Exception as e:
            logging.warning(f"   Author list of {lib} not loaded: {e}"); continue
        for a in lst:
            if a.get('name') in case_only:
                try:
                    r = ctx['session'].patch(f"{ctx['abs_url']}/api/authors/{a['id']}", json={'name': case_only[a['name']]}, timeout=60)
                    if r.ok: done.add(a['name']); logging.info(f"   ✍️ AUTHOR entry '{a['name']}' renamed to '{case_only[a['name']]}' (only the case differed: ABS merges both)")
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


def narr_role650(name):
    """F650: a narrator name without such a role (the name unchanged when it has none or nothing would be left)."""
    s = str(name or '')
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
    'Romance': ['Liebesromane'],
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
          'Clean & Wholesome', 'Small Town & Rural', 'Asian American & Pacific Islander', 'Words, Language & Grammar', 'Arts & Entertainment',
          'Metaphysical & Visionary', 'Family', 'Bullying', 'Belletristik', 'Literatur & Belletristik', 'Mystery, Thriller & Suspense', 'Holidays', 'Modern', 'Dark', 'second chance', 'Multicultural', 'European', 'Southern',
          'Literary History & Criticism', 'Writing & Publishing', 'Politics & Government', 'Roman',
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
}
GENRE_TOP = {'Teen & Young Adult': 'Young Adult', "Children's Audiobooks": "Children's Audiobooks",
             'Jugendliche & Heranwachsende': 'Young Adult', 'Kinder-Hörbücher': "Children's Audiobooks"}  # audience roots (F424: Audible.de's too)
F626_CANON = {'roleplayinggames', 'sliceoflife'}  # F626: synonyms / spellings rebuild_genres writes in their canonical form
F626_CANON |= {genre_key(x) for x in ('Psychologie', 'Literatur des Absurden', 'Großstadtleben', 'Übernatürliches')}  # F639: audible.de leaves in English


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
                  'Health, Lifestyle & Relationships', 'Religion & Spirituality'}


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


def rebuild_genres(cur, ladders, gmax=6, extra_drop=None, hc=None):
    """See _rebuild_genres_core. F643: plus the 'nothing left' fallback (keep_dropped_genre643)."""
    res = _rebuild_genres_core(cur, ladders, gmax, extra_drop, hc)
    if not [g for g in res or [] if not (isinstance(g, str) and genre_key(g) in PLACEHOLDER_GENRES643)]:
        fb_ = keep_dropped_genre643(ladders, extra_drop)
        if fb_: return [fb_]
    return res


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
        or re.search(r"(?i)\b(?:novel|novella|romance|mystery|thriller|krimi|roman|liebesroman)\b", str(text or '')) is not None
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
    if len(nf) < 3 or len({str(l_[0]).strip() for l_ in nf}) < 2 or RE_KID_WORDS659.search(str(text or '')): return ladders
    return [l_ for l_ in ladders if l_ is not fic[0]]


def kids_adult660(ladders, text=''):
    """F660B (review300_g13 #280 'Ulysses' (Penguin Classics): "Children's Audiobooks > Action & Adventure" first, then five adult
    'Literature & Fiction' ladders - kept 'Children's Audiobooks'; F659's kids_xlist659 only reads adult NON-fiction majorities): ONE
    children's ladder next to 4+ adult 'Literature & Fiction' ladders (and nothing else) on a book that names no child audience is a
    cross-listing -> left out."""
    lads = [l_ for l_ in ladders or [] if l_]
    kid = [l_ for l_ in lads if GENRE_TOP.get(str(l_[0] or '').strip()) == "Children's Audiobooks"]
    adult = [l_ for l_ in lads if str(l_[0] or '').strip() == 'Literature & Fiction']  # the general fiction shelves only (library: 'Blackmist' keeps it)
    if len(kid) != 1 or 'Classics' in kid[0] or len(adult) < 4 or len(adult) + 1 != len(lads) or RE_KID_WORDS659.search(str(text or '')): return ladders
    return [l_ for l_ in ladders if l_ is not kid[0]]


def fic_rescue660(ladders):
    """F660B (corpus batch 15 part B, review300_g14 #43 'Maja & Natascha' -> 'Parenting & Families', 'Der kleine Garten am Meer' -> 'Religion &
    Spirituality', 'Arapaho Revenge' -> 'History; Americas', 'The Reading List' -> 'United States'): a book with 2+ and MORE fiction ladders than
    non-fiction ones (none of them a memoir ladder) whose genres (from its ladders alone) hold no fiction genre - its fiction leaves are themes (tags: Coming of Age, Family
    Life, Friendship) or topics ('World Literature > United States') - gets the fiction ladders only plus 'Literature & Fiction > Literary
    Fiction' (Audible's general fiction shelf). Ladders as given otherwise."""
    lads = [l_ for l_ in ladders or [] if l_]
    fic = [l_ for l_ in lads if fiction_ladder646(l_)]
    nf = [l_ for l_ in lads if not fiction_ladder646(l_)]
    if len(fic) < 2 or len(fic) <= len(nf) or any(str(l_[0] or '').strip() in GENRE_TOP for l_ in lads) \
            or any('Biographies & Memoirs' in l_ for l_ in nf): return ladders  # no audience shelf, no memoir ladder; one fiction ladder is a cross-listing
    nodes_ = lambda L: {genre_key(canonical_genre(x) or x) for l_ in L for x in l_ if str(x or '').strip()}
    topic_ = {genre_key(canonical_genre(l_[i + 1]) or l_[i + 1]) for l_ in fic for i in range(len(l_) - 1) if str(l_[i] or '').strip() in TOPIC_PARENTS}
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


def _rebuild_genres_core(cur, ladders, gmax=6, extra_drop=None, hc=None):
    """The book's genres from a VERIFIED Audible product: Audible's main genres (others go - 'Science Fiction' on a fantasy book came
    from old data), Audible's specific genres with context, then the existing specific genres (LitRPG, Dark Fantasy, Light Novel ... from
    earlier sources, the series fill or Hardcover). Generic ones (Adventure, Epic ...) only when Audible itself gives them. Themes are
    no genres. Idempotent: rebuild_genres(rebuild_genres(x)) == rebuild_genres(x) (no ping-pong with the series task)."""
    ladders = memoir_majority650(ladders)  # F650
    ladders = comedy_memoir658(ladders)  # F658
    # F421: LitRPG / Light Novel from Hardcover's votes ('gv' keeps them) join first - a LitRPG book then judges Audible's 'Science Fiction >
    # Cyberpunk' as the stand-in it is; a genre you removed (extra_drop) never comes back
    hint_ = [g for g in genre_hints(hc=hc, ladders=ladders, cur=cur)
             if genre_key(g) not in {genre_key(x) for x in cur or [] if isinstance(x, str)} | {str(x).lower() for x in extra_drop or ()}]
    if hint_: cur = hint_ + list(cur or [])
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
    if 'fantasy' not in fm and 'sciencefiction' not in fm and any(genre_key(g) in FANTASY_SUBGENRES for g in spec + keep):
        out.append('Fantasy'); fm = fm | {'fantasy'}  # F252 (parallel review round 4): ok() saw no Fantasy yet - 'Space Opera' went one pass later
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
    res = light_novel_rule(res)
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


HCFIX_PREFIX = 'hcfix|'  # F476: genre_series_drops entry of a book whose only Audible genre F464 replaced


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
    for r in records:
        for x in r['series']:
            if x.get('name') and not RE_PUB_COLLECTION659.match(str(x['name'])): by_series[(r['lib'], series_key(x['name']))].append(r)
    changed, orig = 0, {id(r): list(r['genres']) if isinstance(r.get('genres'), list) else None for r in records}
    lads_all = ctx.get('genre_ladders') or {}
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
    for k_, v_ in hcfix_.items(): sdrops.setdefault(k_, set()).update(str(x).lower() for x in v_)

    def series_check():
        """returns True when it removed something (re-run after each fill round: a book that just got 'LitRPG' from its series judges
        its 'Science Fiction > Post-Apocalyptic' as a LitRPG stand-in now - Saviors needed a second run before)"""
        moved_ = False
        for grp in by_series.values():
            grp = list({id(o): o for o in grp}.values())
            if len(grp) < 3: continue
            for big, subs in (('fantasy', FANTASY_SUBGENRES), ('sciencefiction', SF_SUBGENRES)):
                for r in grp:
                    if not isinstance(r.get('genres'), list) or r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'}: continue
                    if key_(r) not in lads_all: continue  # 2026-11-17: Audible's ladders of this book unknown -> nothing removed (partial runs flipped books)
                    # only volumes Audible files under Fantasy or Science Fiction at all count (German Eragon: only the umbrella category)
                    oth = [lads_all[key_(o)] for o in grp if o is not r and key_(o) in lads_all
                           and (big_named(lads_all[key_(o)], 'fantasy') or big_named(lads_all[key_(o)], 'sciencefiction'))]
                    lit_ = 'litrpg' in {genre_key(g) for g in r['genres'] if isinstance(g, str)}
                    if len(oth) < 2 or sum(1 for l in oth if big_named(l, big)) / len(oth) > 1 / 3 or big_evidence(lads_all.get(key_(r)), big, lit_): continue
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
                            if other_big in {genre_key(g) for g in rebuild_genres(new_, lads_all[key_(r)], gmax, drop_, (ctx.get('genre_hc') or {}).get(key_(r)))
                                             if isinstance(g, str)}:
                                sdrops[key_(r)] = drop_
                                if new_ != r['genres']: r['genres'] = new_; moved_ = True
                        continue
                    sdrops.setdefault(key_(r), set()).update({big} | subs)
                    new_ = [g for g in r['genres'] if not (isinstance(g, str) and genre_key(g) in sdrops[key_(r)])]
                    if new_ and new_ != r['genres']: r['genres'] = new_; moved_ = True  # never leave a book without any genre
        # 'Classics' from old data that the series does not share (the LitRPG Castle of the Noobs): gone when Audible does not name it for
        # this book and at most a third of the other volumes with real genres have it (only ever removes - cannot flip)
        for grp in by_series.values():
            grp = list({id(o): o for o in grp}.values())
            if len(grp) < 3: continue
            for r in grp:
                if not isinstance(r.get('genres'), list) or r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'}: continue
                if key_(r) not in lads_all: continue  # 2026-11-17: unknown whether Audible names 'Classics' for it -> kept
                oth = [o for o in grp if o is not r and isinstance(o.get('genres'), list)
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
        return moved_

    series_check()

    def fill_one(r):
        """2) up to GENRE_MAX from the genres most other volumes of the series have."""
        if not isinstance(r.get('genres'), list) or len(r['genres']) >= gmax or r['tags'] & {'lock_genres', 'lock_all', 'lock_metadata'}: return False
        sib = {id(o): o for x in r['series'] if x.get('name') for o in by_series[(r['lib'], series_key(x['name']))] if o is not r}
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
            add.append(names[k]); have.add(k); has_main = has_main or k in MAIN_GENRES
        if not add: return False
        new_ = r['genres'] + add
        if need == 1: new_ = [g for g in new_ if not (isinstance(g, str) and canonical_genre(g) is None)]  # umbrella goes once real genres are there
        # F643 (Capri 2.5: 'Audiobook' + the series' Romance): a placeholder goes once real genres are there (the genre cleanup runs before this step)
        new_ = [g for g in new_ if not (isinstance(g, str) and genre_key(g) in PLACEHOLDER_GENRES643)] or new_
        if {'epic', 'epicfantasy'} <= {genre_key(g) for g in new_ if isinstance(g, str)}: new_ = [g for g in new_ if not (isinstance(g, str) and genre_key(g) == 'epic')]
        r['genres'] = new_
        return True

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
            new_ = rebuild_genres(r['genres'], lads_all[k_], gmax, sdrops.get(k_), hc_)
            if drops is not None:
                dr_ = genres_from_audible(lads_all[k_], new_, hc_)[2]
                if dr_: drops[k_] = sorted(set(drops.get(k_) or ()) | dr_)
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
        if o is not None and r['genres'] != o and r['genres'] and sorted(map(str, r['genres'])) != sorted(map(str, o)) and abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'genres': r['genres']}, {'genres': o}, 'genre_series'):  # F362: not for the order alone
            changed += 1
            add_l, gone_l = [g for g in r['genres'] if g not in o], [g for g in o if g not in r['genres']]
            logging.info(f"   🏷️ GENRES{' (DRY_RUN)' if dry else ''}: '{r['title']}': {' '.join(['+' + g for g in add_l] + ['-' + g for g in gone_l])} (series / Audible check)")
    return changed


# F646 (corpus review 2026-12-11: Sword of Destiny got 'Polish literature' from its library siblings via the series fill): '<origin>
# literature' (Polish, British, Asian, Swedish ... - a file tag / old ABS match) says where a book comes from, not what it is - like the
# '-' entries German / Japanese literature. Kinds stay: Classic, Juvenile, Erotic, Children's literature.
ORIGIN_LIT646 = re.compile(r"(?i)^\s*(?!(?:classic|classical|juvenile|erotic|children)\b)[^\W\d_][\w-]*\s+literat(?:ure|ur)\s*$")


def canonical_genre(g):
    """One name for a genre ('Humor' / 'comedy' -> 'Humorous', 'Action & Adventure' -> 'Adventure'); None = no genre ('adult', umbrella
    categories like 'Science Fiction & Fantasy', themes - see theme_tag)."""
    k = genre_key(g)
    if k in _THEME_KEYS: return None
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


def strip_series_format(name):
    """'Spice and Wolf (Light Novel)' / 'How a Realist Hero Rebuilt the Kingdom Light Novel' / 'The Sword of Shannara (Unabridged)' ->
    the name without the format label (user 2026-11-15: '(Light Novel)' out of series names too)."""
    n = re.sub(r'(?i)\s*\((?:light\s*novels?|unabridged|ungek(?:ü|ue)rzt)\)', '', name or '')  # F179: '(Abridged)' is an edition (VARIANT_MARKERS) - it stays
    n = re.sub(r'(?i)\s+light\s*novels?\s*$', '', n)
    n = RE_MARKET_EDITION643.sub('', n)  # F643: Audible.de's 'Gabriel Allon (German Edition)' = the series 'Gabriel Allon'
    n = strip_marketing_tail(n)  # F127: 'The Ten Realms: A Military Portal Fantasy LitRPG Series' -> 'The Ten Realms'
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
        if new != r['series'] and abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'series': new}, {'series': r['series']}, 'series_spelling'):
            changed += 1
            logging.info(f"   📚 SERIES{' (DRY_RUN)' if dry else ''}: '{r['title']}': spelling {[(x['name'], x.get('sequence')) for x in r['series']]} -> {[(x['name'], x.get('sequence')) for x in new]}")
            r['series'] = new
    return changed


def shared_descriptions(ctx, records):
    """Keys whose description text (without the rating block) another library book of another ASIN has too - the per-book step then
    takes this recording's Audible summary (description loop 2026-11-15: Dragon Heart 1 = 4, Pendulum of Fate 1 = 2)."""
    def body(d):
        d = re.sub(r'(?s)─── .*? ───.*?─{6,}(?:<br\s*/?>)?', '', d or '')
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
        t = sn(re.sub(r'(?s)─── .*? ───.*?─{6,}(?:<br\s*/?>)?', '', r.get('description') or ''))
        return bool(a) and len(t) >= 60 and t[:300] == a[:300]
    keys = sorted(f"{r['lib']}_{r['id']}" for lst in groups.values() if len({r.get('asin') for r in lst}) > 1 for r in lst if not own_(r))
    if ctx.get('shared_desc_file') and not ctx['dry_run']: _save(ctx['shared_desc_file'], keys)
    if keys: logging.info(f"   📝 Descriptions shared by several books: {len(keys)} (each takes its own Audible summary in the next run)")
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


def normalize_genres(ctx, records):
    """Genre hygiene (audit 2026-11-09: 659 genres, 128 books with the same genre twice in another spelling): spellings of one genre
    become the library's most used spelling, a genre listed twice in one book once; number-only genres (timestamps like
    '1750488324482') and genres in a non-Latin script on English/German books are removed. Order kept, lock_genres respected."""
    from collections import Counter
    abs_update, dry = ctx['abs_update'], ctx['dry_run']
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
    props = []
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
                if genre_key(g) == 'history' and not history_ok646(_lads646(r)): continue  # F646: only on books Audible files under History
            k = genre_key(g) if isinstance(g, str) else ''
            if not k or k.isdigit() or k in seen or (en_de and not is_latin(g)): continue
            g_ = _GENRE_SYN_KEYS.get(k) or best.get(k, g.strip())
            if isinstance(g_, str) and g_[:1].islower() and g_.isascii(): g_ = ' '.join(w[:1].upper() + w[1:] for w in g_.split(' '))  # 'speculative fiction'
            seen.add(k); out.append(g_)
        out = light_novel_rule(out)  # 2026-11-16: no Manga / Graphic Novel next to Light Novel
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
            aud_g = {genre_key(x) for x in ctx.get('audible_genres') or ()}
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
        props.append((r, out))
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
        if out and out != r['genres']:
            if abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'genres': out}, {'genres': r['genres']}, 'genre_cleanup'):
                changed += 1
                gone = [g for g in r['genres'] if g not in out]
                logging.info(f"   🏷️ GENRES{' (DRY_RUN)' if dry else ''}: '{r['title']}': {', '.join(map(str, gone))} -> {len(out)} genres")
                r['genres'] = out  # the series fill after this step works on the cleaned list
    return changed


RATING_TAGS = (4.5, 4.7, 4.9)  # Audible overall rating tags (at least 50 ratings; user 2026-11-15: 4.9 instead of 4.8)
HC_RATING_TAGS = (4.0, 4.2, 4.4)  # Hardcover rating tags (user 2026-11-15; at least 50 ratings like Audible)
FULL_CAST_RE = re.compile(r'(?i)full[\s-]*cast|dramati[sz](?:ed|ation)|audio\s*drama|radio\s*drama|h(?:ö|oe)rspiel|graphic\s*audio')


def manage_tags(ctx, records):
    """Tags (user 2026-11-15): genre copies go (ABS put Audible's categories into the tags - filter by genre instead), themes that are
    no genres come in as English tags ('Dragons', 'Magic'), 'Full Cast' only for a real full cast (marked as full cast / dramatized /
    Hörspiel / GraphicAudio, or 5+ narrators - two narrators are no full cast). lock_* tags and the user's own tags stay; 'Audible 4.5+'
    is set per book (ratings)."""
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
        if r['tags'] & {'lock_all', 'lock_metadata', 'lock_tags'}: continue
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
        fc = bool(FULL_CAST_RE.search(marker)) or len({unicodedata.normalize('NFC', n).strip().lower() for n in r['narrators'] if n and n.strip()}) >= 5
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
                        r"adaptation|verfilmung))|(?<=on\s)netflix|(?<=now\s)netflix|(?<=auf\s)netflix|(?<=bei\s)netflix|prime original|now a major|sensation|instant (?:sunday|new york)|"
                        r"sunday times|new york times|meets the|prepare for|gripping|charming|heart-warming|riotous|"
                        r"explosive new|new novel in the)\b|^\W*(?:(?:the|an?)\s+)?groundbreaking\b")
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


def clean_series_label_subtitle(sub, series, lang=None):
    """A subtitle that only names the book's own series and number goes ('Defiance of the Fall, Book 6' -> ''), a trailing one in
    brackets too ('A LitRPG Adventure (Defiance of the Fall, Book 5)' -> 'A LitRPG Adventure'). user 2026-11-15: the series field holds
    it already. Kept: another number ('The Murderbot Diaries, Book 8' on #7; the library-wide last step drops it: F570), a sub-series the book's series do not name ('Legend of
    Drizzt: Dark Elf Trilogy, Book 3' on 'Legend of Drizzt' #3), ranges ('Book 3, 4') unless the series field holds that range (F577).
    Subtitle loop 2026-11-15, also gone: marketing lines ('An instant Sunday Times bestseller ...', 'WINNER OF THE AUDIES ...'),
    edition labels ("Collector's Edition", '5x8 Edition', 'Graphic Novel', '[Paperback]'), a format label alone ('Light Novel'), and on
    an English book a subtitle in another language ('La révolte' on Mockingjay)."""
    if not sub: return sub
    series = edition_free_series599(series)  # F599: 'Harry Potter 1' on 'Harry Potter - Gesprochen von Rufus Beck' #1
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
        if folder_nums.get((r['lib'], parts[-3].lower(), parts[-2].lower()), []).count(m.group(1)) != 1: continue
        new, did = [], None
        for s in r['series']:
            tot, numbered = counts.get((r['lib'], series_key(s['name'])), [0, 0])
            # only a GAP in a numbered series (an umbrella like 'The Cosmere' is unnumbered on purpose; the folder order is the user's)
            if not s.get('sequence') and series_key(s['name']) == series_key(parts[-2]) and num not in held.get((r['lib'], series_key(s['name'])), set()) \
                    and numbered >= 2 and numbered >= 0.75 * tot:
                s = dict(s, sequence=num); did = s['name']
            new.append(s)
        if did and abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'series': new}, {'series': r['series']}, 'folder_number'):
            changed += 1; held.setdefault((r['lib'], series_key(did)), set()).add(num); r['series'] = new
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
        if len(new) < len(r['series']) and abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'series': new}, {'series': r['series']}, 'duplicate_series'):
            changed += 1
            logging.info(f"   📚 SERIES{' (DRY_RUN)' if dry else ''}: '{r['title']}': one series name twice (punctuation) -> {', '.join(x['name'] for x in new)}")
            r['series'] = new
    books_of = {}
    for r in records:
        for x in r['series']: books_of.setdefault((r['lib'], words(x['name'])), []).append((r, num(x.get('sequence'))))
    drop = {}
    for (lib, kd), lst in books_of.items():
        for (lib2, kk), lst2 in books_of.items():
            if lib2 != lib or kk == kd or not kd or not kk: continue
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
            if gone and abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'series': new}, {'series': r['series']}, 'duplicate_series'):
                changed += 1
                logging.info(f"   📚 SERIES{' (DRY_RUN)' if dry else ''}: '{r['title']}': removed '{gone[0]}' (same series as '{next((x['name'] for x in new if words(x['name']) == kk), kk)}', same number)")  # F393: no StopIteration when kk itself was dropped (nested names, round 30)
                r['series'] = new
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
        gone = [x for x in r['series'] if series_key(x['name']) == fk and fk not in aud and count.get((r['lib'], fk), 0) == 1]
        keep = [x for x in r['series'] if x not in gone]
        if not gone or not any(series_key(x['name']) in aud for x in keep): continue
        if abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'series': [dict(x) for x in keep]}, {'series': r['series']}, 'folder_only_series'):
            changed += 1
            logging.info(f"   📚 SERIES{' (DRY_RUN)' if dry else ''}: '{r['title']}': removed '{gone[0]['name']}' (only from the folder name, Audible does not list it)")
            r['series'] = keep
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
            # F309 (parallel review round 6): the book holds a longer spelling of the folder series ('Unwind Dystology' #3 in folder 'Unwind')
            # and no other book of the folder holds both = the same series, not umbrella + sub-series ('Unwind' #5 was computed from it)
            w_ = lambda n_: ' '.join(re.sub(r"[^a-z0-9\s]", ' ', fold_accents((n_ or '').lower()).replace("'", '')).split())
            longer_ = [x['name'] for x in r['series'] if w_(x['name']).startswith(w_(name) + ' ')]
            if longer_ and not any(any(series_key(y['name']) == series_key(l_) for y in o['series']) for o in others for l_ in longer_): continue
            new = [dict(x) for x in r['series']] + [{'name': name, 'sequence': None}]
            if abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'series': new}, {'series': r['series']}, 'folder_series'):
                changed += 1; r['series'] = new
                logging.info(f"   📚 SERIES{' (DRY_RUN)' if dry else ''}: '{r['title']}': + '{name}' (every other book of its folder has it)")
    return changed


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
            if num(x.get('sequence')) is not None or x.get('sequence'): continue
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
        if did and abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'series': new}, {'series': r['series']}, 'subseries_number'):
            changed += 1; r['series'] = new
            logging.info(f"   🔢 NUMBER{' (DRY_RUN)' if dry else ''}: '{r['title']}': {', '.join(did)} (from its sub-series)")
    # A whole sub-series without umbrella numbers that came out AFTER every numbered book of the umbrella continues it (user 2026-11-10:
    # Kyralia Universe 1-3 = Black Magician Trilogy, then Traitor Spy 1-3 -> 4-6 even when book 1 is missing): umbrella max + sub number.
    # Only when the umbrella's whole numbers are gapless 1..N, exactly ONE such sub-series is left and every one of its books is newer.
    yr = lambda r: int(str(r.get('year'))[:4]) if re.match(r'\d{4}', str(r.get('year') or '')) else None
    by_u = {}
    for r in records:
        for x in r['series']:
            by_u.setdefault((r['lib'], series_key(x['name'])), []).append(r)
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
            if abs_update(r['id'], f"{r['lib']}_{r['id']}", r['title'], {'series': new}, {'series': r['series']}, 'subseries_number'):
                changed += 1; r['series'] = new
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


EDITOR_ROLE_RE = re.compile(r'\s+[-–—]\s+(?:editors?|edited by|herausgeb\w*|hrsg\.?)' + _ROLE_TAIL645 + r'\s*$', re.I)  # F645: 'Editor Ph.D.'
# 'Ellen Datlow - author/editor': an AUTHOR credit with a role note - never removed (audit 2026-11-28: the first version counted it as a
# role and the library task dropped the editor of 'The Best Horror of the Year 4', leaving a contributor), only the note goes (new_rule_ok)
# F434 (shadow test 2026-12-03): a book FOLDER writes '/' as '_' ('Ellen Datlow - author_editor') - the same note
# F645: 'Parthiv Shah - with' / 'Heather MD Millar - With' (Audible's 'by X with Y'): a co-writer - an author, only the note goes
AUTHOR_NOTE_RE = re.compile(r'\s+[-–—]\s+(?:authors?\s*(?:/|_|&|and|\s)\s*(?:editors?|illustrat\w*|translat\w*|narrat\w*)|with)\s*$', re.I)


def leading_editors(names):
    """F645 (corpus test 2026-12-11, Tel Aviv Noir 'Assaf Gavron - editor, Etgar Keret - editor'; The Best American Short Stories ...):
    the editor credits at the START of a credit list (before any other credit) are the edited volume's main credits - co-editors are
    equal, the second is no 'role credit behind a real author' (Unfinished Tales: Tolkien first, 'Christopher Tolkien - editor' goes).
    Returns the names without the role suffix, in order."""
    out = []
    for a in names or []:
        if not isinstance(a, str) or not a.strip(): continue
        if not EDITOR_ROLE_RE.search(a): break
        out.append(role_base(a))
    return list(dict.fromkeys(out))


# F645 (corpus test 2026-12-11): 'N.N.' (nomen nescio, German shops: 55 of 20,000 books) / 'Unknown' is no author at all; 'Various' is no
# person either - it goes when a real author remains (an anthology credited only to 'Various' keeps it)
AUTHOR_NO_NAME = frozenset({'nn', 'div', 'unknown',  # F654: 'div.' (divers, German shops) like 'N.N.'
                            'unknownauthor', 'nomennescio', 'notspecified',  # F653: 'not specified' (Collins)
                            'originalradiobroadcast', 'oldtimeradio'})  # F647: Radio Spirits' credit lines ('Burns & Allen': the only author)
AUTHOR_PLACEHOLDER = AUTHOR_NO_NAME | {'various', 'variousauthors', 'verschiedene', 'diverse', 'diverseautoren',
                                       'translator', 'translators', 'editor', 'editors', 'illustrator'}  # F652: a bare role word (Beowulf 'translator')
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


def caps_name_fix(name):
    """F645: a person's name written in capitals -> normal case ('LUKAS FRISCHGRÜN' -> 'Lukas Frischgrün', 'SEAN O'NEILL' -> "Sean
    O'Neill", 'SUSIE MCIVER' -> 'Susie McIver', 'V.C. CLINTON-BADDELEY' -> 'V.C. Clinton-Baddeley'). Only 2+ words with a word of 3+ letters,
    all Latin letters upper case; one-word names (OSHO, FUNA) and initials / Roman numerals (MN, G.F., III) stay. None = no change."""
    t = str(name or '').strip()
    w = t.split()
    if len(w) < 2 or t != t.upper() or not is_latin(t) or not any(sum(c.isalpha() for c in x) >= 3 for x in w): return None
    if sum(c.isalpha() for c in t) < 4: return None

    def seg(s):
        if len(s) <= 2 or not s.isalpha(): return s  # 'O' of O'NEILL, initials
        s = s[0] + s[1:].lower()
        return 'Mc' + s[2].upper() + s[3:] if s.startswith('Mc') and len(s) > 3 else s

    def word(x):
        letters = re.sub(r'[^A-Za-z]', '', fold_accents(x))
        if len(letters) <= 2 or '.' in x or re.fullmatch(r'[IVXL]+', letters): return x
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
def nonperson_credit(name, publisher=None, series_names=(), noasin=()):
    """F645 (corpus test 2026-12-11: 'Carol Symes; The Great Courses', 'Neville Goddard; The Neville Collection', 'Stephen Floyd; Greater
    Than a Tourist', 'K.F. Breene; von Morgen Verlag'): an author credit that is no person - (1) a placeholder ('N.N.', 'Various'),
    (2) the book's PUBLISHER spelled the same and not person-like (a self-publisher's own name 'Wolfe Locke' stays), (3) the book's SERIES
    name or its first words ('Greater Than a Tourist' on 'Greater Than a Tourist United States', 'Die drei !!!'), not person-like and of
    2+ words ('Loriot' on the series 'Loriot' is Loriot).
    The caller acts only when a real author remains."""
    k = name_key(name)
    if not k: return False
    if k in AUTHOR_PLACEHOLDER: return True
    if _DEGREE650.fullmatch(str(name).strip()): return True  # F650: 'MA', 'PhD' alone
    # F651 (corpus batch 6, review300_g3 #58 'Erin Hunter; Warrior Cats'): EXACTLY the book's own series name, credited without an Audible
    # author page (no ASIN) - a series name that looks like a person ('Warrior Cats') is no author either; 2+ words like below
    if noasin and name_key(name) in {name_key(x) for x in noasin} and ' ' in str(name).strip() \
            and any(plain_key(name) == plain_key(s_) for s_ in series_names or [] if s_): return True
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


def remove_role_credits(ctx, records, known_roles=()):
    """Only real authors in the author field: role credits ('X - illustrator', 'Y - translator', 'Z - Übersetzer', ...) are removed
    when at least one real author remains. A plain name counts as a role credit when it was seen WITH a role suffix somewhere
    (this library or Audible, e.g. 'Kurone Mishima - illustrator') AND it is nowhere the first author of a book. lock_authors respected."""
    abs_update, dry = ctx['abs_update'], ctx['dry_run']
    roles = {author_key(role_base(a)) for r in records for a in r['authors'] if is_role_credit(a)} | {author_key(n) for n in known_roles}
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
        drop = [a for i, a in enumerate(r['authors']) if is_role_credit(a) or (i > 0 and author_key(a) in roles and author_key(a) not in first)]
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
                dup_rec.append({'titles': [a_['title'], b_['title']], 'seconds': int(a_['duration']), 'asins': [a_['asin'], b_['asin']]})

    # Author spelling variants across the library
    variants = defaultdict(set)
    for r in records:
        for a in r['authors']: variants[author_key(a)].add(a)
    author_var = [sorted(v) for v in variants.values() if len(v) > 1]

    def missing(pred): return sorted(r['title'] for r in records if pred(r) and 'lock_all' not in r['tags'])
    no_desc_re = re.compile(r'(?s)(?:⭐|─{3,})\s*(?:Ratings|Bewertungen)\b.*?<br\s*/?>\s*(?:⭐|─{3,})(?=\s*(?:<|$))')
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
            'description': missing(lambda r: not re.sub(r'<[^>]+>|\s', '', no_desc_re.sub('', r['description']))),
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
    ctx['decisions'] = _load(ctx.get('decisions_file'))
    dec_start_ = json.loads(json.dumps(ctx['decisions']))  # F112: what the file held when the task started
    ctx['merge_history'] = _load(ctx.get('merges_file'))
    merges, rejected = find_merges(records, ctx['decisions'], ctx.get('audible_series_names'))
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
            try:
                _write_atomic(ctx['aliases_file'], json.dumps(ctx['aliases'], indent=2, ensure_ascii=False))
            except OSError as e: logging.error(f"   Could not write series aliases: {e}")
    if not ctx['dry_run']: write_series_index(ctx, records, merges if ctx['merge'] else [])  # F359: a test run's planned renames are no index
    fixes, author_review = {}, []
    if ctx.get('author_normalize'):
        fixes, count, author_review = find_author_fixes(records, ctx['decisions'], ctx.get('author_links'), ctx.get('role_names') or (),
                                                        initials=bool(ctx.get('new_rules_library')))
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
        ctx['folder_series'] = fill_folder_series(ctx, records)
        ctx['folder_numbers'] = fill_folder_numbers(ctx, records)
        ctx['subseries_numbers'] = fill_from_subseries(ctx, records)
        ctx['shared_titles'] = number_shared_titles(ctx, records)
        ctx['series_titles'] = harmonize_series_titles(ctx, records)
    ctx['narrators_split'] = split_joined_narrators(ctx, records)
    ctx['shared_desc'] = len(shared_descriptions(ctx, records))
    if ctx.get('genre_cleanup'):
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
    other_review = foreign_series_books(records, ctx['decisions'])
    outlier_review = series_outliers(records, ctx['decisions'])  # F128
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
