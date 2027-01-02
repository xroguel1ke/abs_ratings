"""F1280 (2026-12-24, 'White Wolf': Audible's edition is read by Sean Barrett, the file says 'Clipper Audio presents ... narrated by Christopher Kay'; 'Dragonsteel Prime': the author stood as narrator,
Kate Reading and Michael Kramer read): the import chain listens to the audiobooks that HAVE a narrator, too. run() compares its transcripts (spoken_narrators.json, see spoken_narrators.py) with the book.
judge() -> one of
  same    a heard name is, or may be a misheard form of, a narrator the book shows: nothing happens
  other   somebody else reads for certain: the narrators are replaced; when Audible's edition of the book's ASIN names neither of the heard ones, its ASIN goes in the same write (clash())
  main    F1722: the author reads the book with guests, and the book shows guests only: he comes in front of them, nobody is taken away, the ASIN stays
  asin    the shown narrator is right, but the ASIN is another reader's edition: only the ASIN goes
  review  as good as certainly somebody else, one proof is missing: review list, kind 'narrators', at most MAX_OPEN entries at a time (the rest waits)
  unsure  a cast, a similar name, an unproven name, the shown name stands in the text, Audible's edition is as long as the file, ...: counted; a line in the log when a name was understood
  none    the transcript names no reader of this book
The bar is higher than for an empty field: the credit names the book's author as well, the heard name is a narrator known to the letter (or one of this series / author), nobody it could be confused with,
no cast, the very same file (path, length +-1.5 s). What was written stands in spoken957.json with 'o' (the old names) and 'x' (the refuted ASIN): spoken_narrators.guard() keeps both from coming back.
A transcript is judged once (spoken1280.json {'seen': {library_item: [print of transcript and book, verdict, when]}, 'stop' / 'later': {library_item: [print, when]}}), again when it or the book's title / author /
narrator / ASIN is another one. Brake: more than SHARE of the books judged within WINDOW (at least MIN_STOP) would be replaced -> none of them is, one warning. Nobody has to release them: they are judged again
once a day and written when, among all books judged so far, the replaced ones are no more than SHARE (a run with BRAKE=false writes them at once). Never more than MAX_DAY within WINDOW (brake.py holds a rule at 40).
Journal source: SOURCE."""
import logging, os, re, time, zlib
from datetime import datetime, timezone

import proven_editions as PE
import spoken_narrators as SN

STATE_FILE, SOURCE, KIND, RULES = 'spoken1280.json', 'spoken_narrator1280', 'narrators', 6  # 2: F1722, 3: F2787, 4: F3340, 5: F3349, 6: F3385, every transcript is judged once more
SHARE, MIN_STOP, WINDOW, SAME_S = 0.04, 5, 86400, 1.5
MAX_DAY, MAX_OPEN = 30, 5  # books written in a day; open entries on the review list
OWN_ASK = 15  # F3403: questions a run may ask for the books whose recording contradicts the reader shown, and for the books of a quick run (a new import is decided in its first one); the rest shares SN.MAX_ASK
# another length = another recording: 117 of 4,807 books here whose reader is Audible's differ by more than 5 min and 1 %, 69 by more than 2 %, 42 by more than 3 % (other speed, other intros)
OTHER_S, OTHER_SHARE, HOUSE_S = 300, 0.03, 180  # HOUSE_S: beside a maker and a year of its own; above the 2 min (+ rounding) within which spoken_narrators.mark() takes a file for the same one
# one reader under several names, as the makers' own credits have them: never 'somebody else'
PSEUDONYMS = [{'nadiamay', 'wandamccaddon', 'donadapeters'}, {'grovergardner', 'tomparker', 'alexanderadams'}, {'fredericdavidson', 'frederickdavidson', 'davidcase'}, {'simonvance', 'robertwhitfield', 'richardmatthews'},
              {'ralphcosham', 'geoffreyhoward'}, {'katefleming', 'annafields'}, {'seanpratt', 'lloydjames'}, {'bernadettedunne', 'susanomalley'}, {'katereading', 'jennifermendenhall'}]
READERS = {n: min(g) for g in PSEUDONYMS for n in g}  # F2318: every working name -> the one that stands for the person when names are compared (abs_ratings.narr_keys)
CAST = 3  # so many shown (or listed by Audible) names are a cast: one voice of it may be the one that is named
OWNER = ('locked', 'you gave this ASIN', 'you set this value', 'you undid a change here')  # your decision: not even a question
def yours(A, j): return bool(A.RE_YOURS981.match(str((j or {}).get('source') or '')))  # one reading for all modules: 'applied:book-...' is your click, 'applied:<date>-<time>' a test run of the tool, its values are the tool's


# F3342: the ASINs of 11 books that a repair of OURS set on 2026-11-25 through overrides.json (note of that day; the backup of the file taken 14 s earlier has none of them): the journal calls them 'manual', but nobody chose them. This one run, to the letter; every other 'manual' value is the owner's
REPAIR3342 = '20261125-203335'
RE_BY = re.compile(r'(?i)[\s,]*(?:(?:written|geschrieben)\s+)?\b(?:by|von)\s')
RE_PRESENTS = re.compile(r"(?:^|[.!?]\s+)\W*((?:(?:[A-Z0-9][\w.&'’-]*|and|of|on)\s+){1,6})(?:presents?|präsentiert)\b")
RE_MADE = re.compile(r"(?i)\bcopyright(?:ed)?\D{0,15}((?:19|20)\d\d)(?=(?:\s*,?\s*(?:by\s+)?(?-i:([A-Z][^,;:]{2,40})))?)")  # looked at, not taken: the next one may begin within these letters
HOUSE_WORDS = set('the and of on audio audios audiobook audiobooks book books publishing publisher publishers publications production productions studio studios media entertainment limited ltd llc inc group house press recorded recording '
                  'recordings uk us digital this is verlag hörbuch horbuch'.split())


def names_of(m): return [n.strip() for n in (m['narrators'] if m.get('narrators') else str(m.get('narratorName') or '').split(', ')) if isinstance(n, str) and n.strip()]


def person_keys(A, n):
    k = ''.join(SN.parts(A, n)); return next((g for g in PSEUDONYMS if k in g or any(min(len(k), len(p)) >= 8 and SN.ratio(k, p) >= 0.8 for p in g)), None)  # also misheard ('Wanda McKadden')


def one(A, a, b): return bool((g := person_keys(A, a)) and g is person_keys(A, b)) or A.name_key(a) == A.name_key(b) or A.same_person_name(a, b) or A.narr_same691(a, [b])  # one person as written, no hearing involved ('Lauren Ambrose' is not the author 'Nita Prose')


def alike(A, a, b):
    """2 = the same person, also misheard ('lies of Ross' / 'Liza Ross', 'John Gwynd' / 'John Gwynne'); 1 = may be; 0 = surely two people."""
    if one(A, a, b): return 2
    x, y = ([w for w in SN.parts(A, SN.RE_JR.sub('', n)) if len(w) > 1] for n in (a, b))
    if not x or not y: return 1  # another script, initials only
    j, k = ''.join(x), ''.join(y); r, s, last = SN.ratio(j, k), lambda w: SN.sound(A, w), SN.ratio(x[-1], y[-1])
    if len(s(x[-1])) >= 2 and s(x[-1]) == s(y[-1]) or last >= 0.6 or r >= 0.7 or min(len(s(j)), len(s(k))) >= 4 and SN.ratio(s(j), s(k)) >= 0.75: return 2
    first = SN.ratio(x[0], y[0]) >= 0.75; bone = lambda w: s(w).strip('0').replace('m', 'n')  # short names: 'Juhm Llea' / 'John Lee', 'Cyle Daed' / 'Kyle Tait'
    return int(r >= 0.55 or bone(x[-1]) == bone(y[-1]) and (bone(x[0]) == bone(y[0]) or SN.ratio(x[0], y[0]) >= 0.4) or first and last >= 0.4 or any(SN.ratio(p, q) >= 0.8 for i, p in enumerate(x) for l, q in enumerate(y) if min(len(p), len(q)) >= 4 and (i, l) != (0, 0)))


def rival(A, a, b):
    """Another known reader the recogniser could have meant ('Simon Vants' exists, 'Simon Vance' as well)."""
    x, y = SN.parts(A, a), SN.parts(A, b); return SN.misheard(A, a, b) or bool(x and y) and SN.ratio(x[0], y[0]) >= 0.8 and SN.ratio(x[-1], y[-1]) >= 0.6


def nearest(A, xs, ys): return max((alike(A, a, b) for a in xs for b in ys), default=0)


def in_text(A, e, name):
    """The recogniser wrote this name somewhere in the transcript (its last name to the letter, or the whole name roughly)."""
    p = SN.parts(A, name); k = ''.join(p)
    if not p: return True
    for f in ('intro', 'credits'):
        w = [''.join(SN.parts(A, x)) if x[:1].isupper() else '' for x in re.split(r'[\s-]+', re.sub(r"['’]s\b", '', e[f]))]
        if len(p[-1]) >= 4 and p[-1] in w or any(all(g := w[i:i + n]) and len(g) == n and SN.ratio(''.join(g), k) >= 0.78 for n in {max(1, len(p) - 1), len(p), len(p) + 1} for i in range(len(w))): return True
    return False


def credited(A, e, title, authors, series, heard, others=()):
    """-> (the parts of the transcript with a credit of these names, those where the book's author is named beside it)."""
    said, signed = set(), set(); h = [x.lower() for x in heard]; by = lambda t: any(SN.by_author(A, t[x.start():], authors) is not None for x in RE_BY.finditer(t))
    for f in ('intro', 'credits'):
        text = SN.settled(A, e[f], title, series)
        for m in SN.RE_CREDIT.finditer(text):
            if not text[m.end():].lower().startswith(tuple(h)): continue
            said.add(f)
            if by(text[max(0, m.start() - 300):m.start()]) or not text[:m.start()].strip(' .,') and by(text[m.end():m.end() + 300]): signed.add(f)
    if not said and (n := SN.i_am2787(A, e, title, authors, series, others)) and n[0].lower() in h: said.add(n[1]); signed.add(n[1])  # F2787: it holds the author already
    if not signed and (n := SN.twice2788(A, e, title, authors, series, others)) and {x.lower() for x in n} == set(h): return {'intro', 'credits'}, {'intro', 'credits'}  # F2788: the author is only misheard
    return said, signed


def other_house(A, e, authors, houses, release):
    """The recording names its maker and its year, and both are not those of Audible's edition ('Clipper Audio presents ...', 'copyrighted 2003 by W.F. Howes'; Orion 2017)."""
    word = lambda s: {w for x in re.split(r'\s+', str(s or '')) for w in SN.parts(A, x) if len(w) > 2 and w not in HOUSE_WORDS}; text = e['intro'] + ' . ' + e['credits']
    known = {w for h in houses for w in word(h)}; year = int(release) if re.fullmatch(r'(?:19|20)\d\d', str(release or '')) else None
    if not known or not year: return False
    made = [(int(m[1]), n) for m in RE_MADE.finditer(text) if m[2] and (n := re.split(r'(?<=[a-z]{3})\.\s', m[2])[0]) and not any(alike(A, n, a) == 2 or word(a) & word(n) for a in authors)]
    makers = [w for w in (word(m[1]) for m in RE_PRESENTS.finditer(text)) if w]; both = makers + [w for _, n in made if (w := word(n))]
    return bool(makers and made) and not any(SN.ratio(a, b) >= 0.75 for w in both for a in w for b in known) and all(abs(y - year) >= 2 for y, _ in made)


SAME_MIN = 120  # 4,580 of 4,951 audiobooks here whose reader is Audible's are within two minutes of Audible's length, 165 more within five
RE_OPENS3340 = re.compile(r"(?:^|[.!?]\s+)\W*([A-Z][\w.&'’-]*(?:\s+[\w.&'’-]+){0,5}?),?\s+[Pp]resents?\b")  # 'Books on tape presents The Terror': as the small model writes it; only the very beginning, 'The boy presents ...' is a story
RE_MAKER3340 = re.compile(r"(?i:\b(?:produced|recorded|published)(?:\s+(?:and\s+(?:produced|published|recorded)|in\s+(?:19|20)\d\d))*\s+by)\s+((?:(?:[A-Z][\w.&'’-]*|and|of|on)\s*){1,6})")
RE_LEGAL3340 = re.compile(r'(?:inc|incorporated|llc|ltd|limited|corp|corporation|gmbh)')
MAKERS3340 = set()  # the audiobook publishers proven by the stock (makers3340), filled in run()


def _words3340(s): return re.findall(r'\w+', str(s or '').lower().replace('&', ' and ').replace("'", '').replace('’', ''))


def makers3340(A, books):
    """The names proven as AUDIO publishers: each stands as the publisher of an audiobook here or in Audible's answer. No person: authors and readers publish themselves, too ('Jonathan Brooks'), and 'Produced by Jen Patton Sanchez' names who sat at the desk. books: (library, item, metadata). -> {name in words}"""
    full = lambda ns: {tuple(_words3340(n)) for n in ns if n}; pubs, folk = [], set()
    for l_, it, m in books:
        a = (A.SOURCE_STATE.get(f"{l_}_{it['id']}") or {}).get('aud'); a = a if isinstance(a, dict) else {}; p = (a.get('meta_raw') or {}).get('publisher'); pubs += [m.get('publisher'), p.get('name') if isinstance(p, dict) else p]
        folk |= full(re.split(r'\s*,\s*', str(m.get('authorName') or ''))) | full(names_of(m))
    out = set()
    for w in full(pubs):
        while w and RE_LEGAL3340.fullmatch(w[-1]): w = w[:-1]
        if w: out.add(w)
    return out - folk


# F3347: houses that only make recordings, by their full name -> how a book shows them: known without a book of theirs in the stock ('Books on Tape' was proven by a single one, 'Clipper Audio' by none)
HOUSES3347 = {tuple(n.split()): s for n, s in {'books on tape': 'Books on Tape', 'recorded books': 'Recorded Books', 'clipper audio': 'Clipper Audio', 'w f howes': 'W. F. Howes Ltd', 'wf howes': 'W. F. Howes Ltd', 'publishing mills': 'The Publishing Mills', 'blackstone audio': 'Blackstone Audio, Inc.',
              'tantor media': 'Tantor Media', 'tantor audio': 'Tantor Audio', 'brilliance audio': 'Brilliance Audio', 'highbridge audio': 'HighBridge Audio', 'naxos audiobooks': 'Naxos AudioBooks', 'chivers audio': 'Chivers Audio', 'listening library': 'Listening Library', 'full cast audio': 'Full Cast Audio',
              'podium audio': 'Podium Audio', 'audible studios': 'Audible Studios', 'audible frontiers': 'Audible Frontiers', 'new millennium audio': 'New Millennium Audio'}.items()}
RE_CLOSE3349 = re.compile(r"(?i:\b(?<!text )(?<!original material )copyright(?:ed)?)[\s,]*((?:19|20)\d\d)(?![\d-])[\s.,]+(?:by\s+)?(?:[Tt]he\s+)?(?=((?:[A-Za-z][\w.&'’-]*\s*){1,5}))")


def ends3349(e): return f"{str(e.get('intro') or '')[:600]} . {str(e.get('credits') or '')[-300:]}"  # where a recording speaks of itself


def closing3349(text):
    """'of side 20. Copyright, 1995. The Publishing Mills, Inc.', 'Production Copyright 2007, books on tape': a house that only makes recordings stands behind the year, so it is the recording's own copyright. 'Copyright 1991 by Anne McCaffrey' is the book's. -> [(year, name)]"""
    out = []
    for m in RE_CLOSE3349.finditer(text or ''):
        w = _words3340(m[2]); n = next((w_ for w_ in (tuple(w[:i]) for i in range(len(w), 0, -1)) if w_ in HOUSES3347), None)
        if n: out.append((m[1], HOUSES3347[n]))
    return out


RE_MADE3356 = re.compile(r"(?i)\b(?:produced|recorded)\s+in\s+((?:19|20)\d\d)(?![\d-])[\s,]*by\s+(?:the\s+)?(?=((?:[a-z][\w.&'’-]*[\s,]*){1,5}))")


def made3356(text):
    """F3356 ('Battlefield Earth': 'published by arrangement with L. Ron Hubbard Library and was produced in 1994 by Books on Tape Incorporated'): the year a house of HOUSES3347 made the recording in. A point in a name or 'This unabridged recording' ended F3345's search. -> {year}"""
    return {m[1] for m in RE_MADE3356.finditer(re.sub(r'\s+', ' ', text or '')) if any(tuple(w[:i]) in HOUSES3347 for w in [_words3340(m[2])] for i in range(1, len(w) + 1))}


def proven3340(name, presents=False):
    """'Books on Tape Incorporated', 'Blackstone Audio Inc. Narrated' -> is it one of MAKERS3340 or HOUSES3347, with nothing behind it but a legal form or the next sentence? presents: 'X presents' opens the recording, there a name that ends in 'Audio' / 'Audiobooks' says it itself (every word written large:
    'This audiobook presents' is no name); 'produced by Ladbroke Audio' is a studio and counts only from those two lists"""
    if presents and re.fullmatch(r"(?!(?:This|That|The|An?|Your|Our|My)\b)[A-Z][\w.'’-]*(?:\s+(?:[A-Z][\w.'’-]*|&|and|of|on)){0,3}\s+Audio(?:books?)?", str(name or '').strip()): return True
    w = _words3340(re.split(r'(?<=[A-Za-z]{3})\.\s', str(name or ''))[0])
    while w and RE_LEGAL3340.fullmatch(w[-1]): w = w[:-1]
    return tuple(w) in MAKERS3340 or tuple(w) in HOUSES3347


GROUPS3340 = (('randomhouse', 'penguin', 'booksontape', 'listeninglibrary'), ('hachette', 'littlebrown', 'orbit'), ('wfhowes', 'clipper'))  # one owner: the imprint of the edition and the name in the recording may be two of them


def same_house3340(a, b):
    """'Harper Audio' = 'HarperAudio', 'Listening Library' and 'Penguin Random House Audio': one house or one group, by the names written together without the words for the form."""
    f = lambda s: re.sub(r'(?:audio(?:books?)?|publishing(?:group)?|publishers?)+$', '', ''.join(w for w in _words3340(s) if not RE_LEGAL3340.fullmatch(w) and w != 'the')); x, y = f(a), f(b); g = lambda s: {i for i, G in enumerate(GROUPS3340) if any(w in s for w in G)}
    return bool(x and y) and (SN.ratio(x, y) >= 0.85 or bool(g(x) & g(y)))


def other_maker3340(A, e, authors, houses):
    """F3340: who made the recording, in its own words ('Books on Tape presents ...', 'was produced in 1999 by Books on Tape'), and it is not the house of Audible's edition. Only a proven audiobook publisher counts (proven3340): 'Produced by Jen Patton Sanchez' is a person, 'Originally published by Bantam Books' the
    printed book's house, 'Published by Arrangement with Other Press' the owner of the rights. Any name that fits the known house speaks against it, though. -> the name or ''"""
    word = lambda s: {w for x in re.split(r'\s+', str(s or '')) for w in SN.parts(A, x) if len(w) > 2 and w not in HOUSE_WORDS}; known = {w for h in houses for w in word(h)}; text = e['intro'] + ' . ' + e['credits']
    last = lambda s: re.split(r'(?<=[A-Za-z]{3})\.\s+', s.strip())[-1]  # 'This is Audible. Podium Audio presents'
    made = [(last(m[1]), 2) for m in [*RE_PRESENTS.finditer(text), *RE_OPENS3340.finditer(e['intro'][:120])]] + [(m[1].strip(), int(bool(re.search(r'(?i)\b(?:produced|recorded)\b', m[0][:m.start(1) - m.start()])))) for m in RE_MAKER3340.finditer(text)]
    made = [(n, w, ok and proven3340(n, ok == 2)) for n, ok in made if (w := word(n)) and not any(alike(A, n, a) == 2 or word(a) & w for a in authors)]
    good = [n for n, _, ok in made if ok]; return good[0] if known and good and not any(SN.ratio(a, b) >= 0.75 for _, w, _ in made for a in w for b in known) and not any(same_house3340(n, h) for n, _, _ in made for h in houses if h) else ''


def other_reader3340(A, e, x, names, au):
    """F3340 ('King Rat', 961 min, 'This book is read by David Case', produced in 1999 by Books on Tape; Audible's 955 min are Simon Vance's; 'The Terror', 'Staked'): two readers of one book are often equally long, a length that merely fits is no proof against the reader's own words. The other way round one reader
    has two names ('Monster Hunter Guardian': Bailey Carr / Brynne Blake, 'Dungeon World': Don Donaldson / Miles Meili): then it is the same recording, and that is equal to the minute. So: more than SAME_MIN apart, one name against one, the two are nowhere the same person (PSEUDONYMS, or x['alias']: another recording
    here names the one where Audible, to the minute, has the other), Audible's chapters were not found in the pauses of this file ('Dungeon World': they were, that alone proves the same recording). F3385: no proof more is asked for ('The Three-Body Problem'); only when the house of Audible's edition itself made the recording it stays as it is. -> 'keep the ASIN off' = '', 'edition:<ASIN>', None = not proven"""
    aud, dur = x['aud'], x['dur']; rt = aud.get('runtime_sec')
    if not rt or len(names) != 1 or len(au) != 1 or x['fixed'] or x.get('chapters') or one(A, names[0], au[0]): return None
    two_ = lambda: x.get('twice') and two_people3389(A, x, names[0], au[0]) and named3389(e, [x['pub'] or 'unknown', *x['houses']]) and (h_ := edition_house3389(x)) and named3389(e, [x['pub'], h_])  # (such a book is the only witness of its own 'alias'); whose edition it is, Audible says
    if (abs(dur - rt) <= SAME_MIN or frozenset((A.name_key(names[0]), A.name_key(au[0]))) in (x.get('alias') or ())) and not two_(): return None  # F3389 ('The Honourable Schoolboy': 1,232 and 1,230 min): as long to the minute only when he is named at both ends, both are readers of their own, and another house made it
    ed = x['edition'](names[0]) if x.get('edition') else {}
    if ed is None: return 'wait'  # not asked yet, or no answer: 'none' is not known
    if ed and ed.get('w') and ed['w'] != x['asin'] and nearest(A, [ed['n']], names) == 2 and ed.get('m') and abs(ed['m'] * 60 - dur) < abs(rt - dur): return f"edition:{ed['w']}"
    return ''  # F3385: no maker of its own is asked for any more: nothing says that it is the same product (same3385), and the recording names its reader


RE_PRODUCTION3389 = re.compile(r"(?i:\bthis\s+has\s+been\s+an?)\s+((?:[A-Z][\w.&'’-]*\s+){1,5})(?i:production|presentation)\b")
RE_BROUGHT3389 = re.compile(r"(?i:\bbrought\s+to\s+you\s+by)\s+((?:[A-Z][\w.&'’-]*\s*){1,3})")
RE_DRAMA3389 = re.compile(r"(?i)\s*graphic\s*audio\b[\s.,:;!-]*(?:a\s+movie\s+in\s+your\s+mind|presents?)\b")


def named3389(e, houses):
    """F3389 ('This has been a Penguin Audio production of The Honourable Schoolboy ...', 'Brought to you by Penguin'; the edition is Dreamscape's): the audio publisher the recording closes with, a proven one (MAKERS3340, HOUSES3347), and nothing it calls its maker is a house of Audible's edition or sounds like one ('Hachat Audio'). -> its name or ''"""
    text = e['intro'] + ' . ' + e['credits']; made = [m[1].strip() for m in RE_PRODUCTION3389.finditer(text)]; good = {n for n in made if proven3340(n)}; low = lambda s: ''.join(_words3340(s)); houses = [h for h in houses if h]
    names = [*made, *(m[1].strip() for m in RE_BROUGHT3389.finditer(text)), *(m[1].strip() for m in RE_PRESENTS.finditer(text)), *(m[1].strip() for m in RE_MAKER3340.finditer(text))]
    if not houses or len({low(n) for n in good}) != 1 or any(same_house3340(n, h) or SN.ratio(low(n), low(h)) >= 0.6 for n in names for h in houses): return ''
    return min(good)


def two_people3389(A, x, heard, shown):
    """Both are readers of their own: each is the narrator of Audible's product of a book here and stands on two books or more. (One person with two names is known by PSEUDONYMS, asked before.)"""
    return all((r := x['pool'].get(A.name_key(n))) and r['aud'] and sum(r['n'].values()) >= 2 for n in (heard, shown))


def house_name3389(v):
    """The publisher of an Audible answer: abs_ratings.audible_result gives {'name': 'GraphicAudio'}, the catalogue itself a plain text ('publisher_name')."""
    return str((v.get('name') if isinstance(v, dict) else v) or '').strip()


def edition_house3389(x):
    """Whose is Audible's edition? The stored records of the books never have a publisher (source_state keeps language and series only), so Audible is asked (x['house'], kept). '' = Audible does not say; no answer = '' and x['no_house']: the book is judged again in a later run, nothing is taken off."""
    if h := next((h for h in x['houses'] if h), ''): return h
    h = x['house']() if x.get('house') else None; x['no_house'] = h is None; return h or ''


def drama3389(A, e, x):
    """F3389 ('Perfect Shadow', Graphic Audio's drama in the folder of James Langton's reading): the recording opens as Graphic Audio's own and Audible's edition is somebody else's: another product, however long it is. -> (verdict, narrators, reason) or None"""
    if not RE_DRAMA3389.match(e['intro']) or x['fixed'] in OWNER or x.get('same'): return None
    aud = x['aud'] or {}
    if any(same_house3340('Graphic Audio', h) for h in (x['pub'], *x['houses']) if h) or len([n for n in aud.get('narrators_raw') or [] if isinstance(n, str)]) >= CAST: return None
    if x['asin']:  # the ASIN goes only when Audible says that another house made its edition
        h = edition_house3389(x)
        if x.get('no_house'): return 'wait', [], 'Audible is asked in a later run'
        if not h: return 'review', [n for n in e['heard'] if n][:1], "a drama of Graphic Audio, the house of Audible's edition is not known"
        if same_house3340('Graphic Audio', h): return None
    names = [n for n in SN.unmarked(A, [e['intro'][:400]])[:1] if known3385(A, n, x['pool'])]; x['drama'] = True
    if not names: return 'review', [n for n in e['heard'] if n][:1], 'a drama of Graphic Audio, its narrator is not known'
    return 'other', names, '' if x['asin'] else 'keep'


DRAMAS3389 = 'drama_here3389.json'


def dramas3389(A, books, T):
    """The dramas of Graphic Audio in a library of readings, as review.json tells them to the chain (kind 'drama', fix 'look': a question, no order): it moves them and gets the reading. Anew in every run: a moved or replaced book is off the list by itself."""
    if A.DRY_RUN: return
    p = os.path.join(A.SCRIPT_DIR, DRAMAS3389); old = A.rw_json(p, track=False); old = old if isinstance(old, dict) else {}; now = {}
    for l_, it, m in books:
        e, k, d = T.get(it['id']), f"{l_}_{it['id']}", (it.get('media') or {}).get('duration')
        if not e or it.get('path') != e.get('path') or not isinstance(d, (int, float)) or not isinstance(e.get('duration'), (int, float)) or abs(d - e['duration']) > SAME_S or not RE_DRAMA3389.match(str(e.get('intro') or '')): continue
        now[k] = {'ts': (old.get(k) or {}).get('ts') or int(time.time()), 'title': m.get('title'), 'authors': [a.strip() for a in str(m.get('authorName') or '').split(',') if a.strip()], 'reason': f"a drama of Graphic Audio in a library of readings: the recording opens with '{e['intro'][:60].strip()}'"}
    if now != old:
        with A.IO_LOCK: A.rw_json(p, now)


def own_maker3385(e, houses):
    """The recording names the house of Audible's edition as its maker ('Clipper Audio presents', the edition is Clipper's)."""
    text = e['intro'] + ' . ' + e['credits']; last = lambda s: re.split(r'(?<=[A-Za-z]{3})\.\s+', s.strip())[-1]
    made = [last(m[1]) for m in [*RE_PRESENTS.finditer(text), *RE_OPENS3340.finditer(e['intro'][:120])]] + [m[1].strip() for m in RE_MAKER3340.finditer(text)]
    return any(same_house3340(n, h) for n in made for h in houses if h)


SAMPLE3385 = 60  # s


def same3385(A, e, k, it, aud, asin):
    """F3385: why the product of the ASIN is proven to be this very recording, whoever is named in it ('' = it is not): the importer's verdict for this file ('edition', by its chapters or Audible's sample), or the recording says it is Audible's and is as long to the minute. A length alone, 'other_version' or a mere 'runtime' prove nothing."""
    import graphic_audio as GA
    asin, d = str(asin or '').strip().upper(), float((it.get('media') or {}).get('duration') or 0); v = GA.verdict3374(A, {'id': it['id'], 'min': d / 60}) if asin and d else {}
    basis = v.get('basis') if isinstance(v.get('basis'), list) else []
    if v.get('kind') == 'edition' and str(v.get('asin') or '').upper() == asin and {'chapters', 'sample'} & {str(b) for b in basis}: return 'the importer has proved this very product'
    rt = (aud or {}).get('runtime_sec') if str((aud or {}).get('asin') or '').upper() == asin else None
    return 'the recording is Audible\'s and as long as this product' if rt and abs(d - rt) <= SAMPLE3385 and re.search(r'(?i)\baudible\b', ends3349(e)) else ''


def too_far(rt, dur): return bool(rt) and abs(dur - rt) > max(OTHER_S, OTHER_SHARE * rt)


def twins3349(A, E, T, books, said):
    """F3349 ('All the Weyrs of Pern' 950 / 1099 min, 'The Dolphins of Pern' 529 / 659 min, both 'read by Mark Rolston', the books show Mel Foster): no shop knows the reader, so his name proved nothing. But when two books of one author or more name the same reader, letter for letter, and in each of them the edition we entered is
    another reader's and far off in its length, he is no mishearing ('Sam Chuchavis' of three Goodkind books is one: their lengths fit). One corrected before counts, too, else the second would lose its witness. -> {(author, heard name)}"""
    got = {}
    for l_, it, m in books:
        e, k, d = T.get(it['id']), f"{l_}_{it['id']}", (it.get('media') or {}).get('duration'); au = E.author_list732(m.get('authorName'))
        if not e or not au or it.get('path') != e.get('path') or not isinstance(d, (int, float)) or not isinstance(e.get('duration'), (int, float)) or abs(d - e['duration']) > SAME_S: continue
        n = said(e, l_, m)
        if len(n) != 1 or not SN.person(A, n[0], m.get('publisher')) or nearest(A, n, au): continue
        own = SN.SET.get(k) or {}; asin = str(m.get('asin') or '').strip().upper(); aud = (A.SOURCE_STATE.get(k) or {}).get('aud')
        if own.get('x') and {A.name_key(x) for x in own['n']} == {A.name_key(n[0])}: w = own['x'][0]
        else:
            if not asin or not isinstance(aud, dict) or str(aud.get('asin') or '').upper() != asin or not (theirs := [x for x in PE.names(A, aud) or [] if isinstance(x, str) and A.narr_keys([x])]): continue
            if not too_far(aud.get('runtime_sec'), float(d)) or nearest(A, n, theirs) or nearest(A, n, names_of(m)): continue
            w = asin
        got.setdefault((A.name_key(au[0]), A.name_key(n[0])), set()).add(w)
    return {q for q, v in got.items() if len(v) >= 2}


def chapters3340(A, k):
    """Audible's chapters of the present ASIN stand in the pauses of this very file (measured with ffmpeg): it is that recording, whatever its reader is called. Not 'chapter_check': that writes the file's own marks, too."""
    c, a = A.journal_last(k, 'chapters') or {}, A.journal_last(k, 'asin') or {}
    return c.get('source') == 'audible_chapters_audio' and str(c.get('ts') or '') >= str(a.get('ts') or '')


def aliases3340(A, T, books, heard):
    """{two names (keys) of one person}: a recording here names the one, Audible's edition of the very same length (within SAME_MIN) the other. heard(e, m) -> the names a transcript gives."""
    out = set()
    for l_, it, m in books:
        e, aud = T.get(it['id']), (A.SOURCE_STATE.get(f"{l_}_{it['id']}") or {}).get('aud'); d = (it.get('media') or {}).get('duration')
        if not e or not isinstance(aud, dict) or it.get('path') != e['path'] or not aud.get('runtime_sec') or not isinstance(d, (int, float)) or abs(d - aud['runtime_sec']) > SAME_MIN or str(aud.get('asin') or '') != str(m.get('asin') or ''): continue
        au = [n for n in PE.names(A, aud) or [] if isinstance(n, str)]
        if len(au) == 1 and len(h := heard(e, l_, m)) == 1 and alike(A, h[0], au[0]) == 0: out.add(frozenset((A.name_key(h[0]), A.name_key(au[0]))))
    return out


def released(aud): return str(aud.get('release') or (aud.get('meta_raw') or {}).get('releaseDate') or '')[:4]


def clash(A, e, authors, aud, dur, houses):
    """The heard readers are none of Audible's edition: is this file surely another recording? '' = yes, else what speaks against it. One reader under two names (Nadia May = Wanda McCaddon) or a mistake of Audible's
    gives the same recording, and that is within OTHER_SHARE of Audible's length nearly always - so a file about as long needs a maker and a year of its own."""
    rt = aud.get('runtime_sec'); d = abs(dur - rt) if rt else None
    if d is None: return 'its length is not known'
    if d > max(OTHER_S, OTHER_SHARE * rt) or d > HOUSE_S and other_house(A, e, authors, houses, released(aud)): return ''
    return f'it is as long as the file ({round(rt / 60)} / {round(dur / 60)} min)'


def judge(A, e, x):
    """_judge, and in ONE place for every way that takes an ASIN away or puts another one there (F3385): is the product proven to be this recording all the same?"""
    v, ns, why = _judge(A, e, x)
    if not x['asin'] or v not in ('other', 'asin') or why == 'keep': return v, ns, why
    if x.get('same'): return ('same' if v == 'asin' else 'unsure'), ns, x['same']  # Audible's present credit stands
    if not why.startswith('edition:') and not x.get('better') and own_maker3385(e, [x['pub'], *x['houses']]):  # a reader under another name is as likely as a second recording of this house: nobody but you can say it
        return 'review', ns or [n for n in e['heard'] if n][:1], f"{x['asin']} is read by {', '.join((x['aud'] or {}).get('narrators_raw') or ['somebody else'])}, but its own house made this recording"
    return v, ns, why


def _judge(A, e, x):
    """x: {'t', 'authors', 'series', 'shown', 'asin', 'aud' (Audible's stored record of this ASIN), 'dur', 'pub', 'book' (keys for pick()), 'pool', 'mates', 'others', 'fixed' (why the values are not ours to change),
    'ask'(heard name, beside) -> asked now}. -> (verdict, narrators to write, reason)"""
    if d_ := drama3389(A, e, x): return d_
    shown, authors, aud = x['shown'], x['authors'], x['aud']; people = lambda ns: [n for n in ns or [] if isinstance(n, str) and A.narr_keys([n])]
    e = {**e, 'confirmed': None}  # F1720: only for a book without a narrator, a credit without the title refutes nobody
    g = []; lists = SN.credits(A, e, x['t'], authors, x['series'], x['mates'], x['others'], g); heard = list(dict.fromkeys(h for L in lists or [] for h in L if h))
    if not lists: return 'none' if lists is not None else 'unsure', [], 'no clear credit'
    if g:  # F1722
        rest = [n for n in shown if not one(A, n, g[0])]
        if one(A, shown[0], g[0]): return 'same', [], ''
        if any(len(L) != 1 or L[0] and not one(A, L[0], g[0]) for L in lists) or x['fixed'] in OWNER: return 'unsure', [], x['fixed'] or 'the author and somebody else'
        # those the book shows are the guests of this very recording
        if len(people(rest)) != len(rest) or 2 * sum(in_text(A, e, n) for n in rest) < max(1, len(rest)): return 'unsure', [g[0]], 'the author reads with guests, the ones shown are not named'
        return 'main', [g[0], *rest], 'keep'
    if any(None in L for L in lists): return ('same' if nearest(A, authors, shown) == 2 else 'unsure'), [], 'read by the author'  # never replaced: of an old edition it may be the foreword only, and a tape read by the author looks like any other length
    au = people(PE.names(A, aud)) if aud else []; troupe = len(au) >= CAST or any(A.name_key(n) in A.NARR_PLACEHOLDERS for n in (aud or {}).get('narrators_raw') or []); right = nearest(A, heard, shown); cast = x['cast'] or len(shown) >= CAST or len(people(shown)) != len(shown)
    if len(heard) == 1 and not cast and not x['fixed'] and not x.get('same') and namesake3385(A, heard, shown) and frozenset((A.name_key(heard[0]), A.name_key(shown[0]))) not in (x.get('alias') or ()) and not in_text(A, e, shown[0]) and known3385(A, heard[0], x['pool']) and nearest(A, heard, authors) != 2:
        return 'review', heard, 'the same first name, but another surname that belongs to a known reader'  # the likeness of the whole names is the first name's: nothing is written, but it is said
    if right == 2 and (not au or cast or nearest(A, heard, au)): return 'same', [], ''
    if right == 1: return 'unsure', [], 'a similar name'
    if cast: return 'unsure', [], 'a cast'
    if not all(SN.person(A, h, x['pub']) for h in heard): return 'unsure', [], 'no name'
    if right != 2 and any(in_text(A, e, n) for n in shown if not any(one(A, n, a) for a in authors)): return 'unsure', [], 'the shown name stands in the text'
    said, signed = credited(A, e, x['t'], authors, x['series'], heard, x['others'])
    if right == 2 and (not signed or x['fixed'] or troupe or SN.RE_AD.search(e['intro'][:400]) or clash(A, e, authors, aud, x['dur'], [x['pub'], *x['houses']])): return 'same', [], ''
    if not signed or x['fixed'] in OWNER: return 'unsure', [], x['fixed'] or 'the author is not named beside the credit'
    strict = SN.RE_TALKING.search(e['intro'] + ' ' + e['credits']) and ('model' if e.get('model') else 'old') or False
    names, open_ = SN.narrators(A, lists, authors, x['book'], x['pool'], None, strict)
    while open_ and x['ask'](open_[0], [h for L in lists if open_[0] in L for h in L if h != open_[0]]): names, open_ = SN.narrators(A, lists, authors, x['book'], x['pool'], None, strict)
    if open_: return 'wait', [], 'Audible is asked in a later run'
    if not names and not right and len(heard) == 1 and (A.name_key(authors[0]), A.name_key(heard[0])) in (x.get('twins') or ()) and not strict and not x['fixed'] and x['asin'] and au and not troupe and not nearest(A, heard, au) and too_far(aud.get('runtime_sec'), x['dur']): return 'other', heard, 'length'  # F3349
    twice = right != 2 and x['fixed'] not in OWNER and SN.twice2788(A, e, x['t'], authors, x['series'], x['others']) == heard  # F2788: opening and closing name the same reader
    writer = ''  # F3385: Audible's spelling, from other books of this very author
    if not names and not right and not strict and not x['fixed'] and not x.get('same') and x['asin'] and aud and abs(x['dur'] - (aud.get('runtime_sec') or 0)) > SAME_MIN and all(len(L) == 1 and L[0] for L in lists) and x.get('by_author') \
            and all(len(SN.parts(A, h)) > 1 for h in heard) and not {SN.parts(A, h)[0] for h in heard} & {p[0] for n in shown if (p := SN.parts(A, n))}:  # one word is no name; 'Sam Chuchavis' beside 'Sam Tsoutsouvas' ('Confessor') is the book's own reader, badly heard
        if (r_ := x['by_author'](heard, len(said) == 2)) is None: return 'wait', [], 'Audible is asked in a later run'
        if r_ and not nearest(A, [r_], authors) and not nearest(A, [r_], shown): names, writer = [r_], r_
        elif len(heard) == 1 and x.get('edition') and len({A.name_key(h) for h in e['heard'] if isinstance(h, str)}) > 1:  # F3389 ('Danse Macabre': 'William Defriese' at the start, 'William Dufres' at the end where the title is misheard): Audible's edition of this very title and author, of the house the recording names, as long as the file, read by whom one of the hearings sounds like
            if (ed := x['edition'](heard[0])) is None: return 'wait', [], 'Audible is asked in a later run'
            if ed and ed['w'] != x['asin'] and any(isinstance(h, str) and SN.same_reader(A, h, ed['n']) for h in e['heard']) and not nearest(A, [ed['n']], shown) and nearest(A, [ed['n']], authors) != 2: x['better'] = True; return 'other', [ed['n']], f"edition:{ed['w']}" if ed.get('m') and abs(ed['m'] * 60 - x['dur']) < abs((aud.get('runtime_sec') or 0) - x['dur']) else ''
    if not names and right != 2 and not strict and x['fixed'] not in OWNER and ((i_ := SN.i_am2787(A, e, x['t'], authors, x['series'], x['others'])) and heard == [i_[0]] or twice and (i_ := heard)):  # F2787: he says himself who reads this book, only the spelling is open
        ed = x['edition'](i_[0]) if x.get('edition') else {}
        if ed is None: return 'wait', [], 'Audible is asked in a later run'
        if ed and not nearest(A, [ed['n']], shown) and nearest(A, [ed['n']], authors) != 2 and ed['w'] != x['asin'] and not x['fixed']: x['better'] = True; return 'other', [ed['n']], '' if x['asin'] else 'keep'  # Audible's edition of the house the recording names, as long as the file: the shown reader's is another one, whatever its length
        return 'review', heard, 'nobody knows this name: its spelling is not proven'
    if not names: return ('same' if right == 2 else 'review' if not strict and not x['fixed'] and aud and all(len(p) > 1 for h in heard for p in SN.parts(A, h)[-1:]) and other_house(A, e, authors, [x['pub'], *x['houses']], released(aud)) else 'unsure'), heard, 'nobody knows this name: its spelling is not proven'
    # the name itself: a reader of this series / author, or known to the letter (at Audible or on two books here) and nobody else sounds like that
    def near(n): r = x['pool'].get(A.name_key(n)); return bool(r and (r['s'] & x['book']['s'] or r['a'] & x['book']['a']))
    def letter(n):
        k = A.name_key(n); r = x['pool'].get(k); said_ = [p[0] for p in (SN.ASKED.get(k) or {}).get('p') or ()]
        return k in {A.name_key(h) for h in heard} and (bool(r and (r['aud'] or sum(r['n'].values()) >= 2)) or k in map(A.name_key, said_)) \
            and not any(A.name_key(o) != k and rival(A, n, o) for o in [*said_, *(next(iter(r_['n'])) for r_ in x['pool'].values())])
    if right != 2 and nearest(A, names, shown) or nearest(A, names, authors) == 2:
        return 'unsure', [], 'a similar name'
    sure = bool(writer) or all(near(n) or letter(n) for n in names); wide = bool(writer) or all(map(near, names)) or len(said) == 2
    if right == 2:  # only the ASIN is in question
        return ('asin' if sure else 'same'), [], ''
    if x['fixed']: return 'unsure', names, x['fixed']  # Audible's sample is in the file: one reader under two names, or Audible's record is wrong - nobody could decide it on the list
    if not sure: return 'unsure', names, 'the spelling of the name is not proven'
    if x['asin']:
        if not au: return 'review' if wide else 'unsure', names, "Audible's edition of the ASIN names no narrator here"
        hit = [n for n in au if nearest(A, [n], names) == 2]
        if hit:  # Audible's edition has the heard reader: its spelling, its whole list when it is this recording
            same = aud.get('runtime_sec') and abs(aud['runtime_sec'] - x['dur']) <= 0.02 * aud['runtime_sec']
            return ('other', au if same else names, 'keep') if len(hit) == len(names) else ('unsure', names, 'Audible names another list')
        if troupe or nearest(A, names, au): return 'unsure', names, "Audible's edition names a cast or a similar name"
        if x.get('same'): return 'unsure', names, x['same']  # judge() would say so, too, but here Audible is not asked for nothing
        if not (why := clash(A, e, authors, aud, x['dur'], [x['pub'], *x['houses']])): return 'other', names, ''
        x['twice'] = len(said) == 2
        if (o_ := other_reader3340(A, e, x, names, au)) == 'wait': return 'wait', [], 'Audible is asked in a later run'
        if o_ == '' and len(said) != 2 and not other_maker3340(A, e, authors, [x['pub'], *x['houses']]):  # up to 3 % apart the length says little (371 of 4,951 books with the RIGHT reader are more than two minutes off): one hearing alone is not enough
            return 'review', names, f"Audible's edition {x['asin']} is read by {', '.join(au)}, and {why}; the name was heard only once"
        if o_ is not None: return 'other', names, o_
        return 'review' if twice else 'unsure', names, f"Audible's edition {x['asin']} is read by {', '.join(au)}, and {why}"
    if all(any(one(A, n, a) for a in authors) for n in shown): return 'other', names, 'keep'  # the author from a file tag
    return ('other', names, 'keep') if wide else ('review', names, f"the book has no ASIN, {', '.join(shown)} is not disproved otherwise")


def namesake3385(A, names, shown):
    """F3385: 'Michael Page' was heard, 'Michael Kramer' is shown: one name against one, the first names to the letter, the surnames neither written nor sounding alike."""
    if len(names) != 1 or len(shown) != 1: return False
    a, b = (SN.parts(A, SN.RE_JR.sub('', n)) for n in (names[0], shown[0]))
    return len(a) > 1 and len(b) > 1 and a[0] == b[0] and min(len(a[0]), len(a[-1]), len(b[-1])) > 1 and SN.ratio(a[-1], b[-1]) < 0.6 and SN.sound(A, a[-1]) != SN.sound(A, b[-1])


def known3385(A, name, pool):
    """This very name is a reader's: the narrator of Audible's product of one book here, or of two books, or Audible has it."""
    k = A.name_key(name); r = pool.get(k); return bool(r and (r['aud'] or sum(r['n'].values()) >= 2)) or k in {A.name_key(p[0]) for p in (SN.ASKED.get(k) or {}).get('p') or ()}


def mark(A, e, m, asin, shown):
    return f"{RULES}|{zlib.crc32(chr(1).join([e['intro'], e['credits'], *map(str, e['heard']), str(e.get('duration')), str(m.get('title')), str(m.get('authorName')), str(asin), *shown]).encode('utf-8', 'replace')):08x}"


def load(A):
    d = A.rw_json(os.path.join(A.SCRIPT_DIR, STATE_FILE), track=False); d = d if isinstance(d, dict) else {}; D = lambda f: d[f] if isinstance(d.get(f), dict) else {}
    return {'seen': {k: v for k, v in D('seen').items() if isinstance(v, list) and len(v) == 3 and isinstance(v[2], (int, float))}, **{f: {k: v for k, v in D(f).items() if isinstance(v, list) and len(v) == 2 and isinstance(v[0], str) and isinstance(v[1], (int, float))} for f in ('stop', 'later')}}


_GONE3348 = [None, frozenset()]


def gone3348(A):
    """The books whose repair override is off the list for good (drop_override3348, kept in STATE_FILE): once only. An ASIN entered on the book page has no journal line of its own, so without this mark the same one entered by you would be taken for ours again. -> {key}"""
    p = os.path.join(A.SCRIPT_DIR, STATE_FILE)
    try: at = (p, os.stat(p).st_mtime_ns, os.stat(p).st_size)
    except OSError: return frozenset()
    if _GONE3348[0] != at: d = A.rw_json(p, track=False); v = d.get('over3348') if isinstance(d, dict) else None; _GONE3348[:] = [at, frozenset(x for x in v if isinstance(x, str)) if isinstance(v, list) else frozenset()]
    return _GONE3348[1]


def repair3342(A, k):
    """The ASIN our repair set, as long as no later line of the journal is yours, be it with the same ASIN, and you have undone nothing there. -> ASIN or ''"""
    if k in gone3348(A): return ''
    r, j = A.journal_last(k, 'asin_repair3342') or {}, A.journal_last(k, 'asin') or {}
    if yours(A, j) and j.get('run') != REPAIR3342 or A._UNDONE_VAL.get((k, 'asin')): return ''
    return str(r.get('new') or '').strip().upper()


def override3342(A, k, ov):
    """F3342: an override with the ASIN of our own repair that the recording has refuted since ('Staked') orders nothing any more. -> the override without it"""
    a = str((ov or {}).get('asin') or '').strip().upper()
    return {f: v for f, v in ov.items() if f not in ('asin', 'identity')} if a and a in SN.refuted(k) and a == repair3342(A, k) else ov


def fixed(A, MF, Q, k, it, m, asin, tags=None):
    """Why narrator or ASIN are not ours to change; '' = they are."""
    if MF.held_(A, Q, k, it, 'narrators', tags) or MF.held_(A, Q, k, it, 'asin', tags) and asin: return OWNER[0]
    ours_ = bool(asin) and repair3342(A, k) == asin
    if asin and not ours_ and str((A.OVERRIDES.get(k) or {}).get('asin') or '').strip().upper() == asin: return OWNER[1]
    if A._UNDONE_VAL.get((k, 'narrators')) or A._UNDONE_VAL.get((k, 'asin')): return OWNER[3]  # what stands there now is what you brought back
    for f, v in (('narrators', names_of(m)), ('asin', asin)):
        j = A.journal_last(k, f) or {}
        if v and not (f == 'asin' and ours_) and yours(A, j) and A.listing_value(f, j.get('new')) == A.listing_value(f, v): return OWNER[2]
    if PE.proven({**it, 'media': {**(it.get('media') or {}), 'metadata': {**m, 'asin': asin}}}): return "Audible's sample was found in the file"
    return ''


def of_edition3340(A, MF, Q, k, it, m, tags, aud, e=None, other=False):
    """F3340 ('White Wolf' kept 'Orion' and the ISBN of the edition Sean Barrett reads): what the book has from the edition that goes: its publisher (Audible's, or the recording names another maker), and the ISBN (it names one recording). Not what you set or locked. The rating line goes with the ASIN (F1280), the year of the recording is asked anew (audio_year), the cover by audio_cover853. -> updates"""
    r = (aud or {}).get('meta_raw') or {}; low = lambda s: re.sub(r'\W+', '', str(s or '')).lower(); up = {}; houses = {low(p.get('name') if isinstance(p, dict) else p) for p in (r.get('publisher'), (aud or {}).get('publisher'))} - {''}
    if other and m.get('publisher') and low(m['publisher']) not in houses and e and other_maker3340(A, e, [], ['nobody']) and not other_maker3340(A, e, [], [m['publisher']]): return up  # 'Staked': another edition of the very house the recording names and the book shows: house and ISBN are not from the one that goes
    for f in ('publisher', 'isbn'):
        v, j = m.get(f), A.journal_last(k, f) or {}
        if not v or MF.held_(A, Q, k, it, f, tags) or yours(A, j) or A.listing_value(f, '') in A._UNDONE_VAL.get((k, f), ()): continue
        if f == 'publisher' and e and low(v) in {low(n) for _, n in closing3349(ends3349(e))}: continue  # the recording's own copyright names this house ('White Wolf': 'Clipper Audio presents', copyrighted by W. F. Howes, its owner)
        if f == 'isbn' and str(j.get('source') or '') in ('isbn_fill_print', 'isbn_fix') and str(j.get('new') or '') == str(v): continue  # F3389: the number of the printed book, from its own list: it names no recording, the next run would put it back
        if f == 'isbn' or low(v) in houses or str(j.get('source') or '') == 'audible_meta' or e and (other_maker3340(A, e, [a.get('name') if isinstance(a, dict) else a for a in m.get('authors') or []], [v]) or (made := closing3349(ends3349(e))) and low(v) not in {low(n) for _, n in made}): up[f] = ''
    if m.get('description') and not MF.held_(A, Q, k, it, 'description', tags) and not yours(A, A.journal_last(k, 'description')) and (t := without3385(m['description'], names_of(m))) != m['description']: up['description'] = t
    if 'publisher' not in up and m.get('publisher') and e and (named3389(e, [m['publisher']]) or RE_DRAMA3389.match(str(e.get('intro') or '')) and not same_house3340('GraphicAudio', m['publisher'])) and not MF.held_(A, Q, k, it, 'publisher', tags) and not yours(A, A.journal_last(k, 'publisher')) and A.listing_value('publisher', '') not in A._UNDONE_VAL.get((k, 'publisher'), ()): up['publisher'] = ''  # F3389
    if up.get('publisher') == '' and e and (v := house3350(e) or named3389(e, [m['publisher']]) or ('GraphicAudio' if RE_DRAMA3389.match(str(e.get('intro') or '')) else '')) and low(v) != low(m['publisher']): up['publisher'] = v  # F3350: the house the recording names itself, in the same step
    return up


def length_before3390(A, key, iid, dur):
    """F3390 ('The Three-Body Problem': Daniel York Loh's 878 minutes replaced in the same folder by Luke Daniels' 806): the length of the file at our last check. Most books have no 'file_min' yet; then the store of the
    years and the transcript know it: the one that differs from the file there now. -> minutes or None"""
    if (n := (A.SOURCE_STATE.get(key) or {}).get('file_min')) is not None or not dur: return n
    import audio_year as AY
    old = [d / 60 for d in ((AY.store(A.SCRIPT_DIR).get(key) or {}).get('d'), (SN.read(A).get(iid) or {}).get('duration')) if isinstance(d, (int, float)) and d > 0]
    return next((round(d) for d in old if abs(d - dur / 60) > 2), None)


def edition_left3390(A, key, it, m, tags, old, new, dur):
    """F3390: the file was replaced by another recording and the book has that recording's ASIN now (asin_search): publisher and ISBN of the edition that goes leave with it, in the same step ('The Three-Body Problem' kept
    9781035909575 of Head of Zeus). Only when it is certain: no shared reader, the old product is more than 10 minutes off this file, the new one within 2. -> updates"""
    n = lambda a: {q for x in PE.names(A, a or {}) if (q := A.name_key(x)) and q not in A.NARR_PLACEHOLDERS}; o, w = (old or {}).get('runtime_sec'), (new or {}).get('runtime_sec')
    if not (dur and o and w and n(old) and n(new)) or n(old) & n(new) or abs(dur - o) <= 600 or abs(dur - w) > 120 or not A._related846((old or {}).get('title_raw') or '', (new or {}).get('title_raw') or ''): return {}
    import main_fields as MF, abs_series as Q
    up = of_edition3340(A, MF, Q, key, it, m, tags, with_house3385(A, old, old.get('asin'), m)); up.pop('description', None)  # the text is Audible's own in this step
    shown, ns = {q for x in m.get('narrators') or [] if isinstance(x, str) and (q := A.name_key(x))}, [x for x in PE.names(A, new) if A.name_key(x) not in A.NARR_PLACEHOLDERS]  # without the role ('Robert J. Sawyer - introduction')
    e = SN.read(A).get(it.get('id')) or {}; heard = {A.name_key(x) for x in e.get('heard') or [] if isinstance(x, str)} if e.get('duration') and abs(e['duration'] - dur) <= SAME_S else set()
    if shown and shown <= n(old) and all(SN.valid_name(A, x) for x in ns) and not (heard and not heard & n(new)) and not MF.held_(A, Q, key, it, 'narrators', tags) and not yours(A, A.journal_last(key, 'narrators')) \
            and A.listing_value('narrators', ns) not in A._UNDONE_VAL.get((key, 'narrators'), ()): up['narrators'] = ns  # the folder and the book name the reader of the file that is gone; the transcript of this very file, when there is one, must not name somebody else
    return up


def with_house3385(A, aud, asin, m):
    """F3385: whose is the edition that goes? The stored Audible answer of an old book often lacks the publisher ('Head of Zeus' would have stayed): Audible is asked once more for this product. No answer changes nothing."""
    if not aud or not m.get('publisher') or (aud.get('meta_raw') or {}).get('publisher') or aud.get('publisher') or not A.USE_AUDIBLE_API: return aud
    try: p = A.get_audible_api(asin, aud.get('domain') or 'www.audible.com')
    except Exception as x_: logging.info(f"   🎙️ {asin}: its publisher is not known ({type(x_).__name__})"); return aud
    h = isinstance(p, dict) and (p.get('meta_raw') or {}).get('publisher')
    return {**aud, 'meta_raw': {**(aud.get('meta_raw') or {}), 'publisher': h}} if h else aud


def without3385(text, readers):
    """F3385 ('Bloomsbury presents The Three-Body Problem by Cixin Liu, read by Daniel York Loh.'): a line of its own that names the reader of the edition that goes, and nothing else, leaves the text. A sentence inside the story's text stays, and so does a line with a finished sentence before the credit; a text of which nothing real would be left stays whole."""
    out = text; more = lambda s: re.search(r'[.!?…]["”»’)]*\s', re.sub(r'\b[A-Z]\.', '', s))
    for n in readers:
        out = re.sub(rf"(?i)(^|<p>|(?:<br\s*/?>\s*)+)([^<>\n]{{0,160}})\b(?:read|narrated|performed|gelesen|gesprochen)\s+(?:by|von)\s+{re.escape(n)}\s*[.!]?\s*(?=$|</p>|<br)", lambda m: m[0] if more(m[2]) else m[1], out, count=1)
    out = re.sub(r'^(?:<p>\s*</p>\s*|<br\s*/?>\s*)+', '', out) if out != text else text
    return out if len(re.findall(r'\w+', re.sub(r'<[^>]+>|&\w+;', ' ', _story3385(out)))) >= 3 else text


def _story3385(t): return re.split(r'─{3,}', t or '')[0]  # without the rating block


def drop_override3348(A):
    """F3348: the override our own repair wrote (F3342) goes with its ASIN: once the recording has refuted it, it orders nothing, and as long as it lay there, the same ASIN entered by you could not be told from it. Once for each book, also when the entry is gone already: from then on whatever stands there is yours (gone3348). -> number of entries"""
    if A.DRY_RUN: return 0
    done = {q[0] for q in A._JOURNAL_LAST if isinstance(q, tuple) and q[1:] == ('asin_repair3342',) and (a := repair3342(A, q[0])) and a in SN.refuted(q[0])}; old = {k: a for k in list(A.OVERRIDES) if (a := str((A.OVERRIDES.get(k) or {}).get('asin') or '').strip().upper()) and a in SN.refuted(k) and a == repair3342(A, k)}
    if not done: return 0
    n = 0
    with A.IO_LOCK:
        d = (A.rw_json(A.OVERRIDES_FILE) or {}) if old else {}
        for k, a in old.items():
            if not isinstance(d.get(k), dict) or str(d[k].get('asin') or '').strip().upper() != a: continue  # changed since this run began: yours
            e = {f: v for f, v in d[k].items() if f not in ('asin', 'identity')}; n += 1
            for t in (d, A.OVERRIDES):
                if e: t[k] = dict(e)
                else: t.pop(k, None)
        if n: A.rw_json(A.OVERRIDES_FILE, d); logging.info(f"   🎙️ {n} ASIN of our own repair of 2026-11-25 taken off overrides.json: the recording has refuted it (F3348)")
        p = os.path.join(A.SCRIPT_DIR, STATE_FILE); s = A.rw_json(p, track=False); A.rw_json(p, {**(s if isinstance(s, dict) else {}), 'over3348': sorted(gone3348(A) | done)})
    return n


def number3346(A, asin):
    """The ISBNs that are proven to be this product's own: an ASIN that is an ISBN-10, and the number Audible names for it (recording_isbns.kept)."""
    import recording_isbns as RI
    from ebook_meta import isbn13_755
    a = str(asin or '').strip().upper(); v = RI.kept(A).get(a); return {isbn13_755(a) if re.fullmatch(r'\d{9}[\dX]', a) else None, isbn13_755(v[0]) if v and v[0] else None} - {None, ''}


def one_house3354(MF, p, q):
    """The same house under another label, or one of two named together ('Seven Seas Entertainment, Seven Seas Siren'): audible_publisher1585 answers '' to these as well, meaning 'keep it'."""
    c = lambda x: {MF.core1585(y) for y in [x, *re.split(r'\s*[,;/]\s*|\s+and\s+', x)] if y.strip()} - {''}; return MF.core1585(p) in c(q) or MF.core1585(q) in c(p)


def leftover3346(A, MF, Q, E, books, T, ids=()):
    """F3346: reader and ASIN were put right before F3340 was there, publisher and ISBN of the gone edition stayed. Only values that stood there before the ASIN changed: what was written since then, by whomever, stays, and so does yours.
    1. the recording refuted the ASIN and the book has none now ('White Wolf': 'Orion', 9781409173298): what of_edition3340 takes off; 2. it has a new ASIN ('Catching Fire': 9781338589016 = the refuted 1338589016): only an ISBN proven to be the gone product's ('Mockingjay': 9781338589030 lies in the same block as 1338589040, that is
    no proof); 3. ASIN and reader were changed in one run ('The Long Way to a Small, Angry Planet': 'Hodderscape' is the house of the other reader's edition): the publisher goes and comes back from the ASIN's own record, the ISBN becomes the number Audible names for it. -> number of books"""
    n = 0; line = lambda k, f: A.journal_last(k, f) or {}
    for l_, it, m in books:
        k = f"{l_}_{it['id']}"
        if ids and it['id'] not in ids or not (m.get('isbn') or m.get('publisher')): continue
        gone, swap, asin = line(k, 'asin_gone3346'), line(k, 'asin_swap3346'), str(m.get('asin') or '').strip().upper()
        gone = gone if str(gone.get('old') or '').strip().upper() in SN.refuted(k) else {}
        swap = swap if not gone and asin and swap.get('run') and swap.get('run') == line(k, 'narr_run3346').get('run') and str(swap.get('new') or '').strip().upper() == asin else {}; t0 = str((gone or swap).get('ts') or '')
        if not t0: continue
        old = [f for f in ('publisher', 'isbn') if m.get(f) and str(line(k, f).get('ts') or ('9' if line(k, f) else '')) < t0]  # a line without a time is of this run
        if not old: continue
        try:
            f_ = E.full(it['id']); em = f_['media']['metadata']; tags = f_['media'].get('tags'); e = T.get(it['id']); free = lambda f: em.get(f) and not MF.held_(A, Q, k, it, f, tags) and not yours(A, line(k, f)); up, wr = {}, {}
            if gone:
                if not SN.ours(A, k, em, dur=f_['media'].get('duration')): continue                   # another file or reader by now
                if not asin: up = of_edition3340(A, MF, Q, k, it, em, tags, None, e if e and it.get('path') == e.get('path') else None)
                elif free('isbn') and E.isbn13_755(em['isbn']) in number3346(A, gone['old']): up = {'isbn': ''}
            else:
                aud = (A.SOURCE_STATE.get(k) or {}).get('aud'); its = number3346(A, asin)
                if not isinstance(aud, dict) or str(aud.get('asin') or '').upper() != asin or nearest(A, names_of(m), PE.names(A, aud) or []) != 2: continue  # the new edition must be the shown reader's
                if nearest(A, line(k, 'narr_run3346').get('old') or [], E.author_list732(m.get('authorName'))): continue  # 'The Fires of December': the author stood there as reader, that was no other edition
                p_ = (aud.get('meta_raw') or {}).get('publisher'); p_ = __import__("html").unescape(str((p_.get("name") if isinstance(p_, dict) else p_) or "")).strip()  # the ASIN's own record, when it is here: at once, no empty field in between
                if free('publisher') and not E.RE_AUDIO_PUB755.search(em['publisher']) and not (p_ and (same_house3340(p_, em['publisher']) or one_house3354(MF, p_, em['publisher']))):
                    by_ = list(dict.fromkeys([*E.author_list732(m.get('authorName')), *(aud.get('authors_raw') or [])])); up['publisher'] = '' if MF.own_press3175(p_, by_) else MF.audible_publisher1585(A, k, em['publisher'], p_, by_, em.get('language'), names_of(m), tag=True)  # F3354: Audible's value is no house ('Matt Dinniman', a placeholder): the field stays empty, F3350 fills it. tag: what stands here is known to be another edition's. 'Brilliance Audio' ('Fool's Errand') says itself that it makes recordings
                if free('isbn') and its and E.isbn13_755(em['isbn']) not in its: up['isbn'] = sorted(its)[0]
            up = {f: v for f, v in up.items() if f in old and A.listing_value(f, v) not in A._UNDONE_VAL.get((k, f), ())}
            if not up or not A.abs_update(it['id'], k, em.get('title'), up, em, SOURCE, written=wr) or not wr: continue
            n += 1; logging.info(f"   🎙️ '{em.get('title')}': {', '.join(wr)} of the edition that went on {t0[:10]} put right (F3346)" + (' (DRY_RUN, not saved)' if A.DRY_RUN else ''))
            if not A.DRY_RUN: r = A.rw_json(A.RECHECK_FILE) or {}; r[k] = datetime.now(timezone.utc).isoformat(timespec='seconds'); A.rw_json(A.RECHECK_FILE, r)
        except Exception as x_: logging.warning(f"   🎙️ '{m.get('title')}': publisher and ISBN of the gone edition not checked ({type(x_).__name__}: {x_})")
    return n


def house3350(e):
    """F3350: the audio house the recording names itself, only one of the closed list HOUSES3347: 'Books on tape presents ...', 'was produced in 1999 by Books on Tape', 'Copyright, 1995. The Publishing Mills'. The one that holds the recording's copyright goes first ('Clipper Audio presents', copyrighted by W. F. Howes), else two houses decide nothing. -> its name or ''"""
    text, last = f"{e.get('intro') or ''} . {e.get('credits') or ''}", lambda s: re.split(r'(?<=[A-Za-z]{3})\.\s+', s.strip())[-1]; got = {n for _, n in closing3349(ends3349(e))}
    if len(got) == 1: return next(iter(got))
    said = [last(m[1]) for m in [*RE_PRESENTS.finditer(str(e.get('intro') or '')[:600]), *RE_OPENS3340.finditer(str(e.get('intro') or '')[:120])]] + [m[1] for m in RE_MAKER3340.finditer(text) if re.search(r'(?i)\b(?:produced|recorded)\b', m[0][:m.start(1) - m.start()])]
    for s in said:
        w = _words3340(re.split(r'(?<=[A-Za-z]{3})\.\s', s)[0])
        while w and RE_LEGAL3340.fullmatch(w[-1]): w = w[:-1]
        if tuple(w) in HOUSES3347: got.add(HOUSES3347[tuple(w)])
    return next(iter(got)) if len(got) == 1 else ''


def fill3350(A, MF, Q, E, books, T, ids=()):
    """F3350 ('King Rat', 'The Terror': Books on Tape): an empty publisher gets the house the recording names. Never over a value, not where you emptied or undid it, not from the transcript of another file. -> number of books"""
    n = 0
    for l_, it, m in books:
        e, k, d = T.get(it['id']), f"{l_}_{it['id']}", (it.get('media') or {}).get('duration')
        if not e or m.get('publisher') or ids and it['id'] not in ids or it.get('path') != e.get('path') or not isinstance(d, (int, float)) or not isinstance(e.get('duration'), (int, float)) or abs(d - e['duration']) > SAME_S: continue
        if isinstance(e.get('title'), str) and e['title'] and not A._related846(e['title'], m.get('title')) or not (v := house3350(e)): continue
        try:
            f_ = E.full(it['id']); em = f_['media']['metadata']; wr = {}
            if em.get('publisher') or MF.held_(A, Q, k, it, 'publisher', f_['media'].get('tags')) or yours(A, A.journal_last(k, 'publisher')) or A.listing_value('publisher', v) in A._UNDONE_VAL.get((k, 'publisher'), ()): continue
            if A.abs_update(it['id'], k, em.get('title'), {'publisher': v}, em, SOURCE, written=wr) and wr: n += 1; logging.info(f"   🎙️ '{em.get('title')}': publisher {v} (named in the recording, F3350)" + (' (DRY_RUN, not saved)' if A.DRY_RUN else ''))
        except Exception as x_: logging.warning(f"   🎙️ '{m.get('title')}': publisher from the recording failed ({type(x_).__name__}: {x_})")
    return n


def drop_orders(A, k, asin):
    """The ASIN is another edition's: what was ordered or asked because the file does not have ITS length or chapters is void - the chain would load that edition over a complete file."""
    with A.IO_LOCK:
        if str(((A.rw_json(A.REDOWNLOAD_FILE) or {}).get(k) or {}).get('asin') or '').strip().upper() == asin: __import__('chapter_verdict').void_order(A, k); A.redownload_clear(k, verdict=True)
        A.forget_short1360(k, asin)  # an order that still waits for its second reading, too
        q = A.rw_json(A.REVIEW_FILE) or []; n = 0
        for x in q if isinstance(q, list) else ():
            if isinstance(x, dict) and x.get('key') == k and x.get('kind') in ('incomplete', 'too_long', 'wrong_file', 'chapters') and x.get('status', 'open') == 'open': A._close698(x, 'resolved', f"compared with {asin}, another reader's edition"); n += 1
        if n: A.rw_json(A.REVIEW_FILE, q)


TAKEN3385, TAKEN_DAYS3385 = 'asin_taken3385.json', 14


def taken3385(A, k, it, asin, names, was, aud):
    """An ASIN went because another reader was heard: its line in the log says all this, and here comes one in review.json for the chain (fix 'look': a question, never an order), so that a wrong case is seen. Kept for two weeks. Never a download order: it would bring the edition of the reader who is NOT heard over a good file."""
    import graphic_audio as GA
    v = GA.verdict3374(A, {'id': it.get('id'), 'min': float((it.get('media') or {}).get('duration') or 0) / 60}); m = (it.get('media') or {}).get('metadata') or {}; mins = lambda s: round(float(s or 0) / 60); f, r = mins((it.get('media') or {}).get('duration')), mins((aud or {}).get('runtime_sec')); now = time.time()
    why = f"ASIN {asin} taken off: heard {', '.join(names)}, so far {', '.join(was)}, this file {f} min, Audible's edition {r} min" + (f" ({', '.join((aud or {}).get('narrators_raw') or [])})" if (aud or {}).get('narrators_raw') else '')
    if v.get('kind') == 'edition' and str(v.get('asin') or '').upper() == asin: why += '; the importer had proved this product by its length only'
    if A.DRY_RUN: return
    with A.IO_LOCK:
        p = os.path.join(A.SCRIPT_DIR, TAKEN3385); d = A.rw_json(p, track=False); d = d if isinstance(d, dict) else {}
        d = {a: b for a, b in d.items() if isinstance(b, dict) and now - (b.get('ts') or 0) < TAKEN_DAYS3385 * 86400}
        d[k] = {'ts': int(now), 'title': m.get('title'), 'authors': [a.get('name') if isinstance(a, dict) else a for a in m.get('authors') or []], 'narrators': list(names), 'asin': asin, 'reason': why}; A.rw_json(p, d)


def back3385(A, books):
    """The book has that ASIN again (proven_editions, or you): nothing to look at any more."""
    p = os.path.join(A.SCRIPT_DIR, TAKEN3385); d = A.rw_json(p, track=False)
    if A.DRY_RUN or not isinstance(d, dict) or not d: return
    has = {f"{l_}_{it['id']}": str(((it.get('media') or {}).get('metadata') or {}).get('asin') or '').strip().upper() for l_, it, _ in books}
    left = {k: v for k, v in d.items() if not (isinstance(v, dict) and v.get('asin') and has.get(k) == str(v['asin']).upper())}
    if len(left) != len(d):
        with A.IO_LOCK: A.rw_json(p, left)


def told3389(A):
    """The dramas for review.json: {key: entry}"""
    d = A.rw_json(os.path.join(A.SCRIPT_DIR, DRAMAS3389), track=False); at = lambda t: time.strftime('%Y-%m-%d %H:%M', time.localtime(t))
    return {k: {'item_id': k.split('_', 1)[-1], 'title': v.get('title'), 'authors': v.get('authors') or [], 'narrators': [], 'asin': None, 'kind': 'drama', 'reason': v.get('reason'), 'fix': 'look', 'since': at(v['ts']), 'updated': at(v['ts']),
                'review': [{'kind': 'drama', 'reason': v.get('reason'), 'candidate': 'graphic_audio'}]} for k, v in (d if isinstance(d, dict) else {}).items() if isinstance(v, dict) and isinstance(v.get('ts'), (int, float))}


def told3385(A, now=None):
    """What review.json tells the chain about them: {key: entry}"""
    d = A.rw_json(os.path.join(A.SCRIPT_DIR, TAKEN3385), track=False); now = now or time.time(); at = lambda t: time.strftime('%Y-%m-%d %H:%M', time.localtime(t))
    return {k: {'item_id': k.split('_', 1)[-1], 'title': v.get('title'), 'authors': v.get('authors') or [], 'narrators': v.get('narrators') or [], 'asin': None, 'kind': 'asin_taken', 'reason': v.get('reason'), 'fix': 'look', 'since': at(v['ts']), 'updated': at(v['ts']),
                'review': [{'kind': 'asin_taken', 'reason': v.get('reason'), 'candidate': v.get('asin')}]} for k, v in (d if isinstance(d, dict) else {}).items() if isinstance(v, dict) and isinstance(v.get('ts'), (int, float)) and now - v['ts'] < TAKEN_DAYS3385 * 86400}


def open_entries(A): q = A.rw_json(A.REVIEW_FILE) or []; return {x.get('key') for x in q if isinstance(x, dict) and x.get('kind') == KIND and x.get('status', 'open') == 'open'} if isinstance(q, list) else set()


def close_reviews(A, seen, now):
    """Entries of this rule whose book is judged otherwise by now (now: {key: candidate} raised in this run)."""
    with A.IO_LOCK:
        q = A.rw_json(A.REVIEW_FILE) or []; n = 0
        for x in q if isinstance(q, list) else ():
            if not isinstance(x, dict) or x.get('kind') != KIND or x.get('status', 'open') != 'open': continue
            k = x.get('key'); v = seen.get(k)
            if v and v[1] != 'review' or k in now and now[k] != x.get('candidate'): A._close698(x, 'resolved', 'the recording and the book are judged otherwise now'); n += 1
        if n: A.rw_json(A.REVIEW_FILE, q)


def contra3403(A, e, shown):
    """The recording names somebody who is none of the readers shown (not 'Full Cast' and the like): decided first, with questions of their own."""
    hs = [h for h in e.get('heard') or [] if isinstance(h, str) and h.strip()]
    return bool(hs and shown) and not any(A.name_key(n) in A.NARR_PLACEHOLDERS for n in shown) and not nearest(A, hs, shown)


def wait3402(A, silent, top=0):
    """F3402 (2026-12-30: 'The Physician', 'The Story of Russia', 'The Honourable Schoolboy' and 'Danse Macabre' waited behind the three questions a run may ask; the log only counted them): why a book is not decided in this run."""
    if not A.USE_AUDIBLE_API: return 'Audible is not asked in this installation'
    if 'audible' in A.SOURCE_DOWN: return 'Audible does not answer today, the next run asks'
    return 'Audible gave no answer, the next run asks' if silent else f'the {top or SN.MAX_ASK} questions of this run are used up, the next run asks'


def run(A, only=()):
    """Every run, directly behind spoken_narrators.run(). only: the books of a quick run ('<lib>_<item>'). -> number of books written"""
    if A.recorder.RECORD_DIR or A.recorder.REPLAY_DIR: return 0
    T = SN.read(A)
    if not T: return 0
    import brake as BR, ebook_meta as E, main_fields as MF
    Q = __import__('abs_series'); E.A = A; ids = {k.partition('_')[2] for k in only or ()}; st = load(A); seen, stop, later, start = st['seen'], st['stop'], st['later'], int(time.time()); fresh = []
    books = [(l_, it, (it.get('media') or {}).get('metadata') or {}) for l_ in A.LIBRARY_IDS for it in E.items(l_)]; free = not BR.ON
    for l_, it, m in books:
        e, k = T.get(it['id']), f"{l_}_{it['id']}"; shown = names_of(m); d = (it.get('media') or {}).get('duration')
        if not e or not shown or ids and it['id'] not in ids or it.get('path') != e['path']: continue
        if not isinstance(e.get('duration'), (int, float)) or not isinstance(d, (int, float)) or abs(d - e['duration']) > SAME_S: continue  # another file, or it cannot be told
        asin = str(m.get('asin') or '').strip().upper(); mk = mark(A, e, m, asin, shown)
        if (seen.get(k) or [''])[0] == mk or not free and any(k in d_ and d_[k][0] == mk and 0 <= start - d_[k][1] < WINDOW for d_ in (stop, later)): continue
        fresh.append((l_, it, m, e, k, shown, asin, mk))
    A.journal_last('', 'title'); drop_override3348(A); MAKERS3340.clear(); MAKERS3340.update(makers3340(A, books)); rest_ = leftover3346(A, MF, Q, E, books, T, ids) + fill3350(A, MF, Q, E, books, T, ids)
    if not fresh: dramas3389(A, books, T); return rest_
    fresh.sort(key=lambda x: (not contra3403(A, x[3], x[5]), (seen.get(x[4]) or ['', ''])[1] not in ('unsure', 'review')))  # F3353 ('King Rat': 3 questions a run, asked in the order of the listing): books an older rule could not decide come first, only their verdict can change by a new one
    ser = lambda l_, m: [n for n, _ in A.split_series_name(m.get('seriesName') or '', E.lib_series_names732(l_)) if n]
    pool = SN.known(A, E, [(f"{l_}_{it['id']}", m, ser(l_, m)) for l_, it, m in books]); titles, plan, count, waits, asks = {}, [], {}, 0, False; silent, own_ask = [], [0]
    def said_(e, l_, m):
        try: L = SN.credits(A, e, m.get('title'), au_, ser(l_, m), (), ()) if (au_ := E.author_list732(m.get('authorName'))) else []
        except Exception: return []
        return list(dict.fromkeys(h for x_ in L or [] for h in x_ if h)) if all(None not in x_ for x_ in L or []) else []
    alias_ = aliases3340(A, T, books, said_); twins_ = twins3349(A, E, T, books, said_)  # F3340, F3349
    for _, _, m in books: titles.setdefault(A.name_key((E.author_list732(m.get('authorName')) or [''])[0]), set()).update(''.join(f) for f in SN.title_forms(A, m.get('title'), ()))
    for l_, it, m, e, k, shown, asin, mk in fresh:
        cnt, top = (own_ask, OWN_ASK) if ids or contra3403(A, e, shown) else (SN.ASKS, SN.MAX_ASK)  # F3403
        try:
            authors, series = E.author_list732(m.get('authorName')), ser(l_, m); here = {E.series_key732(n) for n in series if not Q.umbrella_series692(n)} - {''}
            own = SN.SET.get(k); aud = (A.SOURCE_STATE.get(k) or {}).get('aud'); aud = aud if isinstance(aud, dict) and asin and str(aud.get('asin') or '').upper() == asin else None
            if own and {A.name_key(n) for n in shown} == {A.name_key(n) for n in own['n']}:
                seen[k] = [mk, *seen.get(k, [0, 'same', start])[1:]]  # written from the recording: it stays (the verdict too, for the brake)
                if asin in own.get('x', ()) and not fixed(A, MF, Q, k, it, m, asin): plan.append((it, m, e, k, shown, asin, mk, 'asin', [], '', aud))  # a rescan of ABS took it from the file's tags again
                continue
            def ask(h, beside):
                nonlocal asks
                a = SN.ASKED.get(A.name_key(h)); uk = bool(a and not a['p'] and not a.get('uk') and A.map_language(str(e.get('language') or m.get('language') or '')) != 'German')
                if a and not uk or cnt[0] >= top or not A.USE_AUDIBLE_API or 'audible' in A.SOURCE_DOWN: return False
                cnt[0] += 1; r = SN.ask(A, h, e.get('language') or m.get('language'), beside, **({'store': 'www.audible.co.uk'} if uk else {}))
                if r is None: silent.append(1); SN.ASKS[0], own_ask[0] = SN.MAX_ASK, OWN_ASK; return False  # no answer: next run
                SN.ASKED[A.name_key(h)] = {**r, **({'uk': 1} if uk else {})}; asks = True; return True
            def edition(h):  # F2787, kept with the other answers
                nonlocal asks
                q = f"{A.name_key(h)}@{A.name_key(str(m.get('title')))}@{A.name_key(authors[0])}"
                if q not in SN.ASKED or not SN.ASKED[q]['p'] and not SN.ASKED[q].get('uk'):  # F3389: a 'no' of the American shop alone is asked once more
                    if cnt[0] >= top or not A.USE_AUDIBLE_API or 'audible' in A.SOURCE_DOWN: return None
                    cnt[0] += 1; r = SN.edition2787(A, h, m.get('title'), authors, series, e['intro'] + ' . ' + e['credits'], float(it['media']['duration']) / 60, [x_ for x_ in e['heard'] if isinstance(x_, str)])
                    if r is None: silent.append(1); SN.ASKS[0], own_ask[0] = SN.MAX_ASK, OWN_ASK; return None
                    SN.ASKED[q] = {'q': h, 'p': [[r['n'], [r['w']]]] if r else [], 'uk': 1, **({'m': r['m']} if r and r.get('m') else {})}; asks = True
                p = SN.ASKED[q]['p']; return {'n': p[0][0], 'w': p[0][1][0], 'm': SN.ASKED[q].get('m')} if p else {}
            def by_author(hs, twice):  # F3385, kept with the other answers
                nonlocal asks
                q = f"{'+'.join(sorted(A.name_key(h) for h in hs))}@@{A.name_key(authors[0])}" + ('' if twice else '@once')
                if q not in SN.ASKED:
                    if cnt[0] >= top or not A.USE_AUDIBLE_API or 'audible' in A.SOURCE_DOWN: return None
                    cnt[0] += 1; r = SN.by_author3385(A, hs, authors, twice)
                    if r is None: silent.append(1); SN.ASKS[0], own_ask[0] = SN.MAX_ASK, OWN_ASK; return None
                    SN.ASKED[q] = r; asks = True
                p = SN.ASKED[q]['p']; return p[0][0] if p else ''
            def house():  # F3389, kept with the other answers -> the publisher of the book's own ASIN, '' = none named, None = no answer
                nonlocal asks
                q = f"{asin}@house"
                if q not in SN.ASKED:
                    if cnt[0] >= top or not A.USE_AUDIBLE_API or 'audible' in A.SOURCE_DOWN: return None
                    cnt[0] += 1; found = ''
                    for d_ in dict.fromkeys(((aud or {}).get('domain') or 'www.audible.com', 'www.audible.com', 'www.audible.co.uk')):
                        try: r = A.get_audible_api(asin, d_)
                        except Exception as x_: logging.info(f"   🎙️ {asin}: its publisher is not known ({type(x_).__name__})"); r = None
                        if r is None: silent.append(1); SN.ASKS[0], own_ask[0] = SN.MAX_ASK, OWN_ASK; return None
                        if isinstance(r, dict): found = house_name3389((r.get('meta_raw') or {}).get('publisher')); break  # else 'missing' in this shop
                    SN.ASKED[q] = {'q': asin, 'p': [[found, [asin]]] if found else []}; asks = True
                p = SN.ASKED[q]['p']; return p[0][0] if p else ''
            lang = [A.map_language(str(v)) for v in (e.get('language'), m.get('language')) if v]
            x = {'t': m.get('title'), 'authors': authors, 'series': series, 'shown': shown, 'asin': asin, 'aud': aud, 'dur': float(it['media']['duration']), 'pub': m.get('publisher'), 'pool': pool, 'mates': {n for n, r in pool.items() if r['s'] & here},
                 'others': titles.get(A.name_key(authors[0])) if authors else (), 'book': {'s': here, 'a': {A.name_key(a) for a in authors}, 'p': {E.fold(m.get('publisher'))} - {''}}, 'cast': any(A.name_key(n) in A.NARR_PLACEHOLDERS for n in shown),
                 'by_author': by_author, 'house': house, 'same': same3385(A, e, k, it, aud, asin),
                 'houses': [p.get('name') if isinstance(p, dict) else p for p in [((aud or {}).get('meta_raw') or {}).get('publisher')]], 'fixed': fixed(A, MF, Q, k, it, m, asin), 'ask': ask, 'edition': edition, 'alias': alias_, 'twins': twins_, 'chapters': chapters3340(A, k)}
            if not authors or len(set(lang)) > 1 or isinstance(e.get('title'), str) and e['title'] and not A._related846(e['title'], m.get('title')): v, ns, why = 'unsure', [], 'the transcript of another book'
            else: v, ns, why = judge(A, e, x)
            # the name is known to a store of Audible's other than the first one asked ('Christopher Kay' of a British publisher)
            if v in ('review', 'unsure') and why.startswith('nobody knows') and (left := [h for h in ns if (a := SN.ASKED.get(A.name_key(h))) and not a['p'] and not a.get('uk')]):
                if ask(left[0], [h for h in ns if h != left[0]]): v, ns, why = judge(A, e, x)
                elif not (SN.ASKED[A.name_key(left[0])].get('uk') or A.map_language(str(e.get('language') or m.get('language') or '')) == 'German') and A.USE_AUDIBLE_API: v = 'wait'
            if x.get('no_house'): v = 'wait'  # F3389: whose edition it is was not answered: judged anew, not kept as decided
            if v == 'other' and {A.name_key(n) for n in ns} == {A.name_key(n) for n in shown}: v = 'same'
            if v in ('other', 'main', 'asin') and (ns and A.listing_value('narrators', ns) in A._UNDONE_VAL.get((k, 'narrators'), ()) or why != 'keep' and A.listing_value('asin', '') in A._UNDONE_VAL.get((k, 'asin'), ())): v = 'unsure'  # you undid it
        except Exception as x_: logging.warning(f"   🎙️ '{m.get('title')}': narrator not compared with the recording ({type(x_).__name__}: {x_})"); continue
        if v == 'wait': waits += 1; logging.info(f"   🎙️ '{m.get('title')}': the recording names {', '.join(dict.fromkeys(h for h in e['heard'] if isinstance(h, str))) or 'somebody else'}, the book keeps {', '.join(shown)} for now - {wait3402(A, silent, top)}"); continue
        if v == 'unsure' and ns and why: logging.info(f"   🎙️ '{m.get('title')}': the recording names {', '.join(ns)}, the book keeps {', '.join(shown)} - {why}")
        if v in ('other', 'main', 'asin', 'review'): plan.append((it, m, e, k, shown, asin, mk, v, ns, why, aud))
        else: seen[k] = [mk, v, start]
        count[v] = count.get(v, 0) + 1
    # the mass brake: over everything judged within a day, else many small runs would slip through
    keys = {p[3] for p in plan}; past = {k: v for k, v in seen.items() if k not in keys}; late = [v for v in past.values() if start - WINDOW <= v[2] <= start]; wrong = lambda vs: sum(v[1] in ('other', 'asin') for v in vs)
    bad = [p for p in plan if p[7] != 'review']; again = {p[3] for p in bad if p[3] in stop}; new = [p for p in bad if p[3] not in again]; many = lambda n, of: n >= MIN_STOP and n > SHARE * of
    full = 0
    if bad and not free:
        halt = []; n_bad, n_all = len(new) + wrong(late), len(late) + len(plan) - len(again)
        if new and many(n_bad, n_all): halt = plan
        elif again and many(len(bad) + wrong(past.values()), len(past) + len(plan)): halt = [p for p in bad if p[3] in again]  # against everything judged so far: a single bad night stays out
        if halt:
            (logging.info if stop else logging.warning)(f"   🛑 Narrators from the recordings: {sum(p[7] != 'review' for p in halt)} of {n_all + len(again)} newly heard books would get another narrator - far too many, the transcripts may be wrong. Nothing is written "
                                                        f"(e.g. {'; '.join(repr(str(p[1].get('title'))) + ': ' + ', '.join(p[4]) + ' -> ' + ', '.join(p[8] or p[4]) for p in [p for p in halt if p[7] != 'review'][:3])}). They are judged again tomorrow, a run with BRAKE=false writes them.")
            stop.update({p[3]: [p[6], start] for p in halt}); gone = {p[3] for p in halt}; plan = [p for p in plan if p[3] not in gone]; bad = [p for p in bad if p[3] not in gone]
        room = max(0, MAX_DAY - wrong(late))
        if len(bad) > room: rest = {p[3]: [p[6], start] for p in bad[room:]}; later.update(rest); plan = [p for p in plan if p[3] not in rest]; full += len(rest)
    back3385(A, books); dramas3389(A, books, T)
    listed = open_entries(A) if any(p[7] == 'review' for p in plan) else set()
    done, raised = 0, {}
    for it, m, e, k, shown, asin, mk, v, ns, why, aud in plan:
        t = m.get('title')
        if v == 'review':
            if k not in listed and len(listed) >= MAX_OPEN: full += 1; later[k] = [mk, start]; continue  # its turn comes when there is room, asked once a day
            listed.add(k); A.add_review(k, t, KIND, ', '.join(ns), f"the recording names {', '.join(ns)}, the book shows {', '.join(shown)} - {why}", ctx={'narrators': ns}); raised[k] = ', '.join(ns); seen[k] = [mk, v, start]; continue
        try:
            f_ = E.full(it['id']); em = f_['media']['metadata']; now = f_['media'].get('duration') or 0; low = lambda s: str(s or '').strip().upper()
            if em.get('title') != t or f_.get('path', it['path']) != e['path'] or abs(now - e['duration']) > SAME_S or {A.name_key(n) for n in em.get('narrators') or []} != {A.name_key(n) for n in ', '.join(shown).split(', ')} \
                    or low(em.get('asin')) != asin or MF.held_(A, Q, k, it, 'narrators', f_['media'].get('tags')) or MF.held_(A, Q, k, it, 'asin', f_['media'].get('tags')): continue
            up = {**({'narrators': ns} if ns else {}), **({'asin': why[8:] if why.startswith('edition:') else ''} if asin and why != 'keep' else {})}; wr = {}; was = SN.SET.get(k)
            if 'asin' in up: up.update(of_edition3340(A, MF, Q, k, it, em, f_['media'].get('tags'), with_house3385(A, aud, asin, em), e, why.startswith('edition:')))
            SN.GONE.discard(k)
            if not A.abs_update(it['id'], k, t, up, em, SOURCE, written=wr) or not wr: continue
            done += 1; seen[k] = [mk, v, start]; stop.pop(k, None); names = wr.get('narrators') or list(em.get('narrators') or [])
            logging.info(f"   🎙️ '{t}': " + (f"narrator {', '.join(shown)} -> {', '.join(names)} (named in the recording)" if 'narrators' in wr else f"narrator {', '.join(shown)} confirmed by the recording")
                         + (f"; ASIN {asin} removed: its edition is read by {', '.join((aud or {}).get('narrators_raw') or [])} and has {round(((aud or {}).get('runtime_sec') or 0) / 60)} min, this file {round(now / 60)}" if 'asin' in wr else '') + (' (DRY_RUN, not saved)' if A.DRY_RUN else ''))
            if A.DRY_RUN: continue
            if v == 'main': SN.SET[k] = {'t': t, 'n': names, 'm': round(now / 60), 'g': ns[0], 'b': shown, 'p': SN.said_print(e)}; SN.save(A); continue  # F1722: Audible's edition stays the book's, its names are no hearsay (no FILLED_NARR), nothing is searched again
            SN.SET[k] = {'t': t, 'n': names, 'm': round(now / 60), 'p': SN.said_print(e), **({'o': shown} if 'narrators' in wr else {'o': was['o']} if was and was.get('o') else {}), **({'x': sorted({asin, *((was or {}).get('x') or ())})} if 'asin' in wr else {})}; A.FILLED_NARR.add(k); SN.save(A)  # at once: a killed run must not leave the new values without their guard
            if 'asin' in wr:
                with A.IO_LOCK: A.ASIN_OWNERS.get(asin, set()).discard(k)
                drop_orders(A, k, asin); up.get('asin') or taken3385(A, k, f_, asin, ns or names, shown, aud)
            r = A.rw_json(A.RECHECK_FILE) or {}; r[k] = datetime.now(timezone.utc).isoformat(timespec='seconds'); A.rw_json(A.RECHECK_FILE, r)  # the next full run looks for this reader's edition and renews the ratings
        except Exception as x_: logging.warning(f"   🎙️ '{t}': narrator from the recording failed ({type(x_).__name__}: {x_})")
    if asks: SN.save(A)
    say = {'same': 'confirmed', 'other': 'another narrator', 'main': 'the author in front of his guests', 'asin': 'another ASIN edition', 'review': 'for the review list', 'unsure': 'not certain', 'none': 'name nobody'}
    if count: logging.info(f"   🎙️ Recordings compared with the narrators: {sum(count.values())} new transcripts - " + ', '.join(f'{count[v]} {s}' for v, s in say.items() if count.get(v)) + (f'; {waits} wait for a later run' if waits else '') + (f'; {full} put off to tomorrow' if full else ''))
    if not A.DRY_RUN:
        live = {f"{l_}_{it['id']}" for l_, it, _ in books}; st['seen'] = {k: v for k, v in seen.items() if k in live or k.partition('_')[0] not in A.LIBRARY_IDS}; st.update({f: {k: v for k, v in d_.items() if k in live and k not in st['seen']} for f, d_ in (('stop', stop), ('later', later))})
        if raised or any(v[1] == 'review' for v in seen.values()) or len(count) > 0: close_reviews(A, seen, raised)
        A.rw_json(os.path.join(A.SCRIPT_DIR, STATE_FILE), {**st, **({'over3348': sorted(g_)} if (g_ := gone3348(A)) else {})})
    return done + rest_
