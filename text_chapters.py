"""F1150 (2026-12-23): chapter marks the audiobook chain found by comparing the audio with the text of the e-book, one JSON per audiobook
({asin, title, path, duration, audio_bytes, chapters: [{title, start}]}). The chain puts them into <config>/text_chapters (TEXT_CHAPTERS_DIR; its own folder is
not mounted here); chapter_check.py takes them over in the next check, before it lays Audible's list on the pauses (F3621): judge() says yes or names the reason.
State cache/text_chapters.json {file: {'f': size|time of the JSON, 'p': print of the audio, 'v': 'taken' / 'refused', 'why', 'ts'}}: a file is decided once - again only
when it or the audio is another one -, so chapters you set in ABS afterwards stay."""
import difflib, bisect, json, os, re, time, unicodedata
from collections import Counter

import embed_new as EN

RULES = 7             # of judge(): refused files are looked at again under a new one
STATE = os.path.join('cache', 'text_chapters.json')
MAX_BYTES, MAX_FILES = 2_000_000, 20_000
# 'the first chapter begins at about 0': the publisher's announcement before it is part of the first chapter. Audible's 3,802 lists with 'Opening Credits':
# half of them 20 s, 94 % at most 90 s; what is longer hides a prologue or a foreword ('Valiant': first mark at 223 s, Audible has a Prologue there)
LEAD_S = float(os.getenv('TEXT_CHAPTERS_LEAD', '90') or 90)
SAME_S = 1.0          # the length of the audio may differ by that (rounding)
PAUSE_SHARE = 0.8     # of the inner starts at a pause, what Audible's lists need too (chapter_audio.silence_align)
MAX_CHANCE = 0.05     # ... and not by chance: 1 of 1 at a pause proves nothing in a file full of pauses
OPENING_S = 600.0     # the chain's own first entry 'Opening' (since 2026-12-23 16:42) may be longer than LEAD_S, it names what stands there; not a whole hidden chapter
NEAR_S = 15.0         # late(): how far around a mark the longer pause is looked for
RE_OPENING = re.compile(r'(?i)^\W*(?:opening(?: credits)?|intro|vorspann)\W*$')
RE_ANCHOR = re.compile(r'(?i)^\W*(?:(?:page|pg|p|seite|split|index|calibre|anchor|id|toc|text|html|xhtml|item|filepos)[\s_-]*\d+|\S+\.x?html?(?:#\S*)?)\W*$')  # places in the e-book, no names


def folder(data_dir): return os.getenv('TEXT_CHAPTERS_DIR') or os.path.join(data_dir, 'text_chapters')


def _norm(p): return unicodedata.normalize('NFC', re.sub(r'/+', '/', str(p or '').replace('\\', '/')).strip('/'))


def load(data_dir):
    """{file name: {'f': size|time, 'd': its content} or {'f', 'bad': reason}}; {} without the folder."""
    d, out = folder(data_dir), {}
    try: names = sorted(n for n in os.listdir(d) if n.lower().endswith('.json') and not n.startswith('.'))[:MAX_FILES]
    except OSError: return {}
    for n in names:
        p = os.path.join(d, n)
        try:
            st = os.stat(p); e = out[n] = {'f': f'{st.st_size}|{int(st.st_mtime)}|{RULES}{"t" * __import__("track_lists").on()}'}
            if st.st_size > MAX_BYTES: e['bad'] = 'the file is too big'; continue
            with open(p, encoding='utf-8') as f: v = json.load(f)
            if not isinstance(v, dict) or not isinstance(v.get('chapters'), list) or not (v.get('path') or v.get('asin')): e['bad'] = 'not the agreed form (asin / path, chapters)'
            else: e['d'] = {**v, '_t': int(st.st_mtime)}
        except (OSError, ValueError, RecursionError) as x: out.setdefault(n, {'f': ''})['bad'] = f'not readable ({type(x).__name__})'
    return out


def assign(files, books):
    """{key: file name}: books = [(key, path in ABS, ASIN)]. By the folder; by the ASIN only when no book lies in that folder and just one book has it.
    Two files for one folder (the ASIN, their name, was corrected): the newest one counts."""
    by_path, by_asin, out = {}, {}, {}; age = lambda x: int((str(x[1].get('f') or '').split('|') + ['0'])[1] or 0)
    for n, e in sorted(files.items(), key=age, reverse=True):
        if not (v := e.get('d')): continue
        if p := _norm(v.get('path')): by_path.setdefault(p, n)
        if a := str(v.get('asin') or '').strip().upper(): by_asin.setdefault(a, []).append(n)
    asins = {}
    for key, path, asin in books:
        parts = _norm(path).split('/')
        if n := next((by_path[p] for i in range(len(parts)) if (p := '/'.join(parts[i:])) in by_path and i < len(parts) - 1), None): out[key] = n
        if a := str(asin or '').strip().upper(): asins.setdefault(a, []).append(key)
    used = set(out.values())
    for a, keys in asins.items():
        left = [n for n in by_asin.get(a, ()) if n not in used]
        if len(keys) == 1 and len(left) == 1 and keys[0] not in out: out[keys[0]] = left[0]
    return out


def due(state, name, f, fp):
    """Not decided yet, or the JSON is another one since; a refused one also when the audio is (a list taken over is done: an embed writes the file anew)."""
    s = state.get(name)
    if not isinstance(s, dict) or s.get('f') != f: return True
    return s.get('v') != 'taken' and bool(fp) and not EN.same_print(s.get('p'), fp)


def lists3624(item):
    """F3624 (owner 2027-01-01): which books may get a list from text_chapters. TEXT_LISTS=on (the default since F3625 keeps what the book has): every book; empty: only a book without chapters, or with a single one; off: none.
    What is held back here is NOT noted as refused: it is judged as soon as the switch allows it."""
    m = os.getenv('TEXT_LISTS', '').strip().lower()
    if m in ('off', '0', 'false', 'no'): return False
    if m in ('', 'on', '1', 'true', 'yes'): return True
    md = (item or {}).get('media') or {}; n = len(md['chapters']) if isinstance(md.get('chapters'), list) else md.get('numChapters')
    return isinstance(n, int) and n < 2


def kept3624(data_dir, key, item, chs=None):
    """F3624: the book has the list taken from the text of its e-book, for the file it still has, and it is proven (at the file's pauses, or heard and as long as Audible's chapters): no later run lays Audible's list over it."""
    m = item.get('media') or {}; chs = m.get('chapters') or [] if chs is None else chs; emb = None
    if len(chs) < 2: return False
    for n, x in EN.load(os.path.join(data_dir, STATE)).items():
        if not isinstance(x, dict) or x.get('key') != key or x.get('v') != 'taken': continue
        if not EN.same_audio(x.get('p'), item):
            emb = EN.load(EN.embedded_file(data_dir)) if emb is None else emb
            if not EN.embed_only_change(key, x.get('p'), EN.file_print(item), emb): continue
        import abs_ratings as A, chapter_audio as CA
        sil, why = CA.known3614(item, A.SILENCE_CACHE_DIR), re.match(r'(\d+) chapters \((\d+) of (\d+) starts at a pause', str(x.get('why') or ''))
        if x.get('m') and x['m'] == mark3625(chs): return str(x.get('why') or '') or True
        if not (CA.on_pause_share(chs, sil) >= PAUSE_SHARE if sil else why and int(why[1]) == len(chs)): continue
        try:
            with open(os.path.join(folder(data_dir), n), encoding='utf-8') as f: rows = [float(c['start']) for c in json.load(f)['chapters']]
        except (OSError, ValueError, KeyError, TypeError): rows = []
        if A.text_list1150(key, chs) or len(rows) == len(chs) and all(abs(a - float(c.get('start') or 0)) <= 1 for a, c in zip(rows[1:], chs[1:])): return True
    return False


def mark3625(chs): return f"{len(chs)}|{sum(float(c.get('start') or 0) for c in chs):.0f}"


def spoken3625(v, n):
    """The chain heard the announcements themselves: 'heard' at every mark of the JSON, true for at least 90 % of them. 'heard_share' alone is nobody's proof. -> how many, 0 = no proof"""
    marks = [c if isinstance(c, dict) else {} for c in v['chapters']][1:]; k = sum(c.get('heard') is True for c in marks)
    return k if n >= 4 and len(marks) == n and all(isinstance(c.get('heard'), bool) for c in marks) and k >= 0.9 * n else 0


def pending(data_dir, items):
    """The books of a listing [(key, item)] with a chapter file to be decided (webui.core.chapter_auto_keys)."""
    files = load(data_dir)
    if not files: return []
    st = EN.load(os.path.join(data_dir, STATE)); its = dict(items)
    who = assign(files, [(k, it.get('path'), ((it.get('media') or {}).get('metadata') or {}).get('asin')) for k, it in its.items()])
    return [k for k, n in who.items() if not EN.chapters_locked(its[k]) and lists3624(its[k]) and due(st, n, files[n]['f'], EN.file_print(its[k]))]


def waiting3621(data_dir, key, item):
    """F3621 (owner 2027-01-01: the list found with the text of the e-book goes before Audible's list laid on the pauses): a list made for this very file (length and size) waits for the next chapter check, which judges it."""
    files = load(data_dir) if os.path.isdir(folder(data_dir)) else {}
    if not files or not lists3624(item): return False
    m = item.get('media') or {}; st = EN.load(os.path.join(data_dir, STATE)); n = assign(files, [(key, item.get('path'), (m.get('metadata') or {}).get('asin'))]).get(key)
    if not n or EN.chapters_locked(item) or not due(st, n, files[n]['f'], EN.file_print(item)): return False
    v = files[n]['d']; size = [((a or {}).get('metadata') or {}).get('size') for a in m.get('audioFiles') or [] if not (a or {}).get('exclude')]
    try: return abs(float(v.get('duration') or 0) - float(m.get('duration') or 0)) <= SAME_S and int(v.get('audio_bytes') or 0) == sum(int(x) for x in size) > 0
    except (TypeError, ValueError): return False


RE_DATE = re.compile(r'(?i)^\W*\d{1,2}(?:\.|st|nd|rd|th)?\s*(?:jan|feb|mär|mar|apr|mai|may|jun|jul|aug|sep|okt|oct|nov|dez|dec)[a-zä]*\b(?:\W|$)')


def numbers(titles):
    """The chapter numbers of titles like 'Chapter Six', '12: CROZIER', 'IV. Gifts' in their order (others are left out)."""
    from ebook_content import number, NUM_WORDS
    out = []
    for t in titles:
        if RE_DATE.match(str(t)): continue   # F3633: '4. März' ('Der Schwarm') is no chapter 4
        w = re.sub(r'[^a-z0-9äöüß]+', ' ', re.sub(r'(?i)^(\W*(?:chapter|kapitel))(?=\d)', r'\1 ', str(t)).lower()).split()   # ('Kapitel59')
        named = bool(w) and w[0] in ('chapter', 'kapitel')
        w = w[1:] if named else w[:1] if re.match(r'\s*(?:\d{1,3}|[IVXL]{1,7})\s*(?:[.:]|$)', str(t)) else []
        if not w: continue
        q = number(w[0]) or _roman(w[0])
        tens = {'twenty': 20, 'thirty': 30, 'forty': 40, 'fifty': 50, 'sixty': 60, 'seventy': 70, 'eighty': 80, 'ninety': 90}
        if w[0] in tens: q = tens[w[0]] + (NUM_WORDS[w[1]] if len(w) > 1 and w[1] in NUM_WORDS and NUM_WORDS[w[1]] < 10 and not re.fullmatch('[ivx]+', w[1]) else 0)
        if q and float(q).is_integer(): out.append(int(q))
    return out


_ONES = 'ein zwei drei vier fünf sechs sieben acht neun'.split()
_EN = 'first second third fourth fifth sixth seventh eighth ninth tenth eleventh twelfth thirteenth fourteenth fifteenth sixteenth seventeenth eighteenth nineteenth'.split()
ORDINALS = {w: i for i, l in enumerate('erst zweit dritt viert fünft sechst siebt|siebent acht neunt zehnt elft zwölft dreizehnt vierzehnt fünfzehnt sechzehnt siebzehnt achtzehnt neunzehnt'.split(), 1) for w in l.split('|')} \
    | {(f'{o}und' if o else '') + t + 'st': 10 * i + j for i, t in enumerate('zwanzig dreißig vierzig fünfzig sechzig siebzig achtzig neunzig'.split(), 2) for j, o in enumerate(['', *_ONES])} \
    | {w: i for i, w in enumerate(_EN, 1)} \
    | {t + ('y' if not j else 'y' + _EN[j - 1]) if j else t + 'ieth': 10 * i + j for i, t in enumerate('twent thirt fort fift sixt sevent eight ninet'.split(), 2) for j in range(10)}
RE_ORDINAL = re.compile(r'\W*(?:(?:the|das|der) )?([a-zäöüß]+(?:-[a-z]+)?) (chapter|kapitel|part|teil|book|buch|band)\b|\W*(chapter|kapitel|part|teil|book|buch|band) (?:the |der |das )?([a-zäöüß]+(?:-[a-z]+)?)\b')


def ordinals(titles):
    """F3633: {'chapter': [5], 'teil': [...]}: the numbers of 'FÜNFTES KAPITEL: ...', 'Zweiter Teil', 'Chapter the Twenty-First', each kind of entry by itself; numbers() does not know them."""
    out = {}
    for t in titles:
        if not (m := RE_ORDINAL.match(re.sub(r'\s+', ' ', str(t or '').lower().replace('dreissig', 'dreißig')))): continue
        w, kind = (m[1] or m[4]).replace('-', ''), m[2] or m[3]; n = ORDINALS.get(w) or ORDINALS.get(re.sub(r'e[srnm]?$', '', w)) if re.search(r'(?:t|d|st)(?:e[srnm]?)?$|th$', w) else None
        if n: out.setdefault(kind, []).append(n)
    return out


def holes(titles):
    """F3633: why a list from the text has a hole that its names show ('' = none): an entry nobody can read ('–': 'Transatlantik', the chain looks for its name), or written ordinals with a gap ('Momo': the contents of the e-book lack 'FÜNFTES KAPITEL').
    A list may begin with a later number (the second volume of one numbering), but not with the second."""
    if (i := next((i for i, t in enumerate(titles) if not re.search(r'[^\W_]', str(t or ''))), None)) is not None: return f"entry {i + 1} has no readable name ('{str(titles[i] or '').strip()}')"
    for kind, n in ordinals(titles).items():
        if (gap := next(((a, b) for a, b in zip([1] * (n[0] == 2) and [0, *n] or n, [*n] if n[0] == 2 else n[1:]) if b not in (a, a + 1, 1)), None)): return f"after the {kind} number {gap[0]} comes number {gap[1]}: one is missing"
    return ''


def _roman(w):
    if not re.fullmatch(r'(?=.)(?:xc|xl|l?x{0,3})(?:ix|iv|v?i{0,3})', w): return None
    v = {'i': 1, 'v': 5, 'x': 10, 'l': 50, 'c': 100}; n = [v[c] for c in w]
    return sum(-a if b > a else a for a, b in zip(n, [*n[1:], 0]))


def late(starts, sil):
    """A constant shift the share at the pauses does not see: after 'Chapter One' the reader pauses again, so a list some seconds LATE sits at that second pause (9 of 21 good
    lists passed 5 s late). (n marks at the longest pause within NEAR_S, n whose longest pause ends one common distance before them, n with any other pause at one common distance before them).
    Good lists: 60 - 100 % / at most 25 % / at most 60 %; 3 - 12 s late: 0 - 20 % / 60 - 100 % / 90 - 100 %."""
    ps = sorted((a, b) for a, b in sil if b - a >= 1.0); at, w = [a for a, _ in ps], max((b - a for a, b in ps), default=0)
    top, far, before = 0, [], []
    for t in starts:
        near = [q for q in ps[bisect.bisect_left(at, t - NEAR_S - w):bisect.bisect_right(at, t + NEAR_S)] if q[1] >= t - NEAR_S]
        before.append([t - b for _, b in near if t - b >= 2])
        if not near: continue
        a, b = max(near, key=lambda q: q[1] - q[0])
        if a - 1 <= t <= b + 1: top += 1
        elif t > b: far.append(t - b)
    any_ = [x for q in before for x in q]
    return top, max((sum(abs(x - m) <= 1.5 for x in far) for m in far), default=0), max((sum(any(abs(x - m) <= 1 for x in q) for q in before) for m in {round(x * 2) / 2 for x in any_}), default=0)


def heard(v, chs, sil, dur):
    """The chain's 'heading' (it heard the chapter's announcement right there) for a list whose starts are not at the pauses ('Lies Sleeping': music between the pause and 'Chapter One').
    -> (True, why) / (False, ''  or '; ...'). It is the chain's word, so at least 90 % of the starts need it or a pause, AND the file's own pauses must confirm the time line:
    the silences the chain names ('pause', >= 0.6 s) are where we measured some and the list is not late(); or, when it names hardly any, 80 % of the starts follow a pause at one
    distance of at most 10 s (the music). JSON files without the two fields never come through here."""
    import chapter_audio as CA
    rows = [c if isinstance(c, dict) else {} for c in v['chapters']][1:]; at = [c['start'] for c in chs[1:]]; n = len(at)
    if n < 8 or not any(c.get('heading') is True for c in rows): return False, ''
    both = sum(c.get('heading') is True or CA.on_pause_share([{'start': 0}, {'start': t}], sil) == 1 for c, t in zip(rows, at))
    if both < 0.9 * n: return False, f', {both} at a pause or a chapter announcement'
    ps = sorted((float(a), float(b)) for a, b in sil); first = [a for a, _ in ps]; w = max(b - a for a, b in ps)
    hit = lambda t: any(b >= t - 0.3 for _, b in ps[bisect.bisect_left(first, t - 0.3 - w):bisect.bisect_right(first, t + 0.3)])
    said = [t for c, t in zip(rows, at) if isinstance(c.get('pause'), (int, float)) and c['pause'] >= 0.6]
    if len(said) >= 5:
        k = sum(map(hit, said)); top, far, every = late(at, sil)
        if k < len(said) * 2 / 3 or CA._tail(len(said), k, sum(hit((i + 0.5) * dur / 4000) for i in range(4000)) / 4000) > 0.001: return False, f"; only {k} of the {len(said)} silences the chain names are in the file"
        if far > top or every >= PAUSE_SHARE * n or any(sum(hit(t + x / 2) for t in said) > k for x in range(-30, 31) if abs(x) >= 3): return False, '; the list is shifted'   # another place fits its silences better
        return True, f'{both} of {n} starts at a pause or a chapter announcement, {k} of {len(said)} of its silences found in the file'
    long_ = [(a, b) for a, b in ps if b - a >= 1.0]; gap = [[t - b for _, b in long_ if 0 < t - b <= 10] for t in at]
    k = max((sum(any(abs(x - m) <= 1 for x in g) for g in gap) for m in {x for g in gap for x in g}), default=0)
    if k < PAUSE_SHARE * n or CA._tail(n, k, min(1.0, 2 * len(long_) / dur)) * 5 > MAX_CHANCE: return False, '; nothing in the file confirms the announcements'
    return True, f'{both} of {n} starts at a chapter announcement, {k} of them the same few seconds after a pause (music)'


HEARD3625 = "chapter announcements heard in the file, the chapters as long as Audible's"


def breaks_off(ln, dur):
    """The last chapter is far too long: the list stops before the end (0 of 4,690 lists of Audible's)."""
    return len(ln) > 3 and ln[-1] > 3600 and ln[-1] > dur / 4 and ln[-1] > 4 * sorted(ln[:-1])[(len(ln) - 1) // 2]


RE_BARE = re.compile(r'(?i)^\W*(?:chapter|kapitel|part|teil|section|abschnitt)?\W*(?:\d{1,4}|[ivxlc]+)\W*$')


def file_pieces(v, ln, least=4):
    """F3636 ('Five Little Pigs': 'Chapter 1' to '9', 37 to 43 min each, nobody announces one): nothing but numbers, no announcement ('heading') in the whole file, and every piece but the last as long as the others (spread below 10 %): the files of the e-book, no chapters. -> why, '' = fine"""
    import chapter_titles as CT
    rows = [(str(c.get('title') or ''), c.get('heading'), l) for c, l in zip(v['chapters'], ln)]; rows = rows[bool(rows and RE_OPENING.match(rows[0][0])):]; l = [x for *_, x in rows[:-1]]; m = sum(l) / len(l) if l else 0
    if len(l) < least or any(h is True or CT.real(t) and not RE_BARE.match(t) for t, h, _ in rows): return ''
    s = (sum((x - m) ** 2 for x in l) / len(l)) ** 0.5 / m; return f"its {len(rows)} entries are only numbers, none is announced, and all last about {m / 60:.0f} min (spread {s:.0%}): pieces of the e-book's file, no chapters" if s < 0.1 else ''


def bulk(chs):
    """Entries without the credits at both ends."""
    import text_merge as TM
    return sum(k[0] not in ('open', 'end') for k in TM.kinds(chs or []))


def sides(titles, lens):
    """F3643 (62 books on 2027-01-01 counted as right with them, their marks sit at pauses): numbered pieces of one length, the formula of file_pieces, from 28 min on or below 5 min - the sides of discs or tapes. Evenly long chapters of 10 to 27 min are real in many serial novels."""
    import text_merge as TM
    if len(titles) > 4: z = [(t, x) for (t, x), k in zip(zip(titles, lens), TM.kinds([{'title': t, 'start': 999} for t in titles])) if k[0] not in ('open', 'end')]; titles, lens = [t for t, _ in z], [x for _, x in z]   # F3644 'Smoke Bitten'
    l = [float(x or 0) for x in lens[:-1]]; m = sum(l) / len(l) if l else 0
    return len(titles) > 3 and not 300 <= m < 1680 and bool(file_pieces({'chapters': [{'title': t} for t in titles]}, [float(x or 0) for x in lens], 3))


def own_sides(chs): return sides([str(c.get('title') or '') for c in chs or []], [float(c.get('end') or 0) - float(c.get('start') or 0) for c in chs or []])
def aud_sides(aud): a = (aud or [None])[0] or []; return sides([str(r[2] or '') for r in a], [r[1] for r in a])


def excused(aud, rows, dur):
    """F3643: the chapter numbers of Audible's list nobody has to miss in a list from the text. Audible often only counts its entries ('Chapter 1' to 'Chapter 16'), and the number says nothing about a chapter of the book:
    it stands where the text has an entry without a number ('Grave Goods': the author's note); it counts the prologue, too, entry by entry as long as the text's ('Confessional'); its entries lie nowhere near the chapters ('The Island of Sheep': 50 pieces, 'Moab Is My Washpot');
    or one short piece is left behind the last chapter of a list that fits it mark by mark ('Sandry's Book')."""
    a = [(float(r[0]), float(r[1] or 0), str(r[2] or '')) for r in (aud or [None])[0] or []]; ns = [n for r in a for n in numbers([r[2]])]; told_ = set(numbers([t for _, t in rows]))
    if len(a) < 2: return set()
    tol = 30 + min(300, abs(a[-1][0] + a[-1][1] - dur)); at = [s for s, t in rows if s and not numbers([t])]
    free = {n for s, _, t in a for n in numbers([t]) if any(abs(s - x) <= tol for x in at)}
    if ns != list(range(1, len(a) + 1)) or len(a) < 4: return free
    text = [s for s, t in rows if not RE_OPENING.match(t)]; text = [0.0, *text[1:]]
    if len(text) >= len(a) and all(abs(s - x) <= 30 + 0.012 * x for (s, _, _), x in zip(a, text)): return set(ns)
    num = [(s, numbers([t])[0]) for s, t in rows if numbers([t])]; near = lambda x, s: abs(x - s) <= 15 + 0.004 * s
    if len(num) >= 4 and [n for _, n in num] == list(range(1, len(num) + 1)) and all(any(near(s, x) for s, _, _ in a) for x, _ in num):   # F3644: every chapter of the text stands at a mark of Audible's, which also counts the opening, the credits or a cut inside chapter 8 ('Career of Evil', 'The Hobbit')
        l = sorted(x[1] for x in a); rest = [(s, n) for s, n, _ in a if not any(near(s, x) for x, _ in rows)]
        if len(rest) <= 2 and all(s < num[-1][0] or n < 0.35 * l[len(l) // 2] for s, n in rest): return set(ns)
    best = max(sum(any(abs(s + o - x) <= 15 for s, _, _ in a) for x in text[1:]) for o in range(-120, 121, 10)) if len(text) > 4 else len(text)
    if best <= 0.3 * (len(text) - 1): return set(ns)
    l = sorted(x[1] for x in a[:-1])
    if told_ == set(ns[:-1]) and a[-1][1] < 0.35 * l[len(l) // 2] and all(any(abs(s - x) <= 10 for x in text) for s, _, _ in a[:-1]): free.add(ns[-1])
    return free


def told(titles):
    """F3643: the titles, for counting only, with their chapter number in front where it stands behind a part or a place: 'Part 2 - Into the Wilderness - Chapter 6 - ...', 'Falling In 1' before '2', 'VII - 49' between '48' and '50'; sections '1.', '2.' inside 'Chapter Three' do not count ('Inferno').
    Only when that closes every hole; else as they are."""
    broken = lambda l: any(b not in (a, a + 1, 1) for a, b in zip(l, l[1:])); ts = [str(t or '') for t in titles]
    if not broken(numbers(ts)): return titles
    deep = [f'Chapter {m[1]}' if not numbers([t]) and (m := re.search(r'(?i)\s[-–—:]\s*(?:chapter|kapitel)\s+([\w-]+)', t)) and numbers([f'Chapter {m[1]}']) else t for t in ts]
    inner = [int(m[1]) if (m := re.search(r'\s(\d{1,3})\W*$', t) or re.search(r'\s[-–—]\s*(\d{1,3})\.\s', t)) else None for t in deep]
    named = [bool(re.match(r'(?i)\W*(?:chapter|kapitel)\b', t)) for t in deep]; out, last = list(deep), None
    if any(named):   # two levels: every section has to follow the one before it, the first may stand in the name of its chapter
        for i, t in enumerate(deep):
            n = next(iter(numbers([t])), None)
            if named[i]: last = inner[i]
            elif n is not None:
                if n != (last or 0) + 1: return deep if not broken(numbers(deep)) else titles
                last, out[i] = n, 'section'
    else:
        for i, t in enumerate(deep):
            n = next(iter(numbers([t])), None)
            if n is None and inner[i] and inner[i] in (1, (last or 0) + 1) and next(iter(numbers(deep[i + 1:i + 2])), None) == inner[i] + 1: n, out[i] = inner[i], str(inner[i])
            last = n or last
    return titles if broken(numbers(out)) else out


def chapter_list(v, dur, sil, aud=None, proof=None, loose=''):
    """(ABS chapter list, '') or (None, reason): the list of the file itself, whatever the book has. loose: track_lists.take has looked at the holes itself ('holes'), and something without a name was left out behind the opening ('opening')."""
    import chapter_audio as CA
    try: rows = [(float(c['start']), re.sub(r'\s+', ' ', str(c.get('title') or '')).strip()) for c in v['chapters']]
    except (KeyError, TypeError, ValueError, AttributeError): return None, 'a chapter without a usable start'
    if len(rows) < 2: return None, 'fewer than two chapters'
    starts, titles = [s for s, _ in rows], [t for _, t in rows]
    if any(not (0 <= s < 1e7) for s in starts) or any(b <= a for a, b in zip(starts, starts[1:])): return None, 'the starts do not rise'
    if starts[-1] >= dur - 1: return None, 'the last chapter begins at or after the end of the file'
    if any(not t for t in titles): return None, 'a chapter without a name'
    if sum(bool(RE_ANCHOR.match(t)) for t in titles) > len(titles) / 5: return None, f"its names are places in the e-book ('{titles[0]}'), no chapters"
    if len(titles) >= 4 and (same := Counter(t.lower() for t in titles).most_common(1)[0])[1] > len(titles) / 2: return None, f"{same[1]} of {len(titles)} chapters have the same name ('{same[0][:60]}')"
    if sum(len(t) > 120 for t in titles) > len(titles) / 5 and not (len(n_ := numbers(titles)) >= 0.8 * len(titles) and all(b == a + 1 for a, b in zip(n_, n_[1:]))): return None, f"its names are sentences of the text ('{max(titles, key=len)[:60]} ...')"
    if 'opening' not in loose and RE_OPENING.match(titles[0]) and starts[1] - starts[0] > OPENING_S and not ((a_ := (aud or [None])[0] or []) and RE_OPENING.match(str(a_[0][2])) and abs(float(a_[0][1]) - starts[1]) <= 60): return None, f"'{titles[0]}' lasts {(starts[1] - starts[0]) / 60:.0f} min: something stands there that has no mark"
    if starts[0] > LEAD_S: return None, f"the first chapter begins at {starts[0]:.0f} s: something stands before it that has no mark"
    if not loose and (no := holes(titles) or (lack := __import__('track_lists').lacking(v)) and f"the chain did not find {len(lack)} of its chapters in the file ('{lack[0][:60]}')"): return None, no   # F3633
    ns = numbers(told(titles))
    if not loose and (gap := next(((a, b) for a, b in zip(ns, ns[1:]) if b not in (a, a + 1, 1)), None)): return None, f'after chapter {gap[0]} comes chapter {gap[1]}: one is missing'
    his = numbers(told([c[2] for c in (aud or [None])[0] or []])); his = [n for i, n in enumerate(his) if not i or n != his[i - 1]]; free = excused(aud, rows, dur)
    if len(his) >= 4 and free >= set(his) and not 0.75 <= len(aud[0]) / len(rows) <= 1.25: aud, his = None, []   # its list cuts the book another way: it asks for nothing, and proves nothing
    if ns and (more := sorted(set(his) - set(ns) - free)): return None, f"Audible's list of this book has a chapter {more[0]}, this one has not"
    if ns and (more := sorted(x for x in (Counter(his) - Counter(ns)).elements() if x in ns)): return None, f"Audible's list of this book has chapter {more[0]} once more (a second part): this one stops before it"  # F3625
    if dur / len(rows) > 3 * 3600: return None, 'only a few marks hours apart'
    ln = [b - a for a, b in zip(starts, [*starts[1:], dur])]
    if breaks_off(ln, dur): return None, f"the last chapter would last {ln[-1] / 3600:.1f} h ({ln[-1] / dur:.0%} of the book): the list stops before the end"  # 0 of 4,690 lists of Audible's
    if no := file_pieces(v, ln): return None, no   # F3636
    k, chs = spoken3625(v, len(rows) - 1), [{'id': i, 'start': 0.0 if i == 0 else round(s, 3), 'end': round(starts[i + 1] if i + 1 < len(starts) else dur, 3), 'title': t} for i, (s, t) in enumerate(rows)]
    if proof: return proof(chs)   # F3629
    if k:
        import text_merge as TM
        if not (no := TM.proven(chs, aud, dur)): return chs, f'{k} of {len(chs) - 1} {HEARD3625}'
    new, why = at_pauses(v, chs, dur, sil)
    if k and not new and no.startswith('the announcements were only heard') and (n := half(v, chs, dur, sil)): return chs, n   # (where Audible has chapters they have the word: 'Daja's Book' lies 353 s beside them at the end)
    return new, why if new or not k else f'{why}; heard, but {no}'


def half(v, chs, dur, sil):
    """F3643 ('Das Parfum', 'A Town Like Alice'): every announcement was heard, and half of the marks sit at pauses, far beyond chance; the others begin behind a short one. 432 lists shifted by 3 to 15 s, or growing by 10 and 30 s: none of them passes. -> why it is good, or ''"""
    import chapter_audio as CA, text_merge as TM
    n = len(chs) - 1; share = CA.on_pause_share(chs, sil or []); k = round(share * n)
    if len(sil or []) < max(4, dur / 1800) or share < 0.5: return ''
    if CA._tail(n, k, CA.on_pause_share([{'start': 0}, *({'start': (i + 0.5) * dur / 2000} for i in range(2000))], sil)) > MAX_CHANCE: return ''
    top, far, _ = late([c['start'] for c in chs[1:]], sil)
    return '' if far > top or TM.misplaced(v, [], None, sil, dur) else f'{spoken3625(v, n)} of {n} chapter announcements heard, {k} of them at a pause, no other distance fits'


def at_pauses(v, chs, dur, sil):
    import chapter_audio as CA
    if len(sil or []) < max(4, dur / 1800): return None, f'the file has too few measurable pauses ({len(sil or [])}) to prove the marks'
    share, n = CA.on_pause_share(chs, sil), len(chs) - 1; k = round(share * n)
    if share < PAUSE_SHARE:
        ok, why = heard(v, chs, sil, dur)
        return (chs, why) if ok else (None, f'only {k} of {n} starts sit at a pause of the file{why}')
    base = CA.on_pause_share([{'start': 0}, *({'start': (i + 0.5) * dur / 4000} for i in range(4000))], sil)
    if CA._tail(n, k, base) > MAX_CHANCE: return None, f'{k} of {n} starts at a pause may be chance in this file'
    top, far, every = late([c['start'] for c in chs[1:]], sil)
    if far > top or n > 3 and every >= PAUSE_SHARE * n and CA._tail(n, every, base) * 2 * NEAR_S <= MAX_CHANCE: return None, f'{max(far, every)} of {n} starts come the same few seconds after another pause: the list is shifted'
    return chs, f'{k} of {n} starts at a pause'


def file_marks(d):
    """The chapter lists ABS itself makes of the files: the embedded marks one after the other, or one chapter per file."""
    out, per, off = [], [], 0.0
    for a in sorted([a for a in (d.get('media') or {}).get('audioFiles') or [] if isinstance(a, dict) and not a.get('exclude')], key=lambda a: a.get('index') or 0):
        out += [{'start': off + float(c.get('start') or 0), 'title': c.get('title')} for c in a.get('chapters') or [] if isinstance(c, dict)]
        per.append(off); off += float(a.get('duration') or 0)
    return out, per


def hand_set(d, chs0, last):
    """Chapters that are neither the marks of the files nor the last list we wrote (last = journal entry): you set them in ABS."""
    import abs_ratings as A
    if len(chs0 or []) < 2: return False
    if (last or {}).get('source') == A.CH_NAMES1251 and A.same_chapters(chs0, last.get('new') or [], tol=1.0):  # F1251 only cleaned the names: whose list was it before?
        if last.get('of'): return False
        ts = [float(x['start']) for x in file_marks(d)[0]]
        if len(ts) == len(chs0) and all(abs(t - float(c.get('start') or 0)) <= 1 for t, c in zip(ts, chs0)): return False   # F3640: the file's own marks, its names were cleaned in the file, too, by our embed ('Perfect Shadow', 'Dark Whispers')
        chs0, last = last.get('old') or [], None
    marks, per = file_marks(d)
    if A.same_chapters(chs0, marks, tol=1.0) or A.same_chapters(chs0, (last or {}).get('new') or [], tol=1.0): return False
    return not (len(per) == len(chs0) and all(abs(a - float(c.get('start') or 0)) <= 1 for a, c in zip(per, chs0)))


def outdone3628(old, new, dur, sil, said=None):
    """Owner 2027-01-01: chapters set by hand need not stay when they are plainly worse than what the program would set. True: new is proven (said: the share of the text's marks that were heard, with Audible's lengths as the second proof, or sit at a pause; else 80 % at the file's pauses, beyond chance),
    old is not, 20 points lie between them, and no entry or good name of old is missing. A lock is asked for elsewhere."""
    import chapter_audio as CA, chapter_verdict as V, text_merge as TM
    if not new or not old or not sil: return False
    at = [float(c.get('start') or 0) for c in new[1:]]; beside = sum(min(abs(float(c.get('start') or 0) - t) for t in at) <= 5 for c in old[1:]) / (len(old) - 1) if at and len(old) > 1 else 0   # the same places: nothing to win
    share, was = CA.on_pause_share(new, sil), max(CA.on_pause_share(old, sil), beside)
    if was >= V.ENOUGH or V.judge(old, dur, sil, False)[0] in ('proven', 'computed'): return False
    if (said or 0) < V.ENOUGH and (share < V.ENOUGH or V.chance(new, dur, sil) > V.CHANCE): return False
    return max(share, said or 0) - was >= 0.2 and not TM.lost_of(old, new) and TM.real_of(new, True) >= TM.real_of(old)


def embedded_since(v, d, dur, size):
    """F1280: only our own embed has written the file since the chain looked at it (a corrected narrator goes into the tags): the same audio, the list still counts. Other rules: proven_editions.same_file."""
    import abs_ratings as A, proven_editions as PE
    if not v.get('_t'): return False
    e = {'path': d.get('path') or '', 'duration': dur, 'audio_bytes': size, 'date': time.strftime('%Y-%m-%d', time.localtime(v['_t']))}
    return bool(_norm(e['path'])) and not PE.same_file(A, f"{d.get('libraryId')}_{d.get('id')}", d, e)


def judge(v, d, dur, chs0, sil, aud=None, last=lambda: None):
    """_judge, and for a file as long as Audible's edition the earlier of the two marks (F3639)."""
    got, why = _judge(v, d, dur, chs0, sil, aud, last)
    if not got: return got, why
    new, n = __import__('text_merge').beside_audible(got, aud, dur, sil or [], [float(c['start']) for c in v['chapters'] if c.get('heard') is True]); return new, why + (f"; {n} of them where Audible has them" if n else '')


def _judge(v, d, dur, chs0, sil, aud=None, last=lambda: None):
    """(new list, why) / (None, reason): is it this very file, is the list sound, and is it better than what the book has?"""
    import chapter_audio as CA, chapter_verdict as V, text_merge as TM, track_lists as TL
    if own_sides(chs0) and not TL.nameless(chs0) and not 0.9 <= bulk([c for c in v.get('chapters') or [] if isinstance(c, dict)]) / max(1, bulk(chs0)) <= 1.1: chs0, last = [], lambda: None   # F3643: sides of discs are no chapters, whoever set them; their marks at the pauses prove nothing
    if aud_sides(aud) and not TL.nameless(TL.as_list(aud)): aud = None   # nor do Audible's ask for anything
    chs0 = chs0 or []; j = last() or {} if len(chs0) > 1 else {}
    if hand_set(d, chs0, j):  # F3628: they stay unless they are plainly worse
        got, why = _judge(v, d, dur, chs0, sil, aud, lambda: {'source': 'chapter_check', 'new': chs0}); said = max(CA.on_pause_share(v['chapters'], sil or []), (spoken3625(v, len(v['chapters']) - 1) or 0) / max(1, len(v['chapters']) - 1) if HEARD3625 in why else 0) if got else 0
        return (got, why + '; your own list fits the file plainly worse') if got and (why.startswith(TL.WHY) or outdone3628(chs0, got, dur, sil, said) or sil and not V.own_good(chs0, dur, sil, aud) and displaced(chs0, got)) else (None, 'the chapters were set in ABS by hand: kept' + ('' if got else f' ({why})'))
    size = [((a or {}).get('metadata') or {}).get('size') for a in (d.get('media') or {}).get('audioFiles') or [] if not (a or {}).get('exclude')]
    try: vd, vb, size = float(v.get('duration') or 0), int(v.get('audio_bytes') or 0), sum(int(x) for x in size)
    except (TypeError, ValueError): return None, 'length or size of the audio file unknown'
    if not vd or not vb or not size: return None, 'length or size of the audio file unknown'
    if abs(vd - dur) > SAME_S or vb != size and not embedded_since(v, d, vd, vb): return None, f'made for another audio file ({vd:.0f} s, {vb} bytes; the book has {dur:.0f} s, {size} bytes)'
    word = 'Kapitel' if (l := str(((d.get('media') or {}).get('metadata') or {}).get('language') or '').lower()) in ('german', 'deutsch', 'de', 'ger') or not l and sum('kapitel' in str(c.get('title')).lower() for c in chs0) > len(chs0) / 2 else 'Chapter'
    ours = j.get('source') == 'text_chapters' or j.get('of') == 'text_chapters'; was = j.get('old') or [] if j.get('source') == 'text_chapters' and __import__('abs_ratings').same_chapters(j.get('new') or [], chs0, tol=1.0) else []
    if was and (got := TL.take(v, was, dur, sil, aud, word)) and got[0]:   # F3633: the tracks went for a list from the text; another one comes in only when it has more
        return got if TL.fuller(got[0], chs0) or TL.mixed(got[0], chs0) else (chs0, f'{got[1]}; the list it has is as complete')
    tracks = None if ours else TL.take(v, chs0, dur, sil, aud, word)   # F3629: CD tracks go for the chapters of the e-book
    if tracks: got = tracks if tracks[0] else _joined(v, d, dur, chs0, sil, aud, j); return got if got[0] else tracks
    return _joined(v, d, dur, chs0, sil, aud, j)


def gone(old, new):
    """The first named entry of old that new has neither by name nor at its place, or ``. A bare "Part Two" is no name."""
    import text_merge as TM
    at = [c['start'] for c in new]; return next((c['title'] for c in TM.worth(old) if TM.lost_of([c], new) and not re.fullmatch(r"(?i)\W*(?:part|book|teil|buch)\s+\w+\W*", str(c["title"])) and min(abs(float(c['start']) - t) for t in at) > 40 and not any(alike(c['title'], n['title']) for n in new)), '')


def displaced(old, new):
    """F3644 ('Anansi Boys', 'The Rogue'): the book's own marks are not proven, the lists do not fit together - the one from the text may take over when it has as many chapters, and every named entry of the book is in it, by its name or by its place."""
    import text_merge as TM
    at = [c['start'] for c in new]; far = lambda c: min(abs(float(c['start']) - t) for t in at) > 40
    if gone(old, new): return False
    off = [c for c, k in zip(old, TM.kinds(old)) if k[0] not in ('open', 'end') and far(c)]
    return TM.real_of(new) >= TM.real_of(old) or not off or len(off) <= 0.02 * len(old) and counted(old, new)


def counted(old, new):
    """F3645 'Career of Evil': the book only counts its marks, the opening and the thanks, too (66); the text has every chapter from 1 to 62."""
    import track_lists as TL
    ns, no = numbers([c['title'] for c in new]), numbers([c['title'] for c in old]); return no == list(range(1, len(no) + 1)) and not TL.own_names([c for c in old if not numbers([c['title']])]) and len(no) >= 0.9 * len(old) and len(ns) >= 10 and ns == list(range(1, len(ns) + 1))


def plain(t): return re.sub(r'[\W_]+', '', re.sub(r'(?i)^\W*(?:chapter|kapitel)\s+[\w-]+\s*[:.–—-]?\s*(?=\w)', '', str(t or ''))).lower()


def alike(a, b):
    """'Chapter 12: Machine-Gun Jetpack' and 'Machine-Gun Jetpack', 'Introduction to the 10th Anniversary Edition' and 'Introduction'."""
    a, b = plain(a), plain(b); return len(min(a, b, key=len)) >= 5 and (a == b or a.startswith(b) or b.startswith(a) or len(min(a, b, key=len)) >= 6 and (a in b or b in a) or re.findall(r"\d+", a) == re.findall(r"\d+", b) and difflib.SequenceMatcher(None, a, b).ratio() >= 0.85)


def spelled(new, old):
    """A name in capitals as the book itself writes it ('CHAPTER II: ROAST MUTTON' -> 'Chapter II - Roast Mutton')."""
    key = lambda t: re.sub(r'[\W_]+', '', str(t)).lower(); had = {}
    for c in old: had.setdefault(key(c.get('title')), []).append(c['title'])
    return [dict(c, title=h[0]) if str(c['title']).isupper() and len(h := had.get(key(c['title']), [])) == 1 else c for c in new]


def _joined(v, d, dur, chs0, sil, aud, j):
    """_joined3645() + F3649: with the numbered chapters Audible has and the text and the book have not ('Sandry's Book': chapter 14)."""
    got, why = _joined3645(v, d, dur, chs0, sil, aud, j)
    if not got: return got, why
    got, put = __import__('missing_chapters').whole(got, aud, dur, sil); return got, why + (f"; from Audible's list: {', '.join(put[:4])}" if put else '')


def _joined3645(v, d, dur, chs0, sil, aud, j):
    """The list as the merge makes it; F3645: refused, and the book's own marks are not proven: once more with the entries it lacks."""
    import chapter_verdict as V, text_fill as TF, text_merge as TM, track_lists as TL
    got, why = _joined3625(v, d, dur, chs0, sil, aud, j)
    if got or not sil or len(chs0) < 2: return got, why
    own = j.get('old') or [] if j.get('source') == 'text_chapters' and len(j.get('old') or []) > 1 and __import__('abs_ratings').same_chapters(j.get('new') or [], chs0, tol=1.0) else chs0
    try:
        if V.own_good(own, dur, sil, aud): return got, why
        v2, put = (v, []) if counted(own, v['chapters']) else TF.fill(v, own, dur, sil)
    except (KeyError, TypeError, ValueError): return got, why
    if not v2: return got, f'{why}; {put}'
    new, w2 = chapter_list(v2, dur, sil, aud)
    if not new or (no := TM.misplaced(v, [], aud, sil, dur, '(music)' in w2) or TM.misplaced(v2, [], aud, sil, dur, '(music)' in w2)): return got, f'{why}; with {len(put)} entries of the book: {w2 if not new else no}'
    bare, new = new, [dict(c, title=s.get('both') or s['title']) for c, s in zip(new, v2['chapters'])] if len(new) == len(v2['chapters']) else new
    if not (displaced(own, new) or displaced(own, bare)) or gone([c for c in TL.as_list(aud) if c['start'] < dur], new): return got, f"{why}; with {len(put)} entries of the book '{gone(own, new) or gone([c for c in TL.as_list(aud) if c['start'] < dur], new) or 'chapters'}' would still be lost"
    if (no := TF.lost([c for c in own if 0 <= float(c['start']) < dur], new, v2.get('left') or [])): return got, f"{why}; with {len(put)} entries of the book the name '{no}' would be lost"
    return spelled(new, own), w2 + (f"; {len(put)} entries of the book put in: {', '.join(put[:6])}" if put else '; those of the book are not proven and stand elsewhere')


def _joined3625(v, d, dur, chs0, sil, aud, j):
    """The times of the text with the entries and names of the book (F3625)."""
    import abs_ratings as A, chapter_audio as CA, chapter_check as CC, chapter_verdict as V, text_merge as TM
    new, why = chapter_list(v, dur, sil, aud)
    if not new: return None, why
    share, before = CA.on_pause_share(chs0, sil), j.get('old') or [] if j.get('source') == 'text_chapters' and A.same_chapters(j.get('new') or [], chs0, tol=1.0) else []
    if len(before) < 2: before = []
    good = len(chs0) > 1 and bool(sil) and V.own_good(chs0, dur, sil, aud)
    if good and share >= 0.6 and not before:  # the own marks fit this file
        numbered = all(CA.RE_GENERIC.match(c['title']) or CA.RE_WORD_NUMBER.match(c['title']) for c in new)
        if not A.chapters_poor(chs0, dur) or CC.own_named(chs0) and numbered: return None, f"the book's own {len(chs0)} named chapters sit at the file's pauses ({share:.0%}): kept"
    if no := TM.misplaced(v, before or chs0, aud, sil, dur, '(music)' in why): return None, f'{why}, but {no}'   # F3631
    hd = {n['start'] for c, n in zip(v['chapters'], new) if c.get('heard') is True or c.get('heading') is True}
    new = TM.clean(new, before or chs0, [{'title': r[2]} for r in (aud or [None])[0] or []]); new = [dict(c, id=i, end=new[i + 1]['start'] if i + 1 < len(new) else c['end']) for i, c in enumerate(new)]
    if len(new) < 2: return None, 'fewer than two chapters'
    if len(before or chs0) < 2: return new, why
    texts = [n['start'] for n in new]
    if before and not TM.lost_of(before, chs0): return TM.one_place(chs0, texts, dur), f'{why}; nothing was lost when the list was taken'
    got, how = TM.merge(new, before or chs0, aud, sil, dur, hd)  # F3625: the text gives the times, the entries and names stay
    own = before or chs0
    if not got and len(own) > 1 and not (V.own_good(own, dur, sil, aud) if before else good) and CA.on_pause_share(new, sil) >= 0.85 and ' starts at a pause' in why and displaced(own, new) and (TM.real_of(his := [c for c in __import__("track_lists").as_list(aud) if c["start"] < dur]) <= TM.real_of(new) or not gone(his, new)): return spelled(new, own), f'{why}; those of the book are not proven and stand elsewhere'
    if not got: return None, f'{why}, but not to be put together with the chapters of the book without a loss: {how}'
    return TM.one_place(got, texts, dur), f'{why}; entries and names: {how}'
