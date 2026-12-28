"""F1107 (user 2026-12-23): the year from the imprint. publishedYear = the first publication of the book; the sources differ by a year in dozens of cases, the page with the
copyright often settles it ('Blood Song' "Copyright © 2011 by Anthony Ryan", the audiobook had Wikidata's 2012; 'Der nasse Fisch' "1. Auflage 2008 © 2008, 2007").

collect() / years(): the years of the imprint and what each one is, taken in the one pass ebook_content.py makes over a file anyway. Kept there per book: 'yr' = {kind: [years]}
  c text copyright of the author · p text copyright of somebody else (a publisher, a pen name) · o copyright of the original (translations) · f 'first / originally published',
  'Originalausgabe' · r first published in ONE country, a publisher's first edition or printing · e other edition · b e-book · t translation · s cover, pictures, foreword ... ·
  n renewed / revised · x = 1: several works with a copyright of their own (anthology).
answer(): what the page says about the first publication: (year, grade) or None. settle(): whether that may decide - never a year no source names, never against agreeing sources.
No request, no file: ebook_meta.imprint_plan1107 brings the stored answers, the state year_imprint1107.json holds what was decided (abs_ratings.imprint_year1107 = the gate for all other steps)."""
import re, time
from collections import Counter

VERSION = 1   # of the reading: under a new one every book is read once more, within the nightly budget
FILE = 'year_imprint1107.json'
SOURCE = 'year_imprint1107'
KINDS = 'cpofrebtsn'
FRONT, BACK, SLICE, KEEP = 40, 12, 200, 16   # pages from the beginning / the end, lines of a long page (from both ends), pages kept
OLD = 20                                     # the page is that much younger than the book: a reprint of a classic

_Y = r'(?<![\d.,-])(1[4-9]\d\d|20\d\d)(?![\d]|[.,]\d)'
RE_YEAR = re.compile(_Y)
RE_CHAIN = re.compile(_Y + r'(?:\s*(?:,|&|and|und|/|-|–)\s*(?:and\s+|und\s+)?' + _Y + r')*')
_NOLAW = r'(?!\W*(?:acts?|laws?|conventions?|designs?|office|page|holders?|owners?|infring\w*|notices?|materials?|protect\w*|permission\w*|clearance|reserved|under|is|and other)\b)'
# the statements of an imprint, in the order they are looked for at one place
RE_EVENT = re.compile(
    r'(?P<c>\bcopyright(?:ed)?\b' + _NOLAW + r'\W{0,3}(?:\(c\)|©)?|©\s*(?:copyright\b)?|\(c\)(?=\W*(?:\d{4}|[A-ZÄÖÜ]|by\b|der\b|des\b)))'
    r'|(?P<f>\b(?:first|originally|initially|previously)\s+(?:self-?\s?)?(?:published|released|printed|issued|publication)\b|\boriginal\s+publication\b|\berst(?:mals|malig)\s+(?:erschienen|veröffentlicht|publiziert)\b|\berschien\s+erstmals\b'
    r'|\b(?:erstveröffentlichung|erstausgabe|originalausgabe\s+(?:erschien\w*|veröffentlicht)))'
    r'|(?P<r>\bfirst\s+(?:edition|printing|impression)\b|(?<!\d)(?:1\.|erste)\s*auflage\b)'
    r'|(?P<e>\bpublished\b|\breissued?\b|\breprint(?:ed)?\b|\bedition\b|\bprinting\b|\bauflage\b|\b\w*ausgabe\b)', re.I)
RE_SIGN = re.compile(r'(?i)©|\(c\)|copyright|first published|originally published|auflage|ausgabe|erstveröffentlich|erstmals|edition|printing')
RE_MARKS = [re.compile(x, re.I) for x in (r'(?:©|\(c\)|copyright)[^\n]{0,90}?(?:1[4-9]|20)\d\d', r'\bisbn', r'all rights reserved|alle rechte|rights reserved', r'first published|originally published|erstveröffentlich|originalausgabe|\b1\. auflage|first (?:edition|printing)',
                                           r'library of congress|cataloging|catalogue record|deutsche nationalbibliothek|bibliogra[fp]', r'\bpublish(?:ed|er|ing)\b|verlag|work of fiction|imprint of')]
RE_EXCERPT = re.compile(r'(?i)\b(?:excerpt|preview|sneak peek|leseprobe|read on for|coming soon|reprinted (?:by|with) permission)\b')
RE_SIDE = re.compile(r'(?i)\b(?:cover\w*|jacket|umschlag\w*|einband\w*|art(?:work)?|illustrat\w*|drawings?|pictures?|photo\w*|foto\w*|maps?|karten?|border|logo|design\w*|introduc\w*|foreword|afterword|preface|vorwort|nachwort|notes?|essay|commentary|excerpts?|'
                     r'leseprobe|extract|interview|lyrics|poems?|chapter|reading group|guide|characters?|additional|bonus)\b')
RE_TEXT = re.compile(r'(?i)\b(?:text|story|novel|work|book|words)\b')
RE_TRANS = re.compile(r'(?i)\b(?:translat\w*|übersetz\w*|deutsch\w*|german|english|englisch\w*)\b')
RE_EBOOK = re.compile(r'(?i)\b(?:e-?\s?books?\b|e-?book-?\w*|electronic|digital\w*|epub|kindle|elektronisch\w*)')
RE_FORMAT = re.compile(r'(?i)\b(?:this|diese\w*|paperback|hardback|hardcover|mass[ -]market|trade|taschenbuch\w*|sonderausgabe|anniversary|reissue\w*|reprint\w*|revised|new|neu\w*|limited|special)\b')
RE_ORIG = re.compile(r'(?i)\boriginal(?!\s+(?:cover|concept|art|illustr|map))\w*\b')
RE_NEW = re.compile(r'(?i)\b(?:renew\w*|revis\w*|erneuert\w*|überarbeit\w*|updated|expanded|erweitert\w*|restored)\b')
RE_REGION = re.compile(r'\b(?:Great Britain|Britain|UK|U\.K\.|United Kingdom|England|Ireland|USA?|U\.S\.(?:A\.)?|United States|America|American|North America|Canada|Australia|New Zealand|India|British|Deutschland|Germany)\b')
RE_STORY = re.compile(r'(?i)\b(?:stor(?:y|ies)|magazine|serial\w*|periodical|analog|anthology|asimov\W?s|clarkesworld|lightspeed|new yorker|science fiction (?:magazine|age|& fact)|fantasy (?:&|and) science fiction|strand|playboy|uncanny|tor\.com|issue)\b')
RE_ORIG_LINE = re.compile(r'(?i)^\W*original(?:ausgabe|veröffentlichung)\b(?!.*\berschien)')
RE_CUT = re.compile(r'(?<=[^\W\d_]{2})[.;!]["”»)]?\s+(?=[A-ZÄÖÜ©“"„»(\d])|(?<=\d{4})[.;]\s+(?=[A-ZÄÖÜ©“"„»(])|\s*[|•·]\s*')


def _fold(t):
    import unicodedata
    return ''.join(c for c in unicodedata.normalize('NFKD', str(t or '').replace('ß', 'ss')) if not unicodedata.combining(c)).lower()


def collect(out, i, n, lines):
    """One page of the file (number i of n, its lines): kept when it can be the imprint. A long page (the whole book in one) counts at both ends."""
    if FRONT <= i < n - BACK or len(out) >= 3 * KEEP: return
    parts = [lines] if len(lines) <= 2 * SLICE else [lines[:SLICE], lines[-SLICE:]]
    for j, L in enumerate(parts):
        L = [x[:700] for x in L]; t = '\n'.join(L)
        if not RE_SIGN.search(t) or not RE_YEAR.search(t): continue
        if score := sum(bool(m.search(t)) for m in RE_MARKS) - 2 * any(RE_EXCERPT.search(x) for x in L[:4]): out.append((score, i if not j else n, L))


def _statements(L):
    """[(text, the line before when it only names a role: 'Translation' / '© 2010 ...')] - long lines cut at sentences, a statement without its year joined with the next line."""
    out, k = [], 0
    while k < len(L):
        x = L[k]; before = L[k - 1] if k and len(L[k - 1]) < 60 and not RE_YEAR.search(L[k - 1]) and re.search(r'(?i)\b(?:translation|übersetzung|illustrations?|cover(?: art)?|introduction|foreword|afterword|umschlag\w*|e-?book)\W*$', L[k - 1]) else ''
        parts = [p for p in RE_CUT.split(x) if p and p.strip()]
        for q in range(len(parts) - 1, 0, -1):   # "© Tom Weber. Krefeld, 2023"
            a = parts[q - 1]
            if len(a) < 80 and len(parts[q]) < 80 and re.search(r"©|\(c\)", a) and not RE_YEAR.search(a) and RE_YEAR.search(parts[q]) and not RE_EVENT.search(parts[q]): parts[q - 1:q + 1] = [f"{a} {parts[q]}"]
        if parts and RE_EVENT.search(parts[-1]) and not RE_YEAR.search(parts[-1]) and len(parts[-1]) < 160 and x[-1:] not in '.!':
            for y in L[k + 1:k + 3]:   # 'Copyright ©' / '2008 by ...', 'Die Originalausgabe erschien unter dem Titel' / '»X«' / '2010 bei Y'
                if RE_EVENT.search(y) or len(y) > 160: break
                parts[-1] += ' ' + y
                if RE_YEAR.search(y): break
        out += [(p, before if not q else '') for q, p in enumerate(parts)]; k += 1
    return out


def years(pages, authors=()):
    """The years of the imprint among the collected pages -> {kind: [years]} ({} = there is none)."""
    if not pages: return {}
    # the page with the most marks of an imprint: at the beginning with two of them, else at the end; the copyright of an excerpt stands alone
    best = max((p for p in pages if p[1] < FRONT and p[0] >= 2), key=lambda p: (p[0], -p[1]), default=None) or max(pages, key=lambda p: (p[0], -p[1]))
    if best[0] < 1: return {}
    if best[0] < 4 and (b := max(pages, key=lambda p: (p[0], -p[1])))[0] >= best[0] + 2: best = b
    L, top = best[2], time.gmtime().tm_year + 1; got, own, holders, orig = {k: set() for k in KINDS}, 0, set(), any(RE_ORIG_LINE.match(x) and not re.search(r'(?i)deutsch', x) for x in best[2])
    names = {w for a in authors or () for w in re.findall(r"[^\W\d_]{3,}", _fold(a))}
    for t, before in _statements(L):
        ev, at = [], 0; side = RE_SIDE.search(t[:40]) and not RE_TEXT.search(t[:40])
        for m in RE_EVENT.finditer(t):   # "Copyright © der Originalausgabe 2016": one statement
            if not (ev and m.lastgroup == "e" and ev[-1].lastgroup == "c" and re.search(r"(?i)ausgabe|edition", m[0]) and not RE_YEAR.search(t[ev[-1].end():m.start()])): ev.append(m)
        for q, m in enumerate(ev):
            end = ev[q + 1].start() if q + 1 < len(ev) else len(t); seg = t[m.end():end]; pre = (before + ' ' + t[at:m.start()])[-60:]; y = RE_CHAIN.search(seg)
            if not y or y.start() > 110: at = at if not y else end; continue
            Y = [int(v) for v in RE_YEAR.findall(y[0]) if 1450 <= int(v) <= top]; mid, tail = seg[:y.start()], seg[y.end():]; at = m.end() + y.end(); kind = m.lastgroup
            if not Y: continue
            last = q + 1 == len(ev); role = f"{pre} {mid}"; quoted = re.search(r'[”"“»«]\W*$', pre) and len(pre.strip()) > 3
            if kind == 'c':
                if last and re.search(r'(?i)\b(?:cover|illustrat\w*|design\w*|artwork|translation|photo\w*|maps?)(?:\s\w+)?\W*$', tail): role += ' ' + tail[-30:]
                if quoted: own += 1; got['s'] |= set(Y); continue   # '“The Polish Boy” copyright © 2002': one story of several
                if RE_NEW.search(role[-40:]): got['n'] |= set(Y); continue
                if RE_ORIG.search(role): k = 'o'
                elif RE_SIDE.search(role) and not RE_TEXT.search(role): k = 's'
                elif RE_TRANS.search(role) or re.match(r'(?i)\W*(?:der|für die|for the)\s+(?:deutsch|german|english)', tail): k = 't'
                elif RE_EBOOK.search(role): k = 'b'
                else:
                    k = 'c' if names & set(re.findall(r"[^\W\d_]{3,}", _fold(mid + tail + (' ' + L[L.index(t) + 1] if len(tail.strip()) < 4 and t in L[:-1] else '')))) else 'p'
                    holders.add(re.sub(r'\W+', ' ', _fold(mid + tail)).strip()[:40])
                got[k] |= set(Y)
                for z in RE_CHAIN.finditer(tail):   # '© 1953, renewed 1981 by ...'
                    if RE_NEW.search(tail[:z.start()]): got['n'] |= {int(v) for v in RE_YEAR.findall(z[0])}
                continue
            if quoted or side or re.search(r"(?i)\b(?:since|seit|founded|gegründet)\b", mid) or kind == "e" and len(mid) > 60 or RE_EXCERPT.search(role) or kind == 'f' and (RE_STORY.search(role) or RE_SIDE.search(pre)): continue
            y0 = min(Y); w = f"{role} {m[0]}"
            if RE_EBOOK.search(w): k = 'b'
            elif kind == 'f':
                k = 't' if re.search(r'(?i)\bdeutsch\w*\W*$', pre) or re.search(r'(?i)\b(?:english|german)\s+(?:language\s+)?(?:translation|edition)\b|\bin (?:english|german|deutscher sprache)\b', mid) else 'e' if RE_FORMAT.search(role) and not re.match(r'(?i)original|previous', m[0]) else 'r' if RE_FORMAT.search(role) or RE_REGION.search(role) else 'f'
            elif kind == 'r': k = 'e' if RE_FORMAT.search(role) else 'f' if orig else 'r'
            else: k = 't' if re.search(r'(?i)deutsch\w*\W*$', pre) else 'e'
            got[k].add(y0)
    out = {k: sorted(v) for k, v in got.items() if v}
    if out and (own >= 2 or len(holders) >= 3): out['x'] = 1
    return out


# ---------------------------------------------------------------- the decision
def works1841(yr):
    """F1841 ("Hercule Poirot's Casebook" 1984 -> 1937, our own mistake: "first published" 1937, 1947, 1960 on its page): three or more years 'first published' that lie ten years or more apart are those of several works,
    the page of a collection. It says nothing about the first publication of this book."""
    F = {int(y) for y in (yr or {}).get('f') or ()}; return len(F) >= 3 and max(F) - min(F) >= 10


def only1840(yr, S, before=0):
    """F1840 ('The Last Dog on Earth' 2019, 'A Good Marriage' 2014 = the film, 'Rising of the Shield Hero 4' 2014; really 2017, 2010, 2013): "first published" names ONE year, the copyright line the same one alone, and every
    source has a later year (S): the sources know a later edition, the film, or the translation. Two statements of the page agree; of the 105 such pages whose book Wikidata dates 102 name the same year, two of the others
    were Wikidata's film and a line about the original ('o' alone is no 'first published' here). Never the page of a translation: original1270 judges those, with its guards ('Sphären der Macht' = 'The Broken Eye', 2014,
    carries the page of volume 2; 'Solo Leveling' 1 - 8 all say 2017). Review: before = the latest year of an earlier volume of its series: a page older than that repeats the line of volume 1. Two years apart at least: a book of January carries the year before ('Daughter of Fate': 2025 on the page, on sale everywhere in 2026). -> True"""
    s = lambda k: {int(y) for y in (yr or {}).get(k) or ()}; F = s('f')
    return len(F) == 1 and not yr.get('x') and (s('c') | s('o')) == F and not s('n') and not s('t') and bool(S) and min(F) <= min(S) - 2 and min(F) >= before


def answer(yr):
    """(year, grade) - 'first': the page says first published / Originalausgabe / copyright of the original; 'print': the copyright's year is that of the first edition or printing, too; 'both':
    this edition's copyright and an older one ('1. Auflage 2008 © 2008, 2007'); 'c' / 'p': only a copyright line. None when the page contradicts itself or names several works."""
    s = lambda *k: {int(y) for q in k for y in (yr or {}).get(q) or ()}
    if not yr or yr.get('x') or works1841(yr): return None
    F, C, U = s('f', 'o'), s('c') or (set() if yr.get('t') else s('p')), s('r', 'e')
    if F:
        y = min(F)
        if C and min(C) < y - 1 or U and min(U) < y: return None   # 'Copyright © 2021 ... first published 2023': published by the author before?
        return y, 'first'
    if not C or s('t') and min(C) >= min(s('t')): return None   # author and translation © of one year: the translation's edition, the original may be older ('Countdown' © Atamanov 2018, translation © 2018)
    y = min(C)
    if U and min(U) < y: return None
    if max(C) - y > 1 and y not in U: return None   # '© 1977, 1985, 1991': the short story, the novel, the revision
    return y, 'print' if y in U else 'both' if len(C) > 1 and max(C) in U else 'c' if s('c') else 'p'


def foreign1648(yr, r, lang, writes, hc, ey):
    """F1648 ('The Isles of the Cutlass Sea' of Torsten Weitze: 'Copyright © 2020', German first edition 2018): a book in another language than its author writes (Wikidata) is a translation, and a copyright line that calls nobody
    a translator is the translation's. It decides nothing against an earlier year of Hardcover's with an edition of that year; 'first published' and the original's own line do. -> True: the imprint is no witness."""
    a = answer(yr) if yr else None
    return bool(r and a and a[1] not in ('first',) and lang and writes and lang != writes and any(int(y) < r[0] and str(y) in {str(e) for e in ey or ()} for y in hc))


def editions1212(yr, cur, hc, c):
    """F1212 ('Human Evolution: A Very Short Introduction' 2019 / 2021, really 2005: "First edition published 2005, Second edition published 2019", copyright 2019): the copyright line of a later edition
    carries only its own year. The page names the older edition too and that one is Hardcover's year and its first edition -> (year, why) or None. The oldest 'edition' alone is no proof: quoted books and
    history stand there as well ('Longitude' 1665, 'Under Heaven' 1965). An older year that stands here (cur) or at Hardcover stays: the page of a translation or a reprint names its own first edition."""
    E, C = set(yr.get('e') or ()), set(yr.get('c') or ())
    if yr.get('x') or any(yr.get(k) for k in 'foprt') or len(E) < 2 or not C: return None
    y = min(E); return (y, 'the imprint: the first of its editions') if y < min(C) and C <= E and hc and c and y == min(hc) == min(c) and not any(v < y for v in cur) else None


def stories1212(yr, cur, wd, ol, c, main=0):
    """F1212 ('First Meetings', stories of 1977 - 2003: Hardcover dates 13 editions 1999, Wikidata and two editions say 2002): a book of several works. Wikidata's year is on the page and two editions
    have it, the earlier one (that stands here or that most of Hardcover's editions have) is nowhere on the page. The proof are the stories: two of them, one of Wikidata's year, are younger than the
    earlier year, so the book cannot be of that year. A novel with the rights of its song lines has 'x' too ('Lunapark' 2016, © 2013, 2017 of others): its page proves nothing. Not against an older
    copyright of the author or an older year at Open Library. -> (year, why) or None"""
    if not yr.get('x') or len(wd) != 1: return None
    y = next(iter(wd)); page = {v for k in KINDS for v in yr.get(k) or ()}; S = set(yr.get('s') or ()); other = {v for v in (*cur, main) if v and v != y}; low = [v for v in other if v < y]
    if not low or y not in S or len([v for v in S if max(low) < v <= y]) < 2 or min(S) >= min(low) or any(v < y for v in (*(yr.get('c') or ()), *ol)): return None
    return (y, 'Wikidata and the imprint of the collection') if c[y] >= 2 and not other & page else None


def omnibus1240(yr, cur, wd, ol, hc, c):
    """F1240 ('His Dark Materials' 1-3: 2014 from the record of a German edition, the omnibus is of 2000): the imprint of a collection names the years of its volumes, not its own - so it proves only that the year
    here is a reprint's: that one is nowhere on the page, Hardcover's first year is, three or more editions carry it (three times ours), none is older and no other source says otherwise. -> (year, why) or None"""
    page = {v for k in KINDS for v in yr.get(k) or ()}; y = min(hc, default=0); S = wd | ol | hc | set(c)
    return (y, "Hardcover's first year of the collection, on its imprint") if y in page and not cur & page and len(cur) == 1 and min(cur) > y + 1 and min(S) == y and not (wd | ol) - {y} and c[y] >= max(3, 3 * c[min(cur)]) else None


def early1230(yr):
    """F1230: may this page alone fill an empty year before the book's Hardcover answer is there? Only 'first published': a copyright line can be a later edition's ('Swordheart' © 2020, really 2018)."""
    return (answer(yr) or (0, ''))[1] == 'first'


def again1230(yr, year, S):
    """F1230: a year that came from this page while no source had one is judged again as if it were empty. S: the years the sources name by now. A source has an older one (the page is a later edition's), or all
    begin one year after a mere copyright line (the registration). An older line further away stays: the author's own edition, which the sources do not know. One year earlier is no proof against
    'first published' or this year's first edition: Hardcover's dates often lie a year too early ('And the Mountains Echoed' 2012 for 2013). -> the latest year a source may write instead, 0 = it stays"""
    a = answer(yr)
    if not a or not S or str(a[0]) != str(year): return 0
    top = a[0] - (2 if a[1] in ('first', 'print') else 1); return top if min(S) <= top else a[0] + 1 if a[1] == 'c' and min(S) == a[0] + 1 else 0


RE_REVISED1241 = re.compile(r'(?i)\b(?:revised|updated|expanded)(?:\W+and\W+|\W+)(?:revised|updated|expanded)\b|\brevised\W+edition\b')


RE_NOVELIZED1270 = re.compile(r'(?i)\bnoveli[sz]ation of\b')


def edition1270(yr, cur, wd, ol, hc, c):
    """F1270 ('Reincarnated as the Last of My Kind: Volume 4' 2024, e-book and translation © 2022; 'Dual Class 3' 2026, edition of 2025): a year only Open Library has (no edition at Hardcover, nothing at Wikidata)
    that is later than this very edition cannot be the first publication: the edition's year. -> (year, why) or None"""
    E = {int(v) for q in 'bter' for v in yr.get(q) or ()}; page = {int(v) for q in KINDS for v in yr.get(q) or ()}
    if not E or yr.get('x') or wd or hc or c or len(ol) != 1: return None
    b, o = max(E), min(ol); return (b, "the imprint: the year of this edition, Open Library's is later") if o in cur and o > b == max(page) and not any(v < b for v in cur) and o - b <= 2 else None


def original1270(yr, a, S, wd):
    """F1270 / F1271 ('Yami-hara' and 'Solo Leveling, Vol. 8' without a year, 'Facing Infinity' 2025): the page of a translation names the original's first publication and the translation's own year; every source has
    a later year, so all of them know the translation only. Of 26 such pages with a year at Wikidata 24 name the same one, two are a year late.
    Review: a translation older than every source is another volume's page ('Sphären der Macht' = 'The Broken Eye', 2014: it carries the page of volume 2, original 2012, translation 2013). -> (year, why) or None"""
    if not a or a[1] != 'first' or wd or not S or not yr.get('t') or a[0] > min(yr['t']) or min(S) <= a[0] or max(yr['t']) < min(S): return None
    return a[0], 'the imprint: first publication of the original, the sources know the translation'


def holder2992(yr):
    """F2992 ('The Psychology of Stupidity': © 2018 Sciences Humaines Editions, translation © 2020; Hardcover's four editions say 2019, 2020 stood here): the page of a translation has ONE copyright of somebody who is not the author, older than the
    translation's and nothing else: the original's publisher. For original1270 alone, with its guards. The four others of the stock (three of Peter Wohlleben, 'Dreifach') have Hardcover's year there. -> (year, 'first') or None"""
    p, t = {int(y) for y in (yr or {}).get('p') or ()}, [int(y) for y in (yr or {}).get('t') or ()]
    return (min(p), 'first') if len(p) == 1 and t and min(p) < min(t) and not any(yr.get(q) for q in 'cfonx') and not any(int(y) < min(p) for q in 'res' for y in yr.get(q) or ()) else None


def repeated1270(vols):
    """Review of F1270 ('Solo Leveling' 1-8, "First published in Korea in 2017" in all eight; its last volume was written in 2018): the publisher repeats the line of the first volume. vols: {number: year of the original the
    page of a translation names}: four volumes or more, all of ONE year - it says nothing about the volumes after the first. Of the 20 translated series of the stock with such pages none has more than four of one year and
    none of four or more only one ('Night Angel' 1-3: 2008, right)."""
    return len(vols) >= 4 and len(set(vols.values())) == 1


def later1270(y, grade, cur, wd, ol, hc, c, aud):
    """F1270: the imprint's year against an EARLIER one of a weak Hardcover entry (all counted against Wikidata's years 2026-12-24; Wikidata was asked and knows nothing of this book).
    'The Hanging Tree' 2015 -> 2016: two editions carry the earlier year, eight or more (four times as many) the imprint's, none lies between (Open Library often repeats the early one: 'Malorie'). One lone
        edition is F1211's case: there the first publisher's can be the lone one ('The Lords of the North', 'The Mad Ship').
    'Cosmology' 1995 -> 2001: two books in one entry: the page has copyright AND edition of its year, three editions or more and not fewer than the other year's (60 of 60).
        Review: Wikidata knows hardly any book its author published first; such a one has this very shape ('Spark of the Everflame' 2021: 1, 2023: 11; F1211), so the other year has three editions, too, and lies five years back.
    Review: an announcement (the first and the last case) is not older than three years.
    'Maul' 2012 -> 2014: Hardcover's own year of the book is the imprint's and the recording's, too; its editions begin with entries from the announcement. -> why or None"""
    if len(cur) != 1 or (x := min(cur)) in wd or y <= x or wd - {y}: return None
    top = max(c.values(), default=0)
    if y - x <= 3 and c[x] == 2 and c[y] == top >= 8 and list(c.values()).count(top) == 1 and not any(x < v < y for v in c): return f"the imprint and {c[y]} of Hardcover's editions; {x} is two early entries"
    if grade == 'print' and y - x >= 5 and c[y] >= c[x] >= 3: return f"the imprint: copyright and edition of {y}; Hardcover's {x} is another book in the same entry"
    return f"the imprint, Hardcover's own year and the recording; its editions of {x} are announcements" if y - x <= 3 and hc == {y} and aud == y and c[y] and not (x in ol and c[x]) else None


def novelized1270(yr, cur, hc, c, aud):
    """F1270 ('Black Coffee' 1929 -> 1998): the book says it is the novelization of a play or film, so Wikidata's year is that work's: Hardcover's own year, which is that of half of its editions, when the
    imprint names nothing older than the year before. -> (year, why) or None"""
    if len(hc) != 1: return None
    h = min(hc); page = {int(v) for q in 'cfo' for v in yr.get(q) or ()}   # not the publisher's own ('Copyright © 1982 HarperCollins' on every page of theirs)
    return (h, "the novelization's year (imprint and Hardcover), the earlier one is the play's or the film's") if page and min(page) in (h - 1, h) and cur and max(cur) < h - 1 and c[h] >= 3 and 2 * c[h] >= sum(c.values()) and not (aud and h > aud) else None


def agreed2300(yr, y, grade, cur, wd, ol, hc, c):
    """F2300 ('The Secret of Our Success': © 2016, on sale since October 2015; 'Of Sea and Shadow': © 2015, out on 30 December 2014): publishers print the year to come into a book of the autumn. A mere copyright line one year
    after a year that Hardcover's dated editions carry twice and more, while not one of them carries the line's own year, is that: the earlier year is the first publication. With one edition of the line's year ('Neanderthal
    Man' © 2014: 2013, 2014) the earlier one is the announcement, as before. Not against Wikidata, not when Open Library names a year behind the line (its own year is often copied from it), and not needed where Wikidata says the earlier year itself.
    F2301 ('Inferno' of Max Hastings: "first published 2010", © 2011, four of five editions of 2011): nobody publishes a year before his own copyright; most editions carry the copyright's year, so the line is a misprint.
    'The Radium Girls' (first published 2016, © 2017 of the American edition) has the most editions in the earlier year and stays. -> (year, why) or None"""
    x = y - 1
    if grade in ('c', 'p') and y not in wd and x in cur | hc and c[x] >= 2 and not c[y] and x not in wd and not any(v > y for v in ol) and not any(v < x for v in cur | wd | ol | hc): return x, f"Hardcover's {c[x]} editions of {x}, none of {y}: the copyright line is that of the year to come"
    C = {int(v) for q in 'cp' for v in yr.get(q) or ()}; x = y + 1
    if grade == 'first' and not yr.get('t') and not yr.get('o') and y not in wd and min(C, default=0) == x and x in cur | hc and c[x] >= 3 and c[x] >= 3 * max(1, c[y]): return x, f"the copyright of the imprint and {c[x]} of Hardcover's editions; 'first published {y}' lies before it"
    return None


def gone2302(yr, rows):
    """F2302 ('Slayer', Darkblade 3: 2018 from an earlier file's page, the new one says © 2021, the volume before it is of 2021): the order of a series only chooses among the years a page names. When the file was replaced and its page
    does not have that year any more, the year from before is back ('back': kept, it is no witness against itself). rows: [(what was decided, the year now)] of all editions. -> (year, why) or None"""
    if not rows or not all(e.get('y') and e['y'] == now for e, now in rows): return None
    if all(e.get('back') for e, _ in rows): return int(rows[0][0]['y']), rows[0][0].get('why') or ''
    page = {str(v) for k in KINDS for v in (yr or {}).get(k) or ()}; bad = {str(e.get('bad') or '') for e, _ in rows}
    if not page or len(bad) != 1 or not re.fullmatch(r'\d{4}', b := next(iter(bad))) or any(not e.get('ord') or 'the imprint and the order' not in str(e.get('why')) or e['y'] in page for e, _ in rows): return None
    return int(b), 'the page of the present file does not name the year any more, the one from before is back'


def year_before3131(yr, hc, ey):
    """F3131: the page says only 'first published y' (no copyright of the author's), Hardcover and most of at least three editions say y + 1: Wikidata decides."""
    a = answer(yr); n = [int(v) for v in ey or () if str(v).isdigit()]
    return bool(a) and a[1] == 'first' and a[0] in (yr.get('f') or ()) and not yr.get('c') and not yr.get('o') and set(hc) == {a[0] + 1} and n.count(a[0] + 1) >= 3 and 2 * n.count(a[0] + 1) >= len(n)



LONE3253 = 'the imprint: copyright and first edition; the only edition known is a later one'


def settle(yr, cur, wd=(), ol=(), hc=(), ey=(), aud=0, omnibus=False, revised=False, asked=True, novelized=False, before=0):
    """The first publication when the imprint can choose between the years the sources name -> (year, why) or None. cur: the years of the editions here (0 = empty), wd / ol / hc: years Wikidata, Open Library
    and Hardcover state, ey: Hardcover's edition years, aud: Audible's release of the recording.
    A copyright line proves that the text was there, no more: the author may have published it himself years before the publisher's file ('Daemon' © 2009, really 2006), and a book of January carries the
    year before ('The Darkling Child' © 2014, 2015). So an older year needs less than a younger one, and one year apart needs a second witness. asked: Wikidata has answered (nothing known is not the same as not asked); novelized: the description calls it a novelization."""
    if not yr: return None
    a = answer(yr); top = time.gmtime().tm_year; cur, wd, ol, hc = ({int(v) for v in q if v} for q in (cur, wd, ol, hc)); empty = not cur
    c = Counter(int(v) for v in ey or () if str(v).isdigit() and 1450 <= int(v) <= top); most = max(c.values(), default=0); best = [v for v in c if c[v] == most]
    main = best[0] if len(best) == 1 and most >= 3 and 2 * most >= sum(c.values()) else 0
    if omnibus: return omnibus1240(yr, cur, wd, ol, hc, c)
    if r := editions1212(yr, cur, hc, c) or stories1212(yr, cur, wd, ol, c, main): return r if not wd - {r[0]} and not (aud and r[0] > int(aud)) else None
    S0 = cur | wd | ol | hc | set(c)
    if r := (novelized and novelized1270(yr, cur, hc, c, int(aud or 0))) or asked and (edition1270(yr, cur, wd, ol, hc, c) or original1270(yr, a or holder2992(yr), S0, wd)): return r if r[0] <= top and not (aud and r[0] > int(aud)) else None
    if not a: return None
    y, grade = a
    if y > top or aud and y > int(aud): return None   # a book is not younger than its recording
    back = lambda v: (v in wd) + (v in ol) + (v == main)
    if empty:
        S = wd | ol | hc | set(c)
        # F1302 ('The Exiled Earthborn' 2015, first 2013): the copyright line alone is a later publisher's when Hardcover's own year lies two years or more before it and has as many editions, two at least
        if grade not in ('first', 'print') and len(hc) == 1 and (x := min(hc)) <= y - 2 and c[x] >= max(2, c[y]) and not wd - {x} and min(c) >= x - 1: return None  # which one it is the order of the series decides (year_order.first_year: 'The Final Day' 2017, not 2014)
        if y in S: return (y, 'the imprint and a source') if not wd - {y} and main in (0, y) and (y in wd | ol | hc or grade in ('first', 'print')) else None
        return (y, 'the imprint, no source has a year') if not S and y >= 1950 and grade in ('first', 'print', 'both', 'c') else None
    if asked and (w := later1270(y, grade, cur, wd, ol, hc, c, int(aud or 0))): return y, w
    if (w := agreed2300(yr, y, grade, cur, wd, ol, hc, c)) and not (aud and w[0] > int(aud)): return w
    # F1241 ("Merlin's Tour of the Universe", 'Revised and Updated', 2024 everywhere, "first published 1989" in the file): the sources know only the revised edition - its own page names the first one
    if only1840(yr, S := cur | wd | ol | hc | set(c), before) and asked and not wd & cur: return y, 'the imprint: first published and copyright, the sources know later editions'
    # F3253 ("Merian C. Cooper's King Kong": copyright 2005, 'First Edition: October 2005'; 2025 is the only edition Hardcover has, a reissue by another house): the page says it twice, nobody but that one later edition has a year
    if asked and grade == 'print' and y not in S and not wd | ol and sum(c.values()) == 1 and y <= min(S) - 2 and not yr.get('t') and not yr.get('o') and not any(int(v) < y for q in ('c', 'p', 's', 'b') for v in yr.get(q) or ()): return y, LONE3253
    if y not in S and not (revised and grade == 'first' and y < min(S)): return None
    # F3131 ('The Wonderful Wizard of Oz': "first published 1899" on a print-on-demand file's page and at Open Library is the year it was registered; out in May 1900): the line alone, without a copyright of the author, the year before the one Wikidata, Hardcover and most of its
    # editions have. More years apart, or where only one of them says otherwise, the page is right ('A Good Marriage' 2010, 'Spinning Silver' 2018, 'The Radium Girls' 2016)
    if grade == 'first' and hc == wd == {y + 1} and main == y + 1 and y in (yr.get('f') or ()) and not yr.get('c') and not yr.get('o'): return y + 1, "Wikidata, Hardcover and most editions; the imprint's 'first published' is the year before"
    for x in (cur | wd) - {y}:
        if x not in cur and cur == {y} and grade in ('first', 'print'): ok = True   # only Wikidata says otherwise ("Spinning Silver": the short story of 2016)
        elif y < x:
            if grade == 'first': ok = back(x) < 3
            elif x > y + 1: ok = back(x) <= back(y)
            elif grade == 'print': ok = back(x) <= max(1, back(y))
            elif y not in wd and (c[x] > c[y] or not (y in ol or c[y] > 1)): ok = False   # a year apart, the copyright line alone: another source has to name the year (no lone edition), and not against most of
            #   the dated editions ('Way to the North' © 2023, all others 2024; 'Roots of Darkness' © 2025, three of four editions 2026)
            elif back(x) == 0: ok = True
            elif not {x, y} <= cur: ok = False   # the editions here agree: they stay
            elif grade == 'both': ok = main == y or back(x) <= 1
            else:   # Hardcover's many editions of the year before prove nothing (of 29 such books Wikidata was right in nearly all): the page has to name this publisher's edition two years after the copyright
                U = {*yr.get('r', ()), *yr.get('e', ())}; ok = back(x) == 1 <= back(y) and x not in U and (x not in wd or any(u >= y + 2 for u in U))
        elif y - x >= OLD or x in wd: ok = False
        elif y in wd: ok = True
        else: ok = y == x + 1 and x not in ol and c[x] <= 2 and (c[y] > c[x] or y in ol)   # an advance entry; more years apart: published by the author first
        if not ok: return None
    return y, {'first': "the imprint: first published", 'print': 'the imprint: copyright and first edition', 'both': "the imprint: this edition's copyright and the older one"}.get(grade, 'the copyright line of the imprint')


# ---------------------------------------------------------------- F2530: whose book it is and which numbers it has, by its own copyright page
NAMES = 1   # version of what is read here: kept beside the years, 'np' = [[kind, house as printed]], 'ni' = [[ISBN-13, kind]]
_HOUSE = r"(?:press|books?|publish\w*|publications?|verlag\w*|media|house|editions?|entertainment|library|studios?|comics|group)"
RE_HOUSE = re.compile(rf'(?i)\b{_HOUSE}\b|\w+verlag\b')
_AREA = r"(?:the\s+)?(?:United States(?:\s+of\s+America)?|U\.?\s?S\.?(?:\s?A\.?)?|America|North America|Canada|(?:Great )?Britain|United Kingdom|U\.?\s?K\.?|England|Ireland|Australia|New Zealand|Germany|Deutschland|India|Japan|Korea)"
_WHEN = r"(?:(?:in\s+)?(?:(?:January|February|March|April|May|June|July|August|September|October|November|December)\s+)?\d{4})"
RE_BY = re.compile(rf"(?i)(?P<w>[^.;|]{{0,70}}?)\bpublished(?:\s+(?:simultaneously|in\s+(?:hardback|hardcover|paperback|e-?book)|digitally))?(?P<a>(?:\s*,?\s*(?:in\s+)?{_AREA}(?:\s+(?:and|&)\s+{_AREA})?|\s*,?\s*{_WHEN})*)\s*,?\s+by:?\s+(?P<x>\S.{{1,140}})")
RE_LABEL = re.compile(r'(?i)^\W*(?:publisher|verlag|imprint)\s*:\s*(\S.{1,80})$')
RE_ARM = re.compile(r"^\W*(?P<x>[A-Z][\w&'’. ®-]{2,40}?)\s+is an? (?:\w+ )?imprint of\b")
RE_HOLDER = re.compile(r'(?i)^\W*(?:text\s+)?(?:copyright|©|\(c\))[\s©:]*(?:\(c\)\s*)?(?:19|20)\d\d\W+(?:by\s+)?(\S.{2,60})$')
RE_BYEND = re.compile(rf"(?i)\s*(?:[(\[]|,?\s+an? (?:\w+ )?(?:imprint|division|registered|trademark|part|member|subsidiary|department|series)\b|,\s*(?!(?:inc|llc|l\.l\.c|ltd|limited|ulc|co|corp|gmbh)\b)|\s+(?:in|at|for|under|with|as|and distributed|all rights|copyright|isbn|visit|cover|www\S*|https?\S*)\b|[;|©®™]|(?<!\b[A-Z])(?<!\bSt)(?<!\bDr)(?<!\bMt)(?<!\bMr)(?<!\bMs)(?<!\bFt)(?<!\bWm)(?<!\bMrs)(?<!\bGeo)(?<!\bChas)\.\s|\s/\s|\s\d{{2,5}}\s+(?!{_HOUSE}\b)(?=[^\W\d_]{{3}})|\b(?:19|20)\d\d\b).*$")
RE_FIRM = re.compile(r"(?i)[\s,]*\b(?:l\.?l\.?c|inc|ltd|limited|ulc|co|corp(?:oration)?|gmbh|s\.?r\.?o|plc)\b\.?\s*$")
RE_ISBN = re.compile(r'(?<![\d-])(97[89][-–‐\s]?(?:\d[-–‐\s]?){9}\d|(?:\d[-–‐\s]?){9}[\dXx])(?![\d-])')
_FORM = (('a', r'audio|\bcd\b|\bmp3|download'), ('e', r'e-?\s?-?book|epub|electronic|digital|kindle|mobi|\bpdf\b|online|\be-?\s?isbn'), ('p', r'paper\s?-?back|hard\s?-?(?:cover|back)|\bprint|\btpb?\b|\bhc\b|\bpbk?\b|\bhb\b|trade|cloth|softcover|mass|alk\. paper|gebunden|taschenbuch|limited|signed'))


def _tidy(x):
    """'Aethon Books LLC. ...' -> 'Aethon Books'; '' when nothing that can be a name is left."""
    x = str(x or '').strip().strip('*“”"')
    if re.match(r'(?i)an? (?:\w+ )?(?:imprint|division|registered|trademark|part|member|subsidiary|department|series)\b', x): return ''   # 'A Division of Random House'
    x = RE_BYEND.sub('', x).strip(' .,:;-–*'); y = RE_FIRM.sub('', x).strip(' .,'); return y if 2 <= len(y) <= 50 and re.search(r'[^\W\d_]{2}', y) and len(y.split()) <= 7 else ''


RE_LINE3257 = re.compile(r'^\W*An?\s+(Forge|Tor|Orb|Tor Teen|Starscape|Tordotcom)\s+Books?\W*$', re.I)
def line3257(t, x):
    """F3257 (Caitlin Strong 2-11 'Tom Doherty Associates', volume 1 'Forge Books'): 'A Forge Book / Published by Tom Doherty Associates': the line names the house, the other one the company behind it -> 'Forge Books' or ''."""
    m = RE_LINE3257.match(x) if re.search(r'(?i)tom doherty associates', t) else None
    return '' if not m else {'forge': 'Forge Books', 'tor': 'Tor Books', 'orb': 'Orb Books', 'tor teen': 'Tor Teen', 'starscape': 'Starscape', 'tordotcom': 'Tordotcom'}[re.sub(r'\s+', ' ', m[1].lower())]


RE_CUT2873 = re.compile(r'(?i)(?:.*\s)?(?:st|dr|mt|mr|ms|mrs|ft|wm|geo|chas)\.?')  # F2873 ('St' for "St. Martin's Press"): read up to the full stop of an abbreviation, no house


def names(imp):
    """The pages collect() kept -> ([[kind, house]], [[ISBN-13 as printed, digits only, kind]]). Nothing is decided here. Kinds of a house: e 'this e-book edition published by', u in the USA, p without a country, k elsewhere, f first published by,
    o the original / a translation's source, l 'Publisher: ...' or an imprint, c the copyright holder who is called a house, a a line of its own that is called a house. Of a number: e e-book, p print, a recording, '' not said,
    x on a page with an excerpt in its first lines: whose number it is nobody knows, only that the file names it."""
    H, I, X = [], [], []
    for sc, i, L in sorted(imp, key=lambda x: (-x[0], x[1])):
        t = '\n'.join(L)
        if any(RE_EXCERPT.search(x) for x in L[:4]): X += [[re.sub(r'[^0-9Xx]', '', r[1]).upper(), 'x'] for m in re.finditer(r'(?i)isbn', t) for r in RE_ISBN.finditer(t[m.start():m.start() + 95]) if r.start() <= 60]; continue   # 'Calamity': "Excerpt from Skyward copyright ..." above its own numbers
        if not re.search(r'(?i)©|\(c\)|copyright|all rights|alle rechte|isbn', t): continue
        for n, x in enumerate(L):
            if len(x) < 14 and re.search(r'(?i)published by:?$', x) and n + 1 < len(L): x = f'{x} {L[n + 1]}'
            for m in RE_BY.finditer(x[:500]):
                w, a = m['w'].lower(), (m['a'] or '').lower(); h = _tidy(m['x'])
                if not h: continue
                k = 'o' if re.search(r'original|japan|korea|\bkadokawa', w + a + m['x'][:60].lower()) else 'e' if re.search(r'e-?book|digital|electronic', w) else 'f' if 'first' in w else ''
                k = k or ('u' if re.search(r'united states|\bu\.?\s?s\b|america', a) else 'k' if re.search(r'brit|kingdom|\bu\.?\s?k\b|england|austral|zealand|ireland|india|canada|german', a) else 'p')
                H.append([k, h])
            if h := line3257(t, x): H.append(['l', h]); continue
            if m := RE_LABEL.match(x) or RE_ARM.match(x): H.append(['l', _tidy(m[m.lastindex])])
            elif (m := RE_HOLDER.match(x)) and RE_HOUSE.search(m[1]): H.append(['c', _tidy(m[1])])
            elif len(x) <= 45 and RE_HOUSE.search(x) and not re.search(r'(?i)\b(?:by|also|other|more|book\s*(?:\d+|[a-z]+)|my|your|the author|contents?|page|series|cover|edition|imprint|note|club|since|works?|library|group\s+\w+|an? .* (?:books?|publications?))\b|[?!:“”"#]', x) and re.search(rf'(?i)\w\W+{_HOUSE}\b\W*(?:l\.?l\.?c|inc|ltd|limited|ulc|co|corp|gmbh|ag)?\W*$|\w{{3}}verlag\W*$', x) and (x.isupper() or RE_FIRM.search(x) or x.istitle()): H.append(['a', _tidy(x)])
        q = [m for m in re.finditer(r'(?i)isbn', t)]; got = []
        for m in q:
            z = t[m.start():m.start() + 95]; nl = t.rfind('\n', 0, m.start()) + 1
            for r in RE_ISBN.finditer(z):
                if r.start() > 60: break
                d = re.sub(r'[^0-9Xx]', '', r[1]).upper(); e_ = t.find('\n', m.start() + r.end()); back = t[m.start() + r.end():e_ if e_ > 0 else None][:30]; back = re.split(r'\d{3}|(?i:isbn)', back)[0]; near = t[max(nl, m.start() - 40):m.start() + r.start()]
                near = re.split(r'\d{6,}|[\d-]{12,}', near)[-1]; f_ = lambda z: next((k for k, y in _FORM if re.search(y, z, re.I)), '')
                if re.match(r'(?i)\W*\((?:v|vol|volume|bk|book|bd)\b\.?\s*\d|[^\w\n]*(?:v|vol)\.?\s*\d', t[m.start() + r.end():][:20]): continue   # a catalogue record of the whole series: '9780316412896 (v. 1 : pbk.)'; the file's version on the next line ('v1.1015') is none
                got.append([d, (f_(back) if re.match(r'\W*[(\[,:–-]', back) else '') or f_(near) or f_(back)])
        if len({x[0] for x in got}) <= 12: I += got
    H = [x for x in H if not RE_CUT2873.fullmatch(x[1])]  # F2873: never handed on, so a page is read again once, not every night
    u = lambda R: [x for n, x in enumerate(R) if x[0] and x[1 if R is H else 0] and x not in R[:n]]
    I = u(I)[:12]; return u(H)[:10], I + [x for x in u(X) if x[0] not in {y[0] for y in I}][:8]
