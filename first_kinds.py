"""F1590 - F1599 (2026-12-25, 243 books nobody had looked at, first run from the raw file tags, with the real answers of all services): the kinds of error that were left. Pure rules, no request, no write; the callers are abs_ratings
(book step, first_people1430), year_source.decide and ebook_meta (hc_step, _fields_all733, year_step766, first_series_pass1323). Without a proof every function answers "nothing"."""
import re
from collections import Counter
import first_run as FR

_k, _q = FR._k, FR._q
_ART = {'the', 'a', 'an', 'der', 'die', 'das', 'ein', 'eine'}
_bare = lambda x: ' '.join(w for w in _k(re.sub(r'(?i)\s+(?:series|saga|reihe)\s*$', '', str(x or ''))) if w not in _ART)


# ------------------------------------------------------------------------------------------------ language
def e_language1590(title, desc_lang, mates, isbn, hint):
    """F1590 ('The Covenant of Water' with 'ar-SA', 'Evil Under the Sun', 'The Winds of War', 'Imperium' with 'UND'): the e-book's language field names no language of the library and its text could not be read (no answer of ABS, a PDF,
    a protected file). F751 left the code standing, and with it every step that asks for the language. What else says it, each measured on the stock's 5,290 e-books: the file's own description, the ISBN's group (978-0/1 English, 978-3 German),
    the other volumes of its series or folder (three or more, all in one language), the title's own words ('the', 'of' / 'der', 'und'; right for 1,358 of 1,358). No two may contradict each other: 5,283 right, none wrong, 7 without an answer. 'Imperium' has
    only the other volumes: the German edition is called the same.
    Review: the ISBN alone or the other volumes alone are no proof - the owner has German and English volumes of one series (Tolkien, Tad Williams), AmazonCrossing's and CreateSpace's German books have 978-1, Springer's English ones 978-3. The two
    together are one; otherwise the text or the title has to say it ('Imperium' stays open).
    desc_lang / hint: 'English', 'German' or None; mates: languages of the other volumes; isbn: the FILE's number, never one we filled. -> (language, why) or None"""
    i = re.sub(r'\D', '', str(isbn or '')); i = i if len(i) in (13, 10) else ''; i = i[3:] if len(i) == 13 and i.startswith('978') else i if len(i) == 10 else ''
    m = Counter(x for x in mates or () if x); says = {'the text about it': desc_lang, 'its ISBN': 'English' if i[:1] in ('0', '1') and i else 'German' if i[:1] == '3' else None,
                                                       'the other volumes': next(iter(m)) if len(m) == 1 and sum(m.values()) >= 3 else None, "the title's words": hint}
    got = {v for v in says.values() if v}; why = [k for k, v in says.items() if v]
    return (got.pop(), ' and '.join(why)) if len(got) == 1 and (desc_lang or hint or len(why) >= 2) else None


def read_language1594(tag, readers, desc_lang, hint):
    """F1594 ('The Two Week Curse' {Todd Menesses}: the English recording with the tags of the German edition - language German, its ASIN, 'Die Zehn Reiche' beside 'The Ten Realms'): a new recording whose language tag every other sign
    contradicts. Each known reader has read three or more books here, all in the other language; the text about the book or the title's words say that language, too, and nothing says the tag's. The ordinary language check then finds the
    other edition's ASIN. readers: [Counter of languages] of the known ones. -> language or None"""
    ns = [c for c in readers or () if c]; known = {x for c in ns for x, n in c.items() if n > 0}
    if not tag or len(known) != 1 or not any(sum(c.values()) >= 3 for c in ns): return None
    x = next(iter(known))
    return x if x != tag and tag not in (desc_lang, hint) and x in (desc_lang, hint) else None


def other_edition1594(tag, desc_lang, title, readers, aud, authors=()):
    """F1594, the same tags without a reader we know (Todd Menesses reads nothing else here): the product behind the ASIN proves it. It is in the tag's language, its title is 'Der Zwei-Wochen-Fluch [The Two Week Curse]' and ours is the name
    in the brackets, nobody who reads it (Felix Borrmann) reads ours, and the text of our file is in the other language. aud: {'title', 'narrators', 'language'} -> language or None"""
    m = re.match(r'^(\S.*?)\s*\[([^\[\]]+)\]\s*$', str((aud or {}).get('title') or '')); f = lambda x: {' '.join(_k(n)) for n in x or ()} - {''}
    if not m or not tag or desc_lang not in ('English', 'German') or desc_lang == tag or aud.get('language') != tag: return None
    x, y, t = _bare(m[2]), _bare(m[1]), _bare(title); a, b = f(readers), f(aud.get('narrators'))
    return desc_lang if x and x != y and (t == x or t.startswith(x + ' ')) and a and b and not a & b and not a & f(authors) else None  # review: the author in the reader's field names no reader


def two_names1594(aud, own, lang):
    """F1594: one work, one series, two names: Audible's 'Die Zehn Reiche [Ten Realms]' #1 beside the book's 'The Ten Realms' #1 - the brackets hold the other language's name of the very same series. The book's language decides which one stays:
    a German book takes the name in front, an English one keeps its own; a book without a known language gets no decision. aud, own: [{'name', 'sequence'}] -> Audible's list without the double name"""
    out = []
    for a in aud or []:
        m = re.match(r'^(\S.*?)\s*\[([^\[\]]+)\]\s*$', str((a or {}).get('name') or '')); x = _bare(m[2]) if m else ''
        if not x or lang != 'English' or _bare(m[1]) == x or not any((_bare(re.split(r'\s+-\s+|:\s', str(o.get('name') or ''))[0]) == x or _bare(o.get('name')) == x) and (not _q(o.get('sequence')) or not _q(a.get('sequence')) or _q(o['sequence']) == _q(a['sequence'])) for o in own or []): out.append(a)
    return out


# ------------------------------------------------------------------------------------------------ series, title
def named_world1591(subs, series, worlds):
    """F1591 ('Isles of the Emberdark', Hardcover's subtitle 'A Cosmere Novel', without 'The Cosmere' that the author's other books here have): the subtitle of the matched book names the wider world. Only a series the author's books here
    carry WITHOUT a number (three or more of them): a numbered one needs its number. worlds: {name: (books, books with a number)} of this author -> name or None"""
    for s in subs or ():
        m = re.fullmatch(r"(?i)(?:an?|the)\s+(\S.*?)\s+(?:novel|novella|novelette|story|tale|collection|book)", str(s or '').strip())
        hit = [n for n, (c, q) in (worlds or {}).items() if m and _bare(n) and _bare(n) == _bare(m[1]) and c >= 3 and 5 * q <= c]
        if len(hit) == 1 and _bare(hit[0]) not in {_bare(n) for n, *_ in series or ()}: return hit[0]
    return None


def file_name1592(rows, plan, facts=lambda k: {}, umbrella=lambda n: False, lists=None):
    """F1592 ('Ender in Exile', file: 'Ender Wiggin' #5, in 'The Ender Saga/11 - ...'; the folder step had already added 'The Ender Saga' #11, so series_plan's rule for a book that lacks the folder's series no longer saw it): one series under
    two names, each with a number of its own. The file's name goes when no other work here has it, Hardcover does not call the book's series that, it holds the folder's name or is held by it ('Ender'), and two or more other volumes of the folder
    have the folder's series, none the other name. Review: the first book of a real part of a series looks the same ('Discworld Witches' #2 beside 'Discworld' #6), so Hardcover has to say it: its list of this very book's series (lists(ids), kept
    answers) has the book, and in it neither a name with the words of the file's name nor another series with the file's number. No answer: both stay. New books only; a part of a series ('Mistborn, Era 2: Wax & Wayne') says so with a colon or is on its other volumes, too. rows / plan: as in first_proofs.more_series -> plan"""
    out, held, dirs = dict(plan), {}, {}
    for r in rows:
        for n, _ in r['ser']: held.setdefault(n.lower(), set()).add(r['w'])
        if r['dir']: dirs.setdefault(r['dir'], []).append(r)
    for r in rows:
        ser = [(n, str(q or '')) for n, q in (out[r['k']][0] if r['k'] in out else r['ser'])]; no = _q(r['no'])
        if not r.get('fresh') or not r['fix'] or r.get('omni') or r.get('rg') or not r['dir'] or not no or len(ser) < 2: continue
        y = next((n for n, q in ser if _bare(n) and _bare(n) == _bare(r['fs']) and _q(q) == no and not umbrella(n)), None)
        mates = {b['w']: b for b in dirs[r['dir']] if b['w'] != r['w'] and not b['raw'] and b['au'] & r['au']}
        if not y or len(mates) < 2 or not all(any(n.lower() == y.lower() for n, _ in b['ser']) for b in mates.values()): continue
        sp = (facts(r['k']) or {}).get('sp'); hc = _bare(sp[0]) if isinstance(sp, (list, tuple)) and sp else ''; a = set(_bare(y).split())
        for n, q in ser:
            b = set(_bare(n).split())
            if n == y or not _q(q) or _q(q) == no or ':' in n or umbrella(n) or held.get(n.lower(), set()) - {r['w']} or not b or not (a <= b or b <= a) or max(map(len, a & b)) < 4 or hc == _bare(n): continue
            i = (facts(r['k']) or {}).get('id'); l = (lists([int(i)]) or {}).get(int(i)) if lists and str(i or '').isdigit() else None
            if not l or not l[1] or any((b - a) & set(_bare(m).split()) or b == set(_bare(m).split()) or _q(p) == _q(q) and _bare(m) != _bare(y) for m, p in l[1]): continue
            out[r['k']] = ([x for x in ser if x[0] != n], '; '.join([*([out[r['k']][1]] if r['k'] in out else []), f"'{n}' is '{y}' under the file's name"])); break
    return out


def split_title1593(title, aud_title, aud_sub, series, mates):
    """F1593 ('Sword Art Online 17: Alicization Awakening', Audible: 'Sword Art Online 17' + 'Alicization Awakening' like the twenty others here): the file glued Audible's title and subtitle together. The library has the volumes of the series
    apart: two or more of them are called '<the same> <their number>' with a subtitle, none has the name behind the number in the title. mates [(title, subtitle)] -> (title, subtitle) or None"""
    t, a, s = (re.sub(r'\s+', ' ', str(x or '')).strip() for x in (title, aud_title, aud_sub)); m = re.fullmatch(r'(\S.*?\D)\s*(\d+)', a)
    if not s or not m or not re.fullmatch(re.escape(a) + r'\s*(?::|\s[-–—])\s*' + re.escape(s), t, re.I) or _bare(m[1]) not in {_bare(n) for n, *_ in series or ()}: return None
    head = re.compile(re.escape(m[1]).replace(r'\ ', r'\s+') + r'\s*\d+(\D.*)?', re.I); v = [(x[1], b) for y, b in mates or () if (x := head.fullmatch(str(y or '').strip()))]
    return (a, s) if sum(1 for x, b in v if not x and b) >= 2 and not any(x for x, _ in v) else None


# ------------------------------------------------------------------------------------------------ year
def no_edition1595(hy, oy, eds):
    """F1595 ('In the Lives of Puppets' 2022: 26 editions of 2023, none of 2022, Open Library 2023): Hardcover's own year is one that no edition of the book has; the next year has five or more and half of all, and Open Library names it. Not
    a translation, not a light novel (the original may not be listed). Without Open Library's word nothing: of the four such books in the stock two are right with the earlier year ('Dungeon Calamity' 2017). -> year or None"""
    e = eds or {}; ys = [int(y) for y in e.get('ey') or () if str(y).isdigit() and int(y) > 1400]
    return oy if hy and oy == hy + 1 and ys and min(ys) == oy and ys.count(oy) >= max(5, 0.5 * len(ys)) and not e.get('tr') and not e.get('ln') else None


def old_work3316(cur, hy, eys):
    """F3316 ('Juden auf Wanderschaft' by Joseph Roth: 2021 from the file, Hardcover's one edition is of 1927; 'The Mysterious Island' 2019, sixty editions of 1865 - 1933): every edition Hardcover knows is from before 1965 and forty years or more older than the year of the file: that is the year of a
    reprint. Hardcover's own year comes when all its editions, or three and 30 % of them, carry it. Counted on the stock, books Wikidata dates: 141 of 144 to the year or one beside it, none is further off by ten. Editions that disagree ('The Fellowship of the Ring' 1937) say nothing.
    A work whose five editions or more all lie before 1400 ('The Art of War': 501): the year of the file is an edition's, the real one cannot be written: none. A lone 1 January 1900 is a placeholder. -> year, '' (no year) or None"""
    cur = str(cur or '').strip(); ys = [int(y) for y in eys or () if re.fullmatch(r'\d+', str(y))]
    if not re.fullmatch(r'1[89]\d\d|20\d\d', cur) or not ys: return None
    if len(ys) >= 5 and max(ys) < 1400: return ''
    ys = [y for y in ys if y > 1400]; hy = int(hy) if str(hy or '').isdigit() else 0
    if not ys or max(ys) >= 1965 or int(cur) - max(ys) < 40 or not ys.count(hy) or len(ys) < 3 and hy == 1900: return None
    return str(hy) if ys.count(hy) == len(ys) or ys.count(hy) >= max(3, 0.3 * len(ys)) else None


def _eds2070(eds):
    """Hardcover's editions by year, or an empty count for a book these rules do not judge: a light novel, a translation (the original may not be listed)."""
    e = eds or {}; return Counter(int(y) for y in e.get('ey') or () if str(y).isdigit() and int(y) > 1400) if not e.get('ln') and not e.get('tr') and (e.get('en') or e.get('tr') is False) else Counter()


def main_edition2070(hy, oy, eds):
    """F2070 ('The Tyrant Baru Cormorant' 2015: two early entries, five editions of 2020, Open Library 2020; volume 2 is of 2018): Hardcover's year rests on a few early entries, Open Library names a later one that three editions or more
    have, half of all and twice as many as everything before it. A copyright page of Hardcover's year speaks for it: the author's own edition before the publisher's ('The Naming' © 2017, three editions of 2019). Counted 2026-12-25 on the stock: 85 such books, Wikidata names the later year in 61, another one in 3, Hardcover's in none. -> year or None"""
    c = _eds2070(eds); return oy if hy and oy and oy > hy and (eds or {}).get('pg') != hy and c[oy] >= 3 and 2 * c[oy] >= sum(c.values()) and c[oy] >= 2 * sum(v for y, v in c.items() if y < oy) else None


def no_witness2070(hy, y, eds, aud=None):
    """F2070 review ('Road Brothers': one edition of 2015, the author's own; six from 2017 on are the publisher's, Open Library 2017): an edition of Hardcover's year does exist, one to three years before, and neither a recording
    nor the copyright page of the e-book is later than it. Then the present year stays. Older books had no such editions ('Five Little Pigs', 'Cannery Row': strays). -> bool"""
    e = eds or {}; return hy >= 2005 and y - hy <= 3 and hy in _eds2070(e) and y not in {int(r) for r in (*(e.get('rec') or ()), aud) if str(r or '').isdigit()} and not (e.get('pg') or 0) > hy


def next_year2071(hy, oy, eds):
    """F2071 ('Second Foundation' 1952: two editions, 58 of 1953): F828 knows ONE stray edition before the main year only. Two or more: the very next year has fifteen or more and ten times as many. Not against Open Library.
    Stock: 4 books, Wikidata names the later year in all 3 it knows ('Hell Bent', 'The Fever Code', 'The ABC Murders'); with a lower bar 'The Sword of Kaigen' (2018, by the author herself) would get the publisher's 2019. -> year or None"""
    c = _eds2070(eds); return hy + 1 if hy and (eds or {}).get('pg') != hy and oy in (None, 0, hy + 1) and c[hy] >= 2 and min(c) == hy and c[hy + 1] >= max(15, 10 * c[hy]) else None


def page_year2072(hy, oy, eds, page, aud):
    """F2072: the copyright page of the e-book in the same folder (year, grade) against Hardcover's year up to three years before it; the text was not out before its own first edition when
    - no edition has Hardcover's year, one has the page's, and the page names copyright AND first edition ('The Book of Humans' 2016: editions of 2017, 2018, 2019, the page says 2018), or
    - the recording came out in the page's year, two years or more after Hardcover's, which has one or two early entries and fewer than come after ('Our Mathematical Universe' 2012, page and Audible 2014).
      One year apart proves nothing (a serial, a book the author published first: 'Culmination', 'The Feral Daoist'). Open Library must not name Hardcover's year or an older one ('The Isles of the Cutlass Sea'). -> year or None"""
    c = _eds2070(eds); y, grade = page or (0, '')
    if not hy or not y or not 0 < y - hy <= 3 or not c[y] or oy and oy != y or aud and y > int(aud): return None
    if not c[hy]: return y if grade in ('first', 'print') else None
    return y if y - hy >= 2 and aud and int(aud) == y and c[hy] <= 2 and sum(v for v_, v in c.items() if v_ >= y) > sum(v for v_, v in c.items() if v_ < y) else None


def before_series2073(hy, cur, oy, eds, page, aud, before):
    """F2073 ('Trust', volume 7 of The Remaining, 2014 from one single edition; volumes 5 and 6 are of 2015): Hardcover's year lies before that of the volume in front of it (before), all it has are one or two editions, and the year that
    stands there is the recording's, which fits. Then nothing proves the early year: the present one STAYS (it is no proof of the later one either, so nothing is written). A page or Open Library with Hardcover's year speaks for it
    ('Faith', volume 8, © 2014). Only strictly before: two volumes in one year are ordinary. -> bool"""
    c = _eds2070(eds); return bool(hy and before and aud and str(cur or '') == str(aud) and hy < before <= int(aud) and int(aud) - hy <= 2 and 0 < sum(c.values()) <= 2 and not (oy and oy <= hy) and not (page and page[0] <= hy))


def framed1596(hy, eys, days, lo, hi, first=None, oy=None):
    """F1596, an e-book WITHOUT a year (calibre's '0101'), Hardcover's own year hy, the years of the nearest volumes of its series lo / hi. 'Hellifax' (2000, 2012, 2014; the volume before it 2012): one edition older than the volume before is a wrong
    date; with it gone hy is the first one. 'Shared Insanity' (2021 twice, 2022 three times; between 2021 and 2022): two editions of hy, a third of all, and the volumes on both sides leave room for it. Measured on the stock: 26 of 27 and 6 of 6
    against Wikidata, 188 of 191 equal to the year that stands there.
    Review: the place in the series alone proves nothing (series are written out of order, a re-edition begins with volume 1). What proves it is the date: an edition of hy has a real day (days: the years of such editions; a bare year stands as
    1 January: 'Hellifax' 2000-01-01, but 2012-12-26), the older one has none and is older than every volume of the series here (first). Open Library's earlier year (oy) contradicts. -> (year, why) or None"""
    ys = sorted(int(y) for y in eys or () if str(y).isdigit() and int(y) > 1400); c = Counter(ys)
    if not ys or not c[hy] or hy not in set(days or ()) or lo is None or hy < lo or hi is not None and hy > hi or oy and int(oy) < hy: return None
    late = [y for y in ys if y >= lo]
    if len(ys) - len(late) == 1 and late[0] == hy and ys[0] not in set(days or ()) and first is not None and ys[0] < first: return hy, f"Hardcover's first year; its edition of {ys[0]} has no day and is older than the whole series ({first})"
    return (hy, f"Hardcover's first year, between the volumes around it ({lo}-{hi})") if hi is not None and ys[0] == hy and c[hy] >= 2 and c[hy] >= 0.3 * len(ys) else None


def omnibus_year1597(hc, new, cur, oy):
    """F1597 ('Rise of Empire' 2011 -> 2010): Hardcover marks the book as a compilation, and its list holds the editions of the novels in it as well ('The Emerald Storm', 2010). The volume itself came later: the year that stands there stays when
    Open Library names it and Hardcover has editions of it, too. -> bool: keep the year"""
    ys = [str(y) for y in (hc or {}).get('edition_years') or ()]
    return bool((hc or {}).get('compilation') and str(cur or '').isdigit() and str(new).isdigit() and int(new) < int(cur) and str(oy or '') == str(cur) and str(cur) in ys)


# ------------------------------------------------------------------------------------------------ numbers, publisher
RE_THOUSAND1598 = re.compile(r'(?i)(?<![\d.,])\d{1,3}(?:(?:,\d{3})+|(?:\.000)+)(?![\d.,]*\d)|(?<=warhammer )40 000\b')


def no_thousands1598(text):
    """F1598 ('Plague War' + Hardcover's subtitle 'Warhammer 40,000' = 'volume 0 vs 2': the book was refused, with it its year 2018 and its text): a number with a thousands comma is no volume; '40,000' was read as '000'. German: 'Warhammer 40.000' (was volume '40.000')."""
    return RE_THOUSAND1598.sub('', text)


def own_label1599(old, new, authors):
    """F1599 ('Binding': 'Mountaindale Press' -> 'J.L.Mullins'): Audible's publisher field holds only the author's own name, the file names a house. The name says who uploaded the recording, not who published it; an empty field still takes it. -> bool: keep the file's"""
    f = lambda x: ''.join(_k(x)); n = f(new)
    return bool(n and f(old) and n in {f(a) for a in authors or ()} and f(old) not in {f(a) for a in authors or ()})
