"""F3614 (owner 2027-01-01: every new audiobook is measured while it lies on the cache disk, the result decides, and each book keeps its verdict): are the chapters a book has in Audiobookshelf right for its file?
chapter_verdicts3614.json {library_item: {'v', 'why', 'at': day, 'n': chapters, 'share': part of the chapter starts at a pause of the file, 'al': they lie as Audible's, 'num': their names are only numbers or visibly worse, 'w': another file is wanted, 'new': a new book or file, whose order has not been decided yet, 'ord': the print of the file an order was given for, 'f': the print of the file, 'u': ABS's updatedAt}}
 proven      the marks sit at the file's own pauses, far beyond chance (the file's own list, or one we took as listed)
 computed    the same, and the list was laid on these pauses by the tool
 usable      not proven, but no more than three marks lie elsewhere: nothing another file would mend
 unprovable  measured (or nothing to measure: no chapters, a list that ends hours early) and not right, with the reason
 unsure      most marks lie at one distance from a pause, but chance could do that, too (F3619): no order
 open        the file was never measured: it lies on the hard disks, the nightly chapter check reads it
No audio is read here: the pauses are those chapter_audio keeps (known3614). Nothing is written to Audiobookshelf."""
import bisect, json, logging, os, re, time
import track_lists as TL

FIXED3620 = {}  # {key: why}: the books the last sweep found a better list for; the chapter check writes them in the same run
RE_BEHIND3619 = re.compile(r"(?i)podcast|glossary|\bnotes?\b|interview|discussion|conversation|appendi|\bindex\b|bibliograph|references|sources|reading group|book ?club|q ?& ?a|afterword|foreword|nachwort|anhang|glossar|anmerkung|dank|thanks|about the|über d|copyright|credits|sample|leseprobe|also (?:by|available)")
GOOD, BY, FEW_OFF = ('proven', 'computed', 'usable'), 'chapter_verdict', 3  # BY: this module's orders in redownload.json
FILE, WISHES = 'chapter_verdicts3614.json', 'chapter_wishes3614.json'
ENOUGH, WEAK, CHANCE = 0.8, 0.6, 1e-3
NOT_MEASURABLE = 'not measurable: '  # the chain tries the text first, another file would not be easier to judge
CA_PLAYED = 'not measurable (audio drama)'  # chapter_audio.PLAYED3618
PAST = 'the list runs past the end of the file'
NEXT = ': the next chapter check writes it'
EARLY, LATE = -6.0, 30.0  # F3616: how far from the end of a pause all marks may lie
LAID = ('audible_chapters_audio', 'chapter_check', 'text_chapters', 'chapters_finer3136')  # journal sources of lists that were laid on the pauses


def path(A): return os.path.join(A.SCRIPT_DIR, FILE)


def load(A):
    d = A.rw_json(path(A), track=False) if os.path.exists(path(A)) else {}
    return {k: v for k, v in d.items() if isinstance(v, dict)} if isinstance(d, dict) else {}


def chance(chs, dur, sil):
    """How probable it is that as many marks of a list that has nothing to do with the file sit at a pause."""
    import chapter_audio as CA
    inner = len(chs) - 1; k = round(CA.on_pause_share(chs, sil) * inner); n = 2000
    p = CA.on_pause_share([{'start': 0}, *({'start': (i + 0.5) * dur / n} for i in range(n))], sil)
    return CA._tail(inner, k, p) if 0 < p < 1 else float(not k or p >= 1)


def unsure3619(chs, dur, sil):
    """F3619 (main, 2027-01-01): most marks at one distance from a pause, but so few of them, or so many pauses, that chance could do it: nothing to be sure of, in either direction. True only where a single distance would rarely be met."""
    import chapter_audio as CA
    ends, ts, n = sorted(e for s, e in sil or [] if e - s >= 1.0), [float(c.get('start') or 0) for c in chs[1:]], 2000
    if not ends or not ts: return False
    def hits(xs, o): return sum(any(0 <= k < len(ends) and abs(ends[k] + o - x) <= 0.6 for k in (j - 1, j)) for x in xs for j in (bisect.bisect_left(ends, x - o),))
    tries = [x / 2 for x in range(int(EARLY * 2), int(LATE * 2) + 1)]; k, o = max((hits(ts, o), -abs(o)) for o in tries); p = hits([(i + 0.5) * dur / n for i in range(n)], o) / n
    return k >= ENOUGH * len(ts) and p < 0.2


def end_gone3619(a, chs, dur, sil):
    """F3619: how many real chapters of Audible's list lie behind the end of this file, while its marks before the end sit at the file's pauses, the last ones, too ('the end is missing'). Credits, samples and the like do not count; a shorter recording whose marks drift away is another recording, no cut one."""
    import abs_ratings as A, chapter_audio as CA
    st = [(float(c[0]), str(c[2] or '')) for c in a or [] if len(c) > 2]; best = None
    if len(st) < 5 or not sil or float(a[-1][0]) + float(a[-1][1] or 0) - dur < 300: return 0
    for o in (x / 2 for x in range(-60, 61)):
        here = [{'start': t + o} for t, _ in st[1:] if 5 < t + o < dur - 5]
        if len(here) >= 4 and (best is None or (v := (CA.on_pause_share([{'start': 0}, *here], sil), -abs(o))) > best[0]): best = ((CA.on_pause_share([{'start': 0}, *here], sil), -abs(o)), o, here)
    if not best or best[0][0] < ENOUGH or chance([{'start': 0}, *best[2]], dur, sil) * 121 > CHANCE or CA.on_pause_share([{'start': 0}, *best[2][-3:]], sil) < 0.6: return 0
    return sum(t + best[1] > dur - 5 and not RE_BEHIND3619.search(n) and not A.RE_CHAPTER_EXTRA.search(n) and not CA.RE_EXTRA3136.search(n) for t, n in st)


def even(chs, dur, sil):
    """F3616 ('Mushoku Tensei 25': music after every pause, each mark 1.5 s behind it): all marks lie the same number of seconds from the end of a pause. -> (share, seconds) or None.
    With many pauses some distance always fits: the share is held against what evenly spread points reach at this distance, and that for each of the distances tried."""
    import chapter_audio as CA
    ends = sorted(e for s, e in sil or [] if e - s >= 1.0); ts = [float(c.get('start') or 0) for c in chs[1:]]
    if not ends or len(ts) < 4: return None  # one or two marks lie at some distance from some pause in any file
    def hits(xs, o): return sum(any(0 <= k < len(ends) and abs(ends[k] + o - x) <= 0.6 for k in (j - 1, j)) for x in xs for j in (bisect.bisect_left(ends, x - o),))
    tries = [x / 2 for x in range(int(EARLY * 2), int(LATE * 2) + 1)]; n = 2000; got = [(hits(ts, o), o) for o in tries]; k = max(h for h, _ in got); best = [o for h, o in got if h == k]; o = min(best, key=lambda x: (abs(x - best[len(best) // 2]), abs(x)))
    p = hits([(i + 0.5) * dur / n for i in range(n)], o) / n
    return (k / len(ts), o) if k >= ENOUGH * len(ts) and p < 1 and CA._tail(len(ts), k, p) * len(tries) <= CHANCE else None


def beside(chs, dur, sil):
    """How many marks really lie elsewhere (main, 2027-01-01: 63 of 210 good books had marks at a short pause or up to 3 s beside one): short pauses count, too (within 1 s), and up to 3 s beside any pause is met; each of it only when the number of pauses does not explain it.
    -> (marks elsewhere, True when 9 of 10 are met far beyond chance)"""
    import chapter_audio as CA
    sp = sorted((float(s), float(e)) for s, e in sil or []); starts = [s for s, _ in sp]; ts = [float(c.get('start') or 0) for c in chs[1:]]; n = 2000
    def away(x): j = bisect.bisect_right(starts, x); return min([0 if s <= x <= e else min(abs(x - s), abs(x - e)) for s, e in sp[max(0, j - 2):j + 2]] or [99])
    off, sure, far, grid = len(ts) - round(CA.on_pause_share(chs, sil) * len(ts)), False, [away(x) for x in ts], [away((i + 0.5) * dur / n) for i in range(n)]
    for tol in (1.0, 3.0):
        k, p = sum(d <= tol for d in far), sum(d <= tol for d in grid) / n
        if p < 1 and CA._tail(len(ts), k, p) <= CHANCE: off, sure = min(off, len(ts) - k), sure or k >= 0.9 * len(ts)
    return off, sure


def long_pauses(chs, dur, sil):
    """F3650 ('Fight Club': 6154 pauses in 5.6 h, any place is at one with 63 %): where half of all places lie at a pause, only the long ones (2 s) say something. -> (share at a long pause, how probable that is by chance) or None: not such a file."""
    import chapter_audio as CA
    n = 2000; grid = [{'start': 0}, *({'start': (i + 0.5) * dur / n} for i in range(n))]
    if len(chs) < 9 or CA.on_pause_share(grid, sil) < 0.5: return None
    lg = [x for x in sil if x[1] - x[0] >= 2.0]; p = max(CA.on_pause_share(grid, lg), 1 / n); s = CA.on_pause_share(chs, lg)
    if any(CA.on_pause_share([{'start': 0}, *({'start': float(c.get('start') or 0) + o} for c in chs[1:])], lg) >= s for x in range(13, 61) for o in (x / 2, -x / 2)): return None   # moved by 6.5 to 30 s it fits as well: the place says nothing. (A few seconds are no proof against it: here two long pauses stand around each heading, the mark between them)
    return (s, CA._tail(len(chs) - 1, round(s * (len(chs) - 1)), p)) if lg and p < 0.2 else None


def better_list(A, key, chs, dur, aud, sil):
    """F3616 (154 books on 2027-01-01: Audible's chapters as listed, never laid on the file, whose pauses were unknown): the list the chapter check would write, when nearly all of it sits at a pause. None: nothing better."""
    import chapter_audio as CA
    try: new = CA.decide(A.chapter_raw1252(key, chs), dur, aud, sil)[0] if (aud or [None])[0] else None
    except Exception: return None
    return new if new and not A.same_chapters(new, chs) and CA.on_pause_share(new, sil) >= ENOUGH and chance(new, dur, sil) <= CHANCE else None


def hands_off(A, key, item, chs, j):
    """The list is yours: nothing of ours puts another one in its place, unless yours is plainly worse (F3628: text_chapters.outdone3628)."""
    return __import__('embed_new').chapters_locked(item) or 'chapters' in (A.MANUAL_FIELDS.get(key) or {}) or str(A.chapter_source1251(key)).startswith(('manual', 'review', 'book_page')) or __import__('text_chapters').hand_set(item, chs, j)


def judge(chs, dur, sil, aligned=False, laid=False, single=False, text=False, same=False):
    """text: taken from the text of the e-book (text_chapters judged it). -> (verdict, why, share or None, may the chain look for another file). sil None = never measured; aligned: the list lies as Audible's; laid: we laid it on the pauses; single: Audible has one chapter, too."""
    chs = [c for c in chs or [] if isinstance(c, dict)]; good = 'computed' if laid else 'proven'
    if not chs: return 'unprovable', 'no chapters', None, True
    if len(chs) == 1 and (dur <= 1800 or single): return 'proven', 'one chapter, ' + ('no longer than 30 minutes' if dur <= 1800 else 'Audible has no more'), None, False
    if len(chs) == 1: return 'unprovable', 'a single chapter', None, True
    gap = dur - max(float(c.get('end') or 0) for c in chs)
    if gap < -300 or float(chs[-1].get('start') or 0) >= dur: return 'unprovable', PAST, None, True
    if gap > max(300, 0.03 * dur): return 'unprovable', f'the list ends {gap / 60:.0f} min before the file', None, True
    if isinstance(text, str): return 'proven', text, None, False  # F3625: heard, and as long as Audible's chapters; no pause is needed
    if text and sil is not None and len(sil) < max(4, dur / 1800): return 'computed', 'found with the text of the e-book', None, False
    if sil is None: return 'open', 'the file was never measured', None, False
    if len(sil) < max(4, dur / 1800): return 'unprovable', NOT_MEASURABLE + 'the file has hardly any pauses' + (', its list lies as Audible\'s' if aligned else ''), None, True
    import chapter_audio as CA
    s = CA.on_pause_share(chs, sil); p = chance(chs, dur, sil); said = f"{s:.0%} of the chapter starts at a pause"
    if s >= ENOUGH and (p <= CHANCE or aligned) or s >= WEAK and aligned and p <= CHANCE: return good, said + (', they lie as Audible\'s' if aligned else ''), round(s, 3), False
    if text: return 'computed', said + ', found with the text of the e-book', round(s, 3), False
    if aligned and (lg := long_pauses(chs, dur, sil)) and lg[0] >= WEAK and lg[1] <= CHANCE: return good, f"{said}, {lg[0]:.0%} at a long one (very many pauses), they lie as Audible's", round(s, 3), False
    if (ev := even(chs, dur, sil)): return good, said + f"; {ev[0]:.0%} lie {abs(ev[1]):.1f} s {'behind' if ev[1] > 0 else 'before'} the end of one, always the same", round(s, 3), False
    off, sure = beside(chs, dur, sil)
    if sure or off <= FEW_OFF and off < (len(chs) - 1) / 2: return 'usable', said + (f', {off} lie elsewhere' if off else ', which may be chance'), round(s, 3), False
    if (len(chs) > 2 or same) and unsure3619(chs, dur, sil): return 'unsure', said + '; most lie at one distance from a pause, which may be chance', round(s, 3), False
    return 'unprovable', said + (', which may be chance' if s >= ENOUGH else ''), round(s, 3), True


def verdict(A, key, item, aud=None, chs=None, before=None):
    """The entry for a FULL item; chs: its chapters when this run has just written others; before: its last entry."""
    import chapter_audio as CA, embed_new as EN
    m = item.get('media') or {}; dur = float(m.get('duration') or 0); chs = m.get('chapters') or [] if chs is None else chs; a = (aud or [None])[0] or []; j = A.journal_last(key, 'chapters') or {}
    try: al = bool(len(a) > 1 and len(chs) > 1 and A.anchor_align(chs, a, dur) and abs(len(chs) - len(a)) <= max(1, len(a) // 10))
    except Exception: al = False
    sil = None if CA.duplicate_audio(item) else CA.known3614(item, A.SILENCE_CACHE_DIR)
    few = (before or {}).get('few'); few = few if few and EN.same_audio(few, item) else None; sil = [] if sil is None and few else sil  # read before, nothing in it that could prove a mark
    if CA.duplicate_audio(item) and chs: return {'v': 'unprovable', 'why': 'Audiobookshelf lists a file twice', 'at': time.strftime('%Y-%m-%d'), 'n': len(chs), 'u': item.get('updatedAt')}  # never 'open': it would be asked for every night
    src = A.chapter_source1251(key) if A.same_chapters(j.get('new') or [], chs, tol=1.0) else ''
    TC = __import__('text_chapters'); text = src == 'text_chapters' or any(isinstance(x, dict) and x.get('key') == key and x.get('v') == 'taken' and EN.same_audio(x.get('p'), item) for x in EN.load(os.path.join(A.SCRIPT_DIR, TC.STATE)).values()) and len(chs) > 1  # (also when the book had this very list before)
    if len(chs) > 1 and TC.HEARD3625 in str(got := TC.kept3624(A.SCRIPT_DIR, key, item, chs)): text = re.search(rf'\d+ of \d+ {re.escape(TC.HEARD3625)}', got)[0]
    v, why, share, w = judge(chs, dur, sil, al, src in LAID, len(a) == 1, text, len(a) == len(chs)); fix = None; drama = CA.played3618(item)
    if drama and v not in ('proven', 'computed', 'open'): v, why = 'unprovable', CA.PLAYED3618 + ': ' + why  # F3618: what is proven far beyond chance stays proven. F3640 (main): whether another file is wanted is asked as for any other book
    if sil and share is not None and share < ENOUGH and not text and not drama:  # F3616: a list that fits better goes before 'always the same distance'; asked for once per file and list
        mark = f"{EN.file_print(item)}|{len(chs)}|{sum(float(c.get('start') or 0) for c in chs):.0f}"
        if (before or {}).get('fix') == mark: fix = mark
        elif (nl := better_list(A, key, chs, dur, aud, sil)) and (not hands_off(A, key, item, chs, j) or not EN.chapters_locked(item) and __import__('text_chapters').outdone3628(chs, nl, dur, sil)): fix, v, why, w = mark, 'unprovable', f"{share:.0%} of the chapter starts at a pause; Audible's list laid on the pauses fits{NEXT}", False
    tr, ask = TL.verdict(A.SCRIPT_DIR, key, item, chs, aud) if not (text or drama or fix) else ('', False)  # F3629
    if text and len(chs) > 1 and TL.on() and TL.WHY in str(got): ask = TL.text_of(A.SCRIPT_DIR, key, item)[1]  # F3633: its list has a hole, the chain looks for the rest
    if tr and not why.startswith(PAST): v, why, w = 'unprovable', tr, False
    if not (tr or text or fix) and v in GOOD and TL.on() and TC.own_sides(chs) and not TL.nameless(chs):   # F3643: the sides of discs or tapes, their ends are pauses, too
        n = TL.text_of(A.SCRIPT_DIR, key, item)[0]; lens = [float(c.get('end') or 0) - float(c.get('start') or 0) for c in chs[:-1]]; m_ = sum(lens) / len(lens)
        if n and 0.9 <= n / max(1, TC.bulk(chs)) <= 1.1: pass   # as many chapters as in the e-book
        elif n or not 300 <= m_ < 3600: tr, ask = f"{SIDES3643}: {len(chs)} of {m_ / 60:.0f} min" + (f', the e-book has {n} chapters' if n else ''), True; v, why, w = 'unprovable', tr, False
        else: ask = True   # 28 to 59 min: the text says what they are
    if v == 'open' and ((before or {}).get('miss') or 0) > 2: v, why, w = 'unprovable', NOT_MEASURABLE + 'the file could not be read three times', True
    if sil and (v in GOOD or tr) and not drama and (gone := end_gone3619(a, chs, dur, sil)): v, why, w = 'unprovable', f"the end is missing: {gone} of Audible's chapters lie behind the end of the file", True
    if tr and w: ask = False  # a file that is cut off is replaced, CD tracks or not: no text for this one
    cut = any(x in why for x in DAMAGED3640) or why.startswith(PAST) and not as_long3640(aud, dur)   # a damaged file is replaced, whatever Audible's list is like
    if w and not cut and (CA.few_there3626(aud) or a and (real := __import__('text_merge').real_of(TL.as_list(aud), True)) < 4):   # F3644 'Rapport': opening, one story, credits, an extra
        w, why = False, f"{why}; Audible has only {len(a) if CA.few_there3626(aud) else real} chapters{', hours apart' if dur > 3600 * 3 else ''}"
    if w and EN.chapters_locked(item): w, why = False, why + '; the list is yours'   # F3640: only the lock; a list set by hand that nothing proves is no reason to keep the file ('Perfect Shadow': 16 pieces of 480 s)
    if w and not cut and not a: w, ask, why = False, TL.on() or ask, f"{why}; {BLIND3642}"
    if w and not cut and (eq := sides3640(a)): w, ask, why = False, TL.on() or ask, f"{why}; {eq}"
    elif TL.on() and not w and 'Audible has only' in why: ask = True   # its text is the only help
    twin = w and not cut and as_long3640(aud, dur); wait = False
    if twin:
        v, why, w = 'unprovable', f'{SAME3640}: {why}', False
        ask = TL.on()   # the chain looks for the places in the text, not for another file
    dumb = w and any(x in why for x in (NOT_MEASURABLE, CA_PLAYED)) and not cut   # its pauses say nothing, whoever's file it is
    if dumb:
        ask, far = TL.on(), abs(float(a[-1][0]) + float(a[-1][1] or 0) - dur) if a else None
        if a and len(a) == len(chs) and far <= 10: w, dumb, why = False, False, f"{why}; {NEAR3640}"
        elif a: why = f"{why}; better is a file as long as Audible's edition ({dur_text(a)}, to 2 s): its chapters are right there"
    says = chain_says(A, item) if w and not cut else 'done'; hold = says == 'computing'
    if w and not cut and not hold and not ((miss := A.missing1340(dur, __import__('chapter_check').core_len(aud))) and not A.settled1360(key, dur, miss)):   # F3644: shorter than Audible's without credits and previews ('Dragonsong'), and the chain has not read the whole text in it ('What If?')
        never = (says == 'never' or dumb and not says) and TL.text_of(A.SCRIPT_DIR, key, item)[0] is None   # ('Genghis Khan')
        hold = never or TL.listed(A.SCRIPT_DIR, key, item); ask = ask or never and TL.on()
    gap = False
    if v in GOOD and len(chs) > 1 and not hands_off(A, key, item, chs, j):   # F3649: the marks it has are right, but is one missing?
        import missing_chapters as MC
        try: more, lack = MC.look(chs, aud, dur, sil)
        except (KeyError, TypeError, ValueError, IndexError): more, lack = None, []
        if lack and not (more and A.undone_chapters1251(key, more)): v, why, gap = 'unprovable', f"{MISSING3649}: {', '.join(repr(x) for x in lack[:3])} ({why})", bool(more)
    wt = (before or {}).get('wt') if v not in GOOD and (before or {}).get('wt') and same_file(A, key, item, before.get('f')) else 0
    wt = float(wt or (time.time() if hold else 0)); wait = hold and time.time() - wt < WAIT3640   # F3642: three days for a file in all, however often its list comes anew. A list from the text is there, the next chapter check judges it first
    return {'v': v, 'why': why, 'r': RULES3644, **({'gap': True} if gap else {}), **({'txt': True} if wait else {}), **({'wt': int(wt)} if wt else {}), **({'j': str(j['ts'])} if j.get('ts') else {}), 'f': EN.file_print(item), 'at': time.strftime('%Y-%m-%d'), 'n': len(chs), **({'share': share} if share is not None else {}), **({'al': True} if al else {}), **({'num': True} if __import__('chapter_titles').poor(chs) else {}), **({'w': True} if w else {}), **({'tl': 1} if TL.on() else {}), **({'ask': True} if ask and not EN.chapters_locked(item) else {}), **({'few': few} if few else {}), **({'fix': fix} if fix else {}), **({'miss': before['miss']} if v == 'open' and (before or {}).get('miss') else {}), 'u': item.get('updatedAt')}


def stock3640(): return os.getenv('CHAPTER_ORDERS', '').strip().lower() not in ('new', 'off', '0', 'false', 'no')


def marks3635(chs): return f"{len(chs or [])}|{sum(float(c.get('start') or 0) for c in chs or []):.0f}"


SAME3640 = "as long as Audible's edition, its chapters are not proven"   # F3640: another copy of this edition would have the same chapters
DAMAGED3640 = ('could not be read three times', 'the end is missing')
ORDER3640 = 'wrong order'   # chapter_check: the file plays its parts in the wrong order - another file is the only help


def as_long3640(aud, dur):
    """The file is as long as Audible's edition of its ASIN (2 s; the end of Audible's last chapter)."""
    a = (aud or [None])[0] or []
    try: return bool(a) and abs(float(a[-1][0]) + float(a[-1][1] or 0) - float(dur or 0)) <= 2
    except (TypeError, ValueError, IndexError): return False


MISSING3649 = "Audible's list has chapters that this one lacks"
SIDES3643 = 'numbered pieces of one length, no chapters'
GONE3645 = 'ordered before, and the order is gone'
BLIND3642 = 'Audible has no length of it: no other file could be told to be better'


def same_file(A, key, item, p):
    import embed_new as EN
    return not p or EN.same_audio(p, item) or EN.embed_only_change(key, p, EN.file_print(item), EN.load(EN.embedded_file(A.SCRIPT_DIR)))


NEAR3640 = "as many chapters as Audible's edition and no more than 10 s apart"   # the marks can only be seconds wrong


def dur_text(a): return f"{float(a[-1][0]) + float(a[-1][1] or 0):.0f} s"


def sides3640(a):
    """F3640 ('The Cestus Deception': four marks, 75 min each): Audible's own list is nothing but numbered pieces of one length, the sides of a tape or disc (the formula of text_chapters.file_pieces). No copy has better chapters by that list. Only pieces from 28 min on or below 5 min: chapters of 10 to 27 min are evenly long in many serial novels ('Nova Terra'). -> why, '' = fine"""
    return 'Audible has only pieces of one length' if __import__('text_chapters').sides([c[2] if len(c) > 2 else '' for c in a], [c[1] for c in a]) else ''


_STATUS = {'at': None}
WAIT3640 = 3 * 86400


RULES3644 = 2   # of verdict(), kept in every entry as 'r': raise it with every change of the rules; the next full check then judges every book once anew


def own_good(chs, dur, sil, aud=None):
    """F3644 ('False Value', 'Needful Things': the list from the text was refused because the book's own sit at the pauses, and those counted as not proven): the one judgement on the chapters a book has, for the verdict and for the text."""
    import abs_ratings as A
    a = (aud or [None])[0] or []
    try: al = bool(len(a) > 1 and len(chs) > 1 and A.anchor_align(chs, a, dur) and abs(len(chs) - len(a)) <= max(1, len(a) // 10))
    except Exception: al = False
    return judge(chs, dur, sil, al, False, len(a) == 1, False, len(a) == len(chs))[0] in GOOD


def chain_says(A, item):
    """What text_chapters_status.json says of this book: 'computing', 'never' (the chain reports, but not on this one: it was never asked), 'done', '' = the chain reports nothing at all."""
    chain_waits(A, item); w = _STATUS['ids'].get(str(item.get('id')))
    return 'computing' if w is not None and w.startswith(('not calculated yet', 'computing')) else 'done' if w is not None else 'never' if _STATUS['ids'] else ''


def chain_waits(A, item, before=None, now=None, first=False):
    """The chain has not worked out the text of this book yet (text_chapters_status.json, 'not calculated yet'): since when it is waited for, three days at most. 0 = nothing to wait for. first: the text goes before an order (the pauses say nothing): waited for until the chain has a result, a list or a reason."""
    p = os.path.join(A.SCRIPT_DIR, 'text_chapters_status.json'); now = now or time.time()
    try: at = (p, os.stat(p).st_mtime_ns)
    except OSError: at = (p, None)
    if _STATUS['at'] != at:
        try:
            with open(p, encoding='utf-8') as f: ids = {str(b.get('item_id')): str(b.get('why')) for b in json.load(f)['books'] if isinstance(b, dict)}
        except (OSError, ValueError, KeyError, TypeError): ids = {}
        _STATUS.update(at=at, ids=ids)
    open_ = _STATUS['ids'].get(str(item.get('id'))); open_ = open_ if open_ is None else open_.startswith(('not calculated yet', 'computing')); open_ = first and TL.text_of(A.SCRIPT_DIR, f"_{item.get('id')}", item)[0] is None if open_ is None else open_
    return float((before or {}).get('wt') or now) if open_ else 0


def wanted3640(e): return bool(isinstance(e, dict) and e.get('w') and not e.get('txt') and e.get('v') not in (*GOOD, 'open'))


def reason3640(k, e, got):
    """Why a book without proven chapters has no order, or that it has one; None: nobody knows, and the log names the book (main 2027-01-01: none falls through in silence)."""
    why = str(e.get('why'))
    if k in got: return f"ordered ({got[k].get('kind')})"
    for t, x in (('a list from the text is awaited', e.get('txt')), ('never measured', e.get('v') == 'open'), ('a better list is written next', NEXT in why), ('a chapter is missing that Audible has', why.startswith(MISSING3649)), ('locked by you', 'the list is yours' in why), ("as long as Audible's edition", why.startswith(SAME3640)), ("not measurable, but seconds from Audible's edition", NEAR3640 in why), ('Audible has hardly any chapters', 'Audible has only' in why), ('audio drama, its chapters are usable', CA_PLAYED in why and not e.get('w')),
                 ('a file listed twice', 'lists a file twice' in why), ('Audible has no length of it', BLIND3642 in why), ('the chain looks for the text', e.get('ask')), ('numbered pieces, and no text that says more: another file of the edition would be cut the same way', SIDES3643 in why), ('tracks, and the list from the text was refused: no other file would have other tracks', TL.WHY in why), ('unsure', e.get('v') == 'unsure'), (GONE3645, e.get('ord'))):
        if x: return t
    return None


def settle3640(A, d, here):
    """F3640 (owner): an order because of chapters stands only as long as another file is really wanted; else it goes in the same run. d: {key: entry}, here: the keys of the libraries. -> the entries that changed"""
    out = {}
    if not stock3640(): return out
    for k, q in (A.rw_json(A.REDOWNLOAD_FILE, track=False) or {}).items():
        if not isinstance(q, dict) or q.get('kind') != 'chapters' or k not in here or not (e := d.get(k)) or wanted3640(e) or ORDER3640 in str(q.get('reason')): continue
        A.redownload_clear(k, {'chapters'}, verdict=True); logging.info(f"📏 {q.get('title')}: the order to the chain ('{q.get('reason')}') is taken back: {e.get('v')}, {e.get('why')}"); out[k] = {x: y for x, y in e.items() if x != 'ord'}
    return out


def day3647(ts):
    """The day of a journal line as the verdicts count days: the journal writes world time, 'at' is the day here. Written between midnight and one (summer: two) o'clock it was a day too early, and the new chapters were not seen."""
    from datetime import datetime, timezone
    try: d = datetime.fromisoformat(str(ts).replace('Z', '+00:00'))
    except ValueError: return str(ts)[:10]
    return (d if d.tzinfo else d.replace(tzinfo=timezone.utc)).astimezone().strftime('%Y-%m-%d')


def moved3637(A, k, e, n=None):
    """F3637 (run 191841: 138 books got chapters, 4 were judged): Audiobookshelf leaves updatedAt as it is when only chapters are written. Our journal says whether the book got others after its verdict ('j': the time of the line the verdict knew), the listing how many there are."""
    if isinstance(n, int) and isinstance(e.get('n'), int) and n != e['n']: return True
    t = str((A.journal_last(k, 'chapters') or {}).get('ts') or ''); return t != e['j'] if 'j' in e else bool(t) and day3647(t) >= str(e.get('at') or '')


def order(A, key, item, e, before=None):
    """Owner 2027-01-01: when the chapters of a book cannot be proven and another file can help, the chain gets the order in the same run (F3640: the stock, too, CHAPTER_ORDERS=new: only new books and files; the chain orders nothing because of chapters on its own). The book stays and keeps its chapters. One order per file, taken back when they are proven; when the book has other chapters than the order speaks of, it is decided anew (F3635)."""
    import embed_new as EN
    had, old = (before or {}).get('ord'), (before or {}).get('f'); emb = EN.load(EN.embedded_file(A.SCRIPT_DIR)) if had or old else {}
    same = lambda p: bool(p) and (EN.same_audio(p, item) or EN.embed_only_change(key, p, EN.file_print(item), emb))
    if (before or {}).get('new') or old and not same(old): e['new'] = True
    if had and same(had): e['ord'] = had
    cur = (A.rw_json(A.REDOWNLOAD_FILE, track=False) or {}).get(key) or {} if e.get('new') or had or e.get('w') else {}; lies = marks3635((item.get('media') or {}).get('chapters'))
    stale = cur.get('by') == BY and cur.get('kind') == 'chapters' and (cur['list'] != lies if cur.get('list') else cur.get('chapters') not in (None, e.get('n')))
    if stale: e['new'] = True; e.pop('ord', None)  # F3635 ('Opal': 'no chapters', and the same run gave it three)
    if e['v'] in GOOD or 'the list is yours' in str(e.get('why')) or CA_PLAYED in str(e.get('why')) and not e.get('w') and not e['v'] == 'open':
        e.pop('new', None); e.pop('ord', None)
        if cur.get('by') == BY: A.redownload_clear(key, {'chapters'}, verdict=True); logging.info(f"        📏 The chapters are right now ({e['why']}): the order to the chain is taken back")
        return e
    if stale and (not wanted3640(e) or e['v'] == 'open' or NEXT in str(e.get('why'))): A.redownload_clear(key, {'chapters'}, verdict=True); cur_why = cur.get('reason'); cur = {}; logging.info(f"        📏 The book has other chapters now ({e['why']}): the order to the chain ('{cur_why}') is taken back")
    if e['v'] == 'open' or NEXT in str(e.get('why')) or e.get('txt'): return e  # decided when the file is measured / the better list is written
    new = e.pop('new', None)
    if (new or stock3640()) and e.get('w') and not e.get('ord'):
        if not cur or cur.get('by') == BY: e['ord'] = e.get('f') or EN.file_print(item)   # F3640: another's order is not ours; when it goes and the chapters are still not proven, ours comes
        if cur and cur.get('by') != BY: new and logging.info(f"        📏 The chapters cannot be proven ({e['why']}): the chain has an order for this book already ({cur.get('kind')})")
        else: A.redownload_flag(key, item, 'chapters', e['why'] if e['why'].startswith(NOT_MEASURABLE) else f"the chapters cannot be proven on this file: {e['why']}", by=BY, share=e.get('share'), chapters=e.get('n'), list=lies); logging.info(f"        🔁 {'Would be handed' if A.DRY_RUN else 'Handed'} to the audiobook chain: the chapters cannot be proven on this file ({e['why']})")
    return e


def void_order(A, key):
    """F3645: an order because of chapters is taken back from outside this module: its mark in the verdict goes, too, else the book is never ordered again when it needs a file later. An order the chain has answered itself is gone without this: the mark stays, no second order for the same file."""
    if A.DRY_RUN: return False
    with A.IO_LOCK:
        if ((A.rw_json(A.REDOWNLOAD_FILE, track=False) or {}).get(key) or {}).get('kind') != 'chapters': return False
        A.redownload_clear(key, {'chapters'}, verdict=True); d = load(A)
        if (d.get(key) or {}).get('ord'): d[key] = {x: y for x, y in d[key].items() if x != 'ord'}; A.rw_json(path(A), d)
    return True


def store(A, new, here=None):
    """new {key: entry}; here: every key of the libraries (the others go)."""
    if A.DRY_RUN or not new and here is None: return
    with A.IO_LOCK:
        d = load(A); old = repr(d); d.update(new)
        if here is not None: d = {k: e for k, e in d.items() if k in here}
        if repr(d) != old: A.rw_json(path(A), d)
        if TL.on() and (w := TL.wishes(A.SCRIPT_DIR, d)) != (A.rw_json(p := os.path.join(A.SCRIPT_DIR, 'cache', TL.WISHES), track=False) or {}): A.rw_json(p, w)  # F3629


def measure(A, item):
    """Reads the file when that is allowed now. -> what the entry has to remember: {} = measured, or not allowed; few = the print of a file with hardly any pauses, which chapter_audio keeps nothing of: never read again for this; miss = it could not be read (three times, then no more)."""
    import chapter_audio as CA, embed_new as EN
    if CA.audio_blocked(item): return {}
    s = CA.book_silences(item, A.SILENCE_CACHE_DIR)
    return {'miss': 1} if s is None else {'few': EN.file_print(item)} if CA.known3614(item, A.SILENCE_CACHE_DIR) is None else {}


def after_import(A, key, item, aud=None):
    """The book step, a new book: measured now when its files lie on the cache disk (or in the window), else on the night list. Then its verdict."""
    import chapter_audio as CA, embed_new as EN
    if not (A.CHAPTER_AUDIO and A.MATCH_CHAPTERS) or CA.duplicate_audio(item): return None
    b_ = {}
    if CA.known3614(item, A.SILENCE_CACHE_DIR) is None and not (b_ := measure(A, item)) and CA.audio_blocked(item): A.refine_update712(add={key: EN.NIGHT3612})
    j = A.journal_last(key, 'chapters') or {}; m = item.get('media') or {}; item = {**item, 'media': {**m, 'chapters': j['new'] if key in A.CH_WRITTEN1251 and isinstance(j.get('new'), list) else m.get('chapters') or []}}; m = item['media']; had = load(A).get(key) or {}
    e = verdict(A, key, item, aud, before=b_ or had)
    if NEXT in e['why'] and (new := better_list(A, key, m['chapters'], float(m.get('duration') or 0), aud, CA.known3614(item, A.SILENCE_CACHE_DIR))):  # the book step had a reason not to take it (recording not verified ...), the pauses prove it
        w_ = None if __import__('text_chapters').waiting3621(A.SCRIPT_DIR, key, item) else A.abs_set_chapters(item['id'], key, (m.get('metadata') or {}).get('title') or '?', new, m['chapters'], 'audible_chapters_audio')
        if w_: m['chapters'] = new
        if w_ is not False: e = verdict(A, key, item, aud, before={**had, **b_, **({} if w_ else {'fix': e['fix']})})
    if e.get('gap') and (new := __import__('missing_chapters').write(A, key, item, aud, m['chapters'], fresh=True)):
        m['chapters'] = new; e = verdict(A, key, item, aud, before={**had, **b_})
    if e['v'] in ('proven', 'computed'):
        try: __import__('chapter_titles').run(A, [(key.partition('_')[0], item)], {str((m.get('metadata') or {}).get('asin') or ''): {'aud': aud}}, {key: e}, fresh=True)
        except Exception as x: logging.warning(f"        ⚠️ Chapter names not looked for: {type(x).__name__}: {x}")
    order(A, key, item, e, {**had, 'new': True}); e['u'] = None  # (the next look over the library sees ABS's own state)
    store(A, {key: e}); logging.info(f"        📏 Chapters: {e['v']} ({e['why']})"); return e


def outside(A, items):
    """{key: what outside the book its verdict rests on}: the chain's list for it (name and file time), what the chain says of its text, an order that is not ours."""
    TC = __import__('text_chapters'); files = TC.load(A.SCRIPT_DIR); who = TC.assign(files, [(k, it.get('path'), ((it.get('media') or {}).get('metadata') or {}).get('asin')) for k, it in items.items()])
    got = A.rw_json(A.REDOWNLOAD_FILE, track=False) or {}; chain_waits(A, {'id': ''}); q = lambda k: got[k].get('kind') if isinstance(got.get(k), dict) and got[k].get('by') != BY else ''
    return {k: '|'.join(str(x or '') for x in (who.get(k), (files.get(who.get(k)) or {}).get('f'), _STATUS['ids'].get(k.partition('_')[2]), q(k))) for k in items}


def sweep(A, load_full, full=True):
    """End of a chapter check: the verdict of every book that ABS has touched since, or that is open. First time: the whole library is asked once. Logs the count; the books the chain may look for go to cache/chapter_wishes3614.json (a proposal, no order)."""
    have, todo, here, soft, all_, filled = load(A), [], set(), {}, {}, 0; day = time.strftime('%Y-%m-%d')
    for lib in A.LIBRARY_IDS:
        for it in A.abs_session.get(f"{A.ABS_URL}/api/libraries/{lib}/items").json()['results']:
            k = f"{lib}_{it['id']}"; here.add(k); e = have.get(k); all_[k] = it
            if not it.get('isMissing') and (not e or full and e.get('r') != RULES3644 or e.get('v') == 'open' or NEXT in str(e.get('why')) or e.get('gap') or e.get('new') or TL.on() and e.get('num') and (e.get('n') or 0) >= TL.LEAST and not e.get('tl') or e.get('u') != it.get('updatedAt') or moved3637(A, k, e, (it.get('media') or {}).get('numChapters'))): todo.append((lib, it))
            elif not it.get('isMissing') and (e.get('ord') or e.get('txt') or e.get('w') and stock3640() or TL.on() and e.get('ask')): soft[k] = (lib, it)
    out_ = outside(A, {k: it for k, (_, it) in soft.items()}) if soft else {}   # F3641 (47 books, 90 s after every single new book): without new chapters asked again only when something outside the book has changed, else once a day, by a check of everything
    todo += [x for k, x in soft.items() if have[k].get('s') != out_[k] or full and have[k].get('d') != day]
    auds = A.rw_json(os.path.join(A.SCRIPT_DIR, 'cache', 'audible_chapters.json'), track=False) or {}; new = {}
    past = lambda e: {x: y for x, y in e.items() if x != 'fix'} if e and e.get('r') != RULES3644 else e   # a better list looked for under other rules is looked for again
    for lib in A.LIBRARY_IDS:
        for it, d, err in load_full(A.abs_session, A.ABS_URL, [i for l, i in todo if l == lib]):
            if not isinstance(d, dict): continue
            k = f"{lib}_{d['id']}"
            try:
                a_ = (auds.get(str(((d.get('media') or {}).get('metadata') or {}).get('asin') or '')) or {}).get('aud'); e = verdict(A, k, d, a_, before=past(have.get(k)))
                if e.get('gap') and (more := __import__('missing_chapters').write(A, k, d, a_, d['media'].get('chapters') or [])):
                    filled += 1; e = verdict(A, k, d, a_, chs=more, before=past(have.get(k)))
                new[k] = order(A, k, d, e, have.get(k))
            except Exception as e: logging.warning(f"   {d.get('id')}: no verdict on its chapters ({type(e).__name__}: {e})")
    if filled: logging.info(f"📏 {filled} books {'would get' if A.DRY_RUN else 'got'} chapters they lacked, from Audible's list of the same edition")
    for k, e in new.items():
        if (o := have.get(k)) and all(o.get(f) == e.get(f) for f in ('v', 'why', 'n')): e['at'] = o.get('at') or e['at']  # the day of the verdict, not of the look
    fix = {k: e for k, e in new.items() if e.get('fix') and e['fix'] != (have.get(k) or {}).get('fix')}; FIXED3620.clear(); FIXED3620.update({k: e['why'] for k, e in fix.items()})
    if fix: A.refine_update712(add={k: 'its pauses are known now: ' + e['why'] for k, e in fix.items()}); logging.info(f"📏 {len(fix)} books get Audible's chapters laid on their pauses")
    new.update(settle3640(A, {**have, **new}, here))
    for k, t in (outside(A, {k: all_[k] for k in new if k in all_}) if new else {}).items(): new[k] = {**new[k], 's': t, 'd': day}
    store(A, new, here); d = {k: e for k, e in {**have, **new}.items() if k in here}; n = {v: sum(e.get('v') == v for e in d.values()) for v in ('proven', 'computed', 'usable', 'unprovable', 'unsure', 'open')}
    got = A.rw_json(A.REDOWNLOAD_FILE, track=False) or {}; wish = sorted(k.partition('_')[2] for k, e in d.items() if wanted3640(e) and not e.get('ord') and k not in got)  # the stock: the owner's list for the chain, never an order from here
    logging.info(f"📏 Chapters of {len(d)} books: {n['proven']} proven, {n['computed']} laid on the pauses, {n['usable']} usable, {n['unprovable']} not provable ({sum(str(e.get('why')).startswith(SAME3640) for e in d.values())} of them as long as Audible's edition), {n['unsure']} unsure, {n['open']} never measured; {len(new)} judged now, {len(wish)} of the stock without an order ({WISHES})")
    left = {}
    for k, e in d.items():
        if e.get('v') not in GOOD: left.setdefault(reason3640(k, e, got) or '', []).append(k.partition('_')[2])
    lost = left.pop('', []); name = lambda i: next((str(((x.get('media') or {}).get('metadata') or {}).get('title') or i) for k, x in all_.items() if k.partition('_')[2] == i), i)
    if was := left.get(GONE3645): logging.info(f"📏 {len(was)} books were ordered for the file they have and the order is gone, no second one is given: {', '.join(sorted(map(name, was))[:60])}")   # F3645
    if left: logging.info('📏 Not proven: ' + ', '.join(f"{len(x)} {t}" for t, x in sorted(left.items(), key=lambda q: -len(q[1]))))
    if lost and stock3640() and not A.DRY_RUN: logging.warning(f"📏 {len(lost)} books with chapters that are not proven have neither an order nor a reason: {', '.join(sorted(lost)[:20])}")
    if not A.DRY_RUN: A.rw_json(os.path.join(A.SCRIPT_DIR, 'cache', WISHES), wish)
    return n


def open_keys(data_dir, most=40):
    """Web UI: books whose file was never measured, and those with poor chapter names (F3615), for the nightly chapter check."""
    try:
        with open(os.path.join(data_dir, FILE), encoding='utf-8') as f: d = json.load(f)
        return [*[k for k, e in d.items() if isinstance(e, dict) and e.get('v') == 'open' and (e.get('miss') or 0) < 3][:most], *__import__('chapter_titles').due(data_dir, d)]
    except (OSError, ValueError, AttributeError): return []
