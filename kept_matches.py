"""F2970, F2971 (2026-12-27): the kept Hardcover matches of the audiobooks are held against the rules of today.
A kept match ('id' in hardcover_cache.json) was taken by its number for ever: also a book whose turn it was looked only at F849 and F762, never at hc_acceptable again. The e-books have ebook_meta.verify_matches771 for that.
After each program change (ebook_meta.program1291; nobody has to raise a number) every audiobook is judged from what is kept: Hardcover's title, authors and edition titles of its number (hardcover_answers.sqlite), series and place (hardcover_cache.json).
4,920 of 5,057 books, 3.5 s, no request. A refusal is a SUSPICION only: alternative titles and most series are not kept. Of 50 on 2026-12-27 none is proven to be another book: 'The Hidden Kingdom: Special Edition' is an unrated edition of ours, 'Murder in the Mews: a ... Short Story' is named after the story but 34 of its 52 dated editions are of 1937, the collection.
So the book is due once, and Hardcover is searched as for a new book (`second`): another record the rules of today accept, with more ratings than this one, that fits the Audible product, takes its place; else the kept one stays. DO NOT drop on the suspicion: 'The Royal Ranger: A New Beginning'
(#11 here, #1 there) would lose its right match. Only English books: 'Die Zwerge' = 'The Dwarves' is refused by its title.
F2971: a book WITHOUT a match, when a kept record of another book's answer has its title and author and the rules accept it: due as well, once a week at most.
Bounds: PER_RUN books of a run, the newest first; nothing when the day's share for known books is used up (hc_backlog_used)."""
import contextlib, json, logging, os, time, zlib

FILE, PER_RUN, WEEK, TRIES = 'kept_matches2970.json', 20, 7 * 86400, 3
NOW = {}   # {key: the kept Hardcover number ('' = none)} of the books this run asks for


def answers(A):
    """{number: [title, [authors], [edition titles]]} from the kept answers; read only, also those past their date: a book's title does not age."""
    import sqlite3
    p = os.path.join(A.SCRIPT_DIR, 'hardcover_answers.sqlite'); out = {}
    if not os.path.isfile(p): return out
    with contextlib.closing(sqlite3.connect(f'file:{p}?mode=ro', uri=True, timeout=10)) as c:
        for k, v in c.execute("SELECT k, v FROM a WHERE k LIKE 'aut871:%' OR k LIKE 'eds:%'"):
            try: d, i = json.loads(zlib.decompress(v)), int(k.rsplit(':', 1)[1])
            except Exception: continue   # one broken answer hides no other
            r = out.setdefault(i, ['', [], []])
            if k[0] == 'a' and d.get('b'): r[0], r[1] = str(d['b'][0] or ''), [str(a) for a in d['b'][1] or [] if a]
            elif k[0] == 'e': r[2] = [str(x['title']) for x in d.get('editions') or [] if isinstance(x, dict) and x.get('title')]
    return out


def record(i, e, ans):
    """The kept facts in the form of a Hardcover answer. What is not kept must never refuse: the ratings count as many."""
    t, au, eds = ans.get(i) or ['', [], []]; t = e.get('t') or t; s = e.get('sp')
    if not t or not au: return None
    return {'id': i, 'slug': e.get('slug'), 'title': t, 'subtitle': e.get('su') or '', 'alternative_titles': list(dict.fromkeys(eds)), 'ratings_count': 10 ** 6, 'contributions': [{'author': {'name': a}} for a in au],
            **({'featured_series': {'position': s[1], 'series': {'name': s[0], 'primary_books_count': e.get('sn')}}} if isinstance(s, (list, tuple)) and len(s) > 1 else {})}


def judge(A, key, it, b, pure=False):
    """The question of the book step, asked of the kept record -> (accepted, why)."""
    import ebook_meta as E
    m = it['media']['metadata']; aud = (A.SOURCE_STATE.get(key) or {}).get('aud') or {}; aud = {} if aud.get('related_edition') else aud
    ser = [{'name': n, 'sequence': q} for n, q in A.split_series_name(m.get('seriesName') or '', A.LIB_SERIES_NAMES.get(key.split('_', 1)[0]))]
    T = A.hc_target_titles(aud, m['title'], m['title'], m.get('subtitle'), ser); S = A.hc_series({'series': ser}, aud); keep = dict(A.HC_CTX); lang = m.get('language') or (aud.get('meta_raw') or {}).get('language')
    try:
        A.HC_CTX.clear(); A.HC_CTX.update(lang=A.map_language(lang) if lang else None, recent=False, title=m['title'], key=key, wrong849=A.wrong849(key, [*T, m['title']], S), ebook=False, own1151=(m.get('subtitle'), it.get('path')), series2110=list(S), heads2110=(), kin=set())
        ok, _, why = A.hc_acceptable(T, list(dict.fromkeys([*E.author_list732(m.get('authorName')), *(aud.get('authors_raw') or [])])), b, 0.85 if pure else 0.6, S, b['alternative_titles'], pure=pure)
        if ok and not pure and aud.get('title_raw') and A.normalize_title_text(b['title']) != A.normalize_title_text(m['title']): ok, why = A.hc_audible_crosscheck(A.hc_result(b, 'cache'), aud)
        return bool(ok), str(why or '')
    finally: A.HC_CTX.clear(); A.HC_CTX.update(keep)


def look(A, lib, items):
    """Once per library and program version: who is suspected, who has a record nobody took."""
    import ebook_meta as E
    E.A = E.A or A; p = os.path.join(A.SCRIPT_DIR, FILE); st = A.rw_json(p, track=False) or {}; fp = E.program1291()
    if not fp or st.get('fp', {}).get(lib) == fp: return st
    t0 = time.time(); ans = answers(A); seen, due, n, idx = st.setdefault('seen', {}), {k: v for k, v in (st.get('due') or {}).items() if not k.startswith(lib + '_')}, 0, {}
    for i, r in ans.items():
        if r[0] and r[1]: idx.setdefault(A.normalize_title_text(r[0]), []).append(i)
    for it in items:
        key = f"{lib}_{it['id']}"; m = (it.get('media') or {}).get('metadata') or {}; e = A.HC_CACHE.get(key) or {}
        if not m.get('title') or not m.get('authorName') or it.get('isMissing') or (A.OVERRIDES.get(key) or {}).get('hardcover') or A.rating_removed(key, 'hardcover') or A.map_language(m.get('language')) != 'English': continue
        try:
            if e.get('id'):
                if e.get('ro') or not (b := record(e['id'], e, ans)): continue
                n += 1; ok, why = judge(A, key, it, b)
                if not ok and (seen.get(key) or [0, 0])[:2] != [e['id'], why]: due[key] = [e['id'], why, it.get('addedAt') or 0]
            else:
                for i in idx.get(A.normalize_title_text(m['title']), []):
                    if judge(A, key, it, record(i, {}, ans), pure=True)[0]:
                        if time.time() - (seen.get(key) or [0, 0, 0])[2] > WEEK: due[key] = [i, '', it.get('addedAt') or 0]
                        break
        except Exception as x: logging.debug(f"   F2970: '{m.get('title')}' not judged ({type(x).__name__}: {x})")
    st['due'] = due; st.setdefault('fp', {})[lib] = fp
    logging.info(f"🔎 F2970: {n} kept Hardcover matches held against the rules of today in {time.time() - t0:.1f} s, no request; {sum(bool(v[1]) for v in due.values())} are asked once more, {sum(not v[1] for v in due.values())} books without a match have a kept record")
    if not A.DRY_RUN: A.rw_json(p, st)
    return st


def plan(A, lib, items):
    """The books this run asks for -> NOW. Not in a run over single items. A locked book holds no place; one that was chosen TRIES times and never came to Hardcover (left out before, no answer) is given up."""
    if getattr(A, 'ONLY_ITEMS', None) or not A.HARDCOVER_ENABLED or A.HC_STATE.get('disabled'): return
    try:
        locks = __import__('abs_series').expand_locks; free = lambda it: not {'lock_all', 'lock_metadata'} & locks({t.strip() for t in (it.get('media') or {}).get('tags') or [] if isinstance(t, str)})
        here = {f"{lib}_{it['id']}" for it in items if free(it)}; st = look(A, lib, items); due = {k: v for k, v in (st.get('due') or {}).items() if k in here}
        if not due or A.hc_backlog_used(): return
        for k in sorted(due, key=lambda k: -due[k][2])[:max(0, PER_RUN - len(NOW))]:
            v = due[k]; n = v[3] if len(v) > 3 else 0
            if n >= TRIES: st['due'].pop(k); st.setdefault('seen', {})[k] = [v[0], v[1], int(time.time())]; continue
            NOW[k] = v[0] if v[1] else ''; st['due'][k] = [*v[:3], n + 1]
        if not A.DRY_RUN: A.rw_json(os.path.join(A.SCRIPT_DIR, FILE), st)
    except Exception as x: logging.warning(f"Kept Hardcover matches not checked ({type(x).__name__}: {x})")


def done(A, key):
    """Hardcover has answered for this book: noted with the reason, so the same suspicion is not raised after the next program change."""
    if key not in NOW or A.LOOKUP_HITS.get('hardcover') is None: return
    NOW.pop(key)
    if A.DRY_RUN: return
    p = os.path.join(A.SCRIPT_DIR, FILE)
    with A.IO_LOCK:
        st = A.rw_json(p, track=False) or {}; v = (st.get('due') or {}).pop(key, None)
        if v: st.setdefault('seen', {})[key] = [v[0], v[1], int(time.time())]; A.rw_json(p, st)


def second(A, key, d, ask):
    """d = the kept match, ask() = the search as for a new book. -> the match to use. Another record only when the rules accept it, it has MORE ratings than the kept one (a suspicion is wrong in 3 of 4: a stub must not win), you have not discarded it and it fits the Audible product;
    only the match and its rating line change. DO NOT mark the old one with remember849: that is for a proven other volume; with two records of one work it empties the year and subtitle both confirm and drops the match of the e-book of the folder. Else the kept one stays, and nothing of the second search is left for the caller."""
    if not d or not NOW.get(key) or d.get('source') != 'cache' or d.get('id') != NOW[key]: return d
    logging.info(f"        ↪️ Kept Hardcover '{d.get('title')}' would not be taken today: searching once more (F2970)")
    kin, hits = A.HC_CTX.get('kin'), A.LOOKUP_HITS.get('hardcover'); A.HC_CTX['kin'] = set(kin or ())
    new, aud = ask(), (A.SOURCE_STATE.get(key) or {}).get('aud') or {}; n = lambda x: int(x.get('count') or 0)
    if A.LOOKUP_HITS.get('hardcover') is None: NOW.pop(key, None); why = 'Hardcover did not answer, asked again in the next run'
    elif not new or not new.get('id') or new['id'] == d['id'] or new.get('source') not in ('search', 'ASIN', 'ISBN'): why = 'nothing better found'
    elif n(new) <= n(d): why = f"'{new.get('title')}' has {n(new)} ratings, this one {n(d)}"
    elif A.hc_rejected(key, new.get('url')): why = f"you discarded '{new.get('title')}'"
    elif aud.get('title_raw') and not aud.get('related_edition') and not A.hc_audible_crosscheck(new, aud)[0]: why = f"'{new.get('title')}' does not fit the Audible product"
    else: logging.info(f"        ♻️ Hardcover '{d.get('title')}' -> '{new.get('title')}' (F2970)"); return new
    A.HC_CTX['kin'], A.LOOKUP_HITS['hardcover'] = kin, hits
    logging.info(f"        ℹ️ '{d.get('title')}' stays: {why}"); return d
