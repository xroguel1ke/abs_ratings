"""F1660 - F1664 (2026-12-25): what the ordinary step of an e-book takes from Hardcover's KEPT answers reaches the finished books by themselves, too.
F1565 judges a finished e-book again after every program change, but only by the rules that need no source (title, series, labels). A subtitle ('First Man': 'The Life of Neil A. Armstrong'), a tag ('Dragons'), an ISBN and a year that a new
rule takes from an answer the tool has had for weeks waited for the book's next turn, up to 90 days: 58 values on 2026-12-25. The same pass (ebook_meta.rules_pass1565: once per program version, newest first, SECS1565, noted book by book)
does it now. The functions of the ordinary step decide, so both say the same. Nobody is asked and no file is read: Hardcover is shut for the time (HC_STATE['quiet1660'], abs_ratings.hc_query), Wikidata and Open Library
are read from their cache, Apple Books is left out. What needs an answer nobody has kept is no 'no': the value waits for the book's turn. Judged from the listing; ABS is asked only for a book that would change."""
import contextlib, hashlib, json, logging, re


@contextlib.contextmanager
def quiet(A):
    """Nobody is asked in here, whatever the called rules would like to know."""
    old = A.HC_STATE.get('quiet1660'); A.HC_STATE['quiet1660'] = True
    try: yield
    finally: A.HC_STATE['quiet1660'] = old


def record(E, key, em):
    """The kept facts of the e-book's own Hardcover book in the form of hc_result, or None. People: the kept answer of hc_books871; 'known': whether it says who did what (answers from before F1351 name the authors only: a translator would
    not show). Hardcover's own subtitle, its compilation mark and the days of its editions are not kept."""
    A = E.A; c = A.hc_facts(key)
    if not c.get('id') or c.get('eb'): return None
    if b := A.HC_PREFETCH.get(c['id']): return {**A.hc_result(b, 'kept'), 'known': True}  # asked for in this run anyway
    p = E.answer_get855('aut871:' + hashlib.sha1(E.HC_BOOK871.encode()).hexdigest()[:8] + f":{c['id']}") or {}; b = p.get('b') or [None, []]; r = p.get('r'); t = c.get('t') or b[0]
    if not t or not b[1]: return None
    m = re.search(r'Hardcover \((\d[\d.,]*)\)', A.parse_rating_block(em.get('description') or '').get('Hardcover') or '')
    return {'id': c['id'], 'slug': c.get('slug'), 'source': 'kept', 'title': t, 'subtitle': '', 'authors': b[1], 'contributions': [{'contribution': w, 'author': {'name': n}} for n, w in r or []], 'known': bool(r), 'year': c.get('y'),
            **({'year_raw': c['yr']} if c.get('yr') else {}), 'edition_years': sorted(int(y) for y in c.get('ey') or [] if str(y).isdigit()), 'series': [tuple(c['sp'])] if c.get('sp') else [], 'genre_votes': c.get('gva') or [],
            'count': int(re.sub(r'\D', '', m[1])) if m else 0, 'description': ''}


def listed(E, lid, it):
    """The book of the listing in the form of a single item (names and series are joined there)."""
    m = (it.get('media') or {}).get('metadata') or {}
    return {'id': it['id'], 'path': it.get('path'), 'media': {'tags': (it.get('media') or {}).get('tags') or [], 'metadata': {**m, 'authors': [{'name': a} for a in E.author_list732(m.get('authorName'))],
            'series': [{'name': n, 'sequence': q or None} for n, q in E.A.split_series_name(m.get('seriesName'), E.lib_series_names732(lid))] if m.get('seriesName') else []}}}


def fits(E, key, em, hc, path):
    """The kept record is still this book (the title or number may have changed since the match, a rule may have thrown it out). The loose proofs of F759 / F762 need the search: such a book waits."""
    return bool(hc) and E.hc_same_book(em, hc)[0] and not E.bad849(key, em, hc, path)


def subtitle(E, lid, key, em, hc, path):
    """F1660: hc_sub_fill1411 (the function of hc_step) on the kept title 'First Man: The Life of Neil A. Armstrong'."""
    au = [a['name'] for a in em['authors'] if a.get('name')]
    return E.hc_sub_fill1411(lid, key, hc, em, au, path) if hc and ':' in hc['title'] and not str(em.get('subtitle') or '').strip() else ''


def year(E, key, em, hc, path):
    """F1663 ('Burning Chrome' 1982 -> 1986: Wikidata's first hit is the short story, the collection's own entry and Open Library say 1986) -> True: the kept answers say another year than the book's. Written by the ordinary steps.
    Where the kept record does not say who translated the book, both cases must lead to the same year ('Firstborn' 2005 / 2008 waits); the same for a language of an edition Hardcover would be asked for."""
    A = E.A; cur = str(em.get('publishedYear') or '').strip(); t = em.get('title') or ''; au = [a['name'] for a in em['authors'] if a.get('name')]
    if A.origin_year851(key, t, cur) or A.imprint_year1107(key, t, cur) or A.user_year666(key, cur) or not au: return False  # other passes see every book for these
    e = A.YS.lookup(key, A.year690_titles(t, t.split(':')[0].strip()), au, live=False)[0]; hy = (hc or {}).get('year'); w = A.YS.wd_year(e.get('wd'), None)[0]; weak = A.hc_weak697(hc, em.get('language'))
    e, hy = A.possible3388(e, hy, au); w = A.YS.wd_year(e.get('wd'), None)[0]  # F3388
    ol = 'ol' in e or not ((str(hy or '').isdigit() and (not w or int(hy) < w)) or weak and not w)  # else year690 asks Open Library first

    def says(people):
        n = A.HC_STATE.get('unasked1660', 0); y, src, _ = E.year_pick766(key, em, path, {**hc, 'contributions': people} if hc else None)
        if A.HC_STATE.get('unasked1660', 0) > n: return None  # it wanted to ask something
        if y: return str(y), src
        if 'wd' not in e or not ol: return None  # no answer yet is no 'no'
        d = A.YS.decide(e.get('wd'), hy, e.get('ol'), None, hc_weak=weak, eds=A.eds840(key, t, em.get('genres'), em.get('language'), people if hc else None), cur=cur)
        if not d[0] and d[1] != 'unclear840' and A.YS.few3014(weak) and (o := A.YS.reprint2854(cur, hy, (A.HC_CACHE.get(key) or {}).get('ey'), e)): return str(o), 'year_hc_ol'  # F3014: as year690 decides it ('The Sword and the Flame' 2011 -> 1984 waited up to 90 days for the book's turn)
        if not d[0] and d[1] != 'unclear840' and A.YS.few3014(weak) and (o := E.own_first3016(key, em, cur, e)): return str(o[0]), 'year_hc_ed840'  # F3016, F3017
        return (str(d[0]), d[1]) if d[0] and d[1] != 'unclear840' else None
    got = {says(p) for p in ([hc['contributions']] if hc and hc['known'] else [[], [{'contribution': 'Translator', 'author': {'name': '?'}}]] if hc else [None])}
    if None in got or len({y for y, _ in got}) != 1: return False
    y, src = min(got)
    # F1597 ('Rise of Empire' 2011 -> 2010): whether Hardcover calls the book a compilation is not kept; if that would keep the year, it waits
    if src == 'year_hc767' and E.FK.omnibus_year1597({**hc, 'compilation': hc.get('compilation', True)} if hc else None, y, cur, (A.YS.cached(key).get('ol') or {}).get('y')): return False
    # refused in abs_update without a word: the ordinary steps would have a line and the listing a year that nobody wrote ('Stephen Hawking: His Life and Work' 1991 -> 2019, its recording is older)
    return y != cur and not ((r := E.recorded1404(key)) and int(y) > r) and not A.year_later1573(key, cur, y, src, em) and bool(A.guard867(key, {'publishedYear': y}, em, t, src))


def editions(E, em, hid):
    """F1662: the kept edition list, with whose number the book's ISBN is when the list does not have it. None: one of the two answers is not kept."""
    d = E.answer_get855(E.eds_key855(hid)) if hid else None; cur = E.isbn13_755(em.get('isbn'))
    if d is None or not cur or any(cur in (E.isbn13_755(e.get('isbn_13')), E.isbn13_755(e.get('isbn_10'))) for e in d.get('editions') or []): return d
    o = E.answer_get855(hashlib.sha1(json.dumps([E.HC_OWN766, {'i13': cur, 'i10': E.isbn10_755(cur) or '-'}], sort_keys=True, ensure_ascii=False).encode()).hexdigest())  # as hc_ask760 keeps it
    return None if o is None else {**d, 'own': o.get('own') or []}


def wanted(E, lid, it, f, tags):
    """What the kept answers would change on this book -> ({field: value}, change the year?, the record). f: the listing's form or the item itself."""
    A, key, em, path = E.A, f"{lid}_{it['id']}", f['media']['metadata'], it.get('path')
    if 'lock_all' in tags or not A.HARDCOVER_ENABLED: return {}, False, None
    hc = record(E, key, em); up = {}; man = A.MANUAL_FIELDS.get(key) or {}
    if not {'lock_subtitle', 'lock_title'} & tags and 'subtitle' not in man and (s := subtitle(E, lid, key, em, hc, path)) and fits(E, key, em, hc, path): up['subtitle'] = s
    if (d := editions(E, em, hc['id'] if hc else None)) is not None and fits(E, key, em, hc, path): up.update(E.isbn_pub_step755(lid, {**it, **f}, True, {}, 0, kept={'item': f, 'eds': d}))
    if 'description' in up and not A._plain_text(A.strip_rating_block(up['description'])).strip(): del up['description']  # another volume's text / junk goes when a better one is there: the shop has not been asked
    up = {k: v for k, v in up.items() if v != (em.get(k) or '') and A.listing_value(k, v) not in A._UNDONE_VAL.get((key, k), ())}; mine = E.yours1565(key, em, up); up = {k: v for k, v in up.items() if k not in mine}
    y = (fits(E, key, em, hc, path) if hc else not A.hc_facts(key).get('id')) and not {'lock_year', 'lock_publishedYear', 'lock_metadata'} & tags and 'publishedYear' not in man and year(E, key, em, hc, path)
    return up, y, hc


def book(E, lid, it, dry, st):
    """One finished e-book. Its listing entry is kept in line with what was written, as the steps before do it."""
    A = E.A; key = f"{lid}_{it['id']}"; m = (it.get('media') or {}).get('metadata') or {}; locks = lambda x: __import__('abs_series').expand_locks({t.strip() for t in x or [] if isinstance(t, str)}); A.journal_last('', 'title')  # loads what you undid
    with quiet(A):
        E.tags_step752(lid, it, dry, st)  # F1661: the labels, from the kept votes; before, only when the book was due
        f = listed(E, lid, it); up, y, _ = wanted(E, lid, it, f, locks(f['media']['tags']))
        if not up and not y: return
        f = E.full(it['id']); em = f['media']['metadata']; em['authors'], em['series'] = em.get('authors') or [], em.get('series') or []; tags = locks(f['media'].get('tags'))
        up, y, hc = wanted(E, lid, it, f, tags); title = em.get('title')  # judged again with what ABS has now
        parts = [({'subtitle': up['subtitle']}, E.HC_SOURCE2)] if 'subtitle' in up else []
        if r := {k: v for k, v in up.items() if k != 'subtitle'}: parts.append((r, 'ebook_isbn_pub755'))
        for u, src in parts:
            old = {k: em.get(k) for k in u}; w = E.written1565(it, lid, title, u, em, src)[1]
            if not w: continue
            logging.info(f"   📕 '{title}': {', '.join(f'{k} {str(old.get(k) or str())[:60]!r} -> {str(v)[:80]!r}' for k, v in w.items())} (from the kept answers)"); st['kept1660'] = st.get('kept1660', 0) + 1
            if 'isbn' in w: E.isbn_moved1662(key, E.isbn13_755(old['isbn']), w['isbn'])
            if not dry: em.update(w); m.update(w)
        if y:
            was = str(em.get('publishedYear') or ''); n = str(title or '')
            who = hc['contributions'] if hc else None  # nobody's role kept: year() has seen the same year with and without a translator; the very record it judged writes it
            if not E.year_step766(it['id'], key, em, tags, it.get('path'), hc):
                A.year690(it['id'], key, title, em, tags, A.year690_titles(n, n.split(':')[0].strip()), [a['name'] for a in em['authors'] if a.get('name')], None, (hc or {}).get('year'), True, contributions=who,
                          hc_weak=A.hc_weak697(hc, em.get('language')), live=False)
            if str(em.get('publishedYear') or '') != was:
                st['kept1660'] = st.get('kept1660', 0) + 1
                if not dry: m['publishedYear'] = em['publishedYear']
