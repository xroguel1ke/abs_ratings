#!/usr/bin/env python3
"""OFFLINE description audit of the main library (field loop 'description' = books.description, the last metadata field loop, 2026-12-08).

Read-only, no network. Flags every suspicious description and groups them by pattern, so one rule per group can be built.
For every flag it also says whether one of the script's own helpers would already fix it - a flag no helper covers is a GAP.

The user rules (CLAUDE.md / abs_ratings):
  - TEXT (user 2026-11-16, replaces 2026-11-03): Audible's summary of the verified recording wins when it has >= DESC_MIN_LEN (200)
    characters in the book's language; else Hardcover's description (sure match, >= 200, book's language); else the existing text stays -
    emptied only when it is no description at all (only reviews / only a link / only a credit: description_junk). A foreign-language text
    with no replacement goes to the review list. lock_description keeps any text; lock_metadata ('only ratings', F93) keeps the TEXT but
    the rating block is renewed; lock_all = every lock (F94). Text comparison is text-only (_sum_norm).
  - F89 (user 2026-11-30): Audible's summary does not win when it is the summary of ANOTHER library ASIN too and the book has an own text.
    2026-11-16: a text that IS Audible's own summary of this ASIN stays even when other volumes share it (Audible uses one blurb for
    several volumes: Harry Potter full-cast, Shield Hero 1/3/4) - so a shared Audible blurb is 'check', never 'error'.
  - Shared descriptions (description loop 2026-11-15): the same text on books of another ASIN (series task shared_descriptions ->
    shared_descriptions.json) and wrong-language texts take this recording's Audible summary. Descriptions that are Audible's summary of
    ANOTHER book are replaced (summary_index.json, description_of_other_book); without an own summary -> review list.
  - ADS (user 2026-11-17, 'very carefully'): only a pure advertising LEAD of Audible's summary is cut (strip_promo_lead); marketing lines
    inside a description are accepted ('Werbezeilen ok', user 2026-12-07, Earthsea blurb) - NOT flagged here.
  - RATING BLOCK: '─── Ratings & Infos ───' ... '───────────────' (user 2026-11-09; the old '⭐' frame is still recognised), at
    RATING_POSITION (top | bottom, web UI setting), sources in RATING_ORDER; a block that vanished makes the book due again (block_lost);
    'remove ratings' holds until the source is due again (F237); lock_description keeps the block too.
  - HTML cleaning (build_description): Audible's leading empty <p>, literal '\\n', real line breaks / U+2028, PDF shop notes, glued
    sentences, <a> links unwrapped, CSV-doubled quotes, hard-wrapped lines, 3+ <br> -> 2.

Helper coverage (simulated offline):
  'book_step:build_description'    the description step's rebuild of the text (every unlocked book on its next due scan) - simulated by
                                   running abs_ratings.build_description on the current text: the flag is gone in its output;
  'book_step:audible_wins'         the book's own Audible summary (summary_index.json, the product the step uses) has >= DESC_MIN_LEN
                                   characters in the book's language and is not another library ASIN's text (F89) -> it replaces the text;
  'book_step:other_book_summary'   description_of_other_book + an own Audible summary;
  'book_step:language_wrong'       desc_language_wrong + an own Audible summary in the book's language;
  'book_step:shared_desc'          the series task lists the key (shared_descriptions) and an own Audible summary exists;
  'book_step:junk_emptied'         description_junk and no Audible / Hardcover text (the text is emptied - still no description);
  'scan:block_lost'                our last description write carried a rating block, the block is gone (block_lost: due again).
Hardcover's text is not stored offline (hardcover_cache.json keeps no description) - a flag only Hardcover could fix is a GAP here.

Inputs from the DB copy: books (title, subtitle, description, language, tags = locks, asin, narrators), libraryItems, bookSeries /
series, bookAuthors / authors. From the abs_scripts dir: summary_index.json (asin -> [title, normalized start of Audible's summary]),
results.json (the last run: which sources the rating block got, Hardcover's / Audible's count + rating), changes.jsonl (our last real
description write per book), source_state.json (ratings removed by you, F237), review_queue.json (open description entries), and only
the RATING_POSITION / RATING_ORDER keys of settings.json (nothing else is read from it).

Args (or env): --db COPY of absdatabase.sqlite (a slim copy with books.description is enough), --data abs_scripts dir, --out dir ->
description_audit.json + .md, --lib library id (default: main library).
  python tools/field_audit_description.py --db /w/slim.sqlite --data /d --out tests/private/field_audit
"""
import argparse, difflib, html as html_lib, json, os, re, sqlite3, sys
from collections import defaultdict, Counter

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault('CONFIG_DIR', '/tmp/cfg')
import abs_ratings as A  # noqa: E402
import abs_series as B  # noqa: E402

MAIN_LIB = '114068f9-142d-4524-b0ef-a349354b5f88'
MIN_LEN = int(getattr(A, 'DESC_MIN_LEN', 200))
NEAR_EMPTY = 80                                  # < 80 characters of text (rating block aside) = near-empty
SOURCES = ('Audible', 'Goodreads', 'Hardcover')
RE_PARTS = re.compile(r'(?:SUCCESS|WOULD UPDATE \(DRY_RUN\)): ratings block \(\+?([^)]*)\)|Description already up to date \(([^)]*)\)')
RE_HC_LOG = re.compile(r"Hardcover via [^:]+: '.*' \(Count: (\d+), Rating: ([\d.]+)\)")
RE_AUD_LOG = re.compile(r"SUCCESS on www\.audible\.\S+ \(Count: (\d+), Rating: ([\d.]+)\)")
RE_OLD_FRAME = re.compile(r'⭐\s*(?:Ratings|Bewertungen)\b')
RE_BLOCK_HEAD_ANY = re.compile(r'(?:⭐|─{3,})\s*(?:Ratings|Bewertungen) &')
# HTML junk in the TEXT (rating block aside); each: (group, pattern)
HTML_JUNK = (
    ('html:escaped_tags', re.compile(r'(?i)&(?:amp;)?lt;\s*/?\s*(?:p|br|b|i|em|strong|ul|ol|li|div|span|a)\b')),
    ('html:double_entity', re.compile(r'(?i)&amp;(?:amp|quot|apos|lt|gt|nbsp|#\d{2,5}|#x[0-9a-f]{2,4});')),
    ('html:empty_paragraph', re.compile(r'(?i)<p[^>]*>\s*(?:&nbsp;| |<br\s*/?>)?\s*</p>')),
    ('html:literal_newline', re.compile(r'\\[rn]')),
    ('html:markdown_link', re.compile(r'\[[^\]]{1,120}\]\(https?://[^)]+\)')),
    ('html:mojibake', re.compile(r'Ã[¤¶¼„–œŸ©¨]|â€[™œ\x9d“”˜]|�')),
    ('html:br_run', re.compile(r'(?i)(?:<br\s*/?>\s*){3,}')),
)
RE_SERIES_LINE = re.compile(r"(?i)(?:^|\s)(?:book|volume|vol\.|band|teil|part|#)\s*(?:\d{1,3}|one|two|three|four|five|six|seven|eight|nine|ten)\s*[:.\-–—)]\s*\S")
RE_CREDIT = re.compile(r"(?i)^(?:(?:un)?abridged[.,]?\s*)?(?:narrated|read|performed|gelesen|gesprochen|vorgelesen)\s+(?:by|von)\s+[^.]{2,100}\.?$")
RE_BIO_START = re.compile(r"(?i)^(?:about the author[:\s]+|über (?:den|die) autor(?:in)?[:\s]+)?(?P<n>[\w.'’ -]{4,60}?)\s+(?:is|was|lives|has written|grew up|"
                          r"began writing|wurde|ist|lebt|war)\b")
RE_ABOUT = re.compile(r'(?i)^\s*(?:about the author|über (?:den|die) autor(?:in)?)\b')
RE_VOLNUM = re.compile(r"(?i)\b(?:book|volume|vol\.|band|teil)\s+(\d{1,3})\b")

# my judgement per group - 'error' = likely real errors, 'check' = mixed / user decides, 'fine' = probably fine (informational)
JUDGEMENT = {
    'text:empty': ('error', 'no description text at all (rating block aside)'),
    'text:near_empty': ('error', f'fewer than {NEAR_EMPTY} characters of text (rating block aside)'),
    'text:short': ('check', f'{NEAR_EMPTY}-{MIN_LEN - 1} characters - Audible / Hardcover texts are only used from {MIN_LEN} on; a short '
                            'own text can be all there is'),
    'text:junk_only': ('error', 'no description at all: only reader reviews / only a link / only a series link / only a credit '
                                '(description_junk)'),
    'text:narrator_credit': ('error', "only a narrator / reading credit ('Narrated by X', 'Gelesen von X')"),
    'text:series_list': ('error', "only a list of the series' volumes (3+ 'Book N: Title' lines, almost no other text)"),
    'text:author_bio': ('error', "only an author biography (starts with the author's name + is / was / lives, short, no plot)"),
    'text:author_bio_maybe': ('check', "starts with 'About the author' or the author's name + is / was - a bio, or a bio in front of the blurb"),
    'lang:other_language': ('error', f'the text (>= {MIN_LEN} characters) is clearly in another language than the book'),
    'lang:other_language_short': ('check', f'a short text (< {MIN_LEN} characters) that reads as another language'),
    'other:summary_of_other_book': ('error', "the text is Audible's summary of ANOTHER book (description_of_other_book: 6-word phrases + "
                                              ">= 0.75 similar, not this book's own summary)"),
    'other:copied_text': ('error', 'the same text on books with other titles (not one edition) and it is NOT this recording\'s own Audible '
                                   'summary - a wrong summary was copied'),
    'other:shared_audible_blurb': ('check', "the same text on books with other titles, but it IS this ASIN's own Audible summary (Audible "
                                            "uses one blurb for several volumes - kept by the user rule of 2026-11-16 / F89)"),
    'other:audible_blurb_of_other_asin': ('check', "this book's own Audible summary is the summary of another library ASIN with another "
                                                   "title (F89 summary_of_other_asin) and the book shows it - Audible's copy-paste"),
    'other:names_other_volume': ('check', "the text names another volume of the same series ('Book 3' / its title) but not this book, and "
                                          "is not this book's own Audible summary"),
    'src:not_own_audible': ('check', f"an own Audible summary (>= {MIN_LEN}, the book's language) exists but the text is another one "
                                     "(own text kept: F89, lock_metadata, undone, Hardcover, or the next due scan replaces it)"),
    'block:missing': ('error', 'no rating block, although the last run had ratings for it / our last write carried one'),
    'block:double': ('error', 'two or more rating blocks in one description'),
    'block:wrong_position': ('error', 'the rating block is not where RATING_POSITION puts it (top: text before it / bottom: text after it)'),
    'block:old_frame': ('check', "the old '⭐ Ratings' frame (still recognised; the next write renews it)"),
    'block:stale_vs_last_run': ('error', "the block's numbers / sources differ from the last real run (results.json: the sources it "
                                         "wrote, Hardcover's / Audible's count and rating)"),
    'block:stale_vs_journal': ('error', "the block differs from the block of our last real description write (changes.jsonl) - ABS "
                                        "reloaded an older text or it was edited outside the script"),
    'block:source_removed_back': ('error', "a rating line of a source you removed ('remove ratings', not due again) is in the block"),
    'text:changed_since_write': ('check', 'the TEXT differs from our last real description write (an ABS rescan reloaded an older text, or '
                                          'you edited it in ABS)'),
    'html:escaped_tags': ('error', "escaped HTML tags in the text ('&lt;p&gt;', '&amp;lt;br')"),
    'html:double_entity': ('error', "double-escaped entities ('&amp;amp;', '&amp;quot;', '&amp;#39;')"),
    'html:empty_paragraph': ('check', "empty <p></p> spacer paragraphs - Audible's own markup (cosmetic: one blank line more); build_description "
                                      'keeps them - a rule candidate, no wrong content'),
    'html:literal_newline': ('error', "a literal '\\n' in the text"),
    'html:markdown_link': ('error', "a markdown link '[text](https://...)' in the text"),
    'html:mojibake': ('error', "broken umlauts / quotes ('Ã¤', 'â€™', U+FFFD)"),
    'html:br_run': ('fine', '3+ line breaks in a row (cosmetic; build_description makes 2 of them)'),
}


# ---------------------------------------------------------------- helpers
def load_json(path, default):
    try:
        with open(path, encoding='utf-8') as fh: return json.load(fh)
    except Exception: return default


def load_json_str(s):
    try:
        v = json.loads(s) if s else []
        return [x if isinstance(x, str) else str(x) for x in v] if isinstance(v, list) else []
    except Exception: return []


def body_of(desc):
    """The description without our rating block(s) (abs_ratings.strip_rating_block)."""
    return A.strip_rating_block(desc or '')


def raw_body(desc):
    """The description without our rating block(s) but otherwise as stored (strip_rating_block also folds empty <p> / <br> runs)."""
    return A.RE_RATING_BLOCK.sub('', desc or '')


def plain(t): return A._plain_text(t or '')


def sum_norm(t): return A._sum_norm(t or '')


def block_lines(desc):
    """{source: (count, value)} of the FIRST rating block (abs_ratings.parse_rating_block)."""
    out = {}
    for src, txt in A.parse_rating_block(desc or '').items():
        c = re.search(r'\((\d+)\)', txt); v = re.search(r'(\d+(?:\.\d+)?) / 5', txt)
        out[src] = (int(c.group(1)) if c else None, float(v.group(1)) if v else None)
    return out


def lang_name(v):
    try: return A.map_language(v) or None
    except Exception: return None


def text_locked(tags):
    """The TEXT is kept: lock_description / lock_all (expand_locks) or lock_metadata (F93 'only ratings')."""
    t = B.expand_locks(set(tags))
    return 'lock_description' in t or 'lock_metadata' in t


def block_locked(tags):
    """No rating write at all: lock_description / lock_all."""
    return 'lock_description' in B.expand_locks(set(tags))


def seq_num(s):
    try: return float(str(s).strip())
    except (TypeError, ValueError): return None


def own_summary(bk, idx):
    """The normalized start of this ASIN's Audible summary (summary_index.json) or ''."""
    return str((idx.get(bk['asin'] or '') or [None, ''])[1] or '')


def is_own_text(bk, idx):
    """The text IS this ASIN's own Audible summary (abs_series.shared_descriptions' own_: the first 300 normalized characters)."""
    a = own_summary(bk, idx)
    t = sum_norm(bk['body'])
    if not a or len(t) < 60: return False
    if t[:300] == a[:300]: return True
    # build_description / strip_promo_lead cut a lead off Audible's text (F407 foreword-PDF / re-recorded notes, ads): the ABS text is
    # Audible's from a later point on (Gwendy's Magic Feather, Rendezvous with Rama) - or Audible's starts inside the ABS text
    return (len(t) >= 150 and 0 < a.find(t[:150]) <= 400) or (len(a) >= 150 and 0 < t.find(a[:150]) <= 400)


def same_edition(a, b):
    """Two books are one edition / one book: the same ASIN, or the same title (another recording / store of the same book)."""
    if a['asin'] and a['asin'] == b['asin']: return True
    # another volume is never one edition (Dragon Heart 1 = 4, description loop 2026-11-15): other numbers in the titles or in a shared series
    if set(re.findall(r'\d+', a['title'] or '')) != set(re.findall(r'\d+', b['title'] or '')): return False
    sa = {B.series_key(s.get('name') or ''): seq_num(s.get('sequence')) for s in a.get('series') or [] if s.get('name')}
    if any(seq_num(s.get('sequence')) != sa[k] for s in b.get('series') or [] if (k := B.series_key(s.get('name') or '')) in sa): return False
    ta, tb = A.normalize_title_text(a['title']), A.normalize_title_text(b['title'])
    return bool(ta) and (ta == tb or A.title_similarity(a['title'], b['title']) >= 0.9)


# ---------------------------------------------------------------- input
def load_journal(data_dir):
    """changes.jsonl -> {key: (ts, source, new)} of our LAST real description write (dry runs ignored). Missing file = {}."""
    out = {}
    try:
        with open(os.path.join(data_dir, 'changes.jsonl'), encoding='utf-8', errors='replace') as fh:
            for line in fh:
                if '"description"' not in line: continue
                try: d = json.loads(line)
                except Exception: continue
                if isinstance(d, dict) and d.get('field') == 'description' and not d.get('dry_run') and d.get('key'):
                    if str(d.get('ts') or '') >= (out.get(d['key']) or ('',))[0]:
                        out[d['key']] = (str(d.get('ts') or ''), str(d.get('source') or ''), str(d.get('new') or ''))
    except OSError: pass
    return out


def parse_last_run(entry):
    """results.json entry -> {'parts': set of sources the description step wrote (None = no line), 'hc': (count, rating), 'aud': ...,
    'dry': bool}. The LAST block line / count lines of the log count."""
    out = {'parts': None, 'hc': None, 'aud': None, 'dry': bool((entry or {}).get('dry_run')), 'ts': str((entry or {}).get('ts') or ''), 'status': (entry or {}).get('status') or ''}
    for x in (entry or {}).get('log') or []:
        if not isinstance(x, str): continue
        if m := RE_PARTS.search(x):
            out['parts'] = {s for s in SOURCES if re.search(rf'\b{s}\b', m.group(1) or m.group(2) or '')}
        if m := RE_HC_LOG.search(x): out['hc'] = (int(m.group(1)), float(m.group(2)))
        if m := RE_AUD_LOG.search(x): out['aud'] = (int(m.group(1)), float(m.group(2)))
    return out


def load_settings(data_dir):
    """ONLY the rating block keys of settings.json (RATING_POSITION, RATING_ORDER) - nothing else is read; env / abs_ratings defaults."""
    s = load_json(os.path.join(data_dir, 'settings.json'), {})
    s = s if isinstance(s, dict) else {}
    pos = str(s.get('RATING_POSITION') or os.getenv('RATING_POSITION') or getattr(A, 'RATING_POSITION', 'top')).lower()
    order = str(s.get('RATING_ORDER') or os.getenv('RATING_ORDER') or 'audible,goodreads,hardcover')
    return {'position': pos if pos in ('top', 'bottom') else 'top',
            'order': [x.strip().capitalize() for x in order.split(',') if x.strip().capitalize() in SOURCES]}


def load_side(data_dir):
    res = load_json(os.path.join(data_dir, 'results.json'), {})
    ss = load_json(os.path.join(data_dir, 'source_state.json'), {})
    removed = {}
    for k, v in (ss or {}).items():
        if not isinstance(v, dict): continue
        r = {s for s in SOURCES if isinstance(v.get(s.lower()), dict) and v[s.lower()].get('why') == 'rating removed by you'}
        if r: removed[k] = r
    rq = load_json(os.path.join(data_dir, 'review_queue.json'), [])
    rq = rq if isinstance(rq, list) else list(rq.values()) if isinstance(rq, dict) else []
    review = defaultdict(list)
    for e in rq:
        if isinstance(e, dict) and e.get('kind') == 'description' and e.get('status', 'open') == 'open': review[e.get('key')].append(str(e.get('candidate') or ''))
    idx = load_json(os.path.join(data_dir, 'summary_index.json'), {})
    return {'summary_index': idx if isinstance(idx, dict) else {}, 'journal': load_journal(data_dir),
            'last_run': {k: parse_last_run(v) for k, v in (res or {}).items() if isinstance(v, dict)},
            'removed': removed, 'review': dict(review), 'shared': set(load_json(os.path.join(data_dir, 'shared_descriptions.json'), []) or []),
            'settings': load_settings(data_dir)}


def load_books(con, lib):
    """All books of library `lib` (DB COPY) -> (books, skipped)."""
    con.row_factory = sqlite3.Row
    rows = con.execute("""SELECT li.id AS item_id, li.isMissing, b.id AS book_id, b.title, b.subtitle, b.language, b.tags, b.asin,
                                 b.narrators, b.description FROM libraryItems li JOIN books b ON b.id = li.mediaId
                          WHERE li.libraryId = ? AND li.mediaType = 'book'""", (lib,)).fetchall()
    series_of = defaultdict(list)
    try:
        for r in con.execute("SELECT bs.bookId, bs.sequence, s.name FROM bookSeries bs JOIN series s ON s.id = bs.seriesId"):
            series_of[r['bookId']].append({'name': r['name'], 'sequence': r['sequence']})
    except sqlite3.Error: pass
    authors_of = defaultdict(list)
    try:
        for r in con.execute("SELECT ba.bookId, a.name FROM bookAuthors ba JOIN authors a ON a.id = ba.authorId"):
            authors_of[r['bookId']].append(r['name'] or '')
    except sqlite3.Error: pass
    books, skipped = [], Counter()
    for r in rows:
        if r['isMissing']: skipped['missing'] += 1; continue
        try: tags = set(json.loads(r['tags'] or '[]'))
        except Exception: tags = set()
        books.append(make_book(f"{lib}_{r['item_id']}", r['title'] or '', r['description'], language=r['language'] or '', tags=tags,
                               asin=r['asin'] or '', narrators=load_json_str(r['narrators']), series=series_of.get(r['book_id'], []),
                               authors=authors_of.get(r['book_id'], []), subtitle=r['subtitle'] or ''))
    return books, skipped


def make_book(key, title, desc, language='English', tags=(), asin='', narrators=(), series=(), authors=(), subtitle=''):
    """A book dict like load_books builds (also for synthetic test rows)."""
    return dict(key=key, item_id=key.split('_', 1)[-1], title=title, subtitle=subtitle, desc=desc or '', language=language, tags=set(tags),
                asin=asin, narrators=list(narrators or []), authors=list(authors or []),
                series=[s if isinstance(s, dict) else {'name': s, 'sequence': None} for s in series or []])


def side_defaults(side=None):
    s = {'summary_index': {}, 'journal': {}, 'last_run': {}, 'removed': {}, 'review': {}, 'shared': set(),
         'settings': {'position': 'top', 'order': list(SOURCES)}}
    s.update(side or {})
    return s


# ---------------------------------------------------------------- helper coverage
def rebuilt_body(desc):
    """The text the description step would write from the current one (build_description, rating lines recycled) - rating block aside."""
    try: return raw_body(A.build_description(desc or '', {}, A.parse_rating_block(desc or '')))
    except Exception: return None


def audible_wins(bk, idx, lang):
    """book_step:audible_wins - the own Audible summary would replace the text (>= DESC_MIN_LEN, the book's language, not F89, unlocked)."""
    a = own_summary(bk, idx)
    if text_locked(bk['tags']) or len(a) < MIN_LEN: return False
    if A.text_language(a) not in (None, lang): return False
    return not bk.get('f89') and not bk.get('own')


# ---------------------------------------------------------------- audit
def audit(books, side=None):
    """Flags every book in place (bk['flags']) -> {group: [(book, flag)]}. abs_ratings' module state it borrows (SUMMARY_INDEX, RESULTS
    and the summary caches) is restored afterwards (no side effect on other tests in the same process)."""
    saved = (dict(A.SUMMARY_INDEX), dict(A.RESULTS))
    try: return _audit(books, side)
    finally:
        A.SUMMARY_INDEX.clear(); A.SUMMARY_INDEX.update(saved[0]); A.RESULTS.clear(); A.RESULTS.update(saved[1])
        A._SUM_HEAD.clear(); A._SUM_SH.clear()


def _audit(books, side=None):
    side = side_defaults(side)
    idx, sett = side['summary_index'], side['settings']
    groups = defaultdict(list)
    # summary_of_other_asin / description_of_other_book read the module's state: this library and this summary index
    A.SUMMARY_INDEX.clear(); A.SUMMARY_INDEX.update(idx); A._SUM_HEAD.clear(); A._SUM_SH.clear()
    A.RESULTS.clear(); A.RESULTS.update({bk['key']: {'asin': bk['asin']} for bk in books if bk['asin']})

    def flag(bk, name, helper=None, note='', should='', text_lock=True):
        if (bk['text_locked'] if text_lock else bk['block_locked']): return
        if any(x['flag'] == name for x in bk['flags']): return
        f = {'flag': name, 'helper': helper, 'note': note, 'should': str(should or '')}
        bk['flags'].append(f); groups[name].append((bk, f))

    for bk in books:
        bk['flags'] = []
        bk['text_locked'], bk['block_locked'] = text_locked(bk['tags']), block_locked(bk['tags'])
        bk['body'] = body_of(bk['desc'])
        bk['plain'] = plain(bk['body'])
        bk['lang'] = lang_name(bk['language'])
        bk['own'] = is_own_text(bk, idx)
        try: bk['f89'] = bool(own_summary(bk, idx)) and not bk['own'] and len(bk['plain']) >= MIN_LEN and bool(A.summary_of_other_asin(bk['asin']))
        except Exception: bk['f89'] = False
        bk['on_review'] = side['review'].get(bk['key']) or []

    # the same text on books that are not one edition (section 8; known before F89's check)
    by_text = defaultdict(list)
    for bk in books:
        n = sum_norm(bk['body'])
        if len(n) >= 120: by_text[n[:400]].append(bk)
    for bk in books:
        n = sum_norm(bk['body'])
        bk['shared_with'] = [b2 for b2 in by_text.get(n[:400], []) if b2 is not bk and not same_edition(bk, b2)] if len(n) >= 120 else []

    by_series = defaultdict(list)
    for bk in books:
        for s in bk['series']:
            if s.get('name'): by_series[B.series_key(s['name'])].append((seq_num(s.get('sequence')), bk))

    for bk in books:
        desc, body, txt, lang = bk['desc'], bk['body'], bk['plain'], bk['lang']
        own_a = own_summary(bk, idx)
        lr = side['last_run'].get(bk['key']) or {}
        jr = side['journal'].get(bk['key'])
        # the last real run's description step saw THIS text (no write of ours after it) and kept it: the step does not change it again
        # by itself (First Meetings: empty text, Audible summary in the index, 'Description already up to date' - no summary in that run)
        kept_ = bool(lr) and not lr.get('dry') and lr.get('parts') is not None and (not jr or jr[0][:19] <= lr.get('ts', '')[:19])
        aw = 'book_step:audible_wins' if audible_wins(bk, idx, lang) and not kept_ else None
        kept_note = ' - the last run kept this text' if kept_ and own_a else ''
        rev = f" (on the review list: {bk['on_review'][0][:40]})" if bk['on_review'] else ''
        # ---- 1. empty / short / no description at all
        if not txt:
            flag(bk, 'text:empty', aw or ('book_step:fill_from_audible' if own_a and not bk['text_locked'] and not kept_ else None),
                 f"Audible summary {'stored' if own_a else 'none'}{kept_note}", "Audible's summary" if own_a else '?')
        elif len(txt) < NEAR_EMPTY:
            flag(bk, 'text:near_empty', aw, f"{len(txt)} chars: {txt[:70]!r}{kept_note}", "Audible's summary" if own_a else '?')
        elif len(txt) < MIN_LEN and not bk['own'] and not RE_CREDIT.fullmatch(txt):
            flag(bk, 'text:short', aw, f"{len(txt)} chars: {txt[:70]!r}", "Audible's summary?" if own_a else '')
        if txt:
            j = A.description_junk(body)
            if j and j not in ('only a reading credit', 'only an internal note'):
                flag(bk, 'text:junk_only', aw or 'book_step:junk_emptied', f"{j}: {txt[:70]!r}", "Audible's summary" if aw else '(empty)')
            elif j:  # F625: a bare reading credit / internal note keeps its own group; the book step now empties / replaces it
                flag(bk, 'text:narrator_credit', aw or 'book_step:junk_emptied', f"{j}: {txt[:90]!r}", "Audible's summary" if aw else '(empty)')
            elif RE_CREDIT.fullmatch(txt) or (len(txt) < 150 and re.search(r'(?i)\b(?:narrat(?:ed|or)|read by|gelesen von|sprecher)\b', txt)
                                              and not re.search(r'(?i)\b(?:she|he|they|his|her|when|world|sie|er|welt)\b', txt)):
                flag(bk, 'text:narrator_credit', aw, f"{txt[:90]!r}", "Audible's summary" if own_a else '?')
            # a list of volumes: 3+ 'Book N: Title' items, and the rest is short
            items = RE_SERIES_LINE.findall(' ' + re.sub(r'(?i)<br\s*/?>|</?p[^>]*>|</?li[^>]*>', ' \n ', body))
            if len(items) >= 3:
                rest = re.sub(r"(?i)(?:book|volume|vol\.|band|teil|part|#)\s*(?:\d{1,3}|one|two|three|four|five|six|seven|eight|nine|ten)\s*[:.\-–—)]\s*[^\n<]{0,80}", ' ', plain(body.replace('<br', '\n<br')))
                if len(re.sub(r'\s+', ' ', rest).strip()) < 150:
                    flag(bk, 'text:series_list', aw, f"{len(items)} volume items: {txt[:80]!r}", "Audible's summary" if own_a else '?')
            # an author biography instead of the blurb
            if not bk['own']:
                m = RE_BIO_START.match(txt)
                names = [a for a in bk['authors'] if a]
                is_author = bool(m) and any(A.title_similarity(m.group('n'), a) >= 0.8 or a.lower() in m.group('n').lower() for a in names)
                if is_author and len(txt) <= 700:
                    flag(bk, 'text:author_bio', aw, f"{txt[:90]!r}", "Audible's summary" if own_a else '?')
                elif is_author or RE_ABOUT.match(txt):
                    flag(bk, 'text:author_bio_maybe', aw, f"{len(txt)} chars: {txt[:90]!r}")
        # ---- 2. language
        if txt and lang in A._LANG_WORDS:
            tl = A.text_language(body)
            if tl and tl != lang:
                own_ok = bool(own_a) and A.text_language(own_a) == lang and not bk['text_locked']
                flag(bk, 'lang:other_language' if len(txt) >= MIN_LEN else 'lang:other_language_short',
                     'book_step:language_wrong' if own_ok else None, f"text in {tl}, book {lang}{rev}", f"a {lang} text")
        # ---- 3. another book's text
        if len(txt) >= 120 and not bk['own']:
            try: other = A.description_of_other_book(body, bk['asin'], bk['title'])
            except Exception: other = None
            if other:
                flag(bk, 'other:summary_of_other_book', 'book_step:other_book_summary' if own_a and not bk['text_locked'] else None,
                     f"= Audible's summary of '{other}'{rev}", "Audible's summary" if own_a else '?')
        if bk['own'] and bk['asin']:
            try: oth = A.summary_of_other_asin(bk['asin'])
            except Exception: oth = None
            if oth and not bk['shared_with']: flag(bk, 'other:audible_blurb_of_other_asin', None, f"own Audible summary is also '{oth}''s", 'an own text (manual)')
        # ---- 4. names another volume of its own series (not the own one), not Audible's own text
        if txt and not bk['own'] and bk['series']:
            own_nums = {seq_num(s.get('sequence')) for s in bk['series']} - {None}
            nt = A.normalize_title_text(bk['title'])
            low = ' ' + A.normalize_title_text(txt) + ' '
            hits, snames = [], {A.normalize_title_text(s.get('name') or '') for s in bk['series']}
            for s in bk['series']:
                for q, b2 in by_series.get(B.series_key(s.get('name') or ''), []):
                    if b2 is bk or same_edition(bk, b2) or q in own_nums: continue
                    t2 = A.normalize_title_text(b2['title'])
                    if t2 in snames: continue  # the series' name ('The Dark Tower' = The Dark Tower #7)
                    if len(t2) >= 8 and t2 != nt and f' {t2} ' in low and f' {t2} ' not in f' {nt} ' and (not nt or f' {nt} ' not in low):
                        hits.append(f"{b2['title']} (#{q:g})" if q is not None else b2['title'])
            nums = {float(x) for x in RE_VOLNUM.findall(txt[:400])}
            if own_nums and nums and not (nums & own_nums) and not hits:
                hits.append('book ' + '/'.join(f'{x:g}' for x in sorted(nums)) + f" (own #{'/'.join(f'{x:g}' for x in sorted(own_nums))})")
            if hits: flag(bk, 'other:names_other_volume', aw, '; '.join(hits[:3]) + rev, "Audible's summary?" if own_a else '')
        # ---- 5. not the own Audible text although one exists
        if txt and own_a and not bk['own'] and len(own_a) >= MIN_LEN and A.text_language(own_a) in (None, lang):
            why = 'F89 (Audible text is another ASIN\'s)' if bk['f89'] else 'kept / not rescanned yet'
            flag(bk, 'src:not_own_audible', aw, f"{why}; text starts {txt[:60]!r}", "Audible's summary" if aw else '')
        # ---- 6. HTML junk (the text; rebuilt = build_description's output)
        rawb = raw_body(desc)
        hits = [(g, rx) for g, rx in HTML_JUNK if rx.search(rawb)]
        if hits:
            rb = rebuilt_body(desc)
            for g, rx in hits:
                helper = 'book_step:build_description' if rb is not None and not rx.search(rb) and not bk['block_locked'] else None
                m = rx.search(rawb)
                flag(bk, g, helper, f"…{rawb[max(0, m.start() - 25):m.end() + 25]!r}…", text_lock=False)

        # ---- 7. rating block
        blocks = A.RE_RATING_BLOCK.findall(desc)
        heads = len(RE_BLOCK_HEAD_ANY.findall(desc))
        removed = side['removed'].get(bk['key']) or set()
        wanted = {s for s in (lr.get('parts') or set()) if s in sett['order']} if not lr.get('dry') else set()
        if not blocks:
            if heads:
                flag(bk, 'block:double' if heads > 1 else 'block:wrong_position', None, 'a block head the block pattern does not match (broken frame)',
                     text_lock=False)
            elif wanted or (jr and A.RE_RATING_BLOCK.search(jr[2]) and 'undo' not in jr[1]):
                helper = 'scan:block_lost' if jr and A.RE_RATING_BLOCK.search(jr[2]) and 'undo' not in jr[1] else None
                flag(bk, 'block:missing', helper, f"last run: {', '.join(sorted(wanted)) or '-'}; last write {jr[0][:10] if jr else '-'} "
                                                  f"{'with' if helper else 'without'} a block", 'a rating block', text_lock=False)
            continue
        if len(blocks) > 1 or heads > 1:
            flag(bk, 'block:double', 'book_step:build_description', f"{max(len(blocks), heads)} blocks", 'one block', text_lock=False)
        m = A.RE_RATING_BLOCK.search(desc)
        before, after = plain(desc[:m.start()]), plain(desc[m.end():])
        if sett['position'] == 'top' and before:
            flag(bk, 'block:wrong_position', 'book_step:build_description', f"top wanted, {len(before)} chars before it: {before[:50]!r}",
                 'block on top', text_lock=False)
        elif sett['position'] == 'bottom' and after:
            flag(bk, 'block:wrong_position', 'book_step:build_description', f"bottom wanted, {len(after)} chars after it: {after[:50]!r}",
                 'block at the bottom', text_lock=False)
        if RE_OLD_FRAME.search(desc):
            flag(bk, 'block:old_frame', 'book_step:build_description', 'old ⭐ frame', text_lock=False)
        lines = block_lines(desc)
        back = sorted(s for s in removed if s in lines)
        if back: flag(bk, 'block:source_removed_back', None, f"removed by you: {', '.join(back)}", f"without {', '.join(back)}", text_lock=False)
        # the last real run's sources and numbers
        if lr and not lr.get('dry') and lr.get('parts') is not None:
            diffs = []
            miss = sorted(s for s in lr['parts'] if s not in lines and s not in removed)
            if miss: diffs.append(f"no {'/'.join(miss)} line (last run wrote it)")
            for src, key_ in (('Hardcover', 'hc'), ('Audible', 'aud')):
                if src in lr['parts'] and lr.get(key_) and src in lines:
                    c, v = lr[key_]; bc, bv = lines[src]
                    if bc != c or (bv is not None and abs(bv - v) > 0.06):  # the log rounds to 2 decimals (3.9478 -> 3.95, block 3.9)
                        diffs.append(f"{src} block {bc} / {bv} vs last run {c} / {A.r1(v)}")
            if diffs: flag(bk, 'block:stale_vs_last_run', None, '; '.join(diffs), 'the last run\'s numbers', text_lock=False)
        # our last real description write
        if jr and 'undo' not in jr[1]:
            jb = (A.RE_RATING_BLOCK.search(jr[2]) or [None])[0]
            if jb is not None and A.normalize_desc(jb).strip(' <br>') != A.normalize_desc(blocks[0]).strip(' <br>'):
                jl, bl = block_lines(jr[2]), lines
                d = [f"{s} {bl.get(s, ('-', '-'))[0]}/{bl.get(s, ('-', '-'))[1]} vs written {jl.get(s, ('-', '-'))[0]}/{jl.get(s, ('-', '-'))[1]}"
                     for s in SOURCES if bl.get(s) != jl.get(s)]
                if d:  # symbols / labels only (rating-symbol pass outside the journal) do not count
                    flag(bk, 'block:stale_vs_journal', None, f"written {jr[0][:10]} ({jr[1]}): " + '; '.join(d), 'the written block', text_lock=False)
            if sum_norm(body_of(jr[2])) != sum_norm(body):
                flag(bk, 'text:changed_since_write', None, f"written {jr[0][:10]} ({jr[1]}), now starts {txt[:50]!r}", '', text_lock=False)

    # ---- 8. the same text on books that are not one edition
    for bk in books:
        others = bk['shared_with']
        if not others: continue
        names = ', '.join(sorted({b2['title'] for b2 in others}))[:120]
        if bk['own']:
            flag(bk, 'other:shared_audible_blurb', None, f"also on: {names}")
        else:
            helper = 'book_step:shared_desc' if own_summary(bk, idx) and not bk['text_locked'] else None
            flag(bk, 'other:copied_text', helper, f"also on: {names}" + (" (shared_descriptions.json lists it)" if bk['key'] in side['shared'] else ''),
                 "Audible's summary" if own_summary(bk, idx) else '?')
    return groups


def error_flags(bk):
    """The book's flags of the 'Likely real errors' groups (JUDGEMENT 'error') - what the nightly audit reports."""
    return [f for f in bk.get('flags') or [] if JUDGEMENT.get(f['flag'], ('check', ''))[0] == 'error']


def run_audit(db_path, data_dir, lib=MAIN_LIB):
    if os.path.basename(db_path) == 'absdatabase.sqlite' and '/audiobookshelf/' in db_path: raise SystemExit('refusing to open the live DB - make a copy')
    con = sqlite3.connect(f'file:{db_path}?mode=ro', uri=True)
    try: books, skipped = load_books(con, lib)
    finally: con.close()
    side = load_side(data_dir)
    groups = audit(books, side)
    return books, skipped, groups


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--db', default=os.getenv('FA_DB'))
    ap.add_argument('--data', default=os.getenv('FA_DATA', '/mnt/user/appdata/audiobookshelf/abs_scripts'))
    ap.add_argument('--out', default=os.getenv('FA_OUT', 'tests/private/field_audit'))
    ap.add_argument('--lib', default=os.getenv('FA_LIB', MAIN_LIB))
    a = ap.parse_args()
    if not a.db: sys.exit('--db (a COPY of absdatabase.sqlite) is required')
    books, skipped, groups = run_audit(a.db, a.data, a.lib)
    os.makedirs(a.out, exist_ok=True)
    keep = ('key', 'title', 'language', 'asin', 'series', 'authors', 'flags', 'own', 'on_review')
    flagged = [{k: bk.get(k) for k in keep} for bk in books if bk['flags']]
    with open(os.path.join(a.out, 'description_audit.json'), 'w', encoding='utf-8') as fh:
        json.dump({'library': a.lib, 'books': len(books), 'flagged': len(flagged), 'skipped': dict(skipped),
                   'groups': {g: len(v) for g, v in sorted(groups.items(), key=lambda x: -len(x[1]))}, 'items': flagged},
                  fh, ensure_ascii=False, indent=1, default=str)
    write_md(a, books, groups, skipped)
    print(f"{len(books)} books, {len(flagged)} flagged, {len(groups)} groups -> {a.out}")
    for g, v in sorted(groups.items(), key=lambda x: -len(x[1])):
        print(f"{len(v):5d}  gap {sum(1 for _, f in v if not f['helper']):5d}  [{JUDGEMENT.get(g, ('check', ''))[0]}] {g}")


def write_md(a, books, groups, skipped):
    cut = lambda x, n=60: (x[:n] + '…') if x and len(x) > n else (x or '-')
    rank = {'error': 0, 'check': 1, 'fine': 2}
    jd = lambda g: JUDGEMENT.get(g, ('check', ''))[0]
    order = sorted(groups.items(), key=lambda x: (rank[jd(x[0])], -len(x[1])))
    n_own = sum(1 for b in books if b.get('own'))
    L = [f"# Description audit - main library ({len(books)} books, {sum(1 for b in books if b.get('flags'))} flagged)", '',
         "Offline, read-only. Rules: Audible's summary of the verified recording wins (>= 200 chars, book's language), else Hardcover's, "
         "else the own text (emptied only when it is no description at all); marketing lines inside a text are accepted ('Werbezeilen ok'); "
         "one rating block at RATING_POSITION. 'GAP' = no script helper would change it offline. "
         f"Text locks (lock_description / lock_all / lock_metadata) skip the text groups ({sum(1 for b in books if b.get('text_locked'))}), "
         f"lock_description / lock_all also the block groups ({sum(1 for b in books if b.get('block_locked'))}). "
         f"{n_own} texts are their ASIN's own Audible summary. {dict(skipped) or ''}", '']
    for head, j in (('Likely real errors', 'error'), ('Mixed - needs a closer rule / user decision', 'check'), ('Probably fine', 'fine')):
        lst = [(g, v) for g, v in order if jd(g) == j]
        L.append(f"**{head}:** " + ('; '.join(f"{g} {len(v)} (gap {sum(1 for _, f in v if not f['helper'])})" for g, v in lst) or '-'))
        L.append('')
    empty = [g for g in JUDGEMENT if g not in groups]
    if empty: L += [f"Groups with 0 books: {', '.join(empty)}", '']
    L.append('Examples: title | should [helper] evidence'); L.append('')
    for g, v in order:
        j = jd(g)
        L.append(f"## [{j}] {g} - {len(v)} (gap {sum(1 for _, f in v if not f['helper'])})")
        if JUDGEMENT.get(g, ('', ''))[1]: L.append(f"_{JUDGEMENT[g][1]}_"); L.append('')
        pick = sorted(v, key=lambda x: (x[1]['helper'] is not None, x[0]['title']))[:{'error': 40, 'check': 25, 'fine': 8}[j]]
        for bk, f in pick:
            L.append(f"- {cut(bk['title'], 50)} | {f['should'] or '-'} [{f['helper'] or 'GAP'}] {f['note']}")
        if len(v) > len(pick): L.append(f"- … {len(v) - len(pick)} more")
        L.append('')
    with open(os.path.join(a.out, 'description_audit.md'), 'w', encoding='utf-8') as fh:
        fh.write('\n'.join(L).rstrip() + '\n')


if __name__ == '__main__':
    main()
