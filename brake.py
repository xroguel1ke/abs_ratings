"""F922 (user 2026-12-23: the tool runs without anybody watching): the mass-change brake. When ONE rule (journal source + field) wants to overwrite or
clear the values of unusually many books, the rest of its writes waits for the user - a source that delivers junk, a faulty rule after an update, a
damaged state file. Counted are different books per rule in 24 hours (quick mode writes in small runs), only books added more than NEW_H hours ago and
only values that were there: filling a gap, a new import, another spelling of the same value and the rating lines never count and are never held.
Measured on the journal of 11-04 to 12-23: on ordinary days (up to 471 imports) one rule changed at most 26 older books in title / series / narrators / ASIN and at
most 73 in the other fields (69 of them once authors: missing co-authors); above LIMITS were only the first runs after an update and one damage.
abs_update / abs_set_cover / abs_author_order / set_cover_bytes750 ask hold(). A write is held as a whole (never the title without its subtitle, the ASIN
without its title). A held rule stays held in every later run until the user applies its entry on the review list (brake.json; then RELEASE_DAYS free)
or starts a run with BRAKE=false; a discarded one is counted anew after REJECT_DAYS.
F1142 (2026-12-23: the user never looks at that list): a hold without an answer is dropped after HOLD_DAYS (one warning, `dropped` in brake.json counts it). Its books keep
their values for REJECT_DAYS, as after a discard (`frozen`; else a wrong rule wrote limit() more of them every week); the rule itself is free for every other book. Then counted anew. Another spelling of the same publishing house (same_house1142) loses nothing: such changes go on in every run, at most
limit() books in 24 hours together with the other changes of the rule; the rest waits in `later`, without an entry on the review list, and is due again a day later. The books it left out are processed once more after the release,
whatever the state files say (reopen) - except for the steps that look at every book in every run anyway (EVERY_RUN).
An error in here never stops a run and never blocks a write: it is logged once and the write goes through (_safe)."""
import functools, logging, os, re, time
from datetime import datetime, timedelta, timezone

FILE, KIND = 'brake.json', 'brake'
ON = os.getenv('BRAKE', 'true').lower() == 'true'  # false = this run is a wave somebody started on purpose: nothing counts, nothing is held; a run over the library ends the open holds
WINDOW_H, NEW_H, RELEASE_DAYS, REJECT_DAYS, HOLD_DAYS = 24, 48, 7, 30, 7
LIMITS = {f: (40, 0.005) for f in ('title', 'series', 'narrators', 'asin', '*')}  # books: (at least, share of the listed library)
OTHER = (100, 0.01)
YOURS = ('applied:', 'manual', 'review', 'series_page', 'book_page', 'user_alias870', 'ratings_removed')  # your own decisions and tasks
WHOLE = ('series_spelling788', 'rating_symbols', 'rating_position')  # spelling / place only; 788 renames the series object first - half of it would leave the books under the name in between
# they write back what ABS lost: free - except over the tool's own last value (F837, 2026-12-22 12:02: an old kept state over 66 new e-books), there all fields and new books count
RESTORE = ('ebook_moved803', 'ebook_fix837', 'reapply:')
# these passes look at every book in every run: after a release they write by themselves, a second look at the book would only cost Hardcover requests
EVERY_RUN = {'series_merge', 'graphic_audio1970', 'author_normalize', 'genre_series', 'series_spelling', 'joined_narrators', 'genre_cleanup', 'tag_cleanup', 'language_consensus', 'shared_title_number',
             'series_title_form', 'folder_number', 'folder_number_gone', 'duplicate_series', 'first_series1323', 'cover_proof3567', 'folder_only_series', 'folder_series', 'subseries_number', 'role_note_removed', 'role_credit_removed', 'franchise692',
             'year_pair877', 'year_imprint1107', 'clean_title879', 'number880', 'same_title867', 'side_credit868', 'audible_series905', 'publisher_author904', 'anthology1351', 'series_fixed860', 'series_web861', 'series_number859', 'raw_number2205', 'franchise_place2383',
             'own_title852', 'author_order856', 'author_spelling856', 'author_typo1403', 'litrpg846', 'light_novel2640', 'text_owner2630', 'isbn_owner2634', 'imprint3070', 'page_house3271', 'page_author3279', 'page_proof3294', 'american_tor3300', 'row_house3292', 'isbn_pair2636', 'page_isbn2646', 'apostrophe2641', 'subtitle2644', 'thin_rating2645', 'year_series847', 'year_origin851', 'spelling790', 'joined_author872', 'title_spelling875', 'audio_cover853',
             'ebook_text_check', 'ebook_cover763', 'ebook_moved803', 'audible_authors698', 'main_fields924', 'series_proofs1610', 'ebook_twin725', 'twin_row2686', 'desc_tidy940', 'desc_source942', 'spoken_narrator957', 'spoken_narrator1280', 'ebook_genres985', 'publisher_house1164', 'publisher_back1646', 'publisher_swap1780', 'publisher_self1785', 'publisher_series1844', 'year_omnibus1842', 'series_gap1161', 'final_check2660'}
WAVE2585 = ('title', 'series', 'authors', 'narrators', 'asin')  # F2585: these fields have a ceiling in a wave on purpose, too
ORDERS = {'ebook_text_check|file'}  # F1290: these rules order another file for a book (order()): a run with BRAKE=false is a wave of metadata, it releases no downloads
RE_RATING_TAG = re.compile(r'(?:audible|hardcover) \d\.\d\+')


class _Run:
    def __init__(self): self.reset()

    def reset(self):
        self.held, self.reopen, self.loaded = {}, [], False  # held: {'source|field': {'wave', 'since', 'limit', 'ex', 'keys'} or {'until'}}
        self.seen, self.mine, self.out = {}, {}, {}  # rule -> {book: time} of the last 24 h, rule -> books of this run; rule -> books left out in this run
        self.frozen = {}  # F1142 review: rule -> {'until', 'keys'}: the books of a dropped hold
        self.later, self.dropped = {}, {}  # F1142: rule -> books whose new spelling waits for the next day; rule -> how often its hold ended without an answer
        self.wave = {}  # F2585: rule -> books of this run, counted while the brake is off
        self.added, self.libs, self.taken, self.saved, self.broken = {}, {}, set(), 0, set()


RUN = _Run()


def _safe(default):
    """An error of the brake never reaches the run: logged once per function, then the default (False = the write goes through)."""
    def deco(f):
        @functools.wraps(f)
        def g(*a, **k):
            try: return f(*a, **k)
            except Exception as e:
                if f.__name__ not in RUN.broken: RUN.broken.add(f.__name__); logging.error(f"🛑 Brake: '{f.__name__}' failed ({type(e).__name__}: {e}) - changes are written without this check")
                return default
        return g
    return deco


def _now(): return datetime.now()


def rule_of(source, field): return f"{source}|{'*' if str(source).startswith(RESTORE) else field}"


def _empty(v): return v is None or v == '' or isinstance(v, (list, tuple, dict)) and not v


def loses(A, field, old, new):
    """An existing value is overwritten or cleared (not: filled, only spelled otherwise, only its rating lines renewed)."""
    if _empty(old): return False
    low = lambda v: {str(x).strip().lower() for x in v or [] if x}
    if field == 'description':
        text = lambda v: re.sub(r'\W+', '', A._plain_text(A.strip_rating_block(v or ''))).lower()
        a = text(old)
        return bool(a) and a != text(new) or bool(set(A.parse_rating_block(old)) - set(A.parse_rating_block(new or '')))
    if field == 'isbn':  # F2232 review: '978-0-345-51905-4' -> '9780345519054' is the same number (129 books in one run: the last 23 would have waited)
        def n(v): v = re.sub(r'[^0-9X]', '', str(v or '').upper()); return '978' + v[:9] if len(v) == 10 else v[:12] if len(v) == 13 else v
        if n(old) and n(old) == n(new): return False
    if field in ('genres', 'tags') and isinstance(old, (list, tuple)):
        return bool({x for x in low(old) if field == 'genres' or not RE_RATING_TAG.fullmatch(x)} - low(new))
    if field == 'series' and isinstance(old, (list, tuple)) and isinstance(new, (list, tuple)):  # only a missing number is filled in
        q = lambda v: {str(x.get('name')).strip().lower(): str(x.get('sequence') or '').strip() for x in v if isinstance(x, dict) and x.get('name')}
        o, n = q(old), q(new)
        return o.keys() != n.keys() or any(v and v != n[k] for k, v in o.items())
    if field == 'language' and new and (l_ := A.map_language(str(old))) and l_ == A.map_language(str(new)): return False  # 'eng' -> 'English'
    return A.listing_value(field, old) != A.listing_value(field, new)


def same_house1142(field, old, new):
    """F1142: two spellings of ONE publishing house: the same letters, or both are names of the same house of F980. No parent house, no guess."""
    if field != 'publisher' or not isinstance(old, str) or not isinstance(new, str): return False
    from abs_series import HOUSES980, spell_key790
    a, b = spell_key790(old), spell_key790(new)
    return bool(a and b) and (a == b or a in HOUSES980 and HOUSES980[a] == HOUSES980.get(b))


def ceiling2585(field=None):
    """How many old books ONE rule may change in title / series / authors / narrators / ASIN in a run with BRAKE=false: 100, or 1 % of the library."""
    return max(OTHER[0], int(OTHER[1] * sum(RUN.libs.values())))


def limit(field, books=None):
    least, share = LIMITS.get(field, OTHER)
    return max(least, int(share * (sum(RUN.libs.values()) if books is None else books)))


@_safe(None)
def note(lib, its):
    """A listing the run loads anyway: which books are new, how many there are."""
    RUN.libs[lib] = max(RUN.libs.get(lib, 0), len(its or ()))
    for it in its or ():
        try: RUN.added[f"{lib}_{it['id']}"] = float(it.get('addedAt') or 0) / 1000
        except (TypeError, ValueError, KeyError): pass


@_safe(None)
def past(e):
    """A line of the change journal that counted (journal_last reads it once per run): the last 24 hours belong to this run's count."""
    t = datetime.fromisoformat(str(e.get('ts'))).timestamp()
    if t >= time.time() - WINDOW_H * 3600: RUN.seen.setdefault(rule_of(e.get('source'), e.get('field')), {})[e.get('key')] = t


def counted(key, source, field):
    """This run counted the write (kept in its journal line: the next run goes on counting there)."""
    return key in RUN.mine.get(rule_of(source, field), ())


def held(key, source):
    """The brake left out a write of this source on this book in this run (F1142: also a spelling that waits for its day)."""
    return any(key in v for r, v in RUN.out.items() if r.startswith(f'{source}|')) or __import__('swings').held(key, source)  # F2283: stopped there = decided, too


@_safe(False)
def room(A, source, field, share=0.6):
    """Review of F2362: may a step that works off a backlog go on? Not when the rule is held, nor when it has used that share of its 24 hours: the rest belongs to the new and the due books."""
    if not ON: return True
    begin(A); A.journal_last('', field); rule = rule_of(source, field); h = RUN.held.get(rule) or {}  # journal_last: what the last 24 hours counted
    return 'wave' not in h and ('until' in h or len({*(k for k, t in (RUN.seen.get(rule) or {}).items() if t >= time.time() - WINDOW_H * 3600), *RUN.mine.get(rule, ())}) < share * limit(field))  # a run may last longer than a day


def _load(A):
    d = A.rw_json(os.path.join(A.SCRIPT_DIR, FILE), track=False); d = d if isinstance(d, dict) else {}
    rules, again = d.get('rules'), d.get('reopen')
    return {k: dict(v) for k, v in (rules.items() if isinstance(rules, dict) else ()) if isinstance(v, dict) and '|' in k}, [k for k in (again if isinstance(again, list) else ()) if isinstance(k, str)]


@_safe(None)
def begin(A):
    """The kept holds; the ones you released on the review list are free for RELEASE_DAYS and their books are due again. Runs once per process."""
    with A.IO_LOCK:
        if RUN.loaded: return
        RUN.loaded = True
        RUN.held, RUN.reopen = _load(A); _load1142(A)
        dec, change = A.rw_json(os.path.join(A.SCRIPT_DIR, 'review_decisions.json'), track=False), False
        dec = dec if isinstance(dec, dict) else {}
        for k, v in list(RUN.held.items()):
            name = k.replace('|', ' / '); on_ = ON or k in ORDERS or bool(v.get('hard'))  # F2585: the next release (BRAKE=false) does not free what the last one stopped
            if 'wave' in v:
                try: age = _now() - datetime.fromisoformat(str(v.get('since')))
                except ValueError: v['since'] = _now().isoformat(sep=' ', timespec='minutes'); age, change = timedelta(0), True  # a damaged date: the days count from today
                x = dec.get(f"{KIND}|{entry_key(k)}|{v['wave']}"); x = x if isinstance(x, dict) else {}
                try: ts = datetime.fromisoformat(str(x.get('ts'))).replace(tzinfo=None)
                except ValueError: ts = _now()
                if x.get('action') == 'reject' and _now() - ts > timedelta(days=REJECT_DAYS):
                    del RUN.held[k]; change = True
                    logging.info(f"🛑 Brake: '{name}' was discarded {REJECT_DAYS} days ago - counted anew, it stops again when it is still wrong"); continue
                if not x and age > timedelta(days=HOLD_DAYS) and (on_ or A.ONLY_ITEMS):  # F1142
                    del RUN.held[k]; change = True; RUN.dropped[k] = RUN.dropped.get(k, 0) + 1
                    logging.warning(f"🛑 Brake: '{name}' was held for {HOLD_DAYS} days without an answer: {len(v.get('keys') or [])} changes dropped (time no. {RUN.dropped[k]} for this rule) - these books keep their values for {REJECT_DAYS} days, the rule is free for all others")
                    RUN.frozen[k] = {'until': (_now() + timedelta(days=REJECT_DAYS)).isoformat(timespec='seconds'), 'keys': {*(RUN.frozen.get(k) or {}).get('keys', ()), *(b for b in v.get('keys') or [] if isinstance(b, str))}}; continue
                if x.get('action') != 'accept' and (on_ or A.ONLY_ITEMS):
                    logging.info(f"🛑 Brake: '{name}' is held since {v.get('since')} ({'you discarded it' if x else 'waits for you on the review list'})"); continue
                again = [] if k.split('|', 1)[0] in EVERY_RUN else [b for b in v.get('keys') or [] if isinstance(b, str)]
                RUN.reopen = sorted({*RUN.reopen, *again}); change = True
                # a wave on purpose: what counted before it would stop the next run at once
                RUN.held[k] = {'until': (ts + timedelta(days=RELEASE_DAYS) if on_ else _now() + timedelta(hours=WINDOW_H)).isoformat(timespec='seconds'), **({'ok': True} if x.get('action') == 'accept' else {})}  # ok: you said so, no ceiling
                logging.info(f"🛑 Brake: '{name}' released" + (f", {len(again)} books are due again" if again else ''))
            if str(RUN.held[k].get('until') or '') < _now().isoformat(): del RUN.held[k]; change = True
        for k, v in list(RUN.frozen.items()):
            if v['until'] < _now().isoformat() or not ON and not A.ONLY_ITEMS and k.split('|', 1)[1] not in WAVE2585 or 'until' in (RUN.held.get(k) or {}): del RUN.frozen[k]; change = True
        for k, v in list(RUN.later.items()):  # F1142: yesterday's rest; what is over the limit again comes back here
            if (v.get('day') or '') >= _now().date().isoformat() or A.ONLY_ITEMS: continue
            now_, rest = ([], []) if k.split('|', 1)[0] in EVERY_RUN else (v['keys'][:limit(k.split('|', 1)[1])], v['keys'][limit(k.split('|', 1)[1]):])
            RUN.reopen = sorted({*RUN.reopen, *now_}); change = True
            if rest: RUN.later[k] = {'day': _now().date().isoformat(), 'keys': rest}  # no look-up for a book that has to wait again anyway
            else: del RUN.later[k]
        if change and not A.DRY_RUN: _save(A, True)


def _load1142(A):
    d = A.rw_json(os.path.join(A.SCRIPT_DIR, FILE), track=False); d = d if isinstance(d, dict) else {}
    lt, dr, fr = d.get('later'), d.get('dropped'), d.get('frozen')
    RUN.frozen = {k: {'until': str(v.get('until') or ''), 'keys': {x for x in v.get('keys') or [] if isinstance(x, str)}} for k, v in (fr.items() if isinstance(fr, dict) else ()) if isinstance(v, dict) and '|' in k}
    RUN.later = {k: {'day': str(v.get('day') or ''), 'keys': [x for x in v.get('keys') or [] if isinstance(x, str)]} for k, v in (lt.items() if isinstance(lt, dict) else ()) if isinstance(v, dict) and '|' in k}
    RUN.dropped = {k: v for k, v in (dr.items() if isinstance(dr, dict) else ()) if isinstance(v, int)}


def _save(A, own=False):
    """own: this process ends holds (begin). Else the holds another process (Goodreads background) added meanwhile stay."""
    p, rules, again = os.path.join(A.SCRIPT_DIR, FILE), RUN.held, RUN.reopen
    if not own:
        mine = RUN.later, RUN.dropped; _load1142(A)
        for k, v in mine[0].items(): RUN.later[k] = {'day': v['day'], 'keys': sorted({*v['keys'], *(RUN.later.get(k) or {}).get('keys', ())})}
        disk, again = _load(A); again = [k for k in again if k not in RUN.taken]
        for k, v in disk.items():
            if k not in rules or 'until' in v: rules[k] = v
            elif 'wave' in v and 'wave' in rules[k]: rules[k] = {**v, **rules[k], 'wave': v['wave'], 'since': v.get('since'), 'keys': sorted({*(v.get('keys') or []), *(rules[k].get('keys') or [])})}
    A.rw_json(p, {'rules': rules, 'reopen': again, **({'later': RUN.later} if RUN.later else {}), **({'dropped': RUN.dropped} if RUN.dropped else {}),
                **({'frozen': {k: {'until': v['until'], 'keys': sorted(v['keys'])} for k, v in RUN.frozen.items()}} if RUN.frozen else {})})


def entry_key(rule): return 'brake_' + rule.replace('|', ' / ')


@_safe(False)
def ended(A, x):
    """F1122 (2026-12-23: 'spelling790 / publisher' stood on the review list although a run with BRAKE=false had written all 385 changes 5 minutes later): the
    entry of a hold that is released, discarded long ago or replaced by a newer one."""
    begin(A)
    if not RUN.loaded or 'begin' in RUN.broken: return False
    return (RUN.held.get(str(x.get('key') or '')[len('brake_'):].replace(' / ', '|')) or {}).get('wave') != x.get('candidate')


def _new(key): return bool((t := RUN.added.get(key)) and _now().timestamp() - t < NEW_H * 3600)


def _leave(A, rule, key, example=None):
    """The book is left out by this rule: kept for the release, shown on the review list."""
    h = RUN.held[rule]; first = not h['keys']; RUN.out.setdefault(rule, set()).add(key)
    if key in h['keys']: return
    h['keys'].append(key)
    if example and len(h['ex']) < 5: h['ex'].append(example)
    if not A.DRY_RUN and (first or time.monotonic() - RUN.saved > 5): RUN.saved = time.monotonic(); _review(A, rule, h)  # a killed run forgets at most the last seconds


def _wave2585(A, key, title, changes, src):
    """F2585 (2026-12-26: every first run after a release goes with BRAKE=false - 400 descriptions in five minutes, and 1000 wrong titles would have gone the same way): such a run still stops ONE rule that overwrites title, series, authors, narrators
    or ASIN of more than ceiling2585() old books. The rest waits like any hold ('hard'), also in the next run with BRAKE=false: only your 'apply' on the review list frees it. All other fields are free as before."""
    if not key or src.startswith(YOURS + WHOLE + RESTORE) or 'undo' in src or _new(key): return False
    lost = [f for f, v in changes.items() if f in WAVE2585 and loses(A, f, *v)]
    if not lost: return False
    begin(A); stop = {}
    with A.IO_LOCK:
        for f in lost:
            rule = rule_of(src, f); h, mine = RUN.held.get(rule) or {}, RUN.wave.setdefault(rule, set())
            if not h.get('ok') and key not in mine and (h.get('hard') or key in (RUN.frozen.get(rule) or {}).get('keys', ()) or len(mine) >= ceiling2585()): stop[rule] = f
        if not stop:
            for f in lost: RUN.wave[rule_of(src, f)].add(key)
            return False
        for rule, f in stop.items():
            if not (RUN.held.get(rule) or {}).get('hard'):
                if len(RUN.wave[rule]) < ceiling2585(): RUN.out.setdefault(rule, set()).add(key); continue  # a book of a dropped hold
                RUN.held[rule] = {'wave': A.RUN_ID, 'since': _now().isoformat(sep=' ', timespec='minutes'), 'limit': len(RUN.wave[rule]), 'ex': [], 'keys': [], 'hard': True}
                logging.warning(f"🛑 Brake: '{src}' changed the field '{f}' of {len(RUN.wave[rule])} books in this run without the brake - {'a real run would hold' if A.DRY_RUN else 'held'} the rest until you decide (review list)")
            _leave(A, rule, key, f"'{str(title or '')[:60]}': {short(A, f, changes[f][0])} → {short(A, f, changes[f][1])}")
    return True


@_safe(False)
def hold(A, key, title, changes, source):
    """changes: {field: (old, new)} of ONE write. True = the whole write waits (the caller leaves the book as it is). Also counts it."""
    src = str(source); back = src.startswith(RESTORE)
    if not ON: return _wave2585(A, key, title, changes, src)
    if not key or src.startswith(YOURS + WHOLE) or 'undo' in src or src == 'year_switch' and set(changes) == {'year_shown'}: return False  # F1995: 'Change now' of the audiobooks' year, this field only
    lost = {f: v for f, v in changes.items() if loses(A, f, *v)}
    if not lost or not back and _new(key): return False
    begin(A); last = {f: A.journal_last(key, f) or {} for f in lost}  # the first call reads the journal: past()
    if back: lost = {f: v for f, v in lost.items() if last[f].get('source') and not str(last[f]['source']).startswith(RESTORE) and A.listing_value(f, last[f].get('new')) == A.listing_value(f, v[0])}
    with A.IO_LOCK:
        count, stop, wait, ice = set(), {}, set(), set()
        for f in lost:
            rule = rule_of(src, f); h = RUN.held.get(rule) or {}
            # key in mine: the second half of a change this run began (a series merge takes the old name off first)
            if 'until' in h or key in RUN.mine.get(rule, ()): continue
            seen, most = RUN.seen.get(rule) or {}, limit(rule.split('|', 1)[1])
            if 'wave' not in h and len(seen) >= most: seen = RUN.seen[rule] = {k: t for k, t in seen.items() if t >= time.time() - WINDOW_H * 3600}  # a run may last longer than a day
            # (a spelling that takes back the last write: two rules flip it - no harmless spelling, it counts like any other change)
            flip = last[f].get('source') and A.listing_value(f, last[f].get('old')) == A.listing_value(f, lost[f][1]) and A.listing_value(f, last[f].get('new')) == A.listing_value(f, lost[f][0])
            if same_house1142(f, *lost[f]) and not flip:  # F1142: also while the rule is held
                if 'wave' in h and len(seen) >= most: seen = RUN.seen[rule] = {k: t for k, t in seen.items() if t >= time.time() - WINDOW_H * 3600}
                if key in seen or len(seen) < most: count.add(rule)
                else: wait.add(rule)
            elif key in (RUN.frozen.get(rule) or {}).get('keys', ()): ice.add(rule)
            elif 'wave' in h or key not in seen and len(seen) >= most: stop.setdefault(rule, f)
            else: count.add(rule)
        if ice and not stop:
            for rule in ice: RUN.out.setdefault(rule, set()).add(key)
            return True
        if wait and not stop:
            for rule in wait:
                RUN.out.setdefault(rule, set()).add(key); v = RUN.later.setdefault(rule, {'day': '', 'keys': []}); v['day'] = _now().date().isoformat()
                if key not in v['keys']: v['keys'].append(key)
            if not A.DRY_RUN and time.monotonic() - RUN.saved > 5: RUN.saved = time.monotonic(); _save(A)
            return True
        if not stop:
            for rule in count: RUN.mine.setdefault(rule, set()).add(key); RUN.seen.setdefault(rule, {})[key] = time.time()
            return False
        for rule, f in stop.items():
            if 'wave' not in (RUN.held.get(rule) or {}):
                n = len(RUN.seen[rule]); RUN.held[rule] = {'wave': A.RUN_ID, 'since': _now().isoformat(sep=' ', timespec='minutes'), 'limit': n, 'ex': [], 'keys': []}
                logging.warning(f"🛑 Brake: '{src}' changed the field '{f}' of {n} books within {WINDOW_H} hours - {'a real run would hold' if A.DRY_RUN else 'held'} the rest until you decide (review list)")
            _leave(A, rule, key, f"'{str(title or '')[:60]}': {short(A, f, lost[f][0])} → {short(A, f, lost[f][1])}")
        logging.debug(f"        🛑 '{title}': held back ({', '.join(stop)})")
        return True


@_safe(False)
def waits(A, key, source, field):
    """A write of this rule on this book would be held: the caller need not search for a value now (no requests in every run). The book is noted for the release."""
    if not ON or A.DRY_RUN or _new(key): return False
    begin(A); rule = rule_of(source, field)
    with A.IO_LOCK:
        if key in (RUN.frozen.get(rule) or {}).get('keys', ()) and 'until' not in (RUN.held.get(rule) or {}): RUN.out.setdefault(rule, set()).add(key); return True
        if 'wave' not in (RUN.held.get(rule) or {}): return False
        _leave(A, rule, key); return True


@_safe(True)
def order(A, key, source, field, n, most, example):
    """F1290: a check of the old books wants to order another file for this one; n are ordered in the last 24 hours. True = it waits: noted, one entry on the review list for all of them."""
    begin(A); rule = rule_of(source, field)
    with A.IO_LOCK:
        if 'until' in (h := RUN.held.get(rule) or {}): return False
        if 'wave' not in h:
            if n < most: return False
            RUN.held[rule] = {'wave': A.RUN_ID, 'since': _now().isoformat(sep=' ', timespec='minutes'), 'limit': n, 'ex': [], 'keys': []}
            logging.warning(f"🛑 Brake: '{source}' found {n} wrong files among the old books within {WINDOW_H} hours - the others are only noted, nothing is ordered for them until you decide (review list)")
        _leave(A, rule, key, example); return True


@_safe(False)
def released(A, rule):
    """You applied the entry of this rule on the review list."""
    begin(A); return 'until' in (RUN.held.get(rule) or {})


def short(A, field, v):
    if field == 'description': v = A._plain_text(A.strip_rating_block(v or '')) or ('(only ratings)' if v else '')
    v = re.sub(r'\s+', ' ', A.listing_value(field, v) if isinstance(v, (list, tuple)) else str(v or '')).strip()
    return (v[:60] + ' ...' if len(v) > 60 else v) or '-'


def _review(A, rule, h):
    """The one entry of this wave on the review list (review_queue.json, a dry run keeps it in memory) and the state on the disk."""
    src, field = rule.split('|', 1); n = len(h['keys'])
    A.add_review(entry_key(rule), f'{src} / {field}', KIND, h['wave'], f"rule '{src}' wants to change the field '{field}' of many more books ({h.get('limit')} are changed already)", None,
                 {'source': src, 'field': field, 'n': n, 'limit': h.get('limit'), 'since': h.get('since'), 'ex': h['ex']})
    if not A.DRY_RUN: _save(A)


@_safe([])
def reopen(A, keep):
    """The books of released holds that keep() accepts (their library is processed now); the caller makes them due, saves that and calls taken()."""
    begin(A); return [k for k in RUN.reopen if keep(k)]


@_safe(None)
def taken(A, keys):
    with A.IO_LOCK: RUN.taken.update(keys); RUN.reopen = [k for k in RUN.reopen if k not in RUN.taken]; _save(A)


@_safe(None)
def finish(A):
    """End of a run: numbers and state. The holds themselves are saved while they grow."""
    with A.IO_LOCK:
        for rule in RUN.out:
            if n := len((RUN.later.get(rule) or {}).get('keys') or ()): logging.info(f"🛑 Brake: '{rule.replace('|', ' / ')}': {n} books get the other spelling of the same publisher on the next days (at most {limit(rule.split('|', 1)[1])} a day)")
        if RUN.later and not A.DRY_RUN: _save(A)
        for rule, keys in RUN.out.items():
            if n := len(keys & (RUN.frozen.get(rule) or {}).get('keys', set())): logging.info(f"🛑 Brake: '{rule.replace('|', ' / ')}': {n} books keep their value (their hold was dropped without an answer, counted anew after {RUN.frozen[rule]['until'][:10]})")
            if 'wave' not in (h := RUN.held.get(rule) or {}): continue
            logging.warning(f"🛑 Brake: '{rule.replace('|', ' / ')}': {len(keys)} books {'would be left' if A.DRY_RUN else 'left'} as they are, e.g. {'; '.join(h.get('ex') or [])}")
            _review(A, rule, h)
